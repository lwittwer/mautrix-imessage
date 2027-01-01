// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2021 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package main

import (
	"context"
	"net/http"
	"sync"
	"time"

	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

type iMessageHandler struct {
	bridge *IMBridge
	log    log.Logger
	stop   chan struct{}
	typing chan typingUpdate

	// typingWorker tracks typingLoop, and stopLock keeps it from starting
	// once Stop has. It isn't in bridge.background, which is for jobs that
	// finish on their own.
	typingWorker sync.WaitGroup
	stopLock     sync.Mutex
}

// typingUpdate is a typing notification resolved to its room. It holds no
// portal, since typingLoop runs while the event loop changes portals.
type typingUpdate struct {
	room   id.RoomID
	intent *appservice.IntentAPI
	typing bool
}

func NewiMessageHandler(bridge *IMBridge) *iMessageHandler {
	return &iMessageHandler{
		bridge: bridge,
		log:    bridge.Log.Sub("iMessage"),
		stop:   make(chan struct{}),
		typing: make(chan typingUpdate, 32),
	}
}

func (imh *iMessageHandler) Start() {
	events := imh.bridge.IM.Events()
	imh.startTypingLoop()
	for {
		select {
		case evt := <-events:
			start := time.Now()
			switch evt := evt.(type) {
			case imessage.MessageEvent:
				imh.HandleMessage(evt.Message)
			case *imessage.ReadReceipt:
				imh.routeToPortal(evt.ChatGUID, evt)
			case *imessage.SendMessageStatus:
				imh.routeToPortal(evt.ChatGUID, evt)
			case *imessage.TypingNotification:
				imh.enqueueTyping(evt)
			case *imessage.ChatInfo:
				imh.HandleChat(evt)
			}
			imh.log.Debugfln("Handled %T in %s (queued: %d)", evt, time.Since(start), len(events))
		case <-imh.stop:
			return
		}
	}
}

const PortalBufferTimeout = 10 * time.Second

// updateChatGUIDByThreadID returns the portal an event for portal's GUID should
// go to, merging an existing room for the same group thread into that GUID. It
// returns false if the event should be skipped because the merge rolled back;
// the next event retries it.
func (imh *iMessageHandler) updateChatGUIDByThreadID(portal *Portal, threadID string) (*Portal, bool) {
	if len(portal.MXID) > 0 || !portal.Identifier.IsGroup || threadID == "" {
		return portal, true
	}
	existingByThreadID := imh.bridge.FindPortalsByThreadID(threadID)
	if len(existingByThreadID) > 1 {
		imh.log.Warnfln("Found multiple portals with thread ID %s (message chat guid: %s)", threadID, portal.GUID)
	} else if len(existingByThreadID) == 0 {
		// no need to log, this is just an ordinary new group
	} else if existingByThreadID[0].MXID != "" {
		imh.log.Infofln("Found existing portal %s for thread ID %s, merging %s into it", existingByThreadID[0].GUID, threadID, portal.GUID)
		return imh.mergeThreadPortal(existingByThreadID[0], portal.GUID)
	} else {
		imh.log.Infofln("Found existing portal %s for thread ID %s, but it doesn't have a room", existingByThreadID[0].GUID, threadID)
	}
	return portal, true
}

// mergeThreadPortal moves existing to newGUID. If reID rolled back, it returns
// false; if a room for newGUID won the race and existing was retired instead,
// it returns that room's portal.
func (imh *iMessageHandler) mergeThreadPortal(existing *Portal, newGUID string) (*Portal, bool) {
	if existing.reID(newGUID) {
		return existing, true
	}
	if survivor := imh.bridge.GetPortalByGUIDIfExists(newGUID); survivor != nil && survivor.MXID != "" {
		return survivor, true
	}
	imh.log.Errorfln("Failed to merge portal %s into %s, skipping event", existing.GUID, newGUID)
	return nil, false
}

func (imh *iMessageHandler) HandleMessage(msg imessage.Message) {
	imh.handleMessage(msg, false)
}

func (imh *iMessageHandler) handleMessage(msg imessage.Message, retried bool) {
	header := msg.Header()
	imh.log.Debugfln("Received incoming %T %s in %s (%s)", msg, header.GUID, header.ChatGUID, header.ThreadID)
	portal, ok := imh.updateChatGUIDByThreadID(imh.bridge.GetPortalByGUID(header.ChatGUID), header.ThreadID)
	if !ok {
		imh.dropMessage(msg)
		return
	}
	if len(portal.MXID) == 0 && !portal.Identifier.IsGroup && portal.Identifier.Service == "any" {
		if bound := imh.bridge.bindExistingDMPortal(header.ChatGUID, header.Service); bound != nil {
			portal = bound
		}
	}
	if header.ThreadID != "" && header.ThreadID != portal.ThreadID {
		portal.log.Infofln("Found portal thread ID in message: %s (prev: %s)", header.ThreadID, portal.ThreadID)
		if len(portal.MXID) == 0 {
			// CreateMatrixRoom saves the row.
			portal.ThreadID = header.ThreadID
		} else if portal.storeMeta(func() { portal.ThreadID = header.ThreadID }) {
			portal.UpdateBridgeInfo()
		}
	}
	if len(portal.MXID) == 0 {
		if !startsRoom(msg) {
			// It refers to a message, which can't be in a room that doesn't exist.
			imh.log.Debugfln("Dropping %T %s: %s has no Matrix room", msg, header.GUID, header.ChatGUID)
			imh.dropMessage(msg)
			return
		}
		portal.log.Infoln("Creating Matrix room to handle message")
		err := portal.createMatrixRoomForMessage(header)
		if err != nil {
			imh.log.Warnfln("Failed to create Matrix room to handle message: %v", err)
			imh.dropMessage(msg)
			return
		}
	}
	ok, stopped := portal.enqueue(imessage.MessageEvent{Message: msg}, PortalBufferTimeout)
	switch {
	case ok:
	case stopped:
		imh.handleStoppedPortalMessage(portal, msg, retried)
	default:
		imh.log.Errorfln("Portal message buffer is still full after 10 seconds, dropping message %s", header.GUID)
		imh.dropMessage(msg)
	}
}

// startsRoom reports whether msg can be the first event of a Matrix room.
// Edits, unsends and tapbacks refer to a message, so they can't.
func startsRoom(msg imessage.Message) bool {
	switch msg.(type) {
	case *imessage.Text, *imessage.Rename, *imessage.MemberChange, *imessage.AvatarChange:
		return true
	case *imessage.Edit, *imessage.Unsend, *imessage.Tapback:
		return false
	}
	return false
}

// handleStoppedPortalMessage routes a message whose portal stopped before it
// could be queued: into the portal's redirect target if it has one, otherwise
// through one more full routing attempt.
func (imh *iMessageHandler) handleStoppedPortalMessage(portal *Portal, msg imessage.Message, retried bool) {
	if target := portal.resolveRedirectTarget(); target == nil || target == portal {
		if !retried {
			// Portal was deleted or replaced without an explicit merge redirect;
			// retry full routing and room creation once so in-flight messages
			// aren't dropped or misrouted.
			imh.handleMessage(msg, true)
			return
		}
	} else if imh.enqueueInRedirectTarget(target, msg) {
		return
	}
	imh.log.Debugfln("Portal %s stopped before message %s could be queued", portal.GUID, msg.Header().GUID)
	imh.dropMessage(msg)
}

func (imh *iMessageHandler) enqueueInRedirectTarget(target *Portal, msg imessage.Message) bool {
	if len(target.MXID) == 0 {
		if !startsRoom(msg) {
			return false
		}
		if err := target.createMatrixRoomForMessage(msg.Header()); err != nil {
			imh.log.Warnfln("Failed to create Matrix room for redirect target %s: %v", target.GUID, err)
			return false
		}
	}
	ok, _ := target.enqueue(imessage.MessageEvent{Message: msg}, PortalBufferTimeout)
	return ok
}

// dropMessage releases a message that won't be bridged.
func (imh *iMessageHandler) dropMessage(msg imessage.Message) {
	imessage.RemoveTempFiles(msg)
}

// routeToPortal queues a receipt or status for an existing portal room,
// following merge redirects if the portal stopped. It never creates a portal:
// an unknown chat has no room for the event to land in.
func (imh *iMessageHandler) routeToPortal(chatGUID string, evt imessage.Event) {
	for attempt := 0; attempt < 2; attempt++ {
		portal := imh.bridge.GetPortalByGUIDIfExists(chatGUID)
		if portal == nil || portal.MXID == "" {
			return
		}
		ok, stopped := portal.enqueue(evt, PortalBufferTimeout)
		if ok {
			return
		} else if !stopped {
			imh.log.Errorfln("Portal %s buffer is still full after %s, dropping %T", portal.GUID, PortalBufferTimeout, evt)
			return
		}
		if target := portal.resolveRedirectTarget(); target != nil && target != portal && target.MXID != "" {
			_, _ = target.enqueue(evt, PortalBufferTimeout)
			return
		}
	}
}

// resolveTyping looks up the room and ghost for a typing notification. It
// returns false if the chat has no room.
func (imh *iMessageHandler) resolveTyping(notif *imessage.TypingNotification) (typingUpdate, bool) {
	portal := imh.bridge.GetPortalByGUIDIfExists(notif.ChatGUID)
	if portal == nil || len(portal.MXID) == 0 {
		return typingUpdate{}, false
	}
	return typingUpdate{room: portal.MXID, intent: portal.MainIntent(), typing: notif.Typing}, true
}

// enqueueTyping hands a typing notification to typingLoop. It never blocks:
// if the queue is full, the notification is dropped.
func (imh *iMessageHandler) enqueueTyping(notif *imessage.TypingNotification) {
	update, ok := imh.resolveTyping(notif)
	if !ok {
		return
	}
	select {
	case imh.typing <- update:
	default: // not worth holding up messages for
		imh.log.Debugfln("Typing queue is full, dropping typing %t of %s in %s", update.typing, update.intent.UserID, update.room)
	}
}

// startTypingLoop runs typingLoop so that Stop waits for it, unless Stop has
// already started.
func (imh *iMessageHandler) startTypingLoop() {
	imh.stopLock.Lock()
	defer imh.stopLock.Unlock()
	select {
	case <-imh.stop:
	default:
		imh.typingWorker.Go(imh.typingLoop)
	}
}

// typingLoop sends typing notifications apart from the event loop, so that a
// slow request doesn't hold up messages. One loop keeps them in order.
func (imh *iMessageHandler) typingLoop() {
	ctx, cancel := imh.bridge.stopContext()
	defer cancel()
	for {
		select {
		case update := <-imh.typing:
			// select picks at random when both are ready, and ctx is
			// cancelled slightly after Stop starts, so check both.
			select {
			case <-imh.stop:
				return
			default:
			}
			if ctx.Err() != nil {
				return
			}
			imh.sendTyping(ctx, update)
		case <-imh.stop:
			return
		}
	}
}

// HandleTypingNotification sends a typing notification and waits for the
// homeserver. The event loop uses enqueueTyping instead.
func (imh *iMessageHandler) HandleTypingNotification(notif *imessage.TypingNotification) {
	update, ok := imh.resolveTyping(notif)
	if !ok {
		return
	}
	ctx, cancel := imh.bridge.stopContext()
	defer cancel()
	imh.sendTyping(ctx, update)
}

// sendTyping makes one attempt to send update, giving up after 10 seconds or
// when ctx is cancelled.
func (imh *iMessageHandler) sendTyping(ctx context.Context, update typingUpdate) {
	reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	_, err := update.intent.MakeFullRequest(mautrix.FullRequest{
		Method:      http.MethodPut,
		URL:         update.intent.BuildClientURL("v3", "rooms", update.room, "typing", update.intent.UserID),
		RequestJSON: mautrix.ReqTyping{Typing: update.typing, Timeout: (60 * time.Second).Milliseconds()},
		Context:     reqCtx,
		MaxAttempts: 1, // by the time of a retry it's outdated
	})
	if err != nil && ctx.Err() == nil {
		imh.log.Warnfln("Failed to set typing of %s to %t in %s: %v", update.intent.UserID, update.typing, update.room, err)
	}
}

func (imh *iMessageHandler) HandleChat(chat *imessage.ChatInfo) {
	portal := imh.bridge.GetPortalByGUID(chat.String())
	portal, ok := imh.updateChatGUIDByThreadID(portal, chat.ThreadID)
	if !ok {
		return
	}
	if len(portal.MXID) > 0 {
		portal.log.Infoln("Syncing Matrix room to handle chat command")
		portal.SyncWithInfo(chat)
	} else {
		portal.log.Infoln("Creating Matrix room to handle chat command")
		err := portal.CreateMatrixRoom(chat, nil)
		if err != nil {
			imh.log.Warnfln("Failed to create Matrix room to handle chat command: %v", err)
			return
		}
	}
}

// Stop stops the event loop and waits for the typing worker. The bridge's
// stop channel must already be closed, which cancels the request in flight.
func (imh *iMessageHandler) Stop() {
	imh.stopLock.Lock()
	close(imh.stop)
	imh.stopLock.Unlock()
	imh.typingWorker.Wait()
}
