package main

import (
	"net/http"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

const typingTimeout = 60 * time.Second

// typingUpdate is the latest typing state of a room. It carries what the
// request needs, so that sending it reads neither the database nor portal
// fields that a re-ID may be changing.
type typingUpdate struct {
	portal  *Portal
	intent  *appservice.IntentAPI
	typing  bool
	pending bool // not picked up by sendTyping yet
}

// HandleTypingNotification passes a typing notification on to Matrix. The
// request runs in the background, because the caller is the event loop all
// chats share. Each room has at most one request in flight, and only the
// latest state waits behind it, so an old start can't follow a newer stop.
func (imh *iMessageHandler) HandleTypingNotification(notif *imessage.TypingNotification) {
	portal := imh.bridge.GetPortalByGUIDIfExists(notif.ChatGUID)
	if portal == nil || len(portal.MXID) == 0 {
		return
	}
	// Keyed by room, as several chat GUIDs can lead to the same one.
	room, intent := portal.MXID, portal.MainIntent()
	imh.typingLock.Lock()
	defer imh.typingLock.Unlock()
	update, running := imh.typing[room]
	if !running {
		update = &typingUpdate{}
		imh.typing[room] = update
	}
	*update = typingUpdate{portal: portal, intent: intent, typing: notif.Typing, pending: true}
	if !running {
		imh.bridge.goBackground(func() { imh.sendTyping(room, update) })
	}
}

// endTypingBefore makes sure a start that is still being sent doesn't outlast
// msg. The homeserver clears the sender's typing state when they send a
// message, but the start could now arrive after it. Only DMs need this: in
// groups the bot does the typing, which a message doesn't clear.
func (imh *iMessageHandler) endTypingBefore(portal *Portal, msg imessage.Message) {
	if _, ok := msg.(*imessage.Text); !ok || msg.Header().IsFromMe || !portal.IsPrivateChat() {
		return
	}
	imh.typingLock.Lock()
	defer imh.typingLock.Unlock()
	if update := imh.typing[portal.MXID]; update != nil && update.typing {
		update.typing = false
		update.pending = true
	}
}

// sendTyping sends the room's typing updates until none is pending.
func (imh *iMessageHandler) sendTyping(room id.RoomID, latest *typingUpdate) {
	ctx, cancel := imh.bridge.stopContext()
	defer cancel()
	for {
		imh.typingLock.Lock()
		if !latest.pending || ctx.Err() != nil {
			delete(imh.typing, room)
			imh.typingLock.Unlock()
			return
		}
		latest.pending = false
		update := *latest
		imh.typingLock.Unlock()

		if update.portal.stopped.Load() {
			// Retired or deleted, so the bridge is leaving the room.
			continue
		}
		_, err := update.intent.MakeFullRequest(mautrix.FullRequest{
			Method:      http.MethodPut,
			URL:         update.intent.BuildClientURL("v3", "rooms", room, "typing", update.intent.UserID),
			RequestJSON: mautrix.ReqTyping{Typing: update.typing, Timeout: typingTimeout.Milliseconds()},
			Context:     ctx,
			// The client's retries would hold up newer updates, and Stop, for
			// up to a minute. By then the homeserver's timeout has passed.
			MaxAttempts: 1,
		})
		if err != nil && ctx.Err() == nil {
			imh.log.Warnfln("Failed to set typing of %s to %t in %s: %v", update.intent.UserID, update.typing, room, err)
		}
	}
}
