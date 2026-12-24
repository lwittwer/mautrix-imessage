package bluebubbles

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// BlueBubbles Socket.IO event names.
// Ref: https://github.com/BlueBubblesApp/bluebubbles-server/blob/master/packages/server/src/server/events.ts
const (
	NewMessage            = "new-message"
	MessageSendError      = "message-send-error"
	MessageUpdated        = "updated-message"
	ParticipantRemoved    = "participant-removed"
	ParticipantAdded      = "participant-added"
	ParticipantLeft       = "participant-left"
	GroupIconChanged      = "group-icon-changed"
	GroupIconRemoved      = "group-icon-removed"
	ChatReadStatusChanged = "chat-read-status-changed"
	TypingIndicator       = "typing-indicator"
	GroupNameChanged      = "group-name-change"
	IMessageAliasRemoved  = "imessage-alias-removed"
)

// wireEvent is a BlueBubbles Socket.IO event, decoded once from its payload.
//
//sumtype:decl
type wireEvent interface{ isWireEvent() }

type (
	// wireNewMessage is a new message, including group changes, which
	// BlueBubbles sends as messages with an item type.
	wireNewMessage struct{ msg Message }
	// wireUpdatedMessage is a delivery, read, edit or unsend of a message.
	wireUpdatedMessage struct{ msg Message }
	// wireSendError reports that a message the bridge sent failed.
	wireSendError struct{ msg Message }
	// wireChatChanged is a participant change in the message's chat.
	wireChatChanged struct{ msg Message }
	// wireReadStatus is the Mac's user marking a chat read or unread.
	wireReadStatus struct{ status MessageReadResponse }
	// wireTyping is a typing indicator.
	wireTyping struct{ typing TypingNotification }
	// wireIgnored is an event the bridge doesn't act on: group name and icon
	// changes also arrive as new messages, and alias removal isn't bridged.
	wireIgnored struct{ name string }
)

func (wireNewMessage) isWireEvent()     {}
func (wireUpdatedMessage) isWireEvent() {}
func (wireSendError) isWireEvent()      {}
func (wireChatChanged) isWireEvent()    {}
func (wireReadStatus) isWireEvent()     {}
func (wireTyping) isWireEvent()         {}
func (wireIgnored) isWireEvent()        {}

var errUnknownEvent = errors.New("unknown BlueBubbles event")

func decodeWireEvent(name string, payload json.RawMessage) (wireEvent, error) {
	var msg Message
	switch name {
	case NewMessage, MessageUpdated, MessageSendError, ParticipantRemoved, ParticipantAdded, ParticipantLeft:
		if err := json.Unmarshal(payload, &msg); err != nil {
			return nil, err
		}
	}
	switch name {
	case NewMessage:
		return wireNewMessage{msg}, nil
	case MessageUpdated:
		return wireUpdatedMessage{msg}, nil
	case MessageSendError:
		return wireSendError{msg}, nil
	case ParticipantRemoved, ParticipantAdded, ParticipantLeft:
		return wireChatChanged{msg}, nil
	case ChatReadStatusChanged:
		var status MessageReadResponse
		if err := json.Unmarshal(payload, &status); err != nil {
			return nil, err
		}
		return wireReadStatus{status}, nil
	case TypingIndicator:
		var typing TypingNotification
		if err := json.Unmarshal(payload, &typing); err != nil {
			return nil, err
		}
		return wireTyping{typing}, nil
	case GroupIconChanged, GroupIconRemoved, GroupNameChanged, IMessageAliasRemoved:
		return wireIgnored{name}, nil
	}
	return nil, fmt.Errorf("%w %q", errUnknownEvent, name)
}

// handleEvent decodes and handles one Socket.IO event.
func (bb *blueBubbles) handleEvent(name string, payload json.RawMessage) error {
	bb.log.Trace().Str("event", name).RawJSON("payload", payload).Msg("Received BlueBubbles event")
	evt, err := decodeWireEvent(name, payload)
	if err != nil {
		return fmt.Errorf("failed to decode %s event: %w", name, err)
	}
	switch evt := evt.(type) {
	case wireNewMessage:
		return bb.handleNewMessage(evt.msg)
	case wireUpdatedMessage:
		return bb.handleMessageUpdated(evt.msg)
	case wireSendError:
		bb.handleMessageSendError(evt.msg)
	case wireChatChanged:
		return bb.handleChatChanged(evt.msg)
	case wireReadStatus:
		bb.handleChatReadStatusChanged(evt.status)
	case wireTyping:
		bb.emit(&imessage.TypingNotification{ChatGUID: evt.typing.GUID, Typing: evt.typing.Display})
	case wireIgnored:
	}
	return nil
}

// emit hands evt to the bridge without blocking the websocket reader, which
// must keep answering pings. Callers request a catch-up for dropped events
// that it can replay.
func (bb *blueBubbles) emit(evt imessage.Event) bool {
	select {
	case bb.events <- evt:
		return true
	default:
		bb.log.Warn().Type("event", evt).Msg("Incoming event buffer is full, dropping event")
		return false
	}
}

// emitMessage converts raw and hands it to the bridge without blocking.
func (bb *blueBubbles) emitMessage(raw Message, mode convertMode) error {
	msg, err := bb.convertMessage(raw, mode)
	if errors.Is(err, errNotBridged) {
		bb.log.Debug().Err(err).Str("guid", raw.GUID).Msg("Not bridging message")
		return nil
	} else if err != nil {
		return err
	}
	if bb.mayOvertakeTarget(raw) {
		bb.requestCatchUp(catchUpStart(raw, mode))
	}
	if !bb.emit(imessage.MessageEvent{Message: msg}) {
		imessage.RemoveTempFiles(msg)
		bb.requestCatchUp(catchUpStart(raw, mode))
	}
	return nil
}

// catchUpStart returns where a catch-up has to start to replay raw: when it
// was sent, or for a change to an earlier message when that was made.
func catchUpStart(raw Message, mode convertMode) time.Time {
	ts := raw.DateCreated
	if mode == asEdit {
		ts = max(raw.DateEdited, raw.DateRetracted)
	}
	if ts <= 0 {
		return time.Now()
	}
	return time.UnixMilli(ts)
}

// mayOvertakeTarget reports whether raw is an edit, unsend or tapback in the
// chat catch-up is replaying. Its message may still be waiting to be replayed
// as it was before, and the portal drops changes to messages it doesn't have.
// Check before queueing raw: afterwards the replay may have just finished.
func (bb *blueBubbles) mayOvertakeTarget(raw Message) bool {
	if raw.DateEdited == 0 && raw.DateRetracted == 0 && raw.AssociatedMessageGUID == "" {
		return false
	}
	replaying := bb.replayingChat.Load()
	return replaying != nil && slices.ContainsFunc(raw.Chats, func(c Chat) bool { return c.GUID == *replaying })
}

// emitReceiptOrDelivery reports that raw was read or, failing that, delivered.
func (bb *blueBubbles) emitReceiptOrDelivery(raw Message) {
	// A breadcrumb row isn't bridged, and its first chat may be the wrong one.
	if len(raw.Chats) == 0 || raw.Chats[0].GUID == "" || isBreadcrumbRow(raw) {
		return
	}
	chatGUID := raw.Chats[0].GUID
	switch {
	case raw.DateRead != 0:
		bb.emit(&imessage.ReadReceipt{
			SenderGUID: chatGUID,
			IsFromMe:   !raw.IsFromMe,
			ChatGUID:   chatGUID,
			ReadUpTo:   raw.GUID,
			ReadAt:     time.UnixMilli(raw.DateRead),
		})
	case raw.DateDelivered != 0:
		bb.emit(&imessage.SendMessageStatus{
			GUID:     raw.GUID,
			ChatGUID: chatGUID,
			Status:   "delivered",
			Service:  imessage.ParseIdentifier(chatGUID).Service,
		})
	}
}

func (bb *blueBubbles) handleNewMessage(data Message) error {
	if data.ItemType == itemTypeAvatar && len(data.Chats) > 0 && data.Chats[0].GUID != "" {
		bb.forgetGroupPhoto(data.Chats[0].GUID)
	}
	if data.ItemType == itemTypeName && len(data.Chats) > 0 &&
		bb.echoes.consume("rename:"+data.Chats[0].GUID, data.GroupTitle) {
		bb.log.Debug().Str("chatGUID", data.Chats[0].GUID).Str("groupTitle", data.GroupTitle).Msg("Suppressing echo of Matrix-initiated group rename")
		return nil
	}
	if err := bb.emitMessage(data, asNew); err != nil {
		return err
	}
	// Edits and unsends are handled as messages; only plain messages carry receipts.
	if data.DateEdited == 0 && data.DateRetracted == 0 {
		bb.emitReceiptOrDelivery(data)
	}
	return nil
}

func (bb *blueBubbles) handleMessageSendError(data Message) {
	if data.GUID == "" || len(data.Chats) == 0 || data.Chats[0].GUID == "" {
		return
	}
	chatGUID := data.Chats[0].GUID
	service := data.Handle.Service
	if service == "" {
		service = imessage.ParseIdentifier(chatGUID).Service
	}
	errMsg := "BlueBubbles failed to send message"
	if data.Error != 0 {
		errMsg = fmt.Sprintf("BlueBubbles failed to send message (error code %d)", data.Error)
	}
	bb.emit(&imessage.SendMessageStatus{
		GUID:       data.GUID,
		ChatGUID:   chatGUID,
		Status:     "failed",
		Service:    service,
		StatusCode: strconv.Itoa(data.Error),
		Message:    errMsg,
	})
}

// staleEditAge bounds how old an edit on an updated-message event can be and
// still be bridged. Older edits are delivery or read updates of messages
// edited long ago, whose last bridged edit may not be recorded.
const staleEditAge = 30 * 24 * time.Hour

// handleMessageUpdated handles a delivery, read, edit or unsend of a message.
// The portal skips edits it already bridged; the checks here only avoid
// downloading and queueing them.
func (bb *blueBubbles) handleMessageUpdated(data Message) error {
	switch {
	case isUnsend(data):
		if bb.isOwnUnsend(data) {
			bb.log.Debug().Str("guid", data.GUID).Msg("Suppressing echo of Matrix-initiated unsend")
			return nil
		}
		return bb.emitMessage(data, asEdit)
	case data.DateEdited == 0:
	case bb.echoes.consume("edit:"+data.GUID, data.Text):
		// Echo of an edit made from Matrix, which may arrive before the HTTP
		// response or without dateEdited in it.
		bb.noteOwnEdit(data.GUID, data.DateEdited)
	case data.DateEdited > bb.lastBridgedEdit(data.GUID) && time.Since(time.UnixMilli(data.DateEdited)) < staleEditAge:
		if err := bb.emitMessage(data, asEdit); err != nil {
			return err
		}
	}
	bb.emitReceiptOrDelivery(data)
	return nil
}

// lastBridgedEdit returns when guid was last edited on Matrix (Unix ms), or 0.
func (bb *blueBubbles) lastBridgedEdit(guid string) int64 {
	return imessage.ParseEditTime(bb.bridge.GetKV(imessage.LastEditKey(guid)))
}

// noteOwnEdit records an edit made from Matrix, so it isn't bridged back.
func (bb *blueBubbles) noteOwnEdit(guid string, editedAt int64) {
	if guid != "" && editedAt > bb.lastBridgedEdit(guid) {
		bb.bridge.SetKV(imessage.LastEditKey(guid), strconv.FormatInt(editedAt, 10))
	}
}

// ownUnsendKey marks a message wholly unsent from Matrix. Unlike the pending
// echo, it outlives the first echo and restarts, so repeated updated-message
// events and catch-up replays of the unsend aren't bridged back.
func ownUnsendKey(guid string) string { return "bb_unsent:" + guid }

func (bb *blueBubbles) noteOwnUnsend(guid string) {
	bb.bridge.SetKV(ownUnsendKey(guid), "1")
}

// isOwnUnsend reports whether unsend raw echoes an unsend made from Matrix.
func (bb *blueBubbles) isOwnUnsend(raw Message) bool {
	if bb.echoes.consume("unsend:"+raw.GUID, "") {
		// Record it now: a repeat of this echo may also arrive before the
		// HTTP response.
		bb.noteOwnUnsend(raw.GUID)
		return true
	}
	return bb.bridge.GetKV(ownUnsendKey(raw.GUID)) != ""
}

func (bb *blueBubbles) handleChatChanged(data Message) error {
	if len(data.Chats) == 0 || data.Chats[0].GUID == "" {
		return errors.New("chat update event has no chat GUID")
	}
	bb.emit(bb.convertBBChatToiMessageChat(data.Chats[0]))
	return nil
}

func (bb *blueBubbles) handleChatReadStatusChanged(rec MessageReadResponse) {
	if !rec.Read || rec.ChatGUID == "" {
		return
	}
	// Only the newest message's GUID is needed, not the chat's participants.
	lastGUID, err := bb.chatLastMessageGUID(rec.ChatGUID)
	if err != nil {
		bb.log.Warn().Err(err).Str("chatID", rec.ChatGUID).Msg("Failed to fetch the last message of a chat marked read")
		return
	} else if lastGUID == "" {
		bb.log.Warn().Str("chatID", rec.ChatGUID).Msg("Chat marked read has no last message")
		return
	}
	// chat-read-status-changed fires when the local BlueBubbles user marks a chat read/unread.
	bb.emit(&imessage.ReadReceipt{
		SenderGUID: rec.ChatGUID,
		IsFromMe:   true,
		ChatGUID:   rec.ChatGUID,
		ReadUpTo:   lastGUID,
		ReadAt:     time.Now(),
	})
}
