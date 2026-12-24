package bluebubbles

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

func TestConvertMessage(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "att-ok", TransferName: "photo.jpg", MimeType: "image/jpeg"}, []byte("jpegdata"))
	bb, _ := f.connector()

	// A failed attachment keeps its slot, so part indices still line up.
	msg := convert[*imessage.Text](t, bb, Message{
		GUID: "msg-1", DateCreated: 1700000000000, Text: "hello",
		Chats:                []Chat{{GUID: "iMessage;+;chat123", GroupID: "group-uuid-1"}},
		Handle:               Handle{Address: "+15551234567", Service: "iMessage"},
		ThreadOriginatorGUID: "reply-target-guid",
		ThreadOriginatorPart: "2:0:17",
		Attachments:          []Attachment{{GUID: "att-missing"}, {GUID: "att-ok"}},
	})
	t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
	if len(msg.Attachments) != 2 {
		t.Fatalf("expected both attachment slots, got %+v", msg.Attachments)
	}
	if failed, ok := msg.Attachments[0].(*imessage.FailedDownload); !ok || failed.Err == "" {
		t.Fatalf("expected a failed placeholder first, got %+v", msg.Attachments[0])
	}
	if file, ok := msg.Attachments[1].(*imessage.LocalFile); !ok || file.FileName != "photo.jpg" {
		t.Fatalf("expected the photo second, got %+v", msg.Attachments[1])
	}
	if msg.ReplyTo == nil || *msg.ReplyTo != (imessage.PartRef{GUID: "reply-target-guid", Part: 2}) || msg.ThreadID != "group-uuid-1" {
		t.Fatalf("reply %+v, thread %q", msg.ReplyTo, msg.ThreadID)
	}
	// Stickers are associated messages, but not tapbacks.
	convert[*imessage.Text](t, bb, Message{GUID: "sticker-1", DateCreated: 1700000002000, Chats: []Chat{{GUID: dm}}, AssociatedMessageGUID: "p:0/msg-1", AssociatedMessageType: "1000"})
}

// Events without a chat GUID are rejected rather than routed to an empty
// portal.
func TestRejectEmptyChatGUID(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	for _, chats := range [][]Chat{nil, {{GUID: ""}}} {
		if _, err := bb.convertMessage(Message{GUID: "msg", Text: "hi", Chats: chats}, asEdit); err == nil {
			t.Errorf("convertMessage with chats %v: expected an error", chats)
		}
	}
	edited := time.Now().UnixMilli()
	for _, evt := range []struct {
		name    string
		payload string
		wantErr bool
	}{
		{NewMessage, `{"guid":"m","text":"hi","dateCreated":1700000000000,"chats":[{"guid":""}]}`, true},
		{MessageUpdated, fmt.Sprintf(`{"guid":"m","text":"hi","dateCreated":1700000000000,"dateEdited":%d,"chats":[{"guid":""}]}`, edited), true},
		{ParticipantAdded, `{"chats":[]}`, true},
		{ParticipantAdded, `{"chats":[{"guid":""}]}`, true},
		// Send errors without a chat are dropped quietly.
		{MessageSendError, `{"guid":"err-1","error":22,"chats":[]}`, false},
		{MessageSendError, `{"guid":"err-2","error":22,"chats":[{"guid":""}]}`, false},
	} {
		if err := bb.handleEvent(evt.name, json.RawMessage(evt.payload)); (err != nil) != evt.wantErr {
			t.Errorf("%s %s: got %v", evt.name, evt.payload, err)
		}
	}
	if evt, ok := recvEvent[imessage.Event](bb, nil); ok {
		t.Fatalf("expected nothing queued, got %#v", evt)
	}
	if err := bb.handleEvent(MessageSendError, json.RawMessage(`{"guid":"err-3","error":22,"chats":[{"guid":"`+dm+`"}]}`)); err != nil {
		t.Fatal(err)
	}
	if st := mustRecvEvent[*imessage.SendMessageStatus](t, bb); st.GUID != "err-3" || st.ChatGUID != dm || st.Status != "failed" {
		t.Fatalf("unexpected status %+v", st)
	}
}

func TestConvertTapbacks(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	cases := []struct {
		assocType  string
		assocEmoji string
		wantType   imessage.TapbackType
		wantEmoji  string
		wantRemove bool
	}{
		{"2006", "🔥", imessage.TapbackCustomEmoji, "🔥", false},
		{"3006", "🔥", imessage.TapbackCustomEmoji, "🔥", true},
		{"🔥", "", imessage.TapbackCustomEmoji, "🔥", false},
		{"-🔥", "", imessage.TapbackCustomEmoji, "🔥", true},
		{" 🔥 ", "", imessage.TapbackCustomEmoji, "🔥", false},
		{" -🔥 ", "", imessage.TapbackCustomEmoji, "🔥", true},
		{"👨‍👩‍👧‍👦", "", imessage.TapbackCustomEmoji, "👨‍👩‍👧‍👦", false},
		{"-👩🏽‍💻", "", imessage.TapbackCustomEmoji, "👩🏽‍💻", true},
		{"🇺🇸", "", imessage.TapbackCustomEmoji, "🇺🇸", false},
		{"1️⃣", "", imessage.TapbackCustomEmoji, "1️⃣", false},
		{"emoji", "👍🏽", imessage.TapbackCustomEmoji, "👍🏽", false},
		{"-emoji", "👩🏽‍💻", imessage.TapbackCustomEmoji, "👩🏽‍💻", true},
		{"love", "", imessage.TapbackLove, "❤️", false},
		{"loved", "", imessage.TapbackLove, "❤️", false},
		{"-like", "", imessage.TapbackLike, "👍️", true},
		{"-emphasized", "", imessage.TapbackEmphasis, "‼️", true},
	}
	for _, tc := range cases {
		// The type arrives as a number or a string.
		assocType := any(tc.assocType)
		if n, err := json.Number(tc.assocType).Int64(); err == nil {
			assocType = n
		}
		raw, err := json.Marshal(map[string]any{
			"guid": "tb-guid", "dateCreated": 1700000001000,
			"chats":                  []map[string]string{{"guid": dm}},
			"handle":                 map[string]string{"address": "+15551234567", "service": "iMessage"},
			"associatedMessageGuid":  "p:1/target-msg",
			"associatedMessageType":  assocType,
			"associatedMessageEmoji": tc.assocEmoji,
		})
		if err != nil {
			t.Fatal(err)
		}
		var wire Message
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		msg := convert[*imessage.Tapback](t, bb, wire)
		if msg.Type != tc.wantType || msg.Emoji() != tc.wantEmoji || msg.Remove != tc.wantRemove || msg.Target != (imessage.PartRef{GUID: "target-msg", Part: 1}) {
			t.Errorf("%q/%q: got %+v (emoji %q)", tc.assocType, tc.assocEmoji, msg, msg.Emoji())
		}
	}
	for _, bad := range []string{"", "sticker", "not-like", "garbage", "1000", "--🔥", "- 🔥", "🔥 🔥", "-"} {
		if tbType, emoji := bb.convertBBTapbackToImessageTapback(bad, ""); tbType != 0 || emoji != "" {
			t.Errorf("convertBBTapbackToImessageTapback(%q) = %d, %q", bad, tbType, emoji)
		}
	}
}
