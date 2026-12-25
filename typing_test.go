package main

import (
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

// Bridging an incoming message sends no typing request; each part goes
// straight to send. Live, BlueBubbles reports the sender stopping typing just
// before a new message. A message bridged by catch-up after a disconnect has
// no such report, so the ghost may look typing until the 60-second timeout of
// the last start notification expires.
func TestIncomingMessagesSendNoTyping(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	hdr := func(guid string) imessage.MessageHeader {
		return imessage.MessageHeader{GUID: guid, ChatGUID: portal.GUID, Sender: peerID, Time: time.Now()}
	}

	portal.HandleiMessage(&imessage.Text{MessageHeader: hdr("text"), MessageContent: imessage.MessageContent{Body: "hello"}})
	portal.HandleiMessage(edit(portal, "text", "hello again", 1000))
	portal.HandleiMessage(&imessage.Text{MessageHeader: hdr("media"), MessageContent: imessage.MessageContent{Body: "caption", Attachments: []imessage.Attachment{
		&imessage.LocalFile{FileName: "one.png", MimeType: "image/png", Path: writeTemp(t, "one.png", minimalPNG)},
		&imessage.LocalFile{FileName: "two.png", MimeType: "image/png", Path: writeTemp(t, "two.png", minimalPNG)},
	}}})

	if msgs, edits := bridgedMessages(hs); len(msgs) != 4 || len(edits) != 1 {
		t.Fatalf("expected text, two images and a caption plus one edit, got messages %q and edits %q", msgs, edits)
	}
	if parts, err := br.DB.Message.GetAllByGUID(portal.GUID, "media"); err != nil || len(parts) != 3 {
		t.Fatalf("expected the media message bridged as 3 parts, got %d (%v)", len(parts), err)
	}
	if n := hs.count(on("typing")); n != 0 {
		t.Fatalf("expected no typing requests, got %d", n)
	}
}

// Typing notifications from iMessage still reach Matrix as the chat's ghost.
func TestTypingNotificationReachesMatrix(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	for _, typing := range []bool{true, false} {
		br.IMHandler.HandleTypingNotification(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: typing})
	}
	reqs := hs.log(on("typing"))
	if len(reqs) != 2 {
		t.Fatalf("expected 2 typing requests, got %d", len(reqs))
	}
	for i, want := range []bool{true, false} {
		req := reqs[i]
		if req.Method != "PUT" || req.Room != room || req.Actor != portal.MainIntent().UserID || req.Key != string(req.Actor) {
			t.Errorf("request %d = %s room %s as %s for %s", i, req.Method, req.Room, req.Actor, req.Key)
		}
		body := req.JSON()
		if got := body["typing"]; got != want {
			t.Errorf("request %d typing = %v, want %v", i, got, want)
		}
		if timeout := body["timeout"]; want && timeout != float64(60000) {
			t.Errorf("request %d timeout = %v, want 60000", i, timeout)
		}
	}
}

// All chats share the iMessage event loop, so a typing request that is stuck
// in one chat must not delay a message in another. The stop waiting behind it
// still follows, so a late start doesn't leave the ghost typing.
func TestStalledTypingDoesNotBlockOtherChats(t *testing.T) {
	t.Parallel()
	const other, otherRoom = "iMessage;-;+15553330001", id.RoomID("!other:example.com")
	br, im, hs, portal := newDMRoom(t)
	seedPortal(t, br, other, otherRoom)
	entered, release := hs.gate(on("typing"))
	defer release()
	go br.IMHandler.Start()

	im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: true})
	waitClosed(t, entered, "the typing request")
	im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: false})
	im.Emit(imessage.MessageEvent{Message: incomingText(other, "msg-1", "+15553330001", "hello")})
	waitUntil(t, func() bool { return len(hs.events(otherRoom, "m.room.message")) == 1 }, "the message in the other chat")

	release()
	waitUntil(t, func() bool { return hs.count(on("typing")) == 2 }, "the stop")
	if last := hs.log(on("typing"))[1]; last.JSON()["typing"] != false {
		t.Errorf("expected the stop last, got %v", last.JSON())
	}
}
