package main

import (
	"slices"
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
		waitTypingIdle(t, br)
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

// waitTypingIdle waits until no typing update is pending or being sent.
func waitTypingIdle(t *testing.T, br *IMBridge) {
	t.Helper()
	waitUntil(t, func() bool {
		br.IMHandler.typingLock.Lock()
		defer br.IMHandler.typingLock.Unlock()
		return len(br.IMHandler.typing) == 0
	}, "typing updates to finish")
}

func notifyTyping(br *IMBridge, chat string, states ...bool) {
	for _, typing := range states {
		br.IMHandler.HandleTypingNotification(&imessage.TypingNotification{ChatGUID: chat, Typing: typing})
	}
}

// typingSent returns the typing states the homeserver handled for room.
func typingSent(hs *fakeHS, room id.RoomID) (states []bool) {
	for _, req := range hs.log(on("typing"), func(r hsRequest) bool { return r.Room == room }) {
		states = append(states, req.JSON()["typing"] == true)
	}
	return states
}

func expectTyping(t *testing.T, hs *fakeHS, room id.RoomID, want ...bool) {
	t.Helper()
	if got := typingSent(hs, room); !slices.Equal(got, want) {
		t.Fatalf("typing states sent to %s = %v, want %v", room, got, want)
	}
}

// All chats share the iMessage event loop, so a typing request that is stuck
// in one chat must not delay a message in another.
func TestStalledTypingDoesNotBlockOtherChats(t *testing.T) {
	t.Parallel()
	const other, otherRoom = "iMessage;-;+15553330001", id.RoomID("!other:example.com")
	br, im, hs, portal := newDMRoom(t)
	seedPortal(t, br, other, otherRoom)
	entered, release := hs.gate(on("typing"))
	loopDone := make(chan struct{})
	go func() { defer close(loopDone); br.IMHandler.Start() }()

	im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: true})
	waitClosed(t, entered, "the typing request")
	im.Emit(imessage.MessageEvent{Message: incomingText(other, "msg-1", "+15553330001", "hello")})
	waitUntil(t, func() bool { return len(hs.events(otherRoom, "m.room.message")) == 1 }, "the message in the other chat")

	release()
	waitTypingIdle(t, br)
	br.Stop()
	waitClosed(t, loopDone, "the event loop to stop")
}

// Updates that arrive during a request collapse into the latest one, sent
// after that request finishes.
func TestTypingSendsLatestStateInOrder(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct{ during, want []bool }{
		"stop wins":         {[]bool{false, true, false}, []bool{true, false}},
		"start wins":        {[]bool{false, true}, []bool{true, true}},
		"nothing is queued": {nil, []bool{true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			br, _, hs, portal := newDMRoom(t)
			entered, release := hs.gate(on("typing"))
			notifyTyping(br, portal.GUID, true)
			waitClosed(t, entered, "the first start")
			notifyTyping(br, portal.GUID, tc.during...)
			release()
			waitTypingIdle(t, br)
			expectTyping(t, hs, room, tc.want...)
		})
	}
}

// A failed start doesn't take the stop queued behind it down with it.
func TestTypingStopSentAfterFailedStart(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	entered, release := hs.gate(on("typing"))
	notifyTyping(br, portal.GUID, true)
	waitClosed(t, entered, "the start")
	hs.srv.CloseClientConnections()
	notifyTyping(br, portal.GUID, false)
	waitUntil(t, func() bool { return slices.Contains(typingSent(hs, room), false) }, "the stop")
	release()
	waitTypingIdle(t, br)
}

// The homeserver clears a ghost's typing state when its message arrives. If a
// start is still on its way then, a stop has to follow it, even if iMessage
// never reports one.
func TestMessageEndsTypingStillBeingSent(t *testing.T) {
	t.Parallel()
	const dm, group = "iMessage;-;" + peer, "iMessage;+;group"
	fromMe := incomingText(dm, "msg-1", peer, "hello")
	fromMe.IsFromMe = true
	for name, tc := range map[string]struct {
		msg  *imessage.Text
		want []bool
	}{
		"from the contact": {incomingText(dm, "msg-1", peer, "hello"), []bool{true, false}},
		"from me":          {fromMe, []bool{true}},
		"in a group":       {incomingText(group, "msg-1", peer, "hello"), []bool{true}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			br, _, hs := newTestBridge(t)
			portal := seedPortal(t, br, tc.msg.ChatGUID, room)
			// Only routing matters here, so keep the message queued.
			defer pausePortalLoop(t, portal)()
			entered, release := hs.gate(on("typing"))
			notifyTyping(br, portal.GUID, true)
			waitClosed(t, entered, "the start")
			br.IMHandler.HandleMessage(tc.msg)
			release()
			waitTypingIdle(t, br)
			expectTyping(t, hs, room, tc.want...)

			// Once the start is through, the homeserver does the clearing.
			br.IMHandler.HandleMessage(incomingText(tc.msg.ChatGUID, "msg-2", peer, "again"))
			waitTypingIdle(t, br)
			expectTyping(t, hs, room, tc.want...)
		})
	}
}

// Stop cancels the request in flight, drops what is queued behind it and
// leaves no goroutine that could use the database.
func TestStopCancelsTyping(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	entered, release := hs.gate(on("typing"))
	notifyTyping(br, portal.GUID, true)
	waitClosed(t, entered, "the start")
	notifyTyping(br, portal.GUID, false)

	stopped := make(chan struct{})
	go func() { defer close(stopped); br.Stop() }()
	waitClosed(t, stopped, "Stop to return")
	waitTypingIdle(t, br)
	notifyTyping(br, portal.GUID, false)
	release()
	waitUntil(t, func() bool { return hs.count(on("typing")) > 0 }, "the cancelled start to be logged")
	expectTyping(t, hs, room, true)
}

// A re-ID keeps the room, so a stop for the new GUID still waits for the start
// sent for the old one. Run under -race: the re-ID rewrites the portal's
// identity during the request.
func TestTypingAcrossReID(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	entered, release := hs.gate(on("typing"))
	notifyTyping(br, portal.GUID, true)
	waitClosed(t, entered, "the start")
	const newGUID = "SMS;-;" + peer
	if !portal.reID(newGUID) {
		t.Fatal("expected the re-ID to succeed")
	}
	notifyTyping(br, newGUID, false)
	release()
	waitTypingIdle(t, br)
	expectTyping(t, hs, room, true, false)
}

// Updates still queued for a portal that gets retired are dropped, and new
// ones go to the room that replaced it without waiting for the old one.
func TestTypingForRetiredPortal(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID = "iMessage;+;chat-old", "iMessage;+;chat-new"
	const oldRoom, newRoom = id.RoomID("!old:example.com"), id.RoomID("!new:example.com")
	br, _, hs := newTestBridge(t)
	retired := seedPortal(t, br, oldGUID, oldRoom)
	seedPortal(t, br, newGUID, newRoom)
	entered, release := hs.gate(on("typing"))
	notifyTyping(br, oldGUID, true)
	waitClosed(t, entered, "the start")
	notifyTyping(br, oldGUID, false)
	if retired.reID(newGUID) {
		t.Fatal("expected the re-ID to retire the portal")
	}
	notifyTyping(br, newGUID, true)
	waitUntil(t, func() bool { return len(typingSent(hs, newRoom)) == 1 }, "typing in the surviving room")
	release()
	waitTypingIdle(t, br)
	expectTyping(t, hs, oldRoom, true)
	expectTyping(t, hs, newRoom, true)
}

// Deleting a portal during its typing request drops the update queued behind
// it, and later notifications find no portal.
func TestTypingForDeletedPortal(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	entered, release := hs.gate(on("typing"))
	notifyTyping(br, portal.GUID, true)
	waitClosed(t, entered, "the start")
	notifyTyping(br, portal.GUID, false)
	portal.Delete()
	notifyTyping(br, portal.GUID, true)
	release()
	waitTypingIdle(t, br)
	expectTyping(t, hs, room, true)
}
