package main

import (
	"fmt"
	"net/http"
	"sync/atomic"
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

// Creating a room sets the portal's MXID on the event loop, so the typing
// worker must not read the portal. Run with -race.
func TestTypingBeforeFirstMessageOfNewChat(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	const chats = 10
	handle := func(i int) string { return fmt.Sprintf("+1555444%04d", i) }
	for i := range chats {
		// Known but without a room, so the typing notification finds it.
		br.GetPortalByGUID("iMessage;-;" + handle(i))
	}
	go br.IMHandler.Start()

	for i := range chats {
		chat := "iMessage;-;" + handle(i)
		im.Emit(&imessage.TypingNotification{ChatGUID: chat, Typing: false})
		im.Emit(imessage.MessageEvent{Message: incomingText(chat, fmt.Sprintf("msg-%d", i), handle(i), "hello")})
	}
	waitUntil(t, func() bool { return hs.count(on("send", "m.room.message"), succeeded) == chats }, "the first messages")
	if n := hs.count(on("typing")); n != 0 {
		t.Errorf("expected no typing for chats without a room, got %d requests", n)
	}
}

// A re-ID rewrites the portal's identity and logger on the event loop while
// earlier typing notifications are still being sent, or are failing. Run with
// -race.
func TestTypingDuringReID(t *testing.T) {
	t.Parallel()
	const threadID, moves = "thread-1", 10
	guids := [2]string{"iMessage;+;chat-a", "iMessage;+;chat-b"}
	br, im, hs := newTestBridge(t)
	portal := seedPortal(t, br, guids[0], room)
	portal.ThreadID = threadID
	portal.Update(nil)
	hs.fail(on("typing"), http.StatusInternalServerError, "M_UNKNOWN")
	go br.IMHandler.Start()

	for i := range moves {
		im.Emit(&imessage.TypingNotification{ChatGUID: guids[i%2], Typing: i%2 == 0})
		msg := incomingText(guids[(i+1)%2], fmt.Sprintf("msg-%d", i), "+15557000001", "hello")
		msg.ThreadID = threadID
		im.Emit(imessage.MessageEvent{Message: msg})
	}
	waitUntil(t, func() bool { return len(hs.events(room, "m.room.message")) == moves }, "the messages")
	waitUntil(t, func() bool { return hs.count(on("typing")) == moves }, "the typing notifications")
	for i, req := range hs.log(on("typing")) {
		if req.Room != room || req.Actor != hsBot || req.JSON()["typing"] != (i%2 == 0) {
			t.Errorf("request %d = %v in %s as %s", i, req.JSON(), req.Room, req.Actor)
		}
	}
	if br.GetPortalByGUIDIfExists(guids[moves%2]) != portal {
		t.Errorf("expected the portal under %s", guids[moves%2])
	}
}

// countingTransport counts the requests its client is waiting for.
type countingTransport struct{ inFlight atomic.Int32 }

func (ct *countingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	ct.inFlight.Add(1)
	defer ct.inFlight.Add(-1)
	return http.DefaultTransport.RoundTrip(req)
}

// Stop cancels the typing request in flight and waits for the worker, so that
// nothing is sent once the database may be closed.
func TestStopCancelsTyping(t *testing.T) {
	t.Parallel()
	const queued = 10
	br, im, hs, portal := newDMRoom(t)
	transport := &countingTransport{}
	portal.MainIntent().Client.Client = &http.Client{Transport: transport}
	entered, release := hs.gate(on("typing"))
	defer release()
	go br.IMHandler.Start()

	im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: true})
	waitClosed(t, entered, "the typing request")
	for range queued {
		im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: false})
	}
	waitUntil(t, func() bool { return len(br.IMHandler.typing) == queued }, "the stops to be queued")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		br.Stop()
	}()
	waitClosed(t, stopped, "Stop")
	if n := transport.inFlight.Load(); n != 0 {
		t.Errorf("expected Stop to wait for the cancelled request, got %d in flight", n)
	}
	release()
	waitUntil(t, func() bool { return hs.count(on("typing")) >= 1 }, "the cancelled request to be logged")
	time.Sleep(50 * time.Millisecond) // a leaked worker would send the stops now
	if reqs := hs.log(on("typing")); len(reqs) != 1 || reqs[0].JSON()["typing"] != true {
		t.Errorf("expected only the cancelled start, got %d requests", len(reqs))
	}
}

// When the homeserver is stuck for long enough to fill the queue, further
// typing notifications are dropped rather than holding up messages.
func TestFullTypingQueueDoesNotBlockOtherChats(t *testing.T) {
	t.Parallel()
	const other, otherRoom = "iMessage;-;+15553330001", id.RoomID("!other:example.com")
	br, im, hs, portal := newDMRoom(t)
	seedPortal(t, br, other, otherRoom)
	entered, release := hs.gate(on("typing"))
	defer release()
	go br.IMHandler.Start()

	im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: true})
	waitClosed(t, entered, "the typing request")
	size := cap(br.IMHandler.typing)
	for i := range size + 8 {
		im.Emit(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: i%2 == 0})
	}
	im.Emit(imessage.MessageEvent{Message: incomingText(other, "msg-1", "+15553330001", "hello")})
	waitUntil(t, func() bool { return len(hs.events(otherRoom, "m.room.message")) == 1 }, "the message in the other chat")
	if n := len(br.IMHandler.typing); n != size {
		t.Errorf("expected a full queue of %d, got %d", size, n)
	}

	release()
	waitUntil(t, func() bool { return hs.count(on("typing")) == 1+size }, "the queued typing notifications")
}

// A typing notification is outdated by the time of a retry, so a homeserver
// error isn't retried even though other requests are.
func TestTypingIsNotRetried(t *testing.T) {
	t.Parallel()
	for _, status := range []int{http.StatusBadGateway, http.StatusServiceUnavailable} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			t.Parallel()
			br, _, hs := newTestBridge(t)
			br.AS.DefaultHTTPRetries = 4 // before the ghost's client is created
			portal := seedPortal(t, br, "iMessage;-;"+peer, room)
			if n := portal.MainIntent().DefaultHTTPRetries; n != 4 {
				t.Fatalf("expected the ghost to retry 4 times by default, got %d", n)
			}
			hs.fail(on("typing"), status, "M_UNKNOWN")
			br.IMHandler.HandleTypingNotification(&imessage.TypingNotification{ChatGUID: portal.GUID, Typing: true})
			if n := hs.count(on("typing")); n != 1 {
				t.Fatalf("expected 1 attempt, got %d", n)
			}
		})
	}
}
