package main

import (
	"os"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

// Stop waits for the chat that startup sync is working on, and the chats after
// it wait for the next start.
func TestStopEndsStartupSync(t *testing.T) {
	t.Parallel()
	br, im, hs := newUnstartedTestBridge(t)
	seedPortal(t, br, "iMessage;-;+15550000001", "!one:example.com")
	seedPortal(t, br, "iMessage;-;+15550000002", "!two:example.com")
	im.chats = []imessage.ChatIdentifier{{ChatGUID: "iMessage;-;+15550000003"}}
	// Its contact would rename this ghost in the profile sync that follows.
	puppet := seedPuppet(br, "+15550000009", "Old name", id.ContentURI{})
	im.setContact("+15550000009", &imessage.Contact{FirstName: "New", LastName: "name"})
	stopDuringFirstChat(t, br, hs)

	for _, req := range hs.log(on("joined_members")) {
		if req.Room != hs.log(on("joined_members"))[0].Room {
			t.Errorf("synced %s after Stop", req.Room)
		}
	}
	if n := hs.count(on("createRoom")); n != 0 {
		t.Errorf("created %d rooms after Stop", n)
	}
	// Room metadata still needs its update on the next start.
	if version := br.DB.KV.Get(database.KVBridgeInfoVersion); version == database.ExpectedBridgeInfoVersion {
		t.Error("the interrupted sync recorded that every room is up to date")
	}
	if name, _, _ := puppet.profileSnapshot(); name != "Old name" {
		t.Errorf("renamed a ghost to %q after Stop", name)
	}
}

// The new chats aren't even listed if Stop lands during the last known chat.
func TestStopDuringLastChatSkipsNewChats(t *testing.T) {
	t.Parallel()
	br, im, hs := newUnstartedTestBridge(t)
	seedPortal(t, br, "iMessage;-;+15550000001", "!one:example.com")
	im.chats = []imessage.ChatIdentifier{{ChatGUID: "iMessage;-;+15550000003"}}
	stopDuringFirstChat(t, br, hs)
	if n := im.callCount("GetChatsWithMessagesAfter"); n != 0 {
		t.Errorf("listed chats %d times after Stop", n)
	}
}

// stopDuringFirstChat starts br and stops it while the startup sync of the
// first chat hangs on the homeserver.
func stopDuringFirstChat(t *testing.T, br *IMBridge, hs *fakeHS) {
	t.Helper()
	syncing, release := hs.gate(on("joined_members"))
	br.wsOnConnectWait.Add(1) // as Init does
	br.Start()
	waitClosed(t, syncing, "startup sync")
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		br.Stop()
	}()
	waitClosed(t, br.stop, "Stop to start")
	release()
	waitClosed(t, stopped, "Stop to return")
}

// Stop cancels attachment downloads, so a backfill that it interrupts sends
// nothing rather than failed attachments, and the next start sends it whole.
func TestStopDuringBackfillSendsNothing(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	fetched := r.text("text-1", time.Minute)
	fetched.Attachments = []imessage.Attachment{&imessage.FailedDownload{FileName: "photo.jpg", Err: "context canceled"}}
	r.im.setHistory(fetched)
	r.br.Stop()
	r.portal.forwardBackfill()
	if messages, _ := bridgedMessages(r.hs); len(messages) != 0 {
		t.Errorf("sent %q while stopping", messages)
	}
	if r.br.DB.Message.GetLastByGUID(r.portal.GUID, "text-1") != nil {
		t.Error("stored a message that wasn't sent")
	}
}

// A stop during the fetch also leaves tapbacks and their removals, and the
// record of which ones to retry, for the next start.
func TestStopDuringBackfillSkipsTapbacks(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.target("target-2")
	r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
	if len(r.reactions()) != 1 {
		t.Fatalf("expected one reaction before Stop, got %v", r.reactions())
	}
	photo := &imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)}
	text := r.text("text-1", 40*time.Second)
	text.Attachments = []imessage.Attachment{photo}
	r.br.Stop()
	for _, batch := range [][]imessage.Message{
		{r.tapback("like-2", "target-2", 30*time.Second, imessage.TapbackLike, false)},
		{r.tapback("remove-1", "target-1", 20*time.Second, imessage.TapbackLove, true), text},
	} {
		r.backfill(batch...)
	}
	if got := r.reactions(); len(got) != 1 {
		t.Errorf("sent reactions while stopping: %v", got)
	}
	if got := r.redactions(); len(got) != 0 {
		t.Errorf("redacted %v while stopping", got)
	}
	if got := r.retryMarkers(t); len(got) != 0 {
		t.Errorf("stored tapbacks to retry while stopping: %v", got)
	}
	if _, err := os.Stat(photo.Path); !os.IsNotExist(err) {
		t.Errorf("left a downloaded file behind: %v", err)
	}
}

// A stop while the fetched messages are being converted sends none of them.
func TestStopWhileConvertingBackfillSendsNothing(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	first := r.text("text-1", time.Minute)
	first.Attachments = []imessage.Attachment{
		&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)},
	}
	r.hs.afterOnce(on("upload"), func(hsRequest) { r.br.Stop() })
	r.backfill(first, r.text("text-2", 2*time.Minute))
	waitClosed(t, r.br.stop, "the photo's upload to stop the bridge")
	if messages, _ := bridgedMessages(r.hs); len(messages) != 0 {
		t.Errorf("sent %q while stopping", messages)
	}
}
