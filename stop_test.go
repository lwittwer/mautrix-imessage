package main

import (
	"os"
	"slices"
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

	synced := hs.log(on("joined_members"))
	for _, req := range synced {
		if req.Room != synced[0].Room {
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

// Stop cancels attachment downloads, so a backfill whose fetch it interrupts
// sends and stores nothing.
func TestStopDuringBackfillFetchSendsNothing(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.target("target-2")
	r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
	photo := &imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)}
	text := r.text("text-1", 40*time.Second)
	text.Attachments = []imessage.Attachment{photo, &imessage.FailedDownload{FileName: "photo.jpg", Err: "context canceled"}}
	r.br.Stop()
	r.backfill(
		r.tapback("remove-1", "target-1", 20*time.Second, imessage.TapbackLove, true),
		r.tapback("like-2", "target-2", 30*time.Second, imessage.TapbackLike, false),
		text,
	)
	if messages, _ := bridgedMessages(r.hs); len(messages) != 0 {
		t.Errorf("sent %q while stopping", messages)
	}
	if got := r.reactions(); !slices.Equal(got, []string{love}) {
		t.Errorf("room has reactions %v, want only the one from before Stop", got)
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

// A stop during the first text's conversion skips the other texts and sends
// nothing, also if there are no others.
func TestStopWhileConvertingBackfillSendsNothing(t *testing.T) {
	t.Parallel()
	for _, guids := range [][]string{{"text-1"}, {"text-1", "text-2"}} {
		r := newTapbackRoom(t)
		var batch []imessage.Message
		for i, guid := range guids {
			text := r.text(guid, time.Duration(i+1)*time.Minute)
			text.Attachments = []imessage.Attachment{
				&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)},
			}
			batch = append(batch, text)
		}
		r.hs.afterOnce(on("upload"), func(hsRequest) { r.br.Stop() })
		r.backfill(batch...)
		if n := r.hs.count(on("upload")); n != 1 {
			t.Errorf("%d texts: uploaded %d photos, want only the first", len(guids), n)
		}
		if messages, _ := bridgedMessages(r.hs); len(messages) != 0 {
			t.Errorf("%d texts: sent %q while stopping", len(guids), messages)
		}
	}
}
