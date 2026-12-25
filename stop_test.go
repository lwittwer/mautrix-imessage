package main

import (
	"testing"
	"time"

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
	// The first chat's sync hangs on the homeserver.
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
