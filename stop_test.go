package main

import (
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

// The database closes when Stop returns, so Stop must wait for the chat that
// startup sync is working on, and the chats after it wait for the next start.
func TestStopEndsStartupSync(t *testing.T) {
	t.Parallel()
	br, im, hs := newUnstartedTestBridge(t, withBridge(func(cfg *config.BridgeConfig) { cfg.Backfill.Enable = true }))
	guids := []string{"iMessage;-;+15550000001", "iMessage;-;+15550000002", "iMessage;-;+15550000003"}
	for i, guid := range guids {
		row := br.DB.Portal.New()
		row.GUID, row.MXID = guid, id.RoomID("!dm"+string(rune('0'+i))+":example.com")
		row.Insert(nil)
		setJoined(hs, row.MXID, testUser, map[string]any{"membership": "join"})
	}
	im.chats = []imessage.ChatIdentifier{{ChatGUID: "iMessage;-;+15550000004"}}
	syncedRooms := func() (rooms []id.RoomID) {
		for _, req := range hs.log(on("joined_members")) {
			rooms = append(rooms, req.Room)
		}
		slices.Sort(rooms)
		return slices.Compact(rooms)
	}
	// The first chat's sync hangs on the homeserver.
	syncing, release := hs.gate(on("joined_members"))
	defer release()
	br.wsOnConnectWait.Add(1) // as Init does
	br.Start()
	waitClosed(t, syncing, "startup sync")

	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		br.Stop()
	}()
	waitUntil(t, func() bool {
		select {
		case <-br.stop:
			return true
		default:
			return false
		}
	}, "Stop to start")
	select {
	case <-stopped:
		t.Error("Stop returned while startup sync was still using the database")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	waitClosed(t, stopped, "Stop to return")
	// Outlast a sync that carries on without Stop waiting for it.
	time.Sleep(100 * time.Millisecond)

	if rooms := syncedRooms(); len(rooms) != 1 {
		t.Errorf("synced %q after Stop, want only the chat that had started", rooms)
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
