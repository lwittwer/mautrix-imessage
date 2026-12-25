package main

import (
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

// A live message that arrives before StartupSync reaches its chat must not
// hide the messages missed while the bridge was down. Those land after it in
// the room, so marking them read would mark it read too.
func TestStartupBackfillAfterLiveMessage(t *testing.T) {
	t.Parallel()
	br, im, hs := newUnstartedTestBridge(t, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) {
		cfg.Backfill.Enable = true
	}))
	enableBatchSend(br)
	br.wsOnConnectWait.Add(1) // as Init does
	setJoined(hs, room, testUser, map[string]any{"membership": "join"})
	portal := seedPortal(t, br, "iMessage;-;"+friend, room)
	seedMessage(br, portal, "old", 0, "$old") // a minute ago

	missed := incomingText(portal.GUID, "missed", friend, "missed")
	missed.Time, missed.IsRead = time.Now().Add(-30*time.Second), true
	live := incomingText(portal.GUID, "live", friend, "live")
	live.Time = time.Now()
	im.setHistory(missed, live)

	// Hold StartupSync at the portal while the live message arrives.
	syncing, resumeSync := hs.gate(on("joined_members"))
	br.Start()
	waitClosed(t, syncing, "startup sync to begin")
	im.Emit(imessage.MessageEvent{Message: live})
	waitUntil(t, func() bool { return br.DB.Message.GetByGUID(portal.GUID, "live", 0) != nil }, "the live message")
	resumeSync()
	waitUntil(t, func() bool { return br.DB.Message.GetByGUID(portal.GUID, "missed", 0) != nil }, "the missed message")

	var bodies []string
	for _, evt := range hs.events(room, event.EventMessage.Type) {
		bodies = append(bodies, evt.JSON()["body"].(string))
	}
	if !slices.Equal(bodies, []string{"live", "missed"}) {
		t.Errorf("room has messages %q, want the live and the missed one once each", bodies)
	}
	if n := hs.count(on("batch_send"), func(r hsRequest) bool { return r.JSON()["mark_read_by"] != nil }); n != 0 {
		t.Error("the backfill marked the live message read")
	}
}
