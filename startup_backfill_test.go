package main

import (
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

// datedIM is a fakeIM that honours the date GetMessagesSinceDate is given.
type datedIM struct {
	*fakeIM
	fetched func(since time.Time)
}

func (d *datedIM) GetMessagesSinceDate(chat string, since time.Time) ([]imessage.Message, error) {
	d.fetched(since)
	msgs, err := d.fakeIM.GetMessagesSinceDate(chat, since)
	return slices.DeleteFunc(msgs, func(msg imessage.Message) bool { return msg.Header().Time.Before(since) }), err
}

// A live message that arrives before StartupSync reaches its chat must not
// hide the messages missed while the bridge was down.
func TestStartupBackfillAfterLiveMessage(t *testing.T) {
	t.Parallel()
	const guid = "iMessage;-;" + friend
	for _, tc := range []struct {
		name     string
		batch    bool // the homeserver supports batch sending
		empty    bool // the portal has no stored messages
		reID     bool // the chat's GUID changes before its sync
		inFlight bool // the live message is still being sent during the sync
	}{
		{name: "batch send", batch: true},
		{name: "single sends"},
		{name: "nothing stored", empty: true},
		{name: "chat GUID changed", reID: true},
		{name: "live message in flight", inFlight: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			opts := []func(*config.Config){withBridge(func(cfg *config.BridgeConfig) {
				cfg.Backfill.Enable = true
				cfg.Backfill.InitialLimit = 10
				cfg.Backfill.UnreadHoursThreshold = 72
			})}
			if tc.batch {
				opts = append(opts, withHungryBatchSend)
			}
			br, base, hs := newUnstartedTestBridge(t, opts...)
			if tc.batch {
				enableBatchSend(br)
			}
			br.wsOnConnectWait.Add(1) // as Init does

			setJoined(hs, "!first:example.com", testUser, map[string]any{"membership": "join"})
			setJoined(hs, room, testUser, map[string]any{"membership": "join"})
			seedPortal(t, br, "iMessage;-;+15550000001", "!first:example.com")
			portal := seedPortal(t, br, guid, room)
			if !tc.empty {
				seedMessage(br, portal, "old", 0, "$old") // a minute ago
			}

			missed := incomingText(guid, "missed", friend, "missed")
			missed.Time, missed.IsRead = time.Now().Add(-30*time.Second), true
			live := incomingText(guid, "live", friend, "live")
			live.Time = time.Now()
			reaction := &imessage.Tapback{
				MessageHeader: imessage.MessageHeader{GUID: "reaction", ChatGUID: guid, Sender: friendID, Time: live.Time.Add(time.Second)},
				Target:        imessage.PartRef{GUID: "live"},
				Type:          imessage.TapbackLove,
			}
			base.setHistory(missed, live, reaction)
			stored := func(msgGUID string) bool { return br.DB.Message.GetByGUID(portal.GUID, msgGUID, 0) != nil }
			im := &datedIM{fakeIM: base}
			var lastSince time.Time
			im.fetched = func(since time.Time) {
				lastSince = since
				if tc.inFlight && !stored("live") {
					t.Error("history was fetched while the live message was still being bridged")
				}
			}
			br.IM = im

			// Hold StartupSync at the first portal while the live events arrive.
			syncing, resumeSync := hs.gate(on("joined_members"))
			br.Start()
			waitClosed(t, syncing, "startup sync to begin")
			var sending <-chan struct{}
			finishSend := func() {}
			if tc.inFlight {
				sending, finishSend = hs.gate(on("send", event.EventMessage.Type))
			}
			base.Emit(imessage.MessageEvent{Message: live})
			base.Emit(imessage.MessageEvent{Message: reaction})
			if tc.inFlight {
				waitClosed(t, sending, "live message to be sent")
				resumeSync()
				waitUntil(t, func() bool {
					if portal.backfillLock.TryLock() {
						portal.backfillLock.Unlock()
						return false
					}
					return true
				}, "the backfill to start")
				finishSend()
			} else {
				waitUntil(t, func() bool { return br.DB.Tapback.GetByTapbackGUID(guid, "reaction") != nil }, "live events")
				if tc.reID {
					// The live message may have started a room rename, which
					// reads the GUID in the background.
					br.background.Wait()
					if !reIDPortal(br, guid, "any;-;"+friend) {
						t.Fatal("re-ID failed")
					}
				}
				resumeSync()
			}
			// StartupSync stores this once every existing portal is synced.
			waitUntil(t, func() bool {
				return br.DB.KV.Get(database.KVBridgeInfoVersion) == database.ExpectedBridgeInfoVersion
			}, "startup sync to finish")
			// In flight, the reaction may still be queued behind the backfill.
			waitUntil(t, func() bool { return len(hs.events(room, "m.reaction")) > 0 }, "the reaction")
			flushPortalLoop(t, portal)

			var bodies []string
			for _, evt := range hs.events(room, event.EventMessage.Type) {
				bodies = append(bodies, evt.JSON()["body"].(string))
			}
			if !slices.Equal(bodies, []string{"live", "missed"}) {
				t.Errorf("room has messages %q, want the live and the missed one once each", bodies)
			}
			if n := len(hs.events(room, "m.reaction")); n != 1 {
				t.Errorf("room has %d reactions, want 1", n)
			}
			// The missed message was read, but it lands after the unread live
			// one, so marking it read would mark that read too.
			for _, req := range hs.log(on("batch_send")) {
				if by := req.JSON()["mark_read_by"]; by != nil && by != "" {
					t.Errorf("the backfill marked the room read by %v", by)
				}
			}

			// Later backfills resume from the newest stored message again.
			portal.pauseLoop(true)
			portal.forwardBackfill()
			portal.resumeLoop()
			if lastSince.Before(live.Time.Truncate(time.Millisecond)) {
				t.Errorf("a later backfill resumed from %s, before the newest stored message at %s", lastSince, live.Time)
			}
		})
	}
}
