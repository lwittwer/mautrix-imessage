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
	cases := []struct {
		name          string
		text          bool
		tapbackTarget string // no tapback if empty
		wantBodies    []string
		wantBatches   int
	}{
		{"text", true, "", []string{"live", "missed"}, 1},
		{"text and tapback", true, "missed", []string{"live", "missed"}, 2},
		{"tapback", false, "old", []string{"live"}, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			br, im, hs := newUnstartedTestBridge(t, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) {
				cfg.Backfill.Enable = true
			}))
			enableBatchSend(br)
			br.wsOnConnectWait.Add(1) // as Init does
			setJoined(hs, room, testUser, map[string]any{"membership": "join"})
			portal := seedPortal(t, br, "iMessage;-;"+friend, room)
			seedMessage(br, portal, "old", 0, "$old") // a minute ago

			var history []imessage.Message
			if tc.text {
				missed := incomingText(portal.GUID, "missed", friend, "missed")
				missed.Time, missed.IsRead = time.Now().Add(-30*time.Second), true
				history = append(history, missed)
			}
			if tc.tapbackTarget != "" {
				history = append(history, &imessage.Tapback{
					MessageHeader: imessage.MessageHeader{GUID: "tapback", ChatGUID: portal.GUID, Sender: friendID, Time: time.Now().Add(-29 * time.Second), IsRead: true},
					Target:        imessage.PartRef{GUID: tc.tapbackTarget},
					Type:          imessage.TapbackLove,
				})
			}
			live := incomingText(portal.GUID, "live", friend, "live")
			im.setHistory(append(history, live)...)

			// Hold StartupSync at the portal while the live message arrives.
			syncing, resumeSync := hs.gate(on("joined_members"))
			br.Start()
			waitClosed(t, syncing, "startup sync to begin")
			im.Emit(imessage.MessageEvent{Message: live})
			waitUntil(t, func() bool { return br.DB.Message.GetByGUID(portal.GUID, "live", 0) != nil }, "the live message")
			resumeSync()
			waitUntil(t, func() bool { return hs.count(on("batch_send"), succeeded) >= tc.wantBatches }, "the backfill batches")

			var bodies []string
			for _, evt := range hs.events(room, event.EventMessage.Type) {
				bodies = append(bodies, evt.JSON()["body"].(string))
			}
			if !slices.Equal(bodies, tc.wantBodies) {
				t.Errorf("room has messages %q, want %q", bodies, tc.wantBodies)
			}
			wantReactions := 0
			if tc.tapbackTarget != "" {
				wantReactions = 1
			}
			if n := len(hs.events(room, event.EventReaction.Type)); n != wantReactions {
				t.Errorf("room has %d reactions, want %d", n, wantReactions)
			}
			for _, req := range hs.log(on("batch_send")) {
				if req.JSON()["mark_read_by"] != nil {
					t.Errorf("the backfill marked the live message read: %s", req.Body)
				}
			}
		})
	}
}

// With backfill off, nothing uses the resume points, so Start doesn't look
// them up.
func TestStartupWithoutBackfill(t *testing.T) {
	t.Parallel()
	br, im, hs := newUnstartedTestBridge(t, withBridge(func(cfg *config.BridgeConfig) {
		cfg.Backfill.Enable = false
	}))
	br.wsOnConnectWait.Add(1) // as Init does
	setJoined(hs, room, testUser, map[string]any{"membership": "join"})
	portal := seedPortal(t, br, "iMessage;-;"+friend, room)
	seedMessage(br, portal, "old", 0, "$old")
	br.Start()
	if portal.startupResume != nil {
		t.Error("looked up a resume point with backfill off")
	}
	live := incomingText(portal.GUID, "live", friend, "live")
	im.Emit(imessage.MessageEvent{Message: live})
	waitUntil(t, func() bool { return br.DB.Message.GetByGUID(portal.GUID, "live", 0) != nil }, "the live message")
}

// A missed tapback is sent after the missed texts, even those newer than it.
// It marks the room read if they were read, but not if they weren't.
func TestBackfillReadStateTapbackBeforeText(t *testing.T) {
	t.Parallel()
	for name, textRead := range map[string]bool{"read text": true, "unread text": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) { cfg.Backfill.UnreadHoursThreshold = -1 }))
			enableBatchSend(r.br)
			tapback := r.tapback("tapback", "target-1", 10*time.Second, imessage.TapbackLove, false)
			tapback.IsRead = true
			text := r.text("text", 20*time.Second)
			text.IsRead = textRead
			r.backfill(tapback, text)

			batches := r.hs.log(on("batch_send"), succeeded)
			if len(batches) != 2 || !reactionBatch(batches[1]) {
				t.Fatalf("expected a text batch, then a reaction batch, got %d batches", len(batches))
			}
			for i, req := range batches {
				if marked := req.JSON()["mark_read_by"] != nil; marked != textRead {
					t.Errorf("batch %d marked read = %v, want %v", i, marked, textRead)
				}
			}
		})
	}
}
