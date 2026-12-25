package main

import (
	"errors"
	"maps"
	"slices"
	"strconv"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

const resumeChat = "iMessage;-;" + friend

// startRun starts a bridge process on prev's database, with its own connector.
// It doesn't stop prev, so without a Stop prev counts as crashed.
func startRun(t *testing.T, prev *IMBridge, hs *fakeHS, history ...imessage.Message) (*IMBridge, *fakeIM) {
	t.Helper()
	return startRunWithLimit(t, prev, hs, 100, history...)
}

func startRunWithLimit(t *testing.T, prev *IMBridge, hs *fakeHS, limit int, history ...imessage.Message) (*IMBridge, *fakeIM) {
	t.Helper()
	im := newFakeIM()
	im.setHistory(history...)
	br := buildTestBridge(t, prev.DB, im, hs, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) {
		cfg.Backfill.Enable, cfg.Backfill.InitialLimit = true, limit
	}))
	enableBatchSend(br)
	br.wsOnConnectWait.Add(1) // as Init does
	br.Start()
	return br, im
}

// resumeRows returns the saved resume points by chat.
func resumeRows(t *testing.T, br *IMBridge) map[string]string {
	t.Helper()
	rows, err := br.DB.KV.GetPrefix(database.KVBackfillResumePrefix)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func expectResumeRow(t *testing.T, br *IMBridge, when, want string) {
	t.Helper()
	wantRows := map[string]string{database.KVBackfillResumePrefix + resumeChat: want}
	if got := resumeRows(t, br); !maps.Equal(got, wantRows) {
		t.Fatalf("%s: saved resume points %v, want %v", when, got, wantRows)
	}
}

func missedText() *imessage.Text {
	missed := incomingText(resumeChat, "missed", friend, "missed")
	missed.Time = time.Now().Add(-30 * time.Second)
	return missed
}

func roomBodies(hs *fakeHS, room id.RoomID) []string {
	var bodies []string
	for _, evt := range hs.events(room, event.EventMessage.Type) {
		bodies = append(bodies, evt.JSON()["body"].(string))
	}
	return bodies
}

// failBackfillRun starts a run whose backfill of room isn't accepted, then
// stops it.
func failBackfillRun(t *testing.T, prev *IMBridge, hs *fakeHS, history ...imessage.Message) *IMBridge {
	t.Helper()
	before := hs.count(on("batch_send"))
	unfail := hs.fail(on("batch_send"), 403, "M_FORBIDDEN")
	defer unfail()
	br, _ := startRun(t, prev, hs, history...)
	waitUntil(t, func() bool { return hs.count(on("batch_send")) > before }, "the failed backfill")
	stopTestBridge(t, br)
	return br
}

// If a live message is stored and the bridge ends before the chat's startup
// backfill succeeds, later starts still bridge what was missed before it.
func TestStartupBackfillResumesAfterRestart(t *testing.T) {
	t.Parallel()
	// Each ends the first run, whose startup sync is held at the room.
	interruptions := map[string]func(t *testing.T, br *IMBridge, im *fakeIM, hs *fakeHS, resumeSync func()){
		"crash": func(*testing.T, *IMBridge, *fakeIM, *fakeHS, func()) {},
		"stop": func(t *testing.T, br *IMBridge, _ *fakeIM, _ *fakeHS, resumeSync func()) {
			stopped := make(chan struct{})
			go func() { defer close(stopped); br.Stop() }()
			waitClosed(t, br.stop, "Stop to start")
			resumeSync()
			waitClosed(t, stopped, "Stop to return")
		},
		"failed fetch": func(t *testing.T, br *IMBridge, im *fakeIM, _ *fakeHS, resumeSync func()) {
			im.mu.Lock()
			im.historyErr = errors.New("simulated failure")
			im.mu.Unlock()
			resumeSync()
			waitUntil(t, func() bool { return im.callCount("GetChatsWithMessagesAfter") > 0 }, "startup sync to finish")
			stopTestBridge(t, br)
		},
	}
	for name, interrupt := range interruptions {
		for _, empty := range []bool{false, true} {
			for _, fromMatrix := range []bool{false, true} {
				t.Run(name+" empty="+strconv.FormatBool(empty)+" matrix="+strconv.FormatBool(fromMatrix), func(t *testing.T) {
					t.Parallel()
					seed, _, hs := newUnstartedTestBridge(t)
					setJoined(hs, room, testUser, map[string]any{"membership": "join"})
					portal := seedPortal(t, seed, resumeChat, room)
					wantRow := "0"
					if !empty {
						seedMessage(seed, portal, "old", 0, "$old") // a minute ago
						wantRow = strconv.FormatInt(seed.DB.Message.GetLastInChat(resumeChat).Timestamp, 10)
					}

					syncing, resumeSync := hs.gate(on("joined_members"))
					br, im := startRun(t, seed, hs, missedText())
					t.Cleanup(resumeSync) // before br is stopped, which waits for the sync
					waitClosed(t, syncing, "startup sync to begin")
					if rows := resumeRows(t, br); len(rows) != 0 {
						t.Fatalf("saved %v before any live message", rows)
					}
					history, want, liveGUID := []imessage.Message{missedText()}, []string{"missed"}, "sent-1"
					if fromMatrix {
						br.GetPortalByMXID(room).ReceiveMatrixEvent(nil, matrixText("$out", room, "live"))
					} else {
						live := incomingText(resumeChat, "live", friend, "live")
						history, want, liveGUID = append(history, live), []string{"live", "missed"}, "live"
						im.Emit(imessage.MessageEvent{Message: live})
					}
					waitUntil(t, func() bool { return br.DB.Message.GetByGUID(resumeChat, liveGUID, 0) != nil }, "the live message")
					expectResumeRow(t, br, "after the live message", wantRow)
					interrupt(t, br, im, hs, resumeSync)
					expectResumeRow(t, br, "after the interruption", wantRow)

					br = failBackfillRun(t, br, hs, history...)
					expectResumeRow(t, br, "after a failed second run", wantRow)

					br, _ = startRun(t, br, hs, history...)
					waitUntil(t, func() bool { return len(resumeRows(t, br)) == 0 }, "the resume point to be cleared")
					if bodies := roomBodies(hs, room); !slices.Equal(bodies, want) {
						t.Errorf("room has messages %q, want %q", bodies, want)
					}
				})
			}
		}
	}
}

// Messages missed after the first live message in an empty room are all
// bridged, even if the initial limit doesn't cover them.
func TestInterruptedInitialBackfillLeavesNoGap(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                    string
		firstLimit, secondLimit int
		wantRow                 bool // after the first run
		liveAgain               bool // before the second run's backfill
		want                    []string
	}{
		{"limit 1", 1, 1, true, false, []string{"A", "B", "C"}},
		{"limit 1 and another live message", 1, 1, true, true, []string{"A", "D", "B", "C"}},
		{"limit 0", 0, 0, false, false, []string{"A", "B", "C"}},
		{"limit 0 and another live message", 0, 0, false, true, []string{"A", "D", "B", "C"}},
		{"limit lowered to 0", 1, 0, true, false, []string{"A", "B", "C"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			text := func(guid string, ago time.Duration) *imessage.Text {
				msg := incomingText(resumeChat, guid, friend, guid)
				msg.Time = time.Now().Add(-ago)
				return msg
			}
			a, b, c, d := text("A", 4*time.Minute), text("B", 3*time.Minute), text("C", 2*time.Minute), text("D", time.Minute)
			seed, _, hs := newUnstartedTestBridge(t)
			setJoined(hs, room, testUser, map[string]any{"membership": "join"})
			seedPortal(t, seed, resumeChat, room)

			// run starts a bridge that gets live before startup sync reaches the room.
			run := func(prev *IMBridge, limit int, live *imessage.Text, history ...imessage.Message) (*IMBridge, func()) {
				syncing, resumeSync := hs.gate(on("joined_members"))
				br, im := startRunWithLimit(t, prev, hs, limit, history...)
				t.Cleanup(resumeSync) // before br is stopped, which waits for the sync
				waitClosed(t, syncing, "startup sync to begin")
				if live != nil {
					im.Emit(imessage.MessageEvent{Message: live})
					waitUntil(t, func() bool { return br.DB.Message.GetByGUID(resumeChat, live.GUID, 0) != nil }, "the live message")
				}
				return br, resumeSync
			}
			br, _ := run(seed, tc.firstLimit, a, a) // crashes
			if saved := len(resumeRows(t, br)) != 0; saved != tc.wantRow {
				t.Fatalf("saved a resume point = %v, want %v", saved, tc.wantRow)
			}
			var live *imessage.Text
			history := []imessage.Message{a, b, c}
			if tc.liveAgain {
				live = d
				history = append(history, d)
			}
			br, resumeSync := run(br, tc.secondLimit, live, history...)
			resumeSync()
			waitUntil(t, func() bool {
				return br.DB.Message.GetByGUID(resumeChat, "C", 0) != nil && len(resumeRows(t, br)) == 0
			}, "the backfill")
			if bodies := roomBodies(hs, room); !slices.Equal(bodies, tc.want) {
				t.Errorf("room has messages %q, want %q", bodies, tc.want)
			}
		})
	}
}

// A new room whose initial backfill fails still gets it on the next start,
// although the message that created the room was stored.
func TestNewRoomBackfillResumesAfterRestart(t *testing.T) {
	t.Parallel()
	seed, _, hs := newUnstartedTestBridge(t)
	live := incomingText(resumeChat, "live", friend, "live")
	unfail := hs.fail(on("batch_send"), 403, "M_FORBIDDEN")
	br, im := startRun(t, seed, hs, missedText(), live)
	im.Emit(imessage.MessageEvent{Message: live})
	waitUntil(t, func() bool { return br.DB.Message.GetByGUID(resumeChat, "live", 0) != nil }, "the live message")
	expectResumeRow(t, br, "after the live message", "0")
	stopTestBridge(t, br)
	unfail()

	newRoom := br.GetPortalByGUID(resumeChat).MXID
	setJoined(hs, newRoom, testUser, map[string]any{"membership": "join"})
	br, _ = startRun(t, br, hs, missedText(), live)
	waitUntil(t, func() bool { return len(resumeRows(t, br)) == 0 }, "the resume point to be cleared")
	if bodies := roomBodies(hs, newRoom); !slices.Equal(bodies, []string{"live", "missed"}) {
		t.Errorf("room has messages %q", bodies)
	}
}

// Stop waits for a new room's initial backfill: the database closes after it,
// and a batch that was sent but not saved would be sent again.
func TestStopWaitsForInitialBackfill(t *testing.T) {
	t.Parallel()
	seed, _, hs := newUnstartedTestBridge(t)
	sending, release := hs.gate(on("batch_send"))
	br, _ := startRun(t, seed, hs, missedText())
	t.Cleanup(release) // before br is stopped
	if err := br.GetPortalByGUID(resumeChat).CreateMatrixRoom(nil, nil); err != nil {
		t.Fatal(err)
	}
	waitClosed(t, sending, "the initial backfill")
	stopped := make(chan struct{})
	go func() { defer close(stopped); br.Stop() }()
	select {
	case <-stopped:
		t.Error("Stop returned during the initial backfill")
	case <-time.After(100 * time.Millisecond):
	}
	release()
	waitClosed(t, stopped, "Stop to return")
	if br.DB.Message.GetByGUID(resumeChat, "missed", 0) == nil {
		t.Error("Stop returned before the backfill was saved")
	}
}

// Without live messages during startup nothing is saved, not even for a room
// that startup sync skips.
func TestStartupWithoutLiveMessagesSavesNoResume(t *testing.T) {
	t.Parallel()
	const skippedRoom = id.RoomID("!skipped:example.com")
	seed, _, hs := newUnstartedTestBridge(t)
	setJoined(hs, room, testUser, map[string]any{"membership": "join"})
	seedMessage(seed, seedPortal(t, seed, resumeChat, room), "old", 0, "$old")
	skipped := seedPortal(t, seed, "SMS;-;+15550000001(smsft)", skippedRoom)
	seedMessage(seed, skipped, "old-2", 0, "$old-2")
	hs.fail(func(r hsRequest) bool { return r.Route == "joined_members" && r.Room == skippedRoom }, 403, "M_FORBIDDEN")

	br, im := startRun(t, seed, hs, missedText())
	waitUntil(t, func() bool { return im.callCount("GetChatsWithMessagesAfter") > 0 }, "startup sync to finish")
	stopTestBridge(t, br)
	if br.GetPortalByMXID(skippedRoom).startupResume == nil {
		t.Error("startup sync didn't skip the filtered room")
	}
	if bodies := roomBodies(hs, room); !slices.Equal(bodies, []string{"missed"}) {
		t.Errorf("room has messages %q", bodies)
	}
	if rows := resumeRows(t, br); len(rows) != 0 {
		t.Errorf("saved resume points %v", rows)
	}
}

// The saved resume point follows a re-ID and goes with the portal.
func TestBackfillResumeFollowsPortal(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, "SMS;-;"+friend, room)
	portal.setStartupResume(&database.Message{Timestamp: 1234})
	live := br.DB.Message.New()
	live.PortalGUID, live.GUID, live.MXID, live.Timestamp = portal.GUID, "live", "$live", 5678
	portal.insertMessage(live)
	if !portal.reID(resumeChat) {
		t.Fatal("expected the re-ID to succeed")
	}
	expectResumeRow(t, br, "after the re-ID", "1234")
	portal.Delete()
	if rows := resumeRows(t, br); len(rows) != 0 {
		t.Errorf("deleting the portal left %v", rows)
	}
}
