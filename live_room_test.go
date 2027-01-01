package main

import (
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

const liveGroup = "iMessage;+;chat-live"

// newLiveRoomBridge is a bridge like Beeper's, with an initial backfill.
func newLiveRoomBridge(t *testing.T) (*IMBridge, *fakeIM, *fakeHS) {
	t.Helper()
	br, im, hs := newTestBridge(t, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) {
		cfg.Backfill.Enable, cfg.Backfill.InitialLimit = true, 100
		cfg.Backfill.UnreadHoursThreshold = -1
	}))
	enableBatchSend(br)
	im.chatInfo[liveGroup] = &imessage.ChatInfo{Identifier: imessage.ParseIdentifier(liveGroup), DisplayName: "Group", Members: []string{friend}}
	return br, im, hs
}

func agoText(chat, guid string, ago time.Duration) *imessage.Text {
	msg := incomingText(chat, guid, friend, guid)
	msg.Time = time.Now().Add(-ago)
	return msg
}

// readHistory is a read message and a later read tapback on it.
func readHistory(chat string) []imessage.Message {
	old := agoText(chat, "old", 3*time.Hour)
	old.IsRead = true
	return []imessage.Message{old, &imessage.Tapback{
		MessageHeader: imessage.MessageHeader{GUID: "old-tapback", ChatGUID: chat, Sender: friendID, Time: time.Now().Add(-2 * time.Hour), IsRead: true},
		Target:        imessage.PartRef{GUID: "old"},
		Type:          imessage.TapbackLove,
	}}
}

// timeline returns the room's messages by body and its reactions by key.
func timeline(hs *fakeHS, room id.RoomID) []string {
	var out []string
	for _, evt := range hs.events(room, event.EventMessage.Type, event.EventReaction.Type) {
		if rel, ok := evt.JSON()["m.relates_to"].(map[string]any); ok {
			out = append(out, rel["key"].(string))
		} else {
			out = append(out, evt.JSON()["body"].(string))
		}
	}
	return out
}

func stored(br *IMBridge, chat, guid string) bool {
	return br.DB.Message.GetLastByGUID(chat, guid) != nil
}

func expectTimeline(t *testing.T, hs *fakeHS, room id.RoomID, want ...string) {
	t.Helper()
	if got := timeline(hs, room); !slices.Equal(got, want) {
		t.Errorf("room has %q, want %q", got, want)
	}
}

// expectLive checks that bodies, and nothing else, were sent as live messages,
// which Beeper notifies about.
func expectLive(t *testing.T, hs *fakeHS, bodies ...string) {
	t.Helper()
	var got []string
	for _, req := range hs.log(on("send", event.EventMessage.Type), succeeded) {
		got = append(got, req.JSON()["body"].(string))
	}
	if !slices.Equal(got, bodies) {
		t.Errorf("sent %q live, want %q", got, bodies)
	}
}

func waitBackfilled(t *testing.T, portal *Portal) {
	t.Helper()
	waitUntil(t, func() bool {
		portal.backfillLock.Lock()
		defer portal.backfillLock.Unlock()
		return portal.trigger != nil && portal.trigger.backfilled
	}, "the initial backfill")
}

func enqueueMessage(t *testing.T, portal *Portal, msg imessage.Message) {
	t.Helper()
	if ok, _ := portal.enqueue(imessage.MessageEvent{Message: msg}, time.Second); !ok {
		t.Fatalf("couldn't queue %s", msg.Header().GUID)
	}
}

// The message that creates a room, and one arriving while the room is created,
// are sent live, after the older history including its tapbacks. The history is
// marked read.
func TestLiveMessageCreatesRoom(t *testing.T) {
	t.Parallel()
	br, im, hs := newLiveRoomBridge(t)
	go br.IMHandler.Start()
	first, second := agoText(resumeChat, "first", time.Second), agoText(resumeChat, "second", 0)
	im.setHistory(append(readHistory(resumeChat), first, second)...)

	creating, release := hs.gate(on("createRoom"))
	im.Emit(imessage.MessageEvent{Message: first})
	waitClosed(t, creating, "the room creation")
	im.Emit(imessage.MessageEvent{Message: second})
	release()
	waitUntil(t, func() bool { return stored(br, resumeChat, "second") }, "the second live message")

	portal := br.GetPortalByGUID(resumeChat)
	expectTimeline(t, hs, portal.MXID, "old", love, "first", "second")
	expectLive(t, hs, "first", "second")
	batches := hs.log(on("batch_send"), succeeded)
	if len(batches) != 2 {
		t.Fatalf("got %d batches, want one of texts and one of tapbacks", len(batches))
	}
	for i, req := range batches {
		if req.JSON()["mark_read_by"] != string(testUser) {
			t.Errorf("batch %d didn't mark the history read: %s", i, req.Body)
		}
		if notify, _ := req.JSON()["send_notification"].(bool); notify {
			t.Errorf("batch %d sends notifications", i)
		}
	}
	flushPortalLoop(t, portal)
	if portal.startupResume != nil || len(resumeRows(t, br)) != 0 {
		t.Errorf("left resume point %v, saved %v", portal.startupResume, resumeRows(t, br))
	}
}

// Every kind of message that can create a room bounds the backfill, also when
// it was sent from another of the user's devices.
func TestLiveRoomStarters(t *testing.T) {
	t.Parallel()
	for name, build := range map[string]func(header imessage.MessageHeader) imessage.Message{
		"text": func(h imessage.MessageHeader) imessage.Message {
			return &imessage.Text{MessageHeader: h, MessageContent: imessage.MessageContent{Body: "trigger"}}
		},
		"rename": func(h imessage.MessageHeader) imessage.Message {
			return &imessage.Rename{MessageHeader: h, NewName: "New name"}
		},
		"member change": func(h imessage.MessageHeader) imessage.Message {
			return &imessage.MemberChange{MessageHeader: h, Member: friendID, Action: imessage.MemberAdded}
		},
		"avatar change": func(h imessage.MessageHeader) imessage.Message {
			return &imessage.AvatarChange{MessageHeader: h}
		},
	} {
		for _, fromMe := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s from me=%v", name, fromMe), func(t *testing.T) {
				t.Parallel()
				br, im, hs := newLiveRoomBridge(t)
				loginDoublePuppet(t, br, hs, "dp-token")
				header := imessage.MessageHeader{GUID: "trigger", ChatGUID: liveGroup, Service: "iMessage", Time: time.Now().Add(-time.Second), IsFromMe: fromMe}
				if !fromMe {
					header.Sender = friendID
				}
				trigger, next := build(header), agoText(liveGroup, "next", 0)
				im.setHistory(append(readHistory(liveGroup), trigger, next)...)
				br.IMHandler.HandleMessage(trigger)
				br.IMHandler.HandleMessage(next)
				waitUntil(t, func() bool { return stored(br, liveGroup, "next") }, "the next live message")

				want, live := []string{"old", love, "next"}, []string{"next"}
				if name == "text" {
					want, live = []string{"old", love, "trigger", "next"}, []string{"trigger", "next"}
				}
				portal := br.GetPortalByGUID(liveGroup)
				expectTimeline(t, hs, portal.MXID, want...)
				expectLive(t, hs, live...)
				flushPortalLoop(t, portal)
				if portal.startupResume != nil {
					t.Error("the trigger left a resume point")
				}
			})
		}
	}
}

// A room created for a message whose portal was merged away is no different.
func TestLiveMessageCreatesRedirectTargetRoom(t *testing.T) {
	t.Parallel()
	br, im, hs := newLiveRoomBridge(t)
	retired := seedPortal(t, br, "SMS;-;"+friend, "!retired:example.com")
	target := br.GetPortalByGUID(resumeChat)
	retired.stopLoopInto(target)
	waitClosed(t, retired.loopDone, "the retired portal's loop")
	live := agoText(resumeChat, "live", 0)
	im.setHistory(append(readHistory(resumeChat), live)...)
	br.IMHandler.handleStoppedPortalMessage(retired, live, false)
	waitUntil(t, func() bool { return stored(br, resumeChat, "live") }, "the live message")
	expectTimeline(t, hs, target.MXID, "old", love, "live")
	expectLive(t, hs, "live")
}

// Startup sync may reach a room before the loop handles the messages that
// created it. It leaves them alone, whether or not the initial backfill
// succeeded, and retries one that failed.
func TestStartupSyncBeforeLiveTrigger(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		history, fail bool
	}{
		{"history", true, false},
		{"no history", false, false},
		{"failed backfill", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			br, im, hs := newLiveRoomBridge(t)
			first, second := agoText(resumeChat, "first", time.Second), agoText(resumeChat, "second", 0)
			history, want := []imessage.Message{first, second}, []string{"first", "second"}
			if tc.history {
				history, want = append(readHistory(resumeChat), history...), append([]string{"old", love}, want...)
			}
			im.setHistory(history...)
			if tc.fail {
				im.historyErr = errors.New("simulated failure")
			}

			// As the handler does, but with startup sync before it queues anything.
			portal := br.GetPortalByGUID(resumeChat)
			if err := portal.createMatrixRoomForMessage(first.Header()); err != nil {
				t.Fatal(err)
			}
			if tc.fail {
				waitUntil(t, func() bool { return im.callCount("GetMessagesBefore") == 1 }, "the failed backfill")
				flushPortalLoop(t, portal)
				im.mu.Lock()
				im.historyErr = nil
				im.mu.Unlock()
			} else {
				waitBackfilled(t, portal)
			}
			portal.sync(true, nil)
			expectTimeline(t, hs, portal.MXID, want[:len(want)-2]...)

			// Nor does it swallow the second message once the first is handled.
			resume := pausePortalLoop(t, portal)
			sending, release := hs.gate(on("send", event.EventMessage.Type))
			enqueueMessage(t, portal, first)
			enqueueMessage(t, portal, second)
			resume()
			waitClosed(t, sending, "the first live message")
			synced := make(chan struct{})
			go func() { defer close(synced); portal.sync(true, nil) }()
			waitUntil(t, func() bool {
				if portal.backfillLock.TryLock() {
					portal.backfillLock.Unlock()
					return false
				}
				return true
			}, "startup sync to wait for the loop")
			release()
			waitClosed(t, synced, "startup sync")
			waitUntil(t, func() bool { return stored(br, resumeChat, "second") }, "the second live message")
			expectTimeline(t, hs, portal.MXID, want...)
			expectLive(t, hs, "first", "second")
			wantFetches := 1
			if tc.fail {
				wantFetches = 2
			}
			if n := im.callCount("GetMessagesBefore"); n != wantFetches {
				t.Errorf("fetched the older history %d times, want %d", n, wantFetches)
			}
			if n := im.callCount("GetMessagesWithLimit"); n != 0 {
				t.Errorf("fetched the history without a cutoff %d times", n)
			}
		})
	}
}

// Once the live messages are handled, catch-up works in the room as in others.
func TestCatchUpAfterLiveTrigger(t *testing.T) {
	t.Parallel()
	br, im, hs := newLiveRoomBridge(t)
	live := agoText(resumeChat, "live", time.Second)
	br.IMHandler.HandleMessage(live)
	waitUntil(t, func() bool { return stored(br, resumeChat, "live") }, "the live message")
	im.setHistory(live, agoText(resumeChat, "missed", 0))
	portal := br.GetPortalByGUID(resumeChat)
	portal.sync(true, nil)
	expectTimeline(t, hs, portal.MXID, "live", "missed")
}

// If the bridge ends after the initial backfill but before the message that
// created the room is stored, the next start bridges it, even if a message from
// Matrix was stored meanwhile.
func TestInterruptedLiveTriggerIsRecovered(t *testing.T) {
	t.Parallel()
	for _, withHistory := range []bool{false, true} {
		for _, matrixFirst := range []bool{false, true} {
			t.Run(fmt.Sprintf("history=%v matrix=%v", withHistory, matrixFirst), func(t *testing.T) {
				t.Parallel()
				br, im, hs := newLiveRoomBridge(t)
				live := agoText(resumeChat, "live", time.Second)
				history, want := []imessage.Message{live}, []string{"live"}
				if withHistory {
					history, want = append(readHistory(resumeChat), live), []string{"old", love, "live"}
				}
				im.setHistory(history...)
				portal := br.GetPortalByGUID(resumeChat)
				if err := portal.createMatrixRoomForMessage(live.Header()); err != nil {
					t.Fatal(err)
				}
				waitBackfilled(t, portal)
				if matrixFirst {
					portal.ReceiveMatrixEvent(nil, matrixText("$out", portal.MXID, "reply"))
					waitUntil(t, func() bool { return stored(br, resumeChat, "sent-1") }, "the Matrix message")
					expectResumeRow(t, br, "before the live message", "0")
				}
				stopTestBridge(t, br)

				setJoined(hs, portal.MXID, testUser, map[string]any{"membership": "join"})
				next, _ := startRun(t, br, hs, history...)
				waitUntil(t, func() bool { return stored(next, resumeChat, "live") && len(resumeRows(t, next)) == 0 }, "the live message")
				expectTimeline(t, hs, portal.MXID, want...)
			})
		}
	}
}
