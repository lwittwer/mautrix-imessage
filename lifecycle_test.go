package main

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

// reIDPortal moves the portal at oldGUID to newGUID.
func reIDPortal(br *IMBridge, oldGUID, newGUID string) bool {
	portal := br.GetPortalByGUIDIfExists(oldGUID)
	return portal != nil && portal.reID(newGUID)
}

func incomingText(chat, guid, from, body string) *imessage.Text {
	return &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: guid, ChatGUID: chat, Service: "iMessage", Sender: imessage.Identifier{LocalID: from, Service: "iMessage"}, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: body},
	}
}

func loopRunning(portal *Portal) bool {
	select {
	case <-portal.loopDone:
		return false
	default:
		return true
	}
}

// After the macOS Sequoia upgrade, BlueBubbles resolves DMs to any;-; chats.
// Starting a chat must bind the existing room rather than create a new one,
// and both directions must use it after a restart.
func TestStartChatBindsExistingRoomToAnyChat(t *testing.T) {
	t.Parallel()
	const handle, anyGUID, room = "+15551234567", "any;-;+15551234567", id.RoomID("!original:example.com")
	br, im, hs := newTestBridge(t)
	im.resolve[handle] = anyGUID
	seedPortal(t, br, "iMessage;-;"+handle, room)
	resp, err := br.WebsocketHandler.StartChat(StartDMRequest{Identifier: handle, ActuallyStart: true})
	if err != nil {
		t.Fatal(err)
	}
	if resp.RoomID != room || resp.GUID != anyGUID || resp.JustCreated || hs.count(on("createRoom")) != 0 {
		t.Fatalf("expected the original room bound to %s, got %+v", anyGUID, resp)
	}

	br = restartBridge(t, br, hs)
	for _, guid := range []string{anyGUID, "iMessage;-;" + handle} {
		if got := br.GetPortalByGUID(guid).MXID; got != room {
			t.Fatalf("%s resolves to %q after restart", guid, got)
		}
	}
	br.GetPortalByGUID(anyGUID).HandleiMessage(incomingText(anyGUID, "in-1", handle, "hello after the upgrade"))
	if evts := hs.events(room, "m.room.message"); len(evts) != 1 || evts[0].JSON()["body"] != "hello after the upgrade" {
		t.Fatalf("expected the incoming message in the original room, got %d events", len(evts))
	}
	br.GetPortalByMXID(room).HandleMatrixMessage(matrixText("$out-1", room, "reply from matrix"))
	if sent := sentOf[SentText](im); len(sent) != 1 || sent[0].Chat != anyGUID || sent[0].Text != "reply from matrix" {
		t.Fatalf("expected the reply sent to %s, got %+v", anyGUID, sent)
	}
}

func TestOverlappingDMMigrationsKeepRoom(t *testing.T) {
	t.Parallel()
	const anyGUID, room = "any;-;+15559990000", id.RoomID("!keep:example.com")
	br, _, _ := newTestBridge(t)
	seedPortal(t, br, "iMessage;-;+15559990000", room)
	const workers = 8
	start := make(chan struct{})
	done := make(chan *Portal, workers)
	for range workers {
		go func() {
			<-start
			done <- br.bindExistingDMPortal(anyGUID, "iMessage")
		}()
	}
	close(start)
	for range workers {
		if p := <-done; p == nil || p.MXID != room || p.GUID != anyGUID {
			t.Fatalf("overlapping migration returned %+v", p)
		}
	}
	// Re-IDing the migrated portal to its own GUID is a no-op.
	if !br.GetPortalByGUID(anyGUID).reID(anyGUID) {
		t.Fatal("expected a re-ID to the same GUID to succeed")
	}
	for _, guid := range []string{anyGUID, "iMessage;-;+15559990000"} {
		if row := br.DB.Portal.GetByGUID(guid); row == nil || row.MXID != room {
			t.Fatalf("expected %s to resolve to the room in the database, got %+v", guid, row)
		}
	}
}

// Only the Sequoia any;-; migration keeps the old GUID as an alias; other
// re-IDs move the portal outright.
func TestReIDAliasesOnlyForSequoiaAny(t *testing.T) {
	t.Parallel()
	cases := []struct {
		from, to string
		alias    bool
	}{
		{"iMessage;-;+15550001111", "SMS;-;+15550001111", false},
		{"iMessage;-;+15550002222", "any;-;+15550002222", true},
	}
	for _, tc := range cases {
		br, _, _ := newTestBridge(t)
		portal := seedPortal(t, br, tc.from, "")
		if !reIDPortal(br, tc.from, tc.to) {
			t.Fatalf("%s: expected the re-ID to succeed", tc.to)
		}
		br.portalsLock.Lock()
		cachedNew, cachedOld := br.portalsByGUID[tc.to], br.portalsByGUID[tc.from]
		br.portalsLock.Unlock()
		if cachedNew != portal || (cachedOld == portal) != tc.alias {
			t.Fatalf("%s: cached under new=%v old=%v", tc.to, cachedNew == portal, cachedOld == portal)
		}
		if row := br.DB.Portal.GetByGUID(tc.to); row == nil || row.GUID != tc.to {
			t.Fatalf("%s: expected the new GUID stored, got %+v", tc.to, row)
		}
		if row := br.DB.Portal.GetByGUID(tc.from); (tc.alias && (row == nil || row.GUID != tc.to)) || (!tc.alias && row != nil) {
			t.Fatalf("%s: old GUID lookup = %+v, want alias %v", tc.to, row, tc.alias)
		}
	}
}

func TestDeletedAndReplacedPortalsStopTheirLoops(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)

	// Delete stops the loop, is idempotent, and later events don't block.
	deleted := br.GetPortalByGUID("iMessage;-;+15553000001")
	deleted.Delete()
	waitClosed(t, deleted.loopDone, "the deleted portal's loop")
	deleted.Delete()
	for range cap(deleted.MatrixMessages) + 5 {
		deleted.ReceiveMatrixEvent(nil, &event.Event{ID: "$evt"})
	}

	// Re-IDing over an empty target stops the target and keeps the source.
	source := seedPortal(t, br, "iMessage;-;+15553000002", "!src:example.com")
	emptyTarget := br.GetPortalByGUID("SMS;-;+15553000002")
	if !reIDPortal(br, source.GUID, emptyTarget.GUID) {
		t.Fatal("expected the re-ID over an empty target to succeed")
	}
	waitClosed(t, emptyTarget.loopDone, "the replaced target's loop")
	if !loopRunning(source) {
		t.Fatal("expected the re-IDed portal to keep running")
	}

	// Re-IDing a roomless portal onto an existing one deletes the old one.
	oldNoRoom := br.GetPortalByGUID("iMessage;-;+15553000003")
	existing := br.GetPortalByGUID("SMS;-;+15553000003")
	if reIDPortal(br, oldNoRoom.GUID, existing.GUID) {
		t.Fatal("expected the re-ID to report the old portal as gone")
	}
	waitClosed(t, oldNoRoom.loopDone, "the dropped portal's loop")
	if !loopRunning(existing) {
		t.Fatal("expected the existing target to keep running")
	}

	// Deleting a portal removes its secondary GUIDs from the cache.
	withAlias := br.GetPortalByGUID("any;-;+15553000004")
	withAlias.addSecondaryGUIDs([]string{"iMessage;-;+15553000004"})
	br.portalsLock.Lock()
	br.portalsByGUID["iMessage;-;+15553000004"] = withAlias
	br.portalsLock.Unlock()
	withAlias.Delete()
	waitClosed(t, withAlias.loopDone, "the aliased portal's loop")
	br.portalsLock.Lock()
	_, cached := br.portalsByGUID["iMessage;-;+15553000004"]
	br.portalsLock.Unlock()
	if cached {
		t.Fatal("expected the secondary GUID to be removed from the cache")
	}
}

// Senders racing a portal shutdown either get their message drained by the
// loop or are told the portal stopped; nothing is stranded and every temp
// file is removed.
func TestEnqueueRacingShutdownStrandsNothing(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	portal := br.GetPortalByGUID("iMessage;-;+15554000001")
	resume := pausePortalLoop(t, portal)
	const senders = 40
	paths := make([]string, senders)
	for i := range paths {
		paths[i] = writeTemp(t, fmt.Sprintf("att-%d.bin", i), []byte("x"))
	}
	var accepted, rejected atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			msg := &imessage.Text{
				MessageHeader:  imessage.MessageHeader{GUID: fmt.Sprintf("msg-%d", i), ChatGUID: portal.GUID},
				MessageContent: imessage.MessageContent{Attachments: []imessage.Attachment{&imessage.LocalFile{Path: paths[i]}}},
			}
			if ok, stopped := portal.enqueue(imessage.MessageEvent{Message: msg}, time.Second); ok {
				accepted.Add(1)
			} else {
				if !stopped {
					t.Errorf("msg-%d rejected without the portal stopping", i)
				}
				rejected.Add(1)
				imessage.RemoveTempFiles(msg)
			}
		}()
	}
	close(start)
	portal.stopLoop()
	resume()
	waitClosed(t, portal.loopDone, "the portal loop")
	wg.Wait()

	late := &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "late", ChatGUID: portal.GUID},
		MessageContent: imessage.MessageContent{Attachments: []imessage.Attachment{&imessage.LocalFile{Path: writeTemp(t, "late.bin", []byte("x"))}}},
	}
	if ok, stopped := portal.enqueue(imessage.MessageEvent{Message: late}, time.Second); ok || !stopped {
		t.Fatalf("late enqueue = (%v, %v), want (false, true)", ok, stopped)
	}
	if n := len(portal.Events); n != 0 || accepted.Load()+rejected.Load() != senders {
		t.Fatalf("%d events stranded; %d accepted + %d rejected of %d", n, accepted.Load(), rejected.Load(), senders)
	}
	for i, p := range paths {
		if !fileGone(p) {
			t.Fatalf("temp attachment %d leaked", i)
		}
	}
}

// An edit discarded by the shutdown drain must not be recorded as bridged,
// so BlueBubbles re-emits it on the next catch-up.
func TestDrainedEditIsNotRecordedAsBridged(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	// A bridged message, so a drain that wrongly handled the edit would
	// record it.
	portal := seedPortal(t, br, "iMessage;-;+15554000002", room)
	seedMessage(br, portal, "edit-drain-1", 0, "$edit-drain-1")
	resume := pausePortalLoop(t, portal)
	base := time.Now().Add(-time.Minute)
	edit := &imessage.Edit{
		MessageHeader:  imessage.MessageHeader{GUID: "edit-drain-1", ChatGUID: portal.GUID, IsFromMe: true, Time: base},
		MessageContent: imessage.MessageContent{Body: "edited text"},
		EditedAt:       base.Add(5 * time.Second).UnixMilli(),
	}
	if ok, _ := portal.enqueue(imessage.MessageEvent{Message: edit}, time.Second); !ok {
		t.Fatal("failed to enqueue the edit")
	}
	portal.stopLoop()
	resume()
	waitClosed(t, portal.loopDone, "the portal loop")
	if got := portal.lastBridgedEdit(edit.GUID); got != 0 {
		t.Fatalf("expected the drained edit not to be recorded, got %d", got)
	}
}

func TestReIDDatabaseFailureKeepsPortals(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	portal := br.GetPortalByGUID("iMessage;-;+15555000001")
	srcPortal := seedPortal(t, br, "iMessage;-;+15555000002", "!src:example.com")
	emptyTarget := br.GetPortalByGUID("SMS;-;+15555000002")
	if _, err := br.DB.Exec(`CREATE TRIGGER block_portal_reid BEFORE UPDATE OF guid ON portal BEGIN SELECT RAISE(ABORT, 'simulated failure'); END`); err != nil {
		t.Fatal(err)
	}

	if reIDPortal(br, portal.GUID, "SMS;-;+15555000001") {
		t.Fatal("expected the re-ID to fail")
	}
	br.portalsLock.Lock()
	cachedOld, cachedNew := br.portalsByGUID["iMessage;-;+15555000001"], br.portalsByGUID["SMS;-;+15555000001"]
	br.portalsLock.Unlock()
	if portal.GUID != "iMessage;-;+15555000001" || cachedOld != portal || cachedNew != nil {
		t.Fatalf("expected the portal unchanged and cached under its old GUID, got %q", portal.GUID)
	}
	if row := br.DB.Portal.GetByGUID(portal.GUID); row == nil || row.GUID != portal.GUID {
		t.Fatalf("expected the portal still stored, got %+v", row)
	}

	// Replacing an empty target rolls back too.
	if reIDPortal(br, srcPortal.GUID, emptyTarget.GUID) {
		t.Fatal("expected the re-ID over an empty target to fail")
	}
	if br.DB.Portal.GetByGUID(emptyTarget.GUID) == nil || !loopRunning(emptyTarget) {
		t.Fatal("expected the empty target to survive the rollback")
	}
}

// Messages queued on a portal that a re-ID drops are forwarded to the
// surviving room.
func TestRetiredPortalForwardsQueuedMessages(t *testing.T) {
	t.Parallel()
	const survivorRoom, retiredRoom = id.RoomID("!survivor:example.com"), id.RoomID("!retired:example.com")
	br, _, hs := newTestBridge(t)
	survivor := seedPortal(t, br, "iMessage;-;+15556000001", survivorRoom)
	retired := seedPortal(t, br, "iMessage;-;alice@example.com", retiredRoom)
	resume := pausePortalLoop(t, retired)
	if ok, _ := retired.enqueue(imessage.MessageEvent{Message: incomingText(retired.GUID, "queued-1", "+15556000001", "arrived meanwhile")}, time.Second); !ok {
		t.Fatal("failed to queue the message")
	}
	if reIDPortal(br, retired.GUID, survivor.GUID) {
		t.Fatal("expected the re-ID to drop the old portal")
	}
	resume()
	waitClosed(t, retired.loopDone, "the retired portal's loop")
	waitUntil(t, func() bool { return len(hs.events(survivorRoom, "m.room.message")) == 1 }, "the queued message in the survivor room")
	if n := len(hs.events(retiredRoom, "m.room.message")); n != 0 {
		t.Fatalf("expected nothing sent to the retired room, got %d", n)
	}
}

// A group chat whose GUID changes keeps its ThreadID. A message under the new
// GUID must land in the existing room, and the portal must move to that GUID
// so replies go to the chat BlueBubbles now uses.
func TestGroupGUIDChangeKeepsRoomByThreadID(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID, threadID, room = "iMessage;+;chat-old", "iMessage;+;chat-new", "thread-1", id.RoomID("!group:example.com")
	br, im, hs := newTestBridge(t)
	portal := seedPortal(t, br, oldGUID, room)
	portal.ThreadID = threadID
	portal.Update(nil)

	msg := incomingText(newGUID, "in-1", "+15557000001", "after the GUID change")
	msg.ThreadID = threadID
	br.IMHandler.handleMessage(msg, false)
	flushPortalLoop(t, portal)

	if hs.count(on("createRoom")) != 0 || im.callCount("GetChatInfo") != 0 {
		t.Fatal("expected no new room for the changed GUID")
	}
	if evts := hs.events(room, "m.room.message"); len(evts) != 1 || evts[0].JSON()["body"] != "after the GUID change" {
		t.Fatalf("expected the message in the existing room, got %d events", len(evts))
	}
	if portal.GUID != newGUID || br.GetPortalByGUID(newGUID) != portal || br.GetPortalByMXID(room) != portal {
		t.Fatalf("expected the portal moved to %s, got %q", newGUID, portal.GUID)
	}
	if row := br.DB.Portal.GetByGUID(oldGUID); row != nil {
		t.Fatalf("expected the old GUID gone from the database, got %+v", row)
	}
	br = restartBridge(t, br, hs)
	br.GetPortalByMXID(room).HandleMatrixMessage(matrixText("$out-1", room, "reply"))
	if sent := sentOf[SentText](im); len(sent) != 1 || sent[0].Chat != newGUID {
		t.Fatalf("expected the reply sent to %s, got %+v", newGUID, sent)
	}
}

// When the database refuses the thread-ID merge, the event for the new GUID is
// skipped: nothing goes into the existing room under the stale GUID and no
// second room is created. The next event retries the merge, lands in the
// existing room and moves the portal, so a reply targets the new GUID.
func TestThreadIDMergeRollbackSkipsEvent(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID, threadID, room = "iMessage;+;chat-old", "iMessage;+;chat-new", "thread-1", id.RoomID("!group:example.com")
	deliveries := map[string]func(br *IMBridge, n int){
		"handleMessage": func(br *IMBridge, n int) {
			msg := incomingText(newGUID, fmt.Sprintf("in-%d", n), "+15557000001", "after the GUID change")
			msg.ThreadID = threadID
			br.IMHandler.handleMessage(msg, false)
		},
		"HandleChat": func(br *IMBridge, n int) {
			br.IMHandler.HandleChat(&imessage.ChatInfo{Identifier: imessage.ParseIdentifier(newGUID), DisplayName: fmt.Sprintf("Renamed %d", n), ThreadID: threadID})
		},
	}
	for name, deliver := range deliveries {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			br, im, hs := newTestBridge(t)
			portal := seedPortal(t, br, oldGUID, room)
			portal.ThreadID = threadID
			portal.Update(nil)
			bridged := func() int {
				return len(hs.events(room, "m.room.message")) + hs.count(on("state", "m.room.name"), func(r hsRequest) bool { return r.Method != http.MethodGet })
			}
			if _, err := br.DB.Exec(`CREATE TRIGGER block_portal_reid BEFORE UPDATE OF guid ON portal BEGIN SELECT RAISE(ABORT, 'simulated failure'); END`); err != nil {
				t.Fatal(err)
			}

			deliver(br, 1)
			flushPortalLoop(t, portal)
			if hs.count(on("createRoom")) != 0 || bridged() != 0 {
				t.Fatalf("expected the event skipped, got %d rooms created and %d events bridged", hs.count(on("createRoom")), bridged())
			}
			if portal.GUID != oldGUID || br.GetPortalByMXID(room) != portal || br.DB.Portal.GetByGUID(oldGUID) == nil {
				t.Fatalf("expected the existing portal intact under %s, got %q", oldGUID, portal.GUID)
			}

			if _, err := br.DB.Exec(`DROP TRIGGER block_portal_reid`); err != nil {
				t.Fatal(err)
			}
			deliver(br, 2)
			waitUntil(t, func() bool { return bridged() > 0 }, "the retried event")
			if hs.count(on("createRoom")) != 0 || bridged() != 1 {
				t.Fatalf("expected the retry bridged into the existing room, got %d rooms created and %d events bridged", hs.count(on("createRoom")), bridged())
			}
			if portal.GUID != newGUID || br.GetPortalByGUID(newGUID) != portal {
				t.Fatalf("expected the portal moved to %s, got %q", newGUID, portal.GUID)
			}
			br.GetPortalByMXID(room).HandleMatrixMessage(matrixText("$out-1", room, "reply"))
			if sent := sentOf[SentText](im); len(sent) != 1 || sent[0].Chat != newGUID {
				t.Fatalf("expected the reply sent to %s, got %+v", newGUID, sent)
			}
		})
	}
}

// If a room was created for the new GUID after updateChatGUIDByThreadID saw it
// roomless, reID retires the thread's old portal instead of moving it. The
// event must then go to the surviving portal, not the retired one.
func TestThreadIDMergeRoutesToSurvivingPortal(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID, threadID = "iMessage;+;chat-old", "iMessage;+;chat-new", "thread-1"
	br, _, _ := newTestBridge(t)
	retired := seedPortal(t, br, oldGUID, "!old:example.com")
	retired.ThreadID = threadID
	retired.Update(nil)
	survivor := seedPortal(t, br, newGUID, "!new:example.com")
	// stale is the caller's view of the new GUID from before its room existed.
	row := br.DB.Portal.New()
	row.GUID = newGUID
	stale := br.NewPortal(row)
	t.Cleanup(func() { stale.stopLoopInto(nil) })

	got, ok := br.IMHandler.updateChatGUIDByThreadID(stale, threadID)
	if !ok || got != survivor {
		t.Fatalf("expected the surviving portal %s, got %p (ok %v)", survivor.GUID, got, ok)
	}
	if br.DB.Portal.GetByGUID(oldGUID) != nil {
		t.Fatal("expected the old portal retired")
	}
}

// Receipts, statuses and typing for a chat without a room are dropped without
// creating a portal (stage 6: each one used to store an empty portal row and
// start a portal loop).
func TestChatEventsForUnknownChatCreateNoPortal(t *testing.T) {
	t.Parallel()
	const known, unknown = "iMessage;-;+15558000001", "iMessage;-;+15558000002"
	br, _, hs := newTestBridge(t)
	seedPortal(t, br, known, room)
	for _, chat := range []string{unknown, known} {
		br.IMHandler.routeToPortal(chat, &imessage.ReadReceipt{SenderGUID: chat, ChatGUID: chat, ReadUpTo: "msg-1", ReadAt: time.Now()})
		br.IMHandler.routeToPortal(chat, &imessage.SendMessageStatus{GUID: "msg-1", ChatGUID: chat, Status: "sent"})
		br.IMHandler.HandleTypingNotification(&imessage.TypingNotification{ChatGUID: chat, Typing: true})
	}
	br.portalsLock.Lock()
	_, cached := br.portalsByGUID[unknown]
	br.portalsLock.Unlock()
	if cached || br.DB.Portal.GetByGUID(unknown) != nil {
		t.Fatal("expected no portal for the unknown chat")
	}
	if n := hs.count(on("typing")); n != 1 {
		t.Fatalf("expected typing only in the known room, got %d", n)
	}
}

// lookupCompletes reports whether an unrelated portal lookup finishes while
// a reID is stuck in a Matrix request.
func lookupCompletes(t *testing.T, br *IMBridge, guid string, want *Portal) {
	t.Helper()
	got := make(chan *Portal, 1)
	go func() { got <- br.GetPortalByGUIDIfExists(guid) }()
	select {
	case p := <-got:
		if p != want {
			t.Fatalf("lookup of %s returned %p, want %p", guid, p, want)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("lookup of %s blocked while reID waited on the homeserver", guid)
	}
}

// startReID runs reID in the background and returns its result channel.
func startReID(portal *Portal, newGUID string) <-chan bool {
	done := make(chan bool, 1)
	go func() { done <- portal.reID(newGUID) }()
	return done
}

func waitReID(t *testing.T, done <-chan bool) bool {
	t.Helper()
	select {
	case ok := <-done:
		return ok
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for reID")
		return false
	}
}

// A stalled bridge info update after a re-ID must not hold the bridge-wide
// portal lock (#49).
func TestReIDBridgeInfoUpdateDoesNotBlockLookups(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID, otherGUID, room = "iMessage;+;chat-old", "iMessage;+;chat-new", "iMessage;-;+15559000001", id.RoomID("!group:example.com")
	br, _, hs := newTestBridge(t)
	portal := seedPortal(t, br, oldGUID, room)
	other := seedPortal(t, br, otherGUID, "!other:example.com")
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.bridge")(r) && r.Room == room && isPut(r) })

	done := startReID(portal, newGUID)
	waitClosed(t, entered, "the bridge info update")
	lookupCompletes(t, br, otherGUID, other)
	lookupCompletes(t, br, newGUID, portal)
	release()

	if !waitReID(t, done) {
		t.Fatal("expected the re-ID to succeed")
	}
	if info := hs.state(room, "m.bridge", portal.getBridgeInfoStateKey()); info == nil || info["channel"].(map[string]any)["fi.mau.imessage.guid"] != newGUID {
		t.Fatalf("expected bridge info for %s, got %v", newGUID, info)
	}
}

// Leaving and cleaning up the room of a portal a re-ID retires must not hold
// the bridge-wide portal lock either (#49).
func TestReIDRetiredRoomCleanupDoesNotBlockLookups(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		retiredGUID, survivorGUID string
		gated                     func(hsRequest) bool
	}{
		// A DM's cleanup is a single leave by the contact's ghost.
		"dm leave": {"iMessage;-;alice@example.com", "iMessage;-;+15559100001", on("leave")},
		// A group's cleanup starts by listing the room's members.
		"group cleanup": {"iMessage;+;chat-retired", "iMessage;+;chat-survivor", on("joined_members")},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const retiredRoom, survivorRoom = id.RoomID("!retired:example.com"), id.RoomID("!survivor:example.com")
			const otherGUID = "iMessage;-;+15559100002"
			br, _, hs := newTestBridge(t)
			retired := seedPortal(t, br, tc.retiredGUID, retiredRoom)
			survivor := seedPortal(t, br, tc.survivorGUID, survivorRoom)
			other := seedPortal(t, br, otherGUID, "!other:example.com")
			entered, release := hs.gate(func(r hsRequest) bool { return tc.gated(r) && r.Room == retiredRoom })

			done := startReID(retired, tc.survivorGUID)
			waitClosed(t, entered, "the retired room cleanup")
			lookupCompletes(t, br, otherGUID, other)
			lookupCompletes(t, br, tc.survivorGUID, survivor)
			lookupCompletes(t, br, tc.retiredGUID, nil)
			release()

			if waitReID(t, done) {
				t.Fatal("expected the re-ID to retire the portal")
			}
			waitClosed(t, retired.loopDone, "the retired portal's loop")
			if n := hs.count(on("leave"), succeeded, func(r hsRequest) bool { return r.Room == retiredRoom }); n == 0 {
				t.Fatal("expected the retired room left")
			}
			if n := hs.count(on("leave"), func(r hsRequest) bool { return r.Room == survivorRoom }); n != 0 {
				t.Fatalf("expected the surviving room untouched, got %d leaves", n)
			}
			if br.GetPortalByMXID(survivorRoom) != survivor || !loopRunning(survivor) || br.DB.Portal.GetByGUID(tc.retiredGUID) != nil {
				t.Fatal("expected only the surviving portal left")
			}
		})
	}
}

// reID rewrites GUID, Identifier and the logger while the portal's loop is
// busy handling events that read them. Run under -race (#63).
func TestReIDWithBusyLoop(t *testing.T) {
	t.Parallel()
	const guidA, guidB, room = "iMessage;+;chat-a", "iMessage;+;chat-b", id.RoomID("!group:example.com")
	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, guidA, room)

	stop := make(chan struct{})
	var feeder sync.WaitGroup
	var handled atomic.Int64
	feeder.Add(1)
	go func() {
		defer feeder.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			// A receipt from someone other than the chat is only logged. It
			// must not touch the database: the connection pool's lock would
			// order the loop after reID and hide the race from the detector.
			evt := &imessage.ReadReceipt{SenderGUID: "someone-else", ChatGUID: guidA, ReadUpTo: fmt.Sprintf("msg-%d", i)}
			if ok, _ := portal.enqueue(evt, time.Second); ok {
				handled.Add(1)
			}
			// Keep the loop busy without starving parallel tests at -cpu 1.
			time.Sleep(50 * time.Microsecond)
		}
	}()
	waitUntil(t, func() bool { return handled.Load() > 10 }, "the loop to get busy")

	for i := 0; i < 20; i++ {
		from, to := guidA, guidB
		if i%2 == 1 {
			from, to = guidB, guidA
		}
		if !portal.reID(to) {
			t.Fatalf("re-ID %d (%s->%s) failed", i, from, to)
		}
	}
	if _, err := br.DB.Exec(`CREATE TRIGGER block_portal_reid BEFORE UPDATE OF guid ON portal BEGIN SELECT RAISE(ABORT, 'simulated failure'); END`); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		if portal.reID(guidB) {
			t.Fatal("expected the re-ID to roll back")
		}
	}
	close(stop)
	feeder.Wait()
	flushPortalLoop(t, portal)

	if portal.GUID != guidA || portal.Identifier.String() != guidA || br.GetPortalByGUIDIfExists(guidA) != portal || br.GetPortalByGUIDIfExists(guidB) != nil {
		t.Fatalf("expected the portal back at %s, got %q", guidA, portal.GUID)
	}
	if !loopRunning(portal) {
		t.Fatal("expected the loop still running")
	}
}

// Message statuses hand work to goroutines that can outlive the event. Those
// must not read the portal's identity, or they race the next re-ID (#63).
// Run under -race.
func TestReIDAfterMessageStatusGoroutines(t *testing.T) {
	t.Parallel()
	cases := map[string]struct {
		guids  [2]string
		status string
	}{
		// The fake group delivered checkpoint is decided in a goroutine.
		"sent in a group": {[2]string{"iMessage;+;chat-a", "iMessage;+;chat-b"}, "sent"},
		// A DM's delivered status event is built and sent in a goroutine.
		"delivered in a DM": {[2]string{"iMessage;-;+15559200001", "SMS;-;+15559200001"}, "delivered"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const room = id.RoomID("!statuses:example.com")
			br, _, hs := newTestBridge(t, withStatusEvents)
			portal := seedPortal(t, br, tc.guids[0], room)
			seedMessage(br, portal, "msg-1", 0, "$msg-1")
			// A failed status send logs once the request returns, long after
			// the event that started it.
			statusSends := on("send", event.BeeperMessageStatus.Type)
			hs.fail(statusSends, http.StatusInternalServerError, "M_UNKNOWN")
			for i := 0; i < 20; i++ {
				evt := &imessage.SendMessageStatus{GUID: "msg-1", ChatGUID: portal.GUID, Status: tc.status}
				if ok, _ := portal.enqueue(evt, time.Second); !ok {
					t.Fatal("failed to queue the status")
				}
				flushPortalLoop(t, portal)
				if !portal.reID(tc.guids[(i+1)%2]) {
					t.Fatalf("re-ID %d failed", i)
				}
			}
			waitUntil(t, func() bool { return hs.count(statusSends) >= 20 }, "a status send for every status")
		})
	}
}

// A portal that was retired, deleted or replaced as an empty target can't be
// re-IDed afterwards. reID waits for the pause without br.portalsLock, so
// this can happen between its decision and the move.
func TestReIDOfStoppedPortalFails(t *testing.T) {
	t.Parallel()
	t.Run("retired", func(t *testing.T) {
		t.Parallel()
		const retiredRoom = id.RoomID("!retired:example.com")
		br, _, hs := newTestBridge(t)
		retired := seedPortal(t, br, "iMessage;+;chat-retired", retiredRoom)
		survivor := seedPortal(t, br, "iMessage;+;chat-survivor", "!survivor:example.com")
		if retired.reID(survivor.GUID) {
			t.Fatal("expected the first re-ID to retire the portal")
		}
		leaves := hs.count(on("leave"), func(r hsRequest) bool { return r.Room == retiredRoom })
		for _, guid := range []string{"iMessage;+;chat-elsewhere", survivor.GUID, retired.GUID} {
			if retired.reID(guid) {
				t.Fatalf("expected re-ID of the retired portal to %s to fail", guid)
			}
		}
		if n := hs.count(on("leave"), func(r hsRequest) bool { return r.Room == retiredRoom }); n != leaves {
			t.Fatalf("expected the retired room cleaned up once, got %d more leaves", n-leaves)
		}
		if br.GetPortalByGUIDIfExists("iMessage;+;chat-elsewhere") != nil || br.GetPortalByGUIDIfExists(survivor.GUID) != survivor {
			t.Fatal("expected the retired portal kept out of the cache")
		}
	})
	t.Run("deleted while paused", func(t *testing.T) {
		t.Parallel()
		br, _, _ := newTestBridge(t)
		portal := seedPortal(t, br, "iMessage;+;chat-deleted", "!deleted:example.com")
		portal.Delete()
		waitClosed(t, portal.loopDone, "the deleted portal's loop")
		// What reID does once pauseLoop returns because the loop exited.
		if got := portal.reIDLocked("iMessage;+;chat-new", true); got != reIDFailed {
			t.Fatalf("expected the move refused, got %v", got)
		}
		if br.GetPortalByGUIDIfExists("iMessage;+;chat-new") != nil || br.DB.Portal.GetByGUID("iMessage;+;chat-new") != nil {
			t.Fatal("expected the deleted portal kept out of the cache and database")
		}
	})
	t.Run("replaced as an empty target", func(t *testing.T) {
		t.Parallel()
		const guidX, guidY, room = "SMS;-;+15559300001", "RCS;-;+15559300001", id.RoomID("!dm:example.com")
		br, _, _ := newTestBridge(t)
		empty := br.GetPortalByGUID(guidX)
		withRoom := seedPortal(t, br, "iMessage;-;+15559300001", room)
		// empty's own reID got past its first decision and waits for the pause
		// while withRoom moves onto its GUID and replaces it.
		if got := empty.reIDLocked(guidY, false); got != reIDNeedsPause {
			t.Fatalf("expected the first decision to ask for a pause, got %v", got)
		}
		if !withRoom.reID(guidX) {
			t.Fatal("expected the portal with a room to replace the empty one")
		}
		waitClosed(t, empty.loopDone, "the replaced portal's loop")
		if got := empty.reIDLocked(guidY, true); got != reIDFailed {
			t.Fatalf("expected the replaced portal's move refused, got %v", got)
		}
		if br.GetPortalByGUIDIfExists(guidX) != withRoom || br.GetPortalByGUIDIfExists(guidY) != nil {
			t.Fatal("expected the replacement to keep its GUID")
		}
		if row := br.DB.Portal.GetByGUID(guidX); row == nil || row.MXID != room {
			t.Fatalf("expected the replacement's row under %s, got %+v", guidX, row)
		}
	})
}

// A failed async upload logs after the event that started it has been
// handled, so it must not read the portal's logger, which a re-ID replaces
// (#63). Run under -race.
func TestReIDDuringAsyncUpload(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, func(cfg *config.Config) { cfg.Homeserver.AsyncMedia = true })
	// Without a room, reID makes no Matrix requests of its own.
	portal := br.GetPortalByGUID("iMessage;+;chat-upload-a")
	failedUploads := func() int {
		return hs.count(on("upload"), func(r hsRequest) bool { return r.Status >= 500 })
	}
	hs.fail(on("upload"), http.StatusInternalServerError, "M_UNKNOWN")

	if _, err := portal.uploadMedia(br.Bot, mautrix.ReqUploadMedia{ContentBytes: []byte("data"), ContentType: "text/plain"}, "msg-1"); err != nil {
		t.Fatal(err)
	}
	if !portal.reID("iMessage;+;chat-upload-b") {
		t.Fatal("expected the re-ID to succeed")
	}
	// Sleep rather than poll the homeserver: polling it, or any other I/O,
	// would order the re-ID before the upload's log line for the detector.
	time.Sleep(50 * time.Millisecond)
	waitUntil(t, func() bool { return failedUploads() == 1 }, "the failed upload")
}

// Saving a batch only stores its messages. It must not write back the portal's
// other columns, which a rename may be changing.
func TestBackfillLeavesPortalRowAlone(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	seedPuppet(r.br, friend, "Old Name", id.ContentURI{}) // named, so backfill doesn't sync it
	if _, err := r.br.DB.Exec("UPDATE portal SET name='New Name' WHERE guid=$1", r.portal.GUID); err != nil {
		t.Fatal(err)
	}
	r.backfill(incomingText(r.portal.GUID, "text-1", friend, "missed"), r.tapback("tapback-1", "target-1", time.Second, imessage.TapbackLove, false))
	if r.br.DB.Message.GetByGUID(r.portal.GUID, "text-1", 0) == nil || r.stored("target-1") == nil {
		t.Fatal("expected the batch stored")
	}
	if name := r.br.DB.Portal.GetByGUID(r.portal.GUID).Name; name != "New Name" {
		t.Fatalf("expected the stored name untouched, got %q", name)
	}
}

// execHook calls fn after each statement the database runs.
type execHook struct {
	dbutil.DatabaseLogger
	fn func(query string)
}

func (h execHook) QueryTiming(_ context.Context, method, query string, _ []any, _ int, _ time.Duration, _ error) {
	if method == "Exec" {
		h.fn(query)
	}
}

// A rename that a re-ID overlaps is stored under the new GUID (#72).
func TestReIDDuringRename(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID = "iMessage;-;+15559400001", "any;-;+15559400001"
	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, oldGUID, room)
	// Once the re-ID has moved the row, but not changed portal.GUID yet, give
	// the rename time to be stored.
	renamed := make(chan struct{})
	br.DB.Log = execHook{dbutil.NoopLogger, func(query string) {
		if strings.HasPrefix(query, "UPDATE portal SET guid=") {
			go func() {
				defer close(renamed)
				applyMeta(portal, func(p *Portal) bool { return p.storeMeta(func() { p.Name = "New Name" }) })
			}()
			select {
			case <-renamed:
			case <-time.After(200 * time.Millisecond): // it waits for the re-ID
			}
		}
	}}
	if !waitReID(t, startReID(portal, newGUID)) {
		t.Fatal("expected the re-ID to succeed")
	}
	waitClosed(t, renamed, "the rename")
	if row := br.DB.Portal.GetByGUID(newGUID); row == nil || row.GUID != newGUID || row.Name != "New Name" {
		t.Fatalf("expected the new name stored under the new GUID, got %+v", row)
	}
}

// A portal retired while its rename waits for the homeserver must not write
// itself, with its old room, over a new portal that took over its GUID.
func TestRetiredPortalDropsRename(t *testing.T) {
	t.Parallel()
	const retiredGUID, survivorGUID = "iMessage;-;+15559400005", "SMS;-;+15559400005"
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	retired := seedPortal(t, br, retiredGUID, "!retired:example.com")
	seedPortal(t, br, survivorGUID, "!survivor:example.com")
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.room.name")(r) && isPut(r) })
	renamed := make(chan struct{})
	go func() {
		defer close(renamed)
		applyMeta(retired, func(p *Portal) bool { return applyName(p, "New Name") })
	}()
	waitClosed(t, entered, "the rename")
	if retired.reID(survivorGUID) {
		t.Fatal("expected the re-ID to retire the portal")
	}
	br.GetPortalByGUID(retiredGUID)
	release()
	waitClosed(t, renamed, "the rename to finish")
	if row := br.DB.Portal.GetByGUID(retiredGUID); row == nil || row.MXID != "" {
		t.Errorf("expected the new portal to have no room, got %+v", row)
	}
}

// A message that changes the portal's last seen handle stores the whole row,
// so it must not write back the name from before a rename that overlaps it.
func TestLastSeenHandleKeepsConcurrentRename(t *testing.T) {
	t.Parallel()
	const handle, guid = "+15559400006", "iMessage;-;+15559400006"
	br, _, _ := newTestBridge(t)
	puppet := seedPuppet(br, handle, "Old Name", id.ContentURI{})
	portal := seedPortal(t, br, guid, room)

	// Hold the only database connection, so the loop has read the row's values
	// but can't store them yet.
	db := br.DB.RawDB
	db.SetMaxOpenConns(1)
	held, err := db.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			if err := held.Close(); err != nil {
				t.Error(err)
			}
		})
	}
	defer release()
	waits := db.Stats().WaitCount
	if ok, _ := portal.enqueue(imessage.MessageEvent{Message: incomingText(guid, "in-1", handle, "hi")}, time.Second); !ok {
		t.Fatal("failed to queue the message")
	}
	waitUntil(t, func() bool { return db.Stats().WaitCount > waits }, "the loop to wait for the database")

	// The loop keeps waiting until a connection is returned, but the rename can
	// open its own. Storing the name is the first thing it does with it: the
	// room's own name isn't set, as that would use the database before.
	db.SetMaxOpenConns(2)
	renamed := make(chan struct{})
	go func() {
		puppet.updatePortalNameValue("New Name")
		close(renamed)
	}()
	select {
	case <-renamed:
	case <-time.After(200 * time.Millisecond): // it waits for the loop
	}
	release()
	waitClosed(t, renamed, "the rename")
	flushPortalLoop(t, portal)
	if row := br.DB.Portal.GetByGUID(guid); row == nil || row.Name != "New Name" || row.LastSeenHandle != guid {
		t.Fatalf("expected the new name and last seen handle stored, got %+v", row)
	}
}

// A message with a new thread ID stores the whole row from outside the portal's
// loop, so it must not write back the name from before a rename that overlaps it.
func TestThreadIDKeepsConcurrentRename(t *testing.T) {
	t.Parallel()
	const handle, newThread = "+15559400011", "new-thread"
	for _, tc := range []struct {
		name, guid string
		rename     func(*Portal)
	}{
		{"DM", "iMessage;-;" + handle, func(portal *Portal) {
			applyMeta(portal, func(p *Portal) bool { return applyName(p, "New Name") })
		}},
		{"group", "iMessage;+;chat-thread", func(portal *Portal) { portal.UpdateName("New Name", nil) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			br, _, hs := newTestBridge(t, withPortalMetaAlways)
			seedPuppet(br, handle, "Old Name", id.ContentURI{})
			portal := seedPortal(t, br, tc.guid, room)
			portal.Name, portal.ThreadID = "Old Name", "old-thread"
			// Otherwise the loop stores the row again and hides a lost name.
			portal.LastSeenHandle = tc.guid
			portal.Update(nil)

			entered, releaseRename := hs.gate(func(r hsRequest) bool { return on("state", "m.room.name")(r) && isPut(r) })
			renamed := make(chan struct{})
			go func() {
				defer close(renamed)
				tc.rename(portal)
			}()
			waitClosed(t, entered, "the rename")

			// Hold the only database connection, so the message has read the
			// row's values but can't store them yet.
			db := br.DB.RawDB
			db.SetMaxOpenConns(1)
			held, err := db.Conn(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			var once sync.Once
			releaseDB := func() {
				once.Do(func() {
					if err := held.Close(); err != nil {
						t.Error(err)
					}
				})
			}
			defer releaseDB()
			waits := db.Stats().WaitCount
			msg := incomingText(tc.guid, "in-1", handle, "hi")
			msg.ThreadID = newThread
			handled := make(chan struct{})
			go func() {
				defer close(handled)
				br.IMHandler.HandleMessage(msg)
			}()
			waitUntil(t, func() bool { return db.Stats().WaitCount > waits }, "the message to wait for the database")

			// The message keeps waiting until a connection is returned, but the
			// rename can open its own.
			db.SetMaxOpenConns(2)
			releaseRename()
			select {
			case <-renamed:
			case <-time.After(200 * time.Millisecond): // it waits for the message
			}
			releaseDB()
			waitClosed(t, renamed, "the rename to finish")
			waitClosed(t, handled, "the message to be handled")
			flushPortalLoop(t, portal)
			if row := br.DB.Portal.GetByGUID(tc.guid); row == nil || row.Name != "New Name" || row.ThreadID != newThread {
				t.Fatalf("expected the new name and thread ID stored, got %+v", row)
			}
		})
	}
}

// A group rename from iMessage is stored right away, not only by a later sync.
func TestGroupRenameIsStored(t *testing.T) {
	t.Parallel()
	const guid, member = "iMessage;+;chat-renamed", "+15559400007"
	br, _, hs := newTestBridge(t)
	seedPuppet(br, member, "Alice", id.ContentURI{})
	portal := seedPortal(t, br, guid, room)
	header := incomingText(guid, "rename-1", member, "").MessageHeader
	portal.HandleiMessage(&imessage.Rename{MessageHeader: header, NewName: "New Name"})
	if got := hs.state(room, "m.room.name", "")["name"]; got != "New Name" {
		t.Fatalf("expected the room renamed, got %v", got)
	}
	if row := br.DB.Portal.GetByGUID(guid); row == nil || row.Name != "New Name" {
		t.Fatalf("expected the new name stored, got %+v", row)
	}
}

// A re-ID that waits for a backfill doesn't hold up a rename, and so doesn't
// hold up Stop, which waits for renames.
func TestReIDWaitingForBackfillDoesNotBlockRename(t *testing.T) {
	t.Parallel()
	const handle, oldGUID, newGUID = "+15559400008", "iMessage;-;+15559400008", "any;-;+15559400008"
	br, _, _ := newTestBridge(t, withPortalMetaAlways)
	puppet := seedPuppet(br, handle, "Old Name", id.ContentURI{})
	portal := seedPortal(t, br, oldGUID, room)
	portal.lockBackfill() // a backfill is running
	var once sync.Once
	finishBackfill := func() { once.Do(portal.unlockBackfill) }
	t.Cleanup(finishBackfill)
	done := startReID(portal, newGUID)
	// Give the re-ID time to start waiting. It mustn't hold roomCreateLock.
	for range 50 {
		if !portal.roomCreateLock.TryLock() {
			break
		}
		portal.roomCreateLock.Unlock()
		time.Sleep(time.Millisecond)
	}

	renameGhost(t, puppet, "New Name")
	stopped := make(chan struct{})
	go func() {
		br.Stop()
		close(stopped)
	}()
	waitClosed(t, stopped, "Stop to return during the backfill")
	if row := br.DB.Portal.GetByGUID(oldGUID); row == nil || row.Name != "New Name" {
		t.Fatalf("expected the new name stored, got %+v", row)
	}
	finishBackfill()
	if !waitReID(t, done) {
		t.Fatal("expected the re-ID to succeed")
	}
	if row := br.DB.Portal.GetByGUID(newGUID); row == nil || row.GUID != newGUID || row.Name != "New Name" {
		t.Fatalf("expected the row moved with its new name, got %+v", row)
	}
}

// Renames, avatar updates, re-IDs, backfills, incoming messages, lookups and
// room creation on the same DM all finish, with Stop in the middle of them,
// and leave the stored row matching the portal. Run under -race.
func TestPortalLocksUnderLoad(t *testing.T) {
	t.Parallel()
	const handle = "+15559400009"
	guids := []string{"iMessage;-;" + handle, "SMS;-;" + handle, "any;-;" + handle}
	for _, hasRoom := range []bool{true, false} {
		t.Run(fmt.Sprintf("room %v", hasRoom), func(t *testing.T) {
			t.Parallel()
			br, im, _ := newTestBridge(t, withPortalMetaAlways, withBridge(func(cfg *config.BridgeConfig) {
				cfg.Backfill.Enable, cfg.Backfill.InitialLimit = true, 10
			}))
			puppet := seedPuppet(br, handle, "Name", id.ContentURI{})
			mxid := room
			if !hasRoom {
				mxid = ""
			}
			portal := seedPortal(t, br, guids[0], mxid)
			im.setHistory(incomingText(guids[0], "history-1", handle, "missed"))

			const rounds = 15
			var wg, half sync.WaitGroup
			run := func(fn func(i int)) {
				half.Add(1)
				wg.Go(func() {
					for i := range rounds {
						if i == rounds/2 {
							half.Done()
						}
						fn(i)
					}
				})
			}
			run(func(i int) { puppet.updatePortalNameValue(fmt.Sprintf("Name %d", i)) })
			run(func(i int) {
				puppet.updatePortalAvatarValue(id.MustParseContentURI(fmt.Sprintf("mxc://example.com/%d", i)), nil)
			})
			run(func(i int) { portal.reID(guids[(i+1)%len(guids)]) })
			run(func(int) {
				portal.lockBackfill()
				defer portal.unlockBackfill()
				if hasRoom {
					portal.forwardBackfill()
				}
			})
			run(func(i int) { br.GetPortalByGUIDIfExists(guids[i%len(guids)]) })
			if hasRoom {
				run(func(i int) {
					msg := incomingText(guids[i%len(guids)], fmt.Sprintf("in-%d", i), handle, "hi")
					portal.enqueue(imessage.MessageEvent{Message: msg}, time.Second)
				})
			} else {
				run(func(int) {
					if err := portal.CreateMatrixRoom(nil, nil); err != nil {
						t.Error(err)
					}
				})
			}
			wg.Go(func() {
				half.Wait()
				br.Stop()
			})
			finished := make(chan struct{})
			go func() {
				wg.Wait()
				close(finished)
			}()
			select {
			case <-finished:
			case <-time.After(30 * time.Second):
				stacks := make([]byte, 1<<20)
				t.Fatalf("deadlock:\n%s", stacks[:runtime.Stack(stacks, true)])
			}
			flushPortalLoop(t, portal)
			row := br.DB.Portal.GetByGUID(portal.GUID)
			if row == nil || row.GUID != portal.GUID || row.Name != portal.Name || row.AvatarURL != portal.AvatarURL || row.MXID != portal.MXID {
				t.Fatalf("stored row %+v doesn't match the portal %+v", row, portal.Portal)
			}
			if br.DB.Portal.Count() != 1 {
				t.Fatalf("expected one portal, got %d", br.DB.Portal.Count())
			}
		})
	}
}

func renameGhost(t *testing.T, puppet *Puppet, name string) {
	t.Helper()
	if _, err := puppet.UpdateNameDirect(name); err != nil {
		t.Fatal(err)
	}
}

// ghostUpdate is a background change of a ghost's profile that spreads to its
// DM room.
type ghostUpdate struct {
	state  string // the room state event it sends first
	run    func(*testing.T, *Puppet)
	stored func(*Portal) bool
	info   map[string]any // what it changes in the bridge info's channel
}

const newGhostAvatar = "mxc://example.com/new"

var ghostUpdates = map[string]ghostUpdate{
	"name": {
		"m.room.name",
		func(t *testing.T, p *Puppet) { renameGhost(t, p, "New Name") },
		func(p *Portal) bool { return p.Name == "New Name" },
		map[string]any{"displayname": "New Name"},
	},
	"avatar": {
		"m.room.avatar",
		func(t *testing.T, p *Puppet) {
			if err := p.EditProfile(ProfileOverride{PhotoURL: newGhostAvatar}); err != nil {
				t.Fatal(err)
			}
		},
		func(p *Portal) bool { return p.AvatarURL.String() == newGhostAvatar },
		map[string]any{"avatar_url": newGhostAvatar},
	},
}

// A ghost's background name or avatar update that overlaps a re-ID is stored
// under the new GUID and published under the new bridge info key, with nothing
// published under the old key afterwards (#72).
func TestReIDDuringBackgroundMetaUpdate(t *testing.T) {
	t.Parallel()
	const handle, oldGUID, newGUID = "+15559400001", "iMessage;-;+15559400001", "any;-;+15559400001"
	for name, update := range ghostUpdates {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			br, _, hs := newTestBridge(t, withPortalMetaAlways)
			puppet := seedPuppet(br, handle, "Old Name", id.ContentURI{})
			portal := seedPortal(t, br, oldGUID, room)
			oldKey := portal.getBridgeInfoStateKey()
			entered, release := hs.gate(func(r hsRequest) bool { return on("state", update.state)(r) && isPut(r) })

			// If the re-ID moves the row while the update is under way, hold it
			// there, before it changes portal.GUID, until the update is stored.
			rowMoved, metaStored := make(chan struct{}), make(chan struct{})
			var once sync.Once
			br.DB.Log = execHook{dbutil.NoopLogger, func(query string) {
				switch {
				case strings.HasPrefix(query, "UPDATE portal SET guid="):
					close(rowMoved)
					select {
					case <-metaStored:
					case <-time.After(2 * time.Second):
						t.Error("the update wasn't stored while the re-ID was half done")
					}
				case strings.HasPrefix(query, "UPDATE portal SET mxid="):
					once.Do(func() { close(metaStored) })
				}
			}}

			update.run(t, puppet)
			waitClosed(t, entered, "the room state write")
			done := startReID(portal, newGUID)
			select {
			case <-rowMoved:
			case <-time.After(200 * time.Millisecond): // it waits for the update
			}
			release()
			if !waitReID(t, done) {
				t.Fatal("expected the re-ID to succeed")
			}
			br.background.Wait()

			if row := br.DB.Portal.GetByGUID(newGUID); row == nil || row.GUID != newGUID || !update.stored(&Portal{Portal: row}) {
				t.Errorf("expected the update stored under the new GUID, got %+v", row)
			}
			info := hs.state(room, "m.bridge", portal.getBridgeInfoStateKey())
			if info == nil {
				t.Fatal("expected bridge info under the new key")
			}
			for key, want := range update.info {
				if got := info["channel"].(map[string]any)[key]; got != want {
					t.Errorf("expected %s %v in the bridge info, got %v", key, want, got)
				}
			}
			var moved bool
			for _, req := range hs.log(on("state", "m.bridge"), isPut) {
				if req.Key != oldKey {
					moved = true
				} else if moved {
					t.Error("bridge info was published under the old key after the re-ID")
				}
			}
		})
	}
}

// While a re-ID waits for a rename that is stuck on the homeserver, other
// portal lookups and the portal's own loop carry on, and Stop waits for the
// rename to be stored (#49, #72).
func TestReIDWaitingForRenameBlocksNothingElse(t *testing.T) {
	t.Parallel()
	const handle, oldGUID, newGUID, otherGUID = "+15559400002", "iMessage;-;+15559400002", "any;-;+15559400002", "iMessage;-;+15559400003"
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	puppet := seedPuppet(br, handle, "Old Name", id.ContentURI{})
	portal := seedPortal(t, br, oldGUID, room)
	other := seedPortal(t, br, otherGUID, "!other:example.com")
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.room.name")(r) && isPut(r) })

	renameGhost(t, puppet, "New Name")
	waitClosed(t, entered, "the rename")
	done := startReID(portal, newGUID)
	for i := range 5 {
		lookupCompletes(t, br, otherGUID, other)
		lookupCompletes(t, br, oldGUID, portal)
		if ok, _ := portal.enqueue(imessage.MessageEvent{Message: incomingText(oldGUID, fmt.Sprintf("in-%d", i), handle, "meanwhile")}, time.Second); !ok {
			t.Fatal("failed to queue the message")
		}
		waitUntil(t, func() bool { return len(hs.events(room, "m.room.message")) == i+1 }, "the message bridged during the rename")
	}

	stopped := make(chan struct{})
	go func() {
		br.Stop()
		close(stopped)
	}()
	release()
	waitClosed(t, stopped, "the bridge to stop")
	if !waitReID(t, done) {
		t.Fatal("expected the re-ID to succeed")
	}
	if row := br.DB.Portal.GetByGUID(newGUID); row == nil || row.GUID != newGUID || row.Name != "New Name" {
		t.Fatalf("expected the new name stored under the new GUID, got %+v", row)
	}
}

func TestRetiredPortalDropsGroupRename(t *testing.T) {
	t.Parallel()
	const guid = "iMessage;+;chat-retired"
	br, _, hs := newTestBridge(t)
	portal := seedPortal(t, br, guid, room)
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.room.name")(r) && isPut(r) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		portal.SyncWithInfo(&imessage.ChatInfo{DisplayName: "New Name"})
	}()
	waitClosed(t, entered, "group rename")
	portal.Delete()
	br.GetPortalByGUID(guid)
	release()
	waitClosed(t, done, "group sync")
	if row := br.DB.Portal.GetByGUID(guid); row == nil || row.MXID != "" || row.Name != "" {
		t.Fatalf("rename overwrote the replacement portal: %+v", row)
	}
	if hs.count(on("state", "m.bridge"), isPut) != 0 {
		t.Fatal("published bridge info after deletion")
	}
}

func TestContactSyncKeepsConcurrentEdit(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t)
	puppet := seedPuppet(br, "+15559400010", "Old Name", id.ContentURI{})
	entered, release := hs.gate(func(r hsRequest) bool { return on("profile", "displayname")(r) && isPut(r) })
	var updates sync.WaitGroup
	updates.Go(func() { puppet.SyncWithContact(&imessage.Contact{FirstName: "Contact"}) })
	waitClosed(t, entered, "contact name update")
	updates.Go(func() {
		if err := puppet.EditProfile(ProfileOverride{Displayname: "Edited"}); err != nil {
			t.Error(err)
		}
	})
	release()
	updates.Wait()
	if row := br.DB.Puppet.Get(puppet.ID); row == nil || row.Displayname != "Edited" || !row.NameOverridden {
		t.Fatalf("expected the explicit edit to survive contact sync, got %+v", row)
	}
}
