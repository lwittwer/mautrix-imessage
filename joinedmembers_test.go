package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

const groupMember = "+15550000011" // in the first group of the sync fixture

// memberCacheFixture is a sync fixture whose bridge has started up, so every
// group's members have been fetched, and which receives appservice transactions.
type memberCacheFixture struct {
	*syncFixture
	txns int
}

func newMemberCacheFixture(t *testing.T) *memberCacheFixture {
	t.Helper()
	f := &memberCacheFixture{syncFixture: newSyncFixture(t)}
	f.withContacts()
	f.br.AS.Registration.ServerToken = "hs-token"
	f.br.EventProcessor = appservice.NewEventProcessor(f.br.AS)
	f.br.EventProcessor.ExecMode = appservice.Sync // the default config
	f.br.EventProcessor.PrependHandler(event.StateMember, f.br.forgetChangedMembers)
	f.br.EventProcessor.Start()
	t.Cleanup(f.br.EventProcessor.Stop)
	f.startup()
	// The startup sync changed names, so settle before counting.
	f.br.periodicSyncOnce()
	f.br.periodicSyncOnce()
	return f
}

// cycle runs one hourly sync and returns how many member lists it fetched.
func (f *memberCacheFixture) cycle() int {
	before := f.hs.count(on("joined_members"))
	f.br.periodicSyncOnce()
	return f.hs.count(on("joined_members")) - before
}

func (f *memberCacheFixture) membership(roomID id.RoomID, user id.UserID) any {
	return f.hs.state(roomID, "m.room.member", string(user))["membership"]
}

// deliver sends the user's current member state to the bridge in an appservice
// transaction, as the homeserver does.
func (f *memberCacheFixture) deliver(t *testing.T, roomID id.RoomID, user id.UserID) {
	t.Helper()
	f.txns++
	body, err := json.Marshal(map[string]any{"events": []map[string]any{{
		"type": "m.room.member", "room_id": roomID, "sender": user, "state_key": user,
		"event_id": fmt.Sprintf("$member%d", f.txns), "content": f.hs.state(roomID, "m.room.member", string(user)),
	}}})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPut, fmt.Sprintf("/_matrix/app/v1/transactions/txn%d", f.txns), strings.NewReader(string(body)))
	req.Header.Set("Authorization", "Bearer hs-token")
	resp := httptest.NewRecorder()
	f.br.AS.Router.ServeHTTP(resp, req)
	if resp.Code != http.StatusOK {
		t.Fatalf("transaction failed: %d %s", resp.Code, resp.Body)
	}
}

// deliverAndForget also waits until the event has reached the cache.
func (f *memberCacheFixture) deliverAndForget(t *testing.T, roomID id.RoomID, user id.UserID) {
	t.Helper()
	f.deliver(t, roomID, user)
	waitUntil(t, func() bool {
		f.br.joinedMembers.mu.Lock()
		defer f.br.joinedMembers.mu.Unlock()
		return f.br.joinedMembers.rooms[roomID] == nil
	}, "the member event")
}

func (f *memberCacheFixture) setMembership(roomID id.RoomID, user id.UserID, membership string) {
	setJoined(f.hs, roomID, user, map[string]any{"membership": membership})
}

// Init registers the handler that the fixture registers by hand. This isn't
// parallel: Init may change the SQLite driver, which every test shares.
func TestInitForgetsMembersOnEvent(t *testing.T) {
	br, _, _ := newTestBridge(t, func(cfg *config.Config) {
		cfg.IMessage.BlueBubblesURL = "http://127.0.0.1:1"
		cfg.IMessage.BlueBubblesPassword = "password"
	})
	br.Bridge.DB = br.DB.Database
	br.EventProcessor = appservice.NewEventProcessor(br.AS)
	br.EventProcessor.ExecMode = appservice.Sync
	br.Init()
	br.joinedMembers.rooms = map[id.RoomID]*cachedMembers{room: {fetchedAt: time.Now()}}
	br.EventProcessor.Dispatch(&event.Event{Type: event.StateMember, RoomID: room})
	if _, ok := br.joinedMembers.get(room); ok {
		t.Fatal("expected the member event to drop the cached list")
	}
}

func TestPeriodicSyncReusesJoinedMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	for range 3 {
		if n := f.cycle(); n != 0 {
			t.Fatalf("expected no member fetches for unchanged groups, got %d", n)
		}
	}
	f.br.OnWebsocketConnect()
	if n := f.cycle(); n != len(f.groups) {
		t.Fatalf("expected one fetch per group after a reconnect, got %d", n)
	}
	f.br.joinedMembers.mu.Lock()
	for _, entry := range f.br.joinedMembers.rooms {
		entry.fetchedAt = entry.fetchedAt.Add(-joinedMembersMaxAge)
	}
	f.br.joinedMembers.mu.Unlock()
	if n := f.cycle(); n != len(f.groups) {
		t.Fatalf("expected one fetch per group once the lists are too old, got %d", n)
	}
	if n := f.cycle(); n != 0 {
		t.Fatalf("expected the new lists reused, got %d fetches", n)
	}
}

// Changes the homeserver tells the bridge about are repaired by the next
// sync, at the cost of fetching only the changed room.
func TestPeriodicSyncSeesLiveMembership(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	roomID := f.groups[0]

	ghost := f.br.FormatPuppetMXID(groupMember)
	f.setMembership(roomID, ghost, "leave")
	f.deliverAndForget(t, roomID, ghost)
	f.br.periodicSyncOnce()
	if got := f.membership(roomID, ghost); got != "join" {
		t.Fatalf("expected the ghost that left re-joined, got %v", got)
	}

	f.br.periodicSyncOnce() // caches the list that has the ghost back
	extra := f.br.FormatPuppetMXID("+15550000099")
	f.setMembership(roomID, extra, "join")
	f.deliverAndForget(t, roomID, extra)
	other := f.joinedMembersGets(f.groups[1])
	f.br.periodicSyncOnce()
	if got := f.membership(roomID, extra); got != "leave" {
		t.Fatalf("expected the unexpected member kicked, got %v", got)
	}
	if n := f.joinedMembersGets(f.groups[1]); n != other {
		t.Fatalf("expected the unchanged group left alone, got %d fetches", n-other)
	}
}

// A member iMessage says left is taken off the cached list too, so the next
// sync doesn't kick a ghost that is already gone.
func TestMemberRemovalForgetsMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	const guid = "iMessage;+;chat0"
	f.im.mu.Lock()
	f.im.chatInfo[guid].Members = []string{"+15550000012"}
	f.im.mu.Unlock()
	f.br.GetPortalByMXID(f.groups[0]).HandleiMessage(&imessage.MemberChange{
		MessageHeader: imessage.MessageHeader{GUID: "remove-1", ChatGUID: guid, Sender: friendID, Service: "iMessage", Time: time.Now()},
		Member:        imessage.Identifier{LocalID: groupMember, Service: "iMessage"},
		Action:        imessage.MemberRemoved,
	})
	if got := f.membership(f.groups[0], f.br.FormatPuppetMXID(groupMember)); got != "leave" {
		t.Fatalf("expected the member to leave, got %v", got)
	}
	f.br.periodicSyncOnce()
	if n := f.hs.count(on("kick")); n != 0 {
		t.Fatalf("expected no kicks, got %d", n)
	}
}

// iMessage reporting a participant change is always checked against the room's
// current members.
func TestChatChangeFetchesMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	const guid = "iMessage;+;chat0"
	extra := f.br.FormatPuppetMXID("+15550000099")
	f.setMembership(f.groups[0], extra, "join") // never delivered
	chat, err := f.im.GetChatInfo(guid)
	if err != nil {
		t.Fatal(err)
	}
	f.br.IMHandler.HandleChat(chat)
	if got := f.membership(f.groups[0], extra); got != "leave" {
		t.Fatalf("expected the unexpected member kicked, got %v", got)
	}
}

// A ghost that left unnoticed can't send. The failure makes the next sync
// re-join it rather than waiting for the cached list to get old.
func TestForbiddenSendForgetsMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	roomID, ghost := f.groups[0], f.br.FormatPuppetMXID(groupMember)
	f.setMembership(roomID, ghost, "leave") // never delivered
	f.hs.failOnce(on("send"), http.StatusForbidden, "M_FORBIDDEN")
	f.br.GetPortalByMXID(roomID).HandleiMessage(incomingText("iMessage;+;chat0", "text-1", groupMember, "hello"))
	f.br.periodicSyncOnce()
	if got := f.membership(roomID, ghost); got != "join" {
		t.Fatalf("expected the ghost re-joined, got %v", got)
	}
}

// Events delivered out of order leave the state store wrong, but the next sync
// still fetches the real list.
func TestOutOfOrderMemberEventHeals(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	roomID := f.groups[0]
	f.setMembership(roomID, testUser, "leave")
	f.deliverAndForget(t, roomID, testUser)
	f.setMembership(roomID, testUser, "join") // its event came first
	f.br.periodicSyncOnce()
	if !f.br.StateStore.IsInRoom(roomID, testUser) {
		t.Fatal("expected the user's real membership stored")
	}
}

// A cached list that disagrees with the iMessage chat, such as from a partial
// response, lasts one sync and removes nobody who belongs in the room.
func TestWrongCachedListLastsOneSync(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	roomID, gone := f.groups[0], f.br.FormatPuppetMXID("+15550000099")
	for name, joined := range map[string]map[id.UserID]mautrix.JoinedMember{
		"empty":   nil,
		"partial": {hsBot: {}, f.br.FormatPuppetMXID(groupMember): {}},
		"extra":   {hsBot: {}, testUser: {}, f.br.FormatPuppetMXID(groupMember): {}, f.br.FormatPuppetMXID("+15550000012"): {}, gone: {}},
	} {
		f.br.joinedMembers.mu.Lock()
		f.br.joinedMembers.rooms[roomID] = &cachedMembers{joined: joined, fetchedAt: time.Now()}
		f.br.joinedMembers.mu.Unlock()
		f.br.periodicSyncOnce()
		for _, user := range []id.UserID{testUser, f.br.FormatPuppetMXID(groupMember), f.br.FormatPuppetMXID("+15550000012")} {
			if got := f.membership(roomID, user); got != "join" {
				t.Fatalf("%s: expected %s still joined, got %v", name, user, got)
			}
		}
		// Profile sync may already have replaced it with the real one.
		if cached, ok := f.br.joinedMembers.get(roomID); ok && len(cached) != 4 {
			t.Fatalf("%s: expected the wrong list forgotten, got %v", name, cached)
		}
	}
}

// The cache is keyed by room, so it stays right when a chat's GUID changes,
// and a room dropped by a merge is forgotten.
func TestReIDKeepsMembersByRoom(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	moved, retired := f.br.GetPortalByMXID(f.groups[0]), f.br.GetPortalByMXID(f.groups[1])
	const newGUID = "iMessage;+;moved"
	f.im.mu.Lock()
	info := *f.im.chatInfo[moved.GUID]
	info.Identifier = imessage.ParseIdentifier(newGUID)
	f.im.chatInfo[newGUID] = &info
	f.im.mu.Unlock()
	if !moved.reID(newGUID) {
		t.Fatal("expected the re-ID to succeed")
	}
	if n := f.cycle(); n != 0 {
		t.Fatalf("expected the moved room's list reused, got %d fetches", n)
	}
	if retired.reID(newGUID) {
		t.Fatal("expected the second portal merged into the first")
	}
	if _, ok := f.br.joinedMembers.get(f.groups[1]); ok {
		t.Fatal("expected the retired room's members forgotten")
	}
	if n := f.cycle(); n != 0 || f.membership(f.groups[0], testUser) != "join" {
		t.Fatalf("expected the kept room untouched, got %d fetches", n)
	}
}

func TestPeriodicSyncRenamesWithCachedMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	writes := func() int {
		return f.hs.count(on("state", "m.room.member"), isPut, func(r hsRequest) bool { return r.Room == f.groups[0] })
	}
	before := writes()
	f.im.setContact(groupMember, &imessage.Contact{FirstName: "Renamed"})
	f.br.periodicSyncOnce()
	if name := f.memberName(f.groups[0], groupMember); name != "Renamed" {
		t.Fatalf("expected the rename in the room, got %v", name)
	}
	f.br.periodicSyncOnce()
	if n := writes() - before; n != 1 {
		t.Fatalf("expected one member write for the rename, got %d", n)
	}
	if n := f.cycle(); n != 0 {
		t.Fatalf("expected the renamed list reused, got %d fetches", n)
	}
}

// A cached name that is older than the room's isn't written again.
func TestGroupProfileSyncSkipsCurrentState(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	puppet := f.br.GetPuppetByLocalID(groupMember)
	before := f.hs.count(isPut)
	f.br.syncGroupMemberProfile(f.groups[0], puppet, "old name", "")
	if n := f.hs.count(isPut) - before; n != 0 {
		t.Fatalf("expected no writes, got %d", n)
	}
	if _, ok := f.br.joinedMembers.get(f.groups[0]); ok {
		t.Fatal("expected the out of date list forgotten")
	}
}

func TestFailedMemberFetchIsRetried(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	f.br.OnWebsocketConnect()
	unfail := f.hs.fail(on("joined_members"), http.StatusInternalServerError, "M_UNKNOWN")
	f.br.periodicSyncOnce()
	unfail()
	if n := f.cycle(); n != len(f.groups) {
		t.Fatalf("expected every group fetched after the failure, got %d", n)
	}
	if n := f.cycle(); n != 0 {
		t.Fatalf("expected the lists reused, got %d fetches", n)
	}
}

func TestMissedLeaveHealsOnReconnect(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	ghost := f.br.FormatPuppetMXID(groupMember)
	f.setMembership(f.groups[0], ghost, "leave") // never delivered
	if n := f.cycle(); n != 0 {
		t.Fatalf("expected no fetches while disconnected, got %d", n)
	}
	if got := f.membership(f.groups[0], ghost); got != "leave" {
		t.Fatalf("expected the missed leave to go unnoticed, got %v", got)
	}
	f.br.OnWebsocketConnect()
	f.br.periodicSyncOnce()
	if got := f.membership(f.groups[0], ghost); got != "join" {
		t.Fatalf("expected the ghost re-joined after the reconnect, got %v", got)
	}
}

// A response that was already on its way when the membership changed is not
// cached, whether the bridge hears of the change by event or by reconnecting.
func TestOutdatedMemberResponseIsNotCached(t *testing.T) {
	t.Parallel()
	for _, missed := range []bool{false, true} {
		t.Run(fmt.Sprintf("missed=%t", missed), func(t *testing.T) {
			t.Parallel()
			f := newMemberCacheFixture(t)
			roomID, ghost := f.groups[0], f.br.FormatPuppetMXID(groupMember)
			f.br.joinedMembers.forget(roomID)
			// The homeserver has built its response, but not sent it.
			f.hs.afterOnce(on("joined_members"), func(hsRequest) {
				f.setMembership(roomID, ghost, "leave")
				if missed {
					f.br.OnWebsocketConnect()
				} else {
					f.deliverAndForget(t, roomID, ghost)
				}
			})
			joined, err := f.br.getJoinedMembers(f.br.Bot, roomID)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := joined[ghost]; !ok {
				t.Fatal("expected the response from before the leave")
			}
			f.br.periodicSyncOnce()
			if got := f.membership(roomID, ghost); got != "join" {
				t.Fatalf("expected the next sync to re-join the ghost, got %v", got)
			}
		})
	}
}

func TestSyncCommandFetchesMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	ghost := f.br.FormatPuppetMXID(groupMember)
	f.setMembership(f.groups[0], ghost, "leave") // never delivered
	fnSync(&WrappedCommandEvent{
		Event:  &commands.Event{Bot: f.br.Bot, Bridge: &f.br.Bridge, RoomID: "!mgmt:example.com", ZLog: f.br.ZLog, Log: f.br.Log},
		Bridge: f.br,
	})
	waitUntil(t, func() bool { return !f.br.syncInProgress.Load() }, "the sync command")
	if got := f.membership(f.groups[0], ghost); got != "join" {
		t.Fatalf("expected the sync command to re-join the ghost, got %v", got)
	}
}

// The user leaves unnoticed while the cache still lists them. Only the
// homeserver's answer decides, both when it says so and when it can't.
func TestCleanupIfEmptyIgnoresCachedMembers(t *testing.T) {
	t.Parallel()
	f := newMemberCacheFixture(t)
	roomID := f.groups[0]
	portal := f.br.GetPortalByMXID(roomID)

	// A cached list without the user must not delete the portal.
	f.br.joinedMembers.mu.Lock()
	f.br.joinedMembers.rooms[roomID] = &cachedMembers{fetchedAt: time.Now()}
	f.br.joinedMembers.mu.Unlock()
	f.hs.failOnce(on("joined_members"), http.StatusInternalServerError, "M_UNKNOWN")
	if deleted, _ := portal.CleanupIfEmpty(true); deleted {
		t.Fatal("expected the portal kept when the homeserver can't answer")
	}
	if deleted, joined := portal.CleanupIfEmpty(true); deleted || len(joined) == 0 {
		t.Fatal("expected the portal kept with its real members")
	}

	f.setMembership(roomID, testUser, "leave")
	if deleted, _ := portal.CleanupIfEmpty(true); !deleted {
		t.Fatal("expected the empty portal deleted")
	}
	if _, ok := f.br.joinedMembers.get(roomID); ok {
		t.Fatal("expected the deleted room's members dropped")
	}
}
