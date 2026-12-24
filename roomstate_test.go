package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

const room = id.RoomID("!room:example.com")

var (
	privateAPI  = imessage.Capabilities{Known: true, PrivateAPI: true}
	customEmoji = imessage.Capabilities{Known: true, PrivateAPI: true, CustomEmojiTapbacks: true}
	noPrivate   = imessage.Capabilities{Known: true}
)

func TestBridgeInfo(t *testing.T) {
	t.Parallel()
	cases := []struct {
		guid, service     string // service is noted from an incoming message
		protocol, display string
		roomType, chanSvc string
	}{
		{guid: "iMessage;-;+15550001", protocol: "imessagego", display: "iMessage", roomType: "dm", chanSvc: "iMessage"},
		{guid: "iMessage;+;chat123", protocol: "imessagego", display: "iMessage", chanSvc: "iMessage"},
		{guid: "any;-;+15550001", protocol: "imessagego", display: "iMessage", roomType: "dm", chanSvc: "iMessage"},
		{guid: "any;-;+15550001", service: "RCS", protocol: "imessage-sms", display: "iMessage (RCS)", roomType: "dm", chanSvc: "RCS"},
		{guid: "any;-;+15550001", service: "SMS", protocol: "imessage-sms", display: "iMessage (SMS)", roomType: "dm", chanSvc: "SMS"},
	}
	for _, tc := range cases {
		t.Run(tc.guid+" "+tc.service, func(t *testing.T) {
			br, _, hs := newTestBridge(t)
			portal := seedPortal(t, br, tc.guid, room)
			if tc.service != "" {
				portal.noteMessageService(tc.service)
			}
			if !portal.updateBridgeInfo() {
				t.Fatal("expected the bridge info update to succeed")
			}
			info := hs.state(room, "m.bridge", portal.getBridgeInfoStateKey())
			protocol, _ := info["protocol"].(map[string]any)
			channel, _ := info["channel"].(map[string]any)
			if protocol["id"] != tc.protocol || protocol["displayname"] != tc.display || channel["fi.mau.imessage.service"] != tc.chanSvc {
				t.Fatalf("unexpected bridge info: %v", info)
			}
			for _, key := range []string{"com.beeper.room_type", "com.beeper.room_type.v2"} {
				// Group rooms leave the key out rather than sending "".
				if got, present := info[key]; present != (tc.roomType != "") || (present && got != tc.roomType) {
					t.Fatalf("%s = %v (present %v), want %q", key, got, present, tc.roomType)
				}
			}
			if hs.state(room, "uk.half-shot.bridge", portal.getBridgeInfoStateKey()) == nil {
				t.Fatal("expected uk.half-shot.bridge to be set")
			}
		})
	}
}

// The bridge bot is marked as a service member so clients don't count it as
// a participant: in new rooms' initial state, and in existing rooms by the
// main intent (unencrypted DMs) or the bot (encrypted DMs).
func TestFunctionalMembers(t *testing.T) {
	t.Parallel()
	for _, guid := range []string{"iMessage;-;+15550001", "iMessage;+;chat123"} {
		br, _, _ := newTestBridge(t)
		req, _ := br.GetPortalByGUID(guid).getRoomCreateContent()
		var found *event.Event
		for _, evt := range req.InitialState {
			if evt.Type == StateElementFunctionalMembers {
				found = evt
			}
		}
		if found == nil {
			t.Fatalf("%s: expected functional members in the initial state", guid)
		}
		content, _ := found.Content.Parsed.(*ElementFunctionalMembersContent)
		if found.StateKey == nil || *found.StateKey != "" || content == nil || len(content.ServiceMembers) != 1 || content.ServiceMembers[0] != hsBot {
			t.Fatalf("%s: expected the bot as the only service member in the initial state, got %+v", guid, found)
		}
	}
	for _, encrypted := range []bool{false, true} {
		br, im, hs := newTestBridge(t)
		im.setCaps(customEmoji)
		portal := seedPortal(t, br, "iMessage;-;+15550001", room)
		portal.Encrypted = encrypted
		if !portal.updateBridgeInfo() {
			t.Fatal("expected the bridge info update to succeed")
		}
		want := portal.MainIntent().UserID
		if encrypted {
			want = hsBot
		}
		sent := hs.log(on("state", "io.element.functional_members"), succeeded)
		if len(sent) != 1 || sent[0].Actor != want {
			t.Fatalf("encrypted=%v: expected functional members sent by %s, got %+v", encrypted, want, sent)
		}
		if members := hs.state(room, "io.element.functional_members", "")["service_members"]; len(members.([]any)) != 1 || members.([]any)[0] != string(hsBot) {
			t.Fatalf("unexpected functional members %v", members)
		}
		// Room features in an unencrypted DM come from the DM puppet too, so
		// the bot isn't forced into the room (0bb65a1).
		portal.UpdateRoomFeatures()
		features := hs.log(on("state", "com.beeper.room_features"), succeeded)
		if len(features) == 0 {
			t.Fatalf("encrypted=%v: expected room features to be written", encrypted)
		}
		for _, req := range features {
			if req.Actor != want {
				t.Fatalf("encrypted=%v: expected room features sent by %s, got %s", encrypted, want, req.Actor)
			}
		}
	}
}

// StartupSync keeps the old bridge info version when an update fails, so a
// room that missed its markers is retried on the next start.
func TestUpdateBridgeInfoReportsFailedStateWrites(t *testing.T) {
	t.Parallel()
	// The DM's Sync renames the room from its puppet in the background while
	// StartupSync reads the name for the bridge info (#42).
	for _, guid := range []string{"iMessage;+;chat1", "iMessage;-;+15550001"} {
		for _, typ := range []string{"m.bridge", "uk.half-shot.bridge", "io.element.functional_members"} {
			br, _, hs := newTestBridge(t)
			unfail := hs.fail(on("state", typ), http.StatusInternalServerError, "M_UNKNOWN")
			if seedPortal(t, br, guid, room).updateBridgeInfo() {
				t.Fatalf("%s: expected a failed %s write to be reported", guid, typ)
			}
			// The version is only recorded once every room succeeded (0fd3aed,
			// PR #30 review).
			setJoined(hs, room, testUser, map[string]any{"membership": "join"})
			br.StartupSync()
			if v := br.DB.KV.Get(database.KVBridgeInfoVersion); v == database.ExpectedBridgeInfoVersion {
				t.Fatalf("%s: %s: expected the bridge info version left for a retry, got %q", guid, typ, v)
			}
			unfail()
			br.StartupSync()
			if v := br.DB.KV.Get(database.KVBridgeInfoVersion); v != database.ExpectedBridgeInfoVersion {
				t.Fatalf("%s: %s: expected the bridge info version recorded after a clean retry, got %q", guid, typ, v)
			}
		}
	}
}

func TestShouldSetDMRoomMetadata(t *testing.T) {
	t.Parallel()
	cases := []struct {
		guid      string
		encrypted bool
		mode      config.PrivateChatPortalMetaMode
		want      bool
	}{
		{"iMessage;-;+15550001", true, config.PrivateChatPortalMetaNever, false},
		{"iMessage;-;+15550001", false, config.PrivateChatPortalMetaNever, false},
		{"iMessage;-;+15550001", true, config.PrivateChatPortalMetaDefault, true},
		{"iMessage;-;+15550001", false, config.PrivateChatPortalMetaDefault, false},
		{"iMessage;-;+15550001", false, config.PrivateChatPortalMetaAlways, true},
		{"iMessage;+;chat123", true, config.PrivateChatPortalMetaNever, true},
	}
	br, _, _ := newTestBridge(t)
	for _, tc := range cases {
		portal := br.GetPortalByGUID(tc.guid)
		portal.Encrypted = tc.encrypted
		br.Config.Bridge.PrivateChatPortalMeta = tc.mode
		if got := portal.shouldSetDMRoomMetadata(); got != tc.want {
			t.Errorf("%+v: got %v", tc, got)
		}
	}
}

func TestGroupPowerLevels(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	levels := func(pl *event.PowerLevelsEventContent) [3]int {
		return [3]int{pl.Invite(), pl.Kick(), pl.GetUserLevel(testUser)}
	}
	moderated, locked := [3]int{50, 50, 50}, [3]int{99, 99, 0}
	if got := levels(br.GetPortalByGUID("iMessage;+;chat123").GetBasePowerLevels()); got != moderated {
		t.Fatalf("iMessage group with the private API: got %v, want %v", got, moderated)
	}
	if got := levels(br.GetPortalByGUID("SMS;+;chat456").GetBasePowerLevels()); got != locked {
		t.Fatalf("SMS group: got %v, want %v", got, locked)
	}
	im.setCaps(noPrivate)
	if got := levels(br.GetPortalByGUID("iMessage;+;chat789").GetBasePowerLevels()); got != locked {
		t.Fatalf("iMessage group without the private API: got %v, want %v", got, locked)
	}
	im.setCaps(privateAPI)

	// A unified any;+; group stays locked until a message confirms it's
	// iMessage, and then its room's power levels are updated at once.
	hs.setState(room, "m.room.power_levels", "", map[string]any{"invite": 99, "kick": 99, "users": map[string]int{string(hsBot): 100}})
	anyGroup := seedPortal(t, br, "any;+;chat555", room)
	if got := levels(anyGroup.GetBasePowerLevels()); got != locked {
		t.Fatalf("unconfirmed any;+; group: got %v, want %v", got, locked)
	}
	anyGroup.noteMessageService("SMS")
	if anyGroup.canManageGroup() {
		t.Fatal("expected an SMS any;+; group not to allow group admin")
	}
	anyGroup.noteMessageService("iMessage")
	pl := hs.state(room, "m.room.power_levels", "")
	if pl["invite"] != float64(50) || pl["kick"] != float64(50) || pl["users"].(map[string]any)[string(testUser)] != float64(50) {
		t.Fatalf("expected the room's power levels to allow invites and kicks, got %v", pl)
	}
}

func TestNewRoomFeatures(t *testing.T) {
	t.Parallel()
	const on, off = supported, unsupported
	cases := []struct {
		name                     string
		caps                     imessage.Capabilities
		service                  string
		reply, reaction, caption supportLevel
		signals, classicOnly     bool
	}{
		{"iMessage with custom emoji", customEmoji, "iMessage", on, on, on, true, false},
		{"unified any;-; chat", customEmoji, "any", on, on, on, true, false},
		{"iMessage without custom emoji", privateAPI, "iMessage", on, on, on, true, true},
		{"RCS keeps receipts and typing", customEmoji, "RCS", off, on, off, true, true},
		{"SMS is conservative", customEmoji, "SMS", off, on, off, false, true},
		{"no private API", noPrivate, "iMessage", off, off, on, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newRoomFeatures(tc.caps, tc.service)
			if f.Reply != tc.reply || f.Edit != tc.reply || f.Delete != tc.reply || f.Reaction != tc.reaction {
				t.Errorf("reply/edit/delete/reaction = %d/%d/%d/%d, want %d/%d", f.Reply, f.Edit, f.Delete, f.Reaction, tc.reply, tc.reaction)
			}
			if f.File["m.image"].Caption != tc.caption {
				t.Errorf("caption = %d, want %d", f.File["m.image"].Caption, tc.caption)
			}
			if f.ReadReceipts != tc.signals || f.TypingNotifications != tc.signals {
				t.Errorf("receipts/typing = %v/%v, want %v", f.ReadReceipts, f.TypingNotifications, tc.signals)
			}
			if got := len(f.AllowedReactions) == len(imessage.ClassicTapbacks); got != tc.classicOnly {
				t.Errorf("allowed_reactions = %v, classicOnly want %v", f.AllowedReactions, tc.classicOnly)
			}
			if f.ReactionCount != 1 || f.CustomEmojiReactions {
				t.Errorf("reaction_count/custom_emoji_reactions = %d/%v", f.ReactionCount, f.CustomEmojiReactions)
			}
			raw, err := json.Marshal(f)
			if err != nil {
				t.Fatal(err)
			}
			if strings.Contains(string(raw), "allowed_reactions") == !tc.classicOnly {
				t.Errorf("allowed_reactions omitempty mismatch: %s", raw)
			}
		})
	}
	if newRoomFeatures(customEmoji, "iMessage").ID == newRoomFeatures(privateAPI, "iMessage").ID {
		t.Fatal("feature ID must change when features change")
	}
}

// featureWrites returns the state keys and edit levels of the room feature
// writes since the last call.
type featureLog struct {
	hs   *fakeHS
	seen int
}

func (l *featureLog) take() (keys []string, edits []any) {
	all := l.hs.log(on("state", "com.beeper.room_features"))
	for _, req := range all[l.seen:] {
		keys = append(keys, req.Key)
		edits = append(edits, req.JSON()["edit"])
	}
	l.seen = len(all)
	return keys, edits
}

func newRoomFeaturesBridge(t *testing.T, caps imessage.Capabilities) (*IMBridge, *fakeIM, *fakeHS, *Portal, *featureLog) {
	br, im, hs := newTestBridge(t)
	im.setCaps(caps)
	portal := seedPortal(t, br, "iMessage;+;chat1", room)
	return br, im, hs, portal, &featureLog{hs: hs}
}

func TestRoomFeaturesPublishCacheAndRepublish(t *testing.T) {
	t.Parallel()
	br, im, _, portal, writes := newRoomFeaturesBridge(t, imessage.Capabilities{})
	key := portal.getBridgeInfoStateKey()

	br.OnCapabilitiesChanged()
	if keys, _ := writes.take(); len(keys) != 0 {
		t.Fatalf("unknown capabilities must not publish, got %q", keys)
	}
	im.setCaps(customEmoji)
	br.OnCapabilitiesChanged()
	if keys, edits := writes.take(); len(keys) != 2 || keys[0] != key || keys[1] != "" || edits[0] != float64(supported) {
		t.Fatalf("expected features under the bridge info and empty keys, got %q %v", keys, edits)
	}
	br.OnCapabilitiesChanged()
	if keys, _ := writes.take(); len(keys) != 0 {
		t.Fatalf("unchanged features must be cached, got %q", keys)
	}
	im.setCaps(noPrivate)
	portal.UpdateRoomFeatures()
	if keys, edits := writes.take(); len(keys) != 2 || edits[0] != float64(unsupported) {
		t.Fatalf("expected a republish after losing the private API, got %q %v", keys, edits)
	}
	// Re-identifying the chat moves the m.bridge state key; the unchanged
	// features must still be written under the new key.
	portal.GUID = "iMessage;+;chat2"
	portal.Identifier = imessage.ParseIdentifier(portal.GUID)
	portal.UpdateRoomFeatures()
	if keys, _ := writes.take(); len(keys) != 2 || keys[0] != portal.getBridgeInfoStateKey() {
		t.Fatalf("expected a republish under the new state key, got %q", keys)
	}
}

func TestRoomFeaturesFollowEffectiveService(t *testing.T) {
	t.Parallel()
	br, im, _ := newTestBridge(t)
	im.setCaps(customEmoji)
	portal := br.GetPortalByGUID("any;-;+15551234567")
	if f := portal.getRoomFeatures(); f.Reply != supported || f.AllowedReactions != nil {
		t.Fatalf("an unresolved any;-; chat should get iMessage features, got %+v", f)
	}
	portal.noteMessageService("SMS")
	if f := portal.getRoomFeatures(); f.Reply != unsupported || f.ReadReceipts {
		t.Fatalf("an any;-; chat resolved to SMS should get SMS features, got %+v", f)
	}
	im.setCaps(imessage.Capabilities{})
	if f := portal.getRoomFeatures(); f != nil {
		t.Fatalf("unknown capabilities must not produce features, got %+v", f)
	}
}

func TestCacheInitialRoomFeatures(t *testing.T) {
	t.Parallel()
	// Capabilities became known while createRoom was in flight.
	_, _, _, portal, writes := newRoomFeaturesBridge(t, customEmoji)
	portal.cacheInitialRoomFeatures(portal.getBridgeInfoStateKey(), nil)
	if keys, _ := writes.take(); len(keys) != 2 {
		t.Fatalf("expected features to be written after createRoom without them, got %q", keys)
	}
	// A real createRoom caches what it sent, so the features aren't written
	// again straight after (15c5f07, PR #36 review).
	br, im, hs := newTestBridge(t)
	im.setCaps(customEmoji)
	created := br.GetPortalByGUID("iMessage;-;+15558889999")
	if err := created.CreateMatrixRoom(nil, nil); err != nil {
		t.Fatal(err)
	}
	br.background.Wait()
	for _, key := range []string{created.getBridgeInfoStateKey(), ""} {
		if hs.state(created.MXID, "com.beeper.room_features", key) == nil {
			t.Fatalf("expected createRoom to carry the features at state key %q", key)
		}
	}
	if n := hs.count(on("state", "com.beeper.room_features")); n != 0 {
		t.Fatalf("expected the features sent with createRoom to be cached, got %d writes", n)
	}
}

func TestRoomFeaturesCoalescedRefreshConverges(t *testing.T) {
	t.Parallel()
	br, im, hs, _, writes := newRoomFeaturesBridge(t, noPrivate)
	entered, release := hs.gate(on("state", "com.beeper.room_features"))
	done := make(chan struct{})
	go func() { defer close(done); br.OnCapabilitiesChanged() }()
	<-entered
	im.setCaps(customEmoji)
	br.OnCapabilitiesChanged() // coalesces into the running refresh
	release()
	waitClosed(t, done, "the refresh")
	if _, edits := writes.take(); edits[len(edits)-1] != float64(supported) {
		t.Fatalf("the last write must reflect the latest capabilities, got %v", edits)
	}
}

func TestRoomFeaturesWritesEveryKeyAndRetriesFailures(t *testing.T) {
	t.Parallel()
	_, _, hs, portal, writes := newRoomFeaturesBridge(t, customEmoji)
	bridgeKey := portal.getBridgeInfoStateKey()
	unfail := hs.fail(func(r hsRequest) bool { return on("state", "com.beeper.room_features")(r) && r.Key == bridgeKey }, http.StatusInternalServerError, "M_UNKNOWN")
	// The empty key Beeper Android reads is written even if the other fails.
	portal.UpdateRoomFeatures()
	if keys, _ := writes.take(); len(keys) != 2 || keys[0] != bridgeKey || keys[1] != "" {
		t.Fatalf("expected attempts under both keys, got %q", keys)
	}
	unfail()
	portal.UpdateRoomFeatures()
	if keys, _ := writes.take(); len(keys) != 2 {
		t.Fatalf("expected a retry of both keys after a partial failure, got %q", keys)
	}
}

// syncFixture seeds DM and group portals whose rooms already hold the user,
// the bot and the chats' puppets, as a previous run left them.
type syncFixture struct {
	br      *IMBridge
	im      *fakeIM
	hs      *fakeHS
	dms     []id.RoomID
	groups  []id.RoomID
	portals []*Portal
}

func newSyncFixture(t *testing.T, opts ...func(*config.Config)) *syncFixture {
	t.Helper()
	br, im, hs := newTestBridge(t, opts...)
	f := &syncFixture{br: br, im: im, hs: hs}
	joined := map[string]any{"membership": "join"}
	for i, handle := range []string{"+15550000001", "+15550000002"} {
		roomID := id.RoomID(fmt.Sprintf("!dm%d:example.com", i))
		f.portals = append(f.portals, seedPortal(t, br, "iMessage;-;"+handle, roomID))
		setJoined(hs, roomID, br.FormatPuppetMXID(handle), joined)
		setJoined(hs, roomID, testUser, joined)
		f.dms = append(f.dms, roomID)
	}
	for i, members := range [][]string{{"+15550000011", "+15550000012"}, {"+15550000021", "+15550000022"}} {
		roomID := id.RoomID(fmt.Sprintf("!group%d:example.com", i))
		guid := fmt.Sprintf("iMessage;+;chat%d", i)
		f.portals = append(f.portals, seedPortal(t, br, guid, roomID))
		im.mu.Lock()
		im.chatInfo[guid] = &imessage.ChatInfo{Identifier: imessage.ParseIdentifier(guid), Members: members}
		im.mu.Unlock()
		setJoined(hs, roomID, hsBot, joined)
		setJoined(hs, roomID, testUser, joined)
		for _, member := range members {
			setJoined(hs, roomID, br.FormatPuppetMXID(member), joined)
		}
		f.groups = append(f.groups, roomID)
	}
	return f
}

// invites returns the invites of the user sent to roomID (any room if empty).
func (f *syncFixture) invites(roomID id.RoomID) int {
	return f.hs.count(func(r hsRequest) bool {
		if roomID != "" && r.Room != roomID {
			return false
		}
		if r.Route == "invite" {
			return r.JSON()["user_id"] == string(testUser)
		}
		return on("state", "m.room.member")(r) && isPut(r) && r.Key == string(testUser) && r.JSON()["membership"] == "invite"
	})
}

// liveMembership feeds a member event through the same state store update
// the appservice transaction handler applies.
func (f *syncFixture) liveMembership(roomID id.RoomID, user id.UserID, membership event.Membership) {
	f.hs.setState(roomID, "m.room.member", string(user), map[string]any{"membership": membership})
	key := string(user)
	mautrix.UpdateStateStore(f.br.AS.StateStore, &event.Event{
		Type: event.StateMember, RoomID: roomID, StateKey: &key,
		Content: event.Content{Parsed: &event.MemberEventContent{Membership: membership}},
	})
}

// Rooms the user is already in get no invite on startup or periodic sync:
// hungryserv answers each one with a 403.
func TestSyncSkipsInviteWhenJoined(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.br.StartupSync()
	if n := f.invites(""); n != 0 {
		t.Fatalf("expected no invites on startup, got %d", n)
	}
	f.br.periodicSyncOnce()
	if n := f.invites(""); n != 0 {
		t.Fatalf("expected no invites on periodic sync, got %d", n)
	}
	if n := f.br.DB.Portal.Count(); n != len(f.portals) {
		t.Fatalf("expected every portal kept, got %d", n)
	}
}

// A user who was invited but hasn't joined is invited again and joined by
// the double puppet.
func TestSyncInvitesAndJoinsInvitedUser(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	loginDoublePuppet(t, f.br, f.hs, "dp-token")
	roomID := f.groups[0]
	f.liveMembership(roomID, testUser, event.MembershipInvite)
	f.br.GetPortalByMXID(roomID).Sync(false)
	if n := f.invites(roomID); n != 1 {
		t.Fatalf("expected the invited user invited again, got %d invites", n)
	}
	if got := f.hs.state(roomID, "m.room.member", string(testUser))["membership"]; got != "join" {
		t.Fatalf("expected the double puppet to join, got membership %v", got)
	}
}

// Another real user in the room keeps the portal, and the missing primary
// user is still invited.
func TestStartupSyncInvitesMissingUserBesideOtherUser(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	roomID := f.groups[1]
	setJoined(f.hs, roomID, "@other:example.com", map[string]any{"membership": "join"})
	f.hs.setState(roomID, "m.room.member", string(testUser), map[string]any{"membership": "leave"})
	f.br.StartupSync()
	if n, total := f.invites(roomID), f.invites(""); n != 1 || total != 1 {
		t.Fatalf("expected one invite to %s only, got %d of %d", roomID, n, total)
	}
	if f.br.GetPortalByMXID(roomID) == nil {
		t.Fatal("expected the portal kept")
	}
}

// A leave the bridge saw live clears the state store, so the next periodic
// sync invites the user back.
func TestPeriodicSyncReinvitesAfterLeave(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.br.StartupSync()
	roomID := f.dms[1]
	f.liveMembership(roomID, testUser, event.MembershipLeave)
	f.br.periodicSyncOnce()
	if n, total := f.invites(roomID), f.invites(""); n != 1 || total != 1 {
		t.Fatalf("expected one re-invite to %s only, got %d of %d", roomID, n, total)
	}
}

// CleanupIfEmpty keeps a portal on an ordinary error and deletes it when the
// homeserver says the bridge can't see the room any more.
func TestStartupSyncCleanupErrors(t *testing.T) {
	t.Parallel()
	cases := []struct {
		status      int
		errcode     string
		wantDeleted bool
	}{
		{http.StatusInternalServerError, "M_UNKNOWN", false},
		{http.StatusForbidden, "M_FORBIDDEN", true},
	}
	for _, tc := range cases {
		t.Run(tc.errcode, func(t *testing.T) {
			f := newSyncFixture(t)
			roomID := f.groups[0]
			// A join cached by an earlier run, but the user left meanwhile.
			f.br.StateStore.SetMembership(roomID, testUser, event.MembershipJoin)
			f.hs.setState(roomID, "m.room.member", string(testUser), map[string]any{"membership": "leave"})
			f.hs.failOnce(func(r hsRequest) bool { return on("joined_members")(r) && r.Room == roomID }, tc.status, tc.errcode)
			f.br.StartupSync()
			deleted := f.br.DB.Portal.GetByMXID(roomID) == nil
			if deleted != tc.wantDeleted {
				t.Fatalf("deleted = %v, want %v", deleted, tc.wantDeleted)
			}
			if n := f.br.DB.Portal.Count(); n != len(f.portals)-boolToInt(tc.wantDeleted) {
				t.Fatalf("expected only %s affected, %d portals left", roomID, n)
			}
			// A kept portal can't trust the stale cached join.
			if n := f.invites(roomID); n != 1-boolToInt(tc.wantDeleted) {
				t.Fatalf("expected %d invites to %s, got %d", 1-boolToInt(tc.wantDeleted), roomID, n)
			}
		})
	}
}

func boolToInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

// The sync command ignores cached memberships, so it re-invites a user who
// left a room while the bridge wasn't watching.
func TestSyncCommandIgnoresCachedJoin(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.br.StartupSync()
	roomID := f.dms[0]
	// The leave never reached the bridge, so the cache still says joined.
	f.hs.setState(roomID, "m.room.member", string(testUser), map[string]any{"membership": "leave"})
	f.br.periodicSyncOnce()
	if n := f.invites(""); n != 0 {
		t.Fatalf("expected periodic sync to trust the cache, got %d invites", n)
	}
	ce := &WrappedCommandEvent{
		Event:  &commands.Event{Bot: f.br.Bot, Bridge: &f.br.Bridge, RoomID: "!mgmt:example.com", ZLog: f.br.ZLog, Log: f.br.Log},
		Bridge: f.br,
	}
	fnSync(ce)
	waitUntil(t, func() bool { return !f.br.syncInProgress.Load() }, "the sync command")
	if n := f.invites(roomID); n != 1 {
		t.Fatalf("expected the sync command to re-invite the user, got %d invites", n)
	}
}
