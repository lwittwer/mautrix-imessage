package main

import (
	"encoding/json"
	"strings"
	"testing"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

func TestUpdateDirectChatsDoesNotReloginWhenOnlyPutFails(t *testing.T) {
	// Hungryserv accepts the GET but rejects the PUT with M_UNKNOWN_TOKEN, so
	// the token is valid and a relogin would only churn the device's token.
	fake := &fakeDirectChatsServer{
		validTokens:      map[string]bool{"good-token": true},
		direct:           map[id.UserID][]id.RoomID{},
		rejectDirectPuts: true,
	}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	dm1 := br.FormatPuppetMXID("+15550001")

	user.UpdateDirectChats(map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}})

	if n := fake.logins.Load(); n != 0 {
		t.Fatalf("expected no relogin when only the m.direct PUT fails, got %d", n)
	}
	if len(fake.putTokens) != 1 || fake.putTokens[0] != "good-token" {
		t.Fatalf("expected exactly one PUT with the original token, got %v", fake.putTokens)
	}
	if intent := user.CustomIntent(); intent == nil || intent.AccessToken != "good-token" {
		t.Fatalf("expected the double puppet token to stay unchanged, got %+v", intent)
	}
}

// newRoomStateTestPortal returns a portal for guid in a bridge whose
// homeserver is fake, with the bot and the DM ghost already joined.
func newRoomStateTestPortal(t *testing.T, fake *fakeDirectChatsServer, guid string) *Portal {
	t.Helper()
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	br.user = user
	br.puppets = make(map[string]*Puppet)
	br.Bot = br.AS.BotIntent()
	portal := &Portal{Portal: br.DB.Portal.New(), bridge: br, log: br.Log.Sub("Portal")}
	portal.GUID = guid
	portal.MXID = "!room:example.com"
	portal.Identifier = imessage.ParseIdentifier(guid)
	for _, intent := range []*appservice.IntentAPI{br.Bot, portal.MainIntent()} {
		br.AS.StateStore.MarkRegistered(intent.UserID)
		br.AS.StateStore.SetMembership(portal.MXID, intent.UserID, event.MembershipJoin)
	}
	return portal
}

func TestGetBridgeInfoMarksOnlyDMs(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	dm := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")
	_, info := dm.getBridgeInfo()
	if info.BeeperRoomType != "dm" || info.BeeperRoomTypeV2 != "dm" {
		t.Fatalf("expected DM bridge info to set both room types to dm, got %q / %q", info.BeeperRoomType, info.BeeperRoomTypeV2)
	}
	raw, err := json.Marshal(info)
	if err != nil {
		t.Fatal(err)
	}
	var parsed map[string]any
	_ = json.Unmarshal(raw, &parsed)
	if parsed["com.beeper.room_type"] != "dm" || parsed["com.beeper.room_type.v2"] != "dm" {
		t.Fatalf("expected room types in serialized bridge info, got %s", raw)
	}

	group := newRoomStateTestPortal(t, fake, "iMessage;+;chat123")
	_, info = group.getBridgeInfo()
	if info.BeeperRoomType != "" || info.BeeperRoomTypeV2 != "" {
		t.Fatalf("expected group bridge info to have no room type, got %q / %q", info.BeeperRoomType, info.BeeperRoomTypeV2)
	}
	raw, _ = json.Marshal(info)
	parsed = nil
	_ = json.Unmarshal(raw, &parsed)
	if _, ok := parsed["com.beeper.room_type"]; ok {
		t.Fatalf("expected no room type in serialized group bridge info, got %s", raw)
	}
	if _, ok := parsed["com.beeper.room_type.v2"]; ok {
		t.Fatalf("expected no room type v2 in serialized group bridge info, got %s", raw)
	}
}

func TestRoomCreateContentIncludesFunctionalMembers(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	for _, guid := range []string{"iMessage;-;+15550001", "iMessage;+;chat123"} {
		portal := newRoomStateTestPortal(t, fake, guid)
		req := portal.getRoomCreateContent()
		var found *event.Event
		for _, evt := range req.InitialState {
			if evt.Type == StateElementFunctionalMembers {
				found = evt
			}
		}
		if found == nil {
			t.Fatalf("%s: expected io.element.functional_members in initial state", guid)
		}
		if found.StateKey == nil || *found.StateKey != "" {
			t.Fatalf("%s: expected empty state key, got %v", guid, found.StateKey)
		}
		content, ok := found.Content.Parsed.(*ElementFunctionalMembersContent)
		if !ok {
			t.Fatalf("%s: unexpected content type %T", guid, found.Content.Parsed)
		}
		if len(content.ServiceMembers) != 1 || content.ServiceMembers[0] != portal.bridge.Bot.UserID {
			t.Fatalf("%s: expected only the bridge bot as service member, got %v", guid, content.ServiceMembers)
		}
	}
}

func TestUpdateBridgeInfoSendsFunctionalMembers(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true, "app-token": true}}
	portal := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")

	portal.UpdateBridgeInfo()

	fake.mu.Lock()
	defer fake.mu.Unlock()
	body, ok := fake.stateBodies["/_matrix/client/v3/rooms/!room:example.com/state/io.element.functional_members/ app-token"]
	if !ok {
		t.Fatalf("expected functional members to be sent, got requests %v", fake.requests)
	}
	var content ElementFunctionalMembersContent
	if err := json.Unmarshal(body, &content); err != nil {
		t.Fatal(err)
	}
	if len(content.ServiceMembers) != 1 || content.ServiceMembers[0] != portal.bridge.Bot.UserID {
		t.Fatalf("expected only the bridge bot as service member, got %s", body)
	}
	var bridgeInfo map[string]any
	for key, raw := range fake.stateBodies {
		if strings.Contains(key, "/state/m.bridge/") {
			_ = json.Unmarshal(raw, &bridgeInfo)
		}
	}
	if bridgeInfo["com.beeper.room_type"] != "dm" || bridgeInfo["com.beeper.room_type.v2"] != "dm" {
		t.Fatalf("expected m.bridge to mark the DM, got %v", bridgeInfo)
	}
}
