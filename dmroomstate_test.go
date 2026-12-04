package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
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
	if len(fake.getTokens) != 2 {
		t.Fatalf("expected the rejected PUT to be followed by one recheck GET, got %v", fake.getTokens)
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

func TestUpdateDirectChatsReloginsWhenTokenExpiresBeforePut(t *testing.T) {
	// The token works for the GET, then another login invalidates it before
	// the PUT. The recheck GET is rejected too, so the bridge must relogin and
	// retry instead of dropping the update.
	fake := &fakeDirectChatsServer{
		validTokens:              map[string]bool{"good-token": true},
		direct:                   map[id.UserID][]id.RoomID{},
		invalidateAfterDirectGet: true,
	}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	dm1 := br.FormatPuppetMXID("+15550001")

	user.UpdateDirectChats(map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}})

	if n := fake.logins.Load(); n != 1 {
		t.Fatalf("expected exactly 1 relogin, got %d", n)
	}
	if got := fake.lastPut(); !directChatsEqual(got, map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}}) {
		t.Fatalf("expected retried update to write m.direct, got %v", got)
	}
	if last := fake.putTokens[len(fake.putTokens)-1]; last != "relogin-token-1" {
		t.Fatalf("expected the retry to use the new token, got %v", fake.putTokens)
	}
}

func TestUpdateBridgeInfoSendsFunctionalMembers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		encrypted bool
	}{
		// Unencrypted DMs are updated by the contact's ghost.
		{"unencrypted", false},
		// Encrypted DMs (production setup) are updated by the bridge bot.
		{"encrypted", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true, "app-token": true}}
			portal := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")
			portal.Encrypted = tc.encrypted
			sender := portal.MainIntent().UserID
			if tc.encrypted {
				sender = portal.bridge.Bot.UserID
			}

			if !portal.updateBridgeInfo() {
				t.Fatalf("expected UpdateBridgeInfo to report success")
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()
			var functionalMembers, bridgeInfo json.RawMessage
			for key, body := range fake.stateBodies {
				if strings.Contains(key, "/state/io.element.functional_members/ ") {
					if !strings.HasSuffix(key, " "+string(sender)+" app-token") {
						t.Fatalf("expected functional members to be sent as %s, got %q", sender, key)
					}
					functionalMembers = body
				} else if strings.Contains(key, "/state/m.bridge/") {
					bridgeInfo = body
				}
			}
			if functionalMembers == nil {
				t.Fatalf("expected functional members to be sent, got requests %v", fake.requests)
			}
			var content ElementFunctionalMembersContent
			if err := json.Unmarshal(functionalMembers, &content); err != nil {
				t.Fatal(err)
			}
			if len(content.ServiceMembers) != 1 || content.ServiceMembers[0] != portal.bridge.Bot.UserID {
				t.Fatalf("expected only the bridge bot as service member, got %s", functionalMembers)
			}
			var parsed map[string]any
			_ = json.Unmarshal(bridgeInfo, &parsed)
			if parsed["com.beeper.room_type"] != "dm" || parsed["com.beeper.room_type.v2"] != "dm" {
				t.Fatalf("expected m.bridge to mark the DM, got %s", bridgeInfo)
			}
		})
	}
}

func TestUpdateBridgeInfoReportsFailedStateWrites(t *testing.T) {
	// StartupSync keeps the old bridge info version when this returns false,
	// so a room that missed its markers is retried on the next start.
	for _, failType := range []string{"m.bridge", "uk.half-shot.bridge", "io.element.functional_members"} {
		fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true, "app-token": true}, failStateType: failType}
		portal := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")
		if portal.updateBridgeInfo() {
			t.Fatalf("expected UpdateBridgeInfo to report failure when %s fails", failType)
		}
	}
}

func TestShouldSetDMRoomMetadata(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	cases := []struct {
		name      string
		guid      string
		encrypted bool
		mode      config.PrivateChatPortalMetaMode
		want      bool
	}{
		{"dm encrypted never", "iMessage;-;+15550001", true, config.PrivateChatPortalMetaNever, false},
		{"dm unencrypted never", "iMessage;-;+15550001", false, config.PrivateChatPortalMetaNever, false},
		{"dm encrypted default", "iMessage;-;+15550001", true, config.PrivateChatPortalMetaDefault, true},
		{"dm unencrypted default", "iMessage;-;+15550001", false, config.PrivateChatPortalMetaDefault, false},
		{"dm unencrypted always", "iMessage;-;+15550001", false, config.PrivateChatPortalMetaAlways, true},
		{"group never", "iMessage;+;chat123", true, config.PrivateChatPortalMetaNever, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			portal := newRoomStateTestPortal(t, fake, tc.guid)
			portal.Encrypted = tc.encrypted
			portal.bridge.Config.Bridge.PrivateChatPortalMeta = tc.mode
			if got := portal.shouldSetDMRoomMetadata(); got != tc.want {
				t.Fatalf("shouldSetDMRoomMetadata() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestConvertIMAttachmentDeletesTempEvenWhenConfigFalse(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	portal := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")
	portal.bridge.Config.IMessage.DeleteMediaAfterUpload = false

	tmpPath := filepath.Join(t.TempDir(), "bb-attachment-test.bin")
	if err := os.WriteFile(tmpPath, []byte("hello"), 0600); err != nil {
		t.Fatal(err)
	}
	att := &imessage.Attachment{
		GUID:          "att-temp-1",
		PathOnDisk:    tmpPath,
		FileName:      "test.bin",
		MimeType:      "application/octet-stream",
		IsTemp:        true,
		DownloadError: "stop-before-upload",
	}
	_, _, _ = portal.convertIMAttachment(&imessage.Message{GUID: "m1"}, att, portal.MainIntent())
	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Fatalf("expected temp attachment to be deleted even when delete_media_after_upload=false, stat err=%v", err)
	}
}

func TestSetRoomAvatarEmptyURIEmitsEmptyStringNotNull(t *testing.T) {
	// Clearing a room avatar with SetRoomAvatar(roomID, id.ContentURI{}) must
	// serialize "url":"" rather than {"url":null} (which ContentURI.MarshalJSON
	// emits when marshaling RoomAvatarEventContent via SendStateEvent).
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true, "app-token": true}}
	portal := newRoomStateTestPortal(t, fake, "iMessage;-;+15550001")
	if _, err := portal.bridge.Bot.SetRoomAvatar(portal.MXID, id.ContentURI{}); err != nil {
		t.Fatalf("SetRoomAvatar failed: %v", err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	var body json.RawMessage
	for key, raw := range fake.stateBodies {
		if strings.Contains(key, "/state/m.room.avatar/") {
			body = raw
			break
		}
	}
	if len(body) == 0 {
		t.Fatalf("expected m.room.avatar state PUT, got %v", fake.requests)
	}
	if strings.Contains(string(body), "null") {
		t.Fatalf("expected empty string url rather than null in m.room.avatar payload, got %s", body)
	}
	var parsed map[string]any
	if err := json.Unmarshal(body, &parsed); err != nil {
		t.Fatal(err)
	}
	urlVal, ok := parsed["url"].(string)
	if !ok || urlVal != "" {
		t.Fatalf("expected string \"\" for url, got %s", body)
	}
}
