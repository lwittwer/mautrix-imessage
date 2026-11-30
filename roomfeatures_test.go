package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

type fakeRoomFeaturesAPI struct {
	imessage.API
	caps imessage.ConnectorCapabilities
}

func (f *fakeRoomFeaturesAPI) Capabilities() imessage.ConnectorCapabilities {
	return f.caps
}

type fakeReadyRoomFeaturesAPI struct {
	imessage.API
	mu    sync.RWMutex
	known bool
	caps  imessage.ConnectorCapabilities
}

func (f *fakeReadyRoomFeaturesAPI) Capabilities() imessage.ConnectorCapabilities {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.caps
}

func (f *fakeReadyRoomFeaturesAPI) CapabilitiesKnown() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.known
}

func TestRoomFeaturesAvailableToAndroidRoomStateRefresh(t *testing.T) {
	features := blueBubblesRoomFeatures(imessage.ConnectorCapabilities{SendTapbacks: true}, true, "any")
	bridgeKey := "fi.mau.imessage://any/any;-;test"
	events := roomFeatureStateEvents(bridgeKey, features)
	if len(events) != 2 {
		t.Fatalf("expected modern and Android-compatible state events, got %d", len(events))
	}
	state := make(map[string]map[string]any)
	for _, evt := range events {
		if evt.Type != roomFeaturesEvent || evt.StateKey == nil {
			t.Fatal("invalid room feature state event")
		}
		state[*evt.StateKey] = evt.Content.Parsed.(map[string]any)
	}
	// Beeper Android room state refresh looks up roomState["com.beeper.room_features"][""].
	android := state[""]
	if android == nil || android["reaction"] != 2 {
		t.Fatal("Android's empty-key lookup did not find reaction support")
	}
	if _, restricted := android["allowed_reactions"]; restricted {
		t.Fatal("Android must receive unrestricted Unicode reactions")
	}
	if !reflect.DeepEqual(android, state[bridgeKey]) {
		t.Fatal("Android and modern clients received different capabilities")
	}
	if len(roomFeatureStateEvents("", features)) != 1 {
		t.Fatal("empty primary state key must not create duplicate events")
	}
}

func TestBlueBubblesRoomFeatures(t *testing.T) {
	caps := imessage.ConnectorCapabilities{
		SendTapbacks:            true,
		SendCustomEmojiTapbacks: true,
		SendReplies:             true,
		SendCaptions:            true,
		EditMessages:            true,
		UnsendMessages:          true,
		SendReadReceipts:        true,
		SendTypingNotifications: true,
	}

	unicode := blueBubblesRoomFeatures(caps, true, "iMessage")
	raw, err := json.Marshal(unicode)
	if err != nil {
		t.Fatal(err)
	}
	var wire map[string]any
	if err = json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if _, ok := wire["allowed_reactions"]; ok {
		t.Fatal("Unicode reactions must omit the classic allowlist")
	}
	if wire["reaction"] != float64(2) || wire["reaction_count"] != float64(1) || wire["custom_emoji_reactions"] != false {
		t.Fatalf("Incorrect Unicode/image-emoji capabilities: %+v", wire)
	}
	if wire["file"] == nil || wire["reply"] != float64(2) || wire["edit"] != float64(2) || wire["delete"] != float64(2) {
		t.Fatalf("Lost existing media/reply/edit/delete features: %+v", wire)
	}
	if wire["read_receipts"] != true || wire["typing_notifications"] != true {
		t.Fatalf("Lost read_receipts/typing_notifications: %+v", wire)
	}

	// SendReplies controls reply independently of SendTapbacks.
	noReplyCaps := caps
	noReplyCaps.SendReplies = false
	noReply := blueBubblesRoomFeatures(noReplyCaps, true, "iMessage")
	if noReply["reply"] != -2 || noReply["reaction"] != 2 {
		t.Fatalf("expected reply=-2 when SendReplies=false even with SendTapbacks=true, got %+v", noReply)
	}

	classic := blueBubblesRoomFeatures(caps, false, "iMessage")
	wantClassic := []string{
		imessage.TapbackLove.Emoji(),
		imessage.TapbackLike.Emoji(),
		imessage.TapbackDislike.Emoji(),
		imessage.TapbackLaugh.Emoji(),
		imessage.TapbackEmphasis.Emoji(),
		imessage.TapbackQuestion.Emoji(),
	}
	allowed, ok := classic["allowed_reactions"].([]string)
	if !ok || !reflect.DeepEqual(allowed, wantClassic) || classic["id"] == unicode["id"] {
		t.Fatalf("Classic mode must retain six canonical Tapback emojis and a distinct capability ID: got %+v", classic)
	}

	unified := blueBubblesRoomFeatures(caps, true, "any")
	if unified["reaction"] != 2 || unified["reply"] != 2 {
		t.Fatalf("Unified macOS chats must retain connector reaction/reply support: %+v", unified)
	}
	if _, restricted := unified["allowed_reactions"]; restricted {
		t.Fatal("Unified macOS chats must allow arbitrary Unicode reactions")
	}

	// SMS must stay conservative even if unicodeEmoji=true is passed directly.
	sms := blueBubblesRoomFeatures(caps, true, "SMS")
	smsAllowed, ok := sms["allowed_reactions"].([]string)
	if !ok || len(smsAllowed) != 6 || sms["reaction"] != 2 || sms["reaction_count"] != 1 {
		t.Fatalf("SMS relay must expose classic 6-emoji reactions when private API supports Tapbacks: %+v", sms)
	}
	if sms["reply"] != -2 || sms["edit"] != -2 || sms["delete"] != -2 || sms["read_receipts"] != false || sms["typing_notifications"] != false {
		t.Fatalf("SMS must not inherit iMessage-only capabilities: %+v", sms)
	}

	// RCS disables iMessage-only edit/delete/reply/caption/custom-emoji while preserving read receipts and typing.
	rcs := blueBubblesRoomFeatures(caps, true, "RCS")
	rcsAllowed, ok := rcs["allowed_reactions"].([]string)
	if !ok || len(rcsAllowed) != 6 || rcs["reaction"] != 2 || rcs["reaction_count"] != 1 {
		t.Fatalf("RCS must use classic 6-emoji reactions: %+v", rcs)
	}
	if rcs["reply"] != -2 || rcs["edit"] != -2 || rcs["delete"] != -2 || rcs["read_receipts"] != true || rcs["typing_notifications"] != true {
		t.Fatalf("unexpected RCS capabilities: %+v", rcs)
	}

	caps.SendTapbacks = false
	caps.SendReplies = false
	disabled := blueBubblesRoomFeatures(caps, true, "iMessage")
	if disabled["reaction"] != -2 || disabled["reply"] != -2 {
		t.Fatalf("Advertised reactions/replies without private API: %+v", disabled)
	}
	if _, ok := disabled["allowed_reactions"]; !ok {
		t.Fatal("Disabled tapbacks must still include classic allowlist")
	}
	if blueBubblesRoomFeatures(caps, true, "SMS")["reaction"] != -2 {
		t.Fatal("SMS must not advertise reactions without private API support")
	}
}

func TestRoomFeatureIDChangesWithReceiptAndTypingCapabilities(t *testing.T) {
	caps := imessage.ConnectorCapabilities{SendTapbacks: true}
	first := blueBubblesRoomFeatures(caps, true, "any")
	caps.SendReadReceipts = true
	receipts := blueBubblesRoomFeatures(caps, true, "any")
	caps.SendTypingNotifications = true
	typing := blueBubblesRoomFeatures(caps, true, "any")
	if first["id"] == receipts["id"] || receipts["id"] == typing["id"] || first["id"] == typing["id"] {
		t.Fatalf("feature cache ID missed a capability change: first=%v receipts=%v typing=%v", first["id"], receipts["id"], typing["id"])
	}
}

func TestPortalGetRoomFeaturesUsesEffectiveService(t *testing.T) {
	caps := imessage.ConnectorCapabilities{
		SendTapbacks:            true,
		SendCustomEmojiTapbacks: true,
		SendReplies:             true,
		EditMessages:            true,
		UnsendMessages:          true,
		SendCaptions:            true,
		SendReadReceipts:        true,
		SendTypingNotifications: true,
	}
	br := &IMBridge{
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		IM: &fakeRoomFeaturesAPI{caps: caps},
	}

	anyPortal := &Portal{
		Portal:     &database.Portal{GUID: "any;-;+15551234567"},
		bridge:     br,
		Identifier: imessage.ParseIdentifier("any;-;+15551234567"),
	}
	// Unresolved any;-; defaults to iMessage and omits allowed_reactions.
	f1 := anyPortal.getRoomFeatures()
	if f1 == nil || f1["reply"] != 2 || f1["edit"] != 2 {
		t.Fatalf("expected full features for unresolved any;-; portal, got %+v", f1)
	}
	if _, restricted := f1["allowed_reactions"]; restricted {
		t.Fatalf("expected unrestricted Unicode reactions for unresolved any;-; portal, got %+v", f1)
	}

	// Once any;-; resolves to RCS, getRoomFeatures drops iMessage-only features and custom emoji.
	anyPortal.noteMessageService("RCS")
	fRCS := anyPortal.getRoomFeatures()
	if fRCS == nil || fRCS["reply"] != -2 || fRCS["edit"] != -2 || fRCS["delete"] != -2 || fRCS["read_receipts"] != true || fRCS["typing_notifications"] != true {
		t.Fatalf("expected conservative RCS features for resolved RCS any;-; portal, got %+v", fRCS)
	}
	if allowed, ok := fRCS["allowed_reactions"].([]string); !ok || len(allowed) != 6 {
		t.Fatalf("expected 6-emoji allowlist for resolved RCS any;-; portal, got %+v", fRCS)
	}

	// Once any;-; resolves to SMS, getRoomFeatures must switch to conservative SMS capabilities.
	anyPortal.noteMessageService("SMS")
	fSMS := anyPortal.getRoomFeatures()
	if fSMS == nil || fSMS["reply"] != -2 || fSMS["edit"] != -2 || fSMS["delete"] != -2 || fSMS["read_receipts"] != false {
		t.Fatalf("expected conservative SMS features for resolved SMS any;-; portal, got %+v", fSMS)
	}
	if allowed, ok := fSMS["allowed_reactions"].([]string); !ok || len(allowed) != 6 {
		t.Fatalf("expected 6-emoji allowlist for resolved SMS any;-; portal, got %+v", fSMS)
	}

	// Non-bluebubbles platforms must not emit room features.
	br.Config.IMessage.Platform = "mac"
	if got := anyPortal.getRoomFeatures(); got != nil {
		t.Fatalf("expected nil room features for non-bluebubbles platform, got %+v", got)
	}

	// Nil guards for tests with partially initialized bridge/portal.
	br.Config.IMessage.Platform = "bluebubbles"
	br.IM = nil
	if got := anyPortal.getRoomFeatures(); got != nil {
		t.Fatalf("expected nil room features when br.IM is nil, got %+v", got)
	}
	var nilPortal *Portal
	if got := nilPortal.getRoomFeatures(); got != nil {
		t.Fatalf("expected nil room features for nil portal, got %+v", got)
	}
}

func TestPortalRoomFeaturesPublishCacheAndCreateContent(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "roomfeatures.db"), "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	type sentState struct {
		roomID    string
		eventType string
		stateKey  string
		body      map[string]any
	}
	var mu sync.Mutex
	var sent []sentState
	var failStateSends atomic.Bool

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/") {
			if failStateSends.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"boom"}`))
				return
			}
			// Path: /_matrix/client/v3/rooms/<roomID>/state/<eventType>[/<stateKey>]
			escaped := r.URL.EscapedPath()
			idx := strings.Index(escaped, "/rooms/")
			rest := escaped[idx+len("/rooms/"):]
			parts := strings.SplitN(rest, "/state/", 2)
			roomID, _ := url.PathUnescape(parts[0])
			etAndKey := strings.SplitN(parts[1], "/", 2)
			evType, _ := url.PathUnescape(etAndKey[0])
			stateKey := ""
			if len(etAndKey) == 2 {
				stateKey, _ = url.PathUnescape(etAndKey[1])
			}
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sent = append(sent, sentState{
				roomID:    roomID,
				eventType: evType,
				stateKey:  stateKey,
				body:      body,
			})
			mu.Unlock()
			_, _ = w.Write([]byte(`{"event_id":"$state-evt"}`))
			return
		}
		_, _ = w.Write([]byte(`{"event_id":"$evt"}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{AppToken: "token"}
	as.StateStore.MarkRegistered("@bot:example.com")
	botClient, err := mautrix.NewClient(mxSrv.URL, "@bot:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	botIntent := as.NewIntentAPI("bot")
	botIntent.Client = botClient
	botIntent.UserID = "@bot:example.com"
	botIntent.IsCustomPuppet = true

	fakeIM := &fakeRoomFeaturesAPI{
		caps: imessage.ConnectorCapabilities{
			SendTapbacks:            true,
			SendCustomEmojiTapbacks: true,
			SendReplies:             true,
			SendCaptions:            true,
			EditMessages:            true,
			UnsendMessages:          true,
		},
	}

	zlog := zerolog.Nop()
	base := &bridgeconfig.BaseConfig{}
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: base,
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		IM:            fakeIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = botIntent

	roomID := id.RoomID("!grp:example.com")
	as.StateStore.SetMembership(roomID, "@bot:example.com", event.MembershipJoin)
	dbPortal := db.Portal.New()
	dbPortal.GUID = "any;+;chat123"
	dbPortal.MXID = roomID
	dbPortal.Insert(nil)

	portal := &Portal{
		Portal:     dbPortal,
		bridge:     br,
		log:        log.DefaultLogger,
		zlog:       zlog,
		Identifier: imessage.ParseIdentifier(dbPortal.GUID),
	}

	// 1. getRoomCreateContent includes both bridge-key and empty-key room_features state events.
	createReq := portal.getRoomCreateContent()
	var createFeatureKeys []string
	for _, evt := range createReq.InitialState {
		if evt.Type == roomFeaturesEvent && evt.StateKey != nil {
			createFeatureKeys = append(createFeatureKeys, *evt.StateKey)
		}
	}
	wantBridgeKey := portal.getBridgeInfoStateKey()
	if len(createFeatureKeys) != 2 || createFeatureKeys[0] != wantBridgeKey || createFeatureKeys[1] != "" {
		t.Fatalf("expected initial_state room_features keys [%q, \"\"], got %q", wantBridgeKey, createFeatureKeys)
	}

	// 2. Failed send must NOT write KV cache, so subsequent retry publishes both keys.
	failStateSends.Store(true)
	portal.UpdateRoomFeatures()
	if got := db.KV.Get(database.KVRoomFeaturesPrefix + string(roomID)); got != "" {
		t.Fatalf("failed send must not populate KV cache, got %q", got)
	}
	failStateSends.Store(false)

	// 3. First successful UpdateRoomFeatures sends both state keys and populates KV cache.
	portal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 room_features state events, got %d: %+v", len(sent), sent)
	}
	if sent[0].eventType != "com.beeper.room_features" || sent[0].stateKey != wantBridgeKey || sent[1].eventType != "com.beeper.room_features" || sent[1].stateKey != "" {
		mu.Unlock()
		t.Fatalf("unexpected room_features state events: %+v", sent)
	}
	if _, restricted := sent[0].body["allowed_reactions"]; restricted {
		mu.Unlock()
		t.Fatalf("expected unrestricted Unicode reactions on initial send, got %+v", sent[0].body)
	}
	sent = nil
	mu.Unlock()

	// 4. Repeated UpdateRoomFeatures with unchanged capabilities hits KV cache -> 0 sends.
	portal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 redundant state events when KV digest matches, got %d", len(sent))
	}
	mu.Unlock()

	// 5. Capability toggle (disabling custom emoji tapbacks) changes digest and publishes both keys again.
	fakeIM.caps.SendCustomEmojiTapbacks = false
	portal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 2 {
		mu.Unlock()
		t.Fatalf("expected 2 state events after capability change, got %d", len(sent))
	}
	if allowed, ok := sent[1].body["allowed_reactions"].([]any); !ok || len(allowed) != 6 {
		mu.Unlock()
		t.Fatalf("expected 6-emoji allowlist on Android key after disabling custom emoji, got %+v", sent[1].body)
	}
	sent = nil
	mu.Unlock()

	// 6. Service resolution to SMS via noteMessageService calls UpdateBridgeInfo -> UpdateRoomFeatures.
	fakeIM.caps.SendCustomEmojiTapbacks = true
	portal.noteMessageService("SMS")
	mu.Lock()
	var smsFeatureSends []sentState
	for _, s := range sent {
		if s.eventType == "com.beeper.room_features" {
			smsFeatureSends = append(smsFeatureSends, s)
		}
	}
	if len(smsFeatureSends) != 2 {
		mu.Unlock()
		t.Fatalf("expected UpdateBridgeInfo to publish 2 SMS room_features events, got %d (%+v)", len(smsFeatureSends), sent)
	}
	if smsFeatureSends[0].body["reply"] != float64(-2) || smsFeatureSends[0].body["edit"] != float64(-2) {
		mu.Unlock()
		t.Fatalf("expected conservative SMS room_features payload, got %+v", smsFeatureSends[0].body)
	}
	sent = nil
	mu.Unlock()

	// 7. ReID'ing portal GUID updates the bridge state key only, keeping cached "" Android key.
	if err := portal.Portal.ReID("SMS;+;chat123"); err != nil {
		t.Fatalf("failed to ReID portal: %v", err)
	}
	portal.Identifier = imessage.ParseIdentifier(portal.GUID)
	portal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 1 || sent[0].stateKey != portal.getBridgeInfoStateKey() {
		mu.Unlock()
		t.Fatalf("expected only new bridge state key to be published after GUID change, got %+v", sent)
	}
	sent = nil
	mu.Unlock()

	// 8. refreshRoomFeatures refreshes existing BlueBubbles portals from DB and skips already-cached ones.
	br.portalsByGUID[portal.GUID] = portal
	fakeIM.caps.SendReadReceipts = true
	// Portal is currently SMS (read_receipts stays false), so switch to iMessage portal to verify refreshRoomFeatures.
	imRoomID := id.RoomID("!im-refresh:example.com")
	as.StateStore.SetMembership(imRoomID, "@bot:example.com", event.MembershipJoin)
	imDB := db.Portal.New()
	imDB.GUID = "iMessage;+;refresh1"
	imDB.MXID = imRoomID
	imDB.Insert(nil)
	imPortal := &Portal{
		Portal:     imDB,
		bridge:     br,
		log:        log.DefaultLogger,
		zlog:       zlog,
		Identifier: imessage.ParseIdentifier(imDB.GUID),
	}
	br.portalsByGUID[imDB.GUID] = imPortal

	br.refreshRoomFeatures()
	mu.Lock()
	if len(sent) != 2 || sent[0].roomID != string(imRoomID) || sent[1].roomID != string(imRoomID) {
		mu.Unlock()
		t.Fatalf("expected refreshRoomFeatures to publish 2 events for uncached portal %s, got %+v", imRoomID, sent)
	}
	sent = nil
	mu.Unlock()

	// 9. Nil Bot / nil DB.KV must not panic.
	nilKVBridge := &IMBridge{
		Config: &config.Config{
			BaseConfig: base,
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		IM: fakeIM,
	}
	nilKVBridge.Bot = botIntent
	nilKVPortal := &Portal{
		Portal:     &database.Portal{GUID: "iMessage;+;nokv", MXID: imRoomID},
		bridge:     nilKVBridge,
		Identifier: imessage.ParseIdentifier("iMessage;+;nokv"),
	}
	nilKVPortal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 2 {
		mu.Unlock()
		t.Fatalf("expected UpdateRoomFeatures with nil DB.KV to still publish 2 events without panicking, got %d", len(sent))
	}
	sent = nil
	mu.Unlock()

	nilKVBridge.Bot = nil
	nilKVPortal.UpdateRoomFeatures()
	nilKVBridge.Bot = &appservice.IntentAPI{UserID: "@bot:example.com"} // nil Client
	nilKVPortal.UpdateRoomFeatures()
	mu.Lock()
	if len(sent) != 0 {
		mu.Unlock()
		t.Fatalf("expected no sends when Bot or Bot.Client is nil, got %d", len(sent))
	}
	mu.Unlock()
}

func TestRoomFeaturesSkipsUnknownCapabilitiesAndRepublishesOnChange(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "roomfeatures_caps.db"), "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var mu sync.Mutex
	var sentBodies []map[string]any
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/com.beeper.room_features") {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			sentBodies = append(sentBodies, body)
			mu.Unlock()
		}
		_, _ = w.Write([]byte(`{"event_id":"$state-evt"}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{AppToken: "token"}
	as.StateStore.MarkRegistered("@bot:example.com")
	roomID := id.RoomID("!caps:example.com")
	as.StateStore.SetMembership(roomID, "@bot:example.com", event.MembershipJoin)
	botClient, err := mautrix.NewClient(mxSrv.URL, "@bot:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	botIntent := as.NewIntentAPI("bot")
	botIntent.Client = botClient
	botIntent.UserID = "@bot:example.com"
	botIntent.IsCustomPuppet = true

	readyAPI := &fakeReadyRoomFeaturesAPI{known: false}
	zlog := zerolog.Nop()
	base := &bridgeconfig.BaseConfig{}
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: base,
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		IM:            readyAPI,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = botIntent

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;+;caps1"
	dbPortal.MXID = roomID
	dbPortal.Insert(nil)
	portal := &Portal{
		Portal:     dbPortal,
		bridge:     br,
		log:        log.DefaultLogger,
		zlog:       zlog,
		Identifier: imessage.ParseIdentifier(dbPortal.GUID),
	}
	br.portalsByGUID[dbPortal.GUID] = portal

	// 1. Startup server-info fetch failed (CapabilitiesKnown == false): must NOT publish or cache bogus -2 features.
	if got := portal.getRoomFeatures(); got != nil {
		t.Fatalf("expected nil room features while CapabilitiesKnown() is false, got %+v", got)
	}
	br.refreshRoomFeatures()
	mu.Lock()
	if len(sentBodies) != 0 {
		mu.Unlock()
		t.Fatalf("expected 0 state sends while CapabilitiesKnown() is false, got %d", len(sentBodies))
	}
	mu.Unlock()
	if got := db.KV.Get(database.KVRoomFeaturesPrefix + string(roomID)); got != "" {
		t.Fatalf("expected empty KV cache while CapabilitiesKnown() is false, got %q", got)
	}

	// 2. Reconnect fetches server info with Private API enabled -> OnCapabilitiesChanged publishes full features.
	readyAPI.mu.Lock()
	readyAPI.known = true
	readyAPI.caps = imessage.ConnectorCapabilities{
		SendTapbacks:            true,
		SendCustomEmojiTapbacks: true,
		SendReplies:             true,
		EditMessages:            true,
		UnsendMessages:          true,
		SendCaptions:            true,
	}
	readyAPI.mu.Unlock()

	br.OnCapabilitiesChanged()
	mu.Lock()
	if len(sentBodies) != 2 || sentBodies[0]["edit"] != float64(2) || sentBodies[0]["reply"] != float64(2) {
		mu.Unlock()
		t.Fatalf("expected 2 full-feature state events after OnCapabilitiesChanged, got %+v", sentBodies)
	}
	if _, restricted := sentBodies[0]["allowed_reactions"]; restricted {
		mu.Unlock()
		t.Fatalf("expected unrestricted Unicode reactions after Private API enabled, got %+v", sentBodies[0])
	}
	sentBodies = nil
	mu.Unlock()

	// 3. Private API later flips off -> OnCapabilitiesChanged republishes disabled features.
	readyAPI.mu.Lock()
	readyAPI.caps = imessage.ConnectorCapabilities{SendCaptions: true}
	readyAPI.mu.Unlock()

	br.OnCapabilitiesChanged()
	mu.Lock()
	if len(sentBodies) != 2 || sentBodies[0]["edit"] != float64(-2) || sentBodies[0]["reaction"] != float64(-2) || sentBodies[0]["reply"] != float64(-2) {
		mu.Unlock()
		t.Fatalf("expected 2 disabled-feature state events after Private API flipped off, got %+v", sentBodies)
	}
	mu.Unlock()
}

func TestRoomFeaturesCoalescedRefreshConvergesToLatestCapabilities(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "roomfeatures_coalesce.db"), "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	firstSendStarted := make(chan struct{})
	releaseFirstSend := make(chan struct{})
	var firstOnce sync.Once
	var mu sync.Mutex
	var lastSent map[string]any

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/com.beeper.room_features") {
			firstOnce.Do(func() {
				close(firstSendStarted)
				<-releaseFirstSend
			})
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			lastSent = body
			mu.Unlock()
		}
		_, _ = w.Write([]byte(`{"event_id":"$state-evt"}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{AppToken: "token"}
	as.StateStore.MarkRegistered("@bot:example.com")
	roomID := id.RoomID("!coalesce:example.com")
	as.StateStore.SetMembership(roomID, "@bot:example.com", event.MembershipJoin)
	botClient, err := mautrix.NewClient(mxSrv.URL, "@bot:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	botIntent := as.NewIntentAPI("bot")
	botIntent.Client = botClient
	botIntent.UserID = "@bot:example.com"
	botIntent.IsCustomPuppet = true

	readyAPI := &fakeReadyRoomFeaturesAPI{
		known: true,
		caps:  imessage.ConnectorCapabilities{SendCaptions: true}, // Private API initially off
	}
	zlog := zerolog.Nop()
	base := &bridgeconfig.BaseConfig{}
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: base,
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		IM:            readyAPI,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = botIntent

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;+;coalesce1"
	dbPortal.MXID = roomID
	dbPortal.Insert(nil)
	portal := &Portal{
		Portal:     dbPortal,
		bridge:     br,
		log:        log.DefaultLogger,
		zlog:       zlog,
		Identifier: imessage.ParseIdentifier(dbPortal.GUID),
	}
	br.portalsByGUID[dbPortal.GUID] = portal

	// Pass 1 starts with Private API off and blocks mid-send while holding roomFeaturesLock.
	pass1Done := make(chan struct{})
	go func() {
		defer close(pass1Done)
		br.OnCapabilitiesChanged()
	}()
	<-firstSendStarted

	// While Pass 1 is in flight, Private API flips back on and multiple refreshes arrive.
	readyAPI.mu.Lock()
	readyAPI.caps = imessage.ConnectorCapabilities{
		SendTapbacks:            true,
		SendCustomEmojiTapbacks: true,
		SendReplies:             true,
		EditMessages:            true,
		UnsendMessages:          true,
		SendCaptions:            true,
	}
	readyAPI.mu.Unlock()

	// Coalesced OnCapabilitiesChanged returns immediately (marking dirty) while a direct
	// UpdateRoomFeatures caller blocks on roomFeaturesLock and must recompute fresh features.
	br.OnCapabilitiesChanged()
	directDone := make(chan struct{})
	go func() {
		defer close(directDone)
		portal.UpdateRoomFeatures()
	}()

	close(releaseFirstSend)
	<-pass1Done
	<-directDone

	mu.Lock()
	defer mu.Unlock()
	if lastSent == nil || lastSent["edit"] != float64(2) || lastSent["reply"] != float64(2) || lastSent["reaction"] != float64(2) {
		t.Fatalf("expected final published room features to reflect Private API ON, got %+v", lastSent)
	}
	if _, restricted := lastSent["allowed_reactions"]; restricted {
		t.Fatalf("expected final published room features to allow arbitrary Unicode reactions, got %+v", lastSent)
	}
}
