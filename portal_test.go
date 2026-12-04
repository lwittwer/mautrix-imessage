package main

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/bridge/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
	"go.mau.fi/mautrix-imessage/imessage/bluebubbles"
)

func TestConvertEditedMultipartCaptionTargetsStoredCaptionOnly(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:portal_edit_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				CaptionInMessage: false,
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	bbAPI, err := bluebubbles.NewBlueBubblesConnector(br)
	if err != nil {
		t.Fatalf("failed to create bluebubbles connector: %v", err)
	}
	br.IM = bbAPI

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;-;+15551234567"
	dbPortal.MXID = id.RoomID("!room:example.com")
	dbPortal.Insert(nil)

	// Part 0 = attachment, Part 1 = caption text
	attRow := db.Message.New()
	attRow.PortalGUID = dbPortal.GUID
	attRow.GUID = "multi-msg-1"
	attRow.Part = 0
	attRow.MXID = id.EventID("$att-event")
	attRow.SenderGUID = dbPortal.GUID
	attRow.Timestamp = 1700000000000
	attRow.Insert(nil)

	captionRow := db.Message.New()
	captionRow.PortalGUID = dbPortal.GUID
	captionRow.GUID = "multi-msg-1"
	captionRow.Part = 1
	captionRow.MXID = id.EventID("$caption-event")
	captionRow.SenderGUID = dbPortal.GUID
	captionRow.Timestamp = 1700000000000
	captionRow.Insert(nil)

	portal := &Portal{
		Portal: dbPortal,
		bridge: br,
		log:    log.DefaultLogger,
	}

	editedMsg := &imessage.Message{
		GUID:     "multi-msg-1",
		ChatGUID: dbPortal.GUID,
		Text:     "edited caption",
		IsEdited: true,
		Attachments: []*imessage.Attachment{
			{GUID: "att-1", FileName: "photo.jpg", DownloadError: "should not even be read on caption edit"},
		},
	}

	lastRow := db.Message.GetLastByGUID(dbPortal.GUID, editedMsg.GUID)
	parts := portal.convertEditediMessage(editedMsg, lastRow, nil)
	if len(parts) != 1 {
		t.Fatalf("expected exactly 1 edit event (no duplicate media), got %d", len(parts))
	}
	content := parts[0].Content
	if content.RelatesTo == nil || content.RelatesTo.Type != event.RelReplace || content.RelatesTo.EventID != "$caption-event" {
		t.Fatalf("expected m.replace targeting $caption-event, got %+v", content.RelatesTo)
	}
	if content.NewContent == nil || content.NewContent.Body != "edited caption" {
		t.Fatalf("expected new content 'edited caption', got %+v", content.NewContent)
	}
}

func TestAnalyzeAudioPCM(t *testing.T) {
	// 1.5 seconds of 8kHz mono s16le: first half quiet, second half loud sine wave.
	const sampleRate = 8000
	const totalSamples = 12000
	pcm := make([]byte, totalSamples*2)
	for i := 0; i < totalSamples; i++ {
		amp := 2000.0
		if i >= totalSamples/2 {
			amp = 24000.0
		}
		sample := int16(amp * math.Sin(2*math.Pi*440*float64(i)/float64(sampleRate)))
		binary.LittleEndian.PutUint16(pcm[i*2:i*2+2], uint16(sample))
	}

	durMs, wf := analyzeAudioPCM(pcm, sampleRate)
	if durMs != 1500 {
		t.Fatalf("expected 1500ms duration, got %d", durMs)
	}
	if len(wf) != voiceWaveformBuckets {
		t.Fatalf("expected %d waveform samples, got %d", voiceWaveformBuckets, len(wf))
	}
	for idx, v := range wf {
		if v < 0 || v > voiceWaveformMaxValue {
			t.Fatalf("waveform[%d]=%d out of [0, %d]", idx, v, voiceWaveformMaxValue)
		}
	}
	if wf[10] >= wf[50] {
		t.Fatalf("expected quiet first half (%d) < loud second half (%d)", wf[10], wf[50])
	}

	// Silence produces all zeros and preserves duration
	silence := make([]byte, 8000*2)
	durSilence, wfSilence := analyzeAudioPCM(silence, sampleRate)
	if durSilence != 1000 || len(wfSilence) != voiceWaveformBuckets {
		t.Fatalf("unexpected silence result: dur=%d len=%d", durSilence, len(wfSilence))
	}
	for idx, v := range wfSilence {
		if v != 0 {
			t.Fatalf("expected silence waveform[%d]=0, got %d", idx, v)
		}
	}

	// Very short audio (< 64 samples) must not panic
	shortPCM := make([]byte, 10)
	_, wfShort := analyzeAudioPCM(shortPCM, sampleRate)
	if len(wfShort) != 5 {
		t.Fatalf("expected 5 buckets for 5-sample buffer, got %d", len(wfShort))
	}
}

func TestFormatHealthReport(t *testing.T) {
	now := time.Date(2026, 11, 24, 18, 0, 0, 0, time.UTC)
	helperTrue := true
	helperFalse := false

	healthy := formatHealthReport("bluebubbles", &imessage.ConnectorHealth{
		ServerVersion:    "1.9.7",
		OSVersion:        "15.3.1",
		PrivateAPI:       true,
		HelperConnected:  &helperTrue,
		WSConnected:      true,
		ConnectedSince:   now.Add(-2 * time.Hour),
		LastEventAt:      now.Add(-45 * time.Second),
		ReconnectCount:   1,
		LastCatchUpAt:    now.Add(-2 * time.Hour),
		LastCatchUpChats: 3,
		LastCatchUpMsgs:  7,
	}, now)
	for _, want := range []string{"Healthy", "1.9.7", "macOS 15.3.1", "helper: connected", "up 2h", "45s ago", "3 chats, 7 messages"} {
		if !strings.Contains(healthy, want) {
			t.Fatalf("expected healthy report to contain %q, got:\n%s", want, healthy)
		}
	}

	degradedHelper := formatHealthReport("bluebubbles", &imessage.ConnectorHealth{
		ServerVersion:   "1.9.7",
		PrivateAPI:      true,
		HelperConnected: &helperFalse,
		WSConnected:     true,
	}, now)
	if !strings.Contains(degradedHelper, "Degraded (Private API helper disconnected") || !strings.Contains(degradedHelper, "DISCONNECTED") {
		t.Fatalf("expected degraded helper report, got:\n%s", degradedHelper)
	}

	disconnected := formatHealthReport("bluebubbles", &imessage.ConnectorHealth{
		WSConnected:       false,
		DisconnectedSince: now.Add(-30 * time.Second),
		LastDisconnectErr: "unexpected EOF",
		ServerInfoErr:     "connection refused",
	}, now)
	if !strings.Contains(disconnected, "Disconnected") || !strings.Contains(disconnected, "unexpected EOF") || !strings.Contains(disconnected, "connection refused") {
		t.Fatalf("expected disconnected report details, got:\n%s", disconnected)
	}
}

func TestBackfillMetaIndexesZeroBased(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:portal_bf_index_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				UsernameTemplate:    "imessage_{{.}}",
				DisplaynameTemplate: "{{.}}",
			},
		},
		puppets: make(map[string]*Puppet),
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = &appservice.IntentAPI{UserID: "@bot:example.com"}
	bbAPI, _ := bluebubbles.NewBlueBubblesConnector(br)
	br.IM = bbAPI

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;-;+15551234567"
	dbPortal.MXID = id.RoomID("!room:example.com")
	dbPortal.Insert(nil)

	puppet := &Puppet{
		Puppet: &database.Puppet{ID: "+15551234567", Displayname: "Alice"},
		bridge: br,
		MXID:   "@imessage_15551234567:example.com",
		Intent: &appservice.IntentAPI{UserID: "@imessage_15551234567:example.com"},
	}
	br.puppets["+15551234567"] = puppet

	portal := &Portal{
		Portal:     dbPortal,
		bridge:     br,
		log:        log.DefaultLogger,
		Identifier: imessage.ParseIdentifier(dbPortal.GUID),
	}

	msgs := []*imessage.Message{
		{GUID: "first-msg", ChatGUID: dbPortal.GUID, Sender: imessage.Identifier{LocalID: "+15551234567"}, Text: "hello", Time: time.Now()},
		{GUID: "second-msg", ChatGUID: dbPortal.GUID, Sender: imessage.Identifier{LocalID: "+15551234567"}, Text: "reply", ReplyToGUID: "first-msg", Time: time.Now()},
	}
	events, _, metaIndexes, _, err := portal.convertBackfill(msgs)
	if err != nil {
		t.Fatalf("convertBackfill failed: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("expected 2 events, got %d", len(events))
	}
	if idx, ok := metaIndexes[messageIndex{"first-msg", 0}]; !ok || idx != 0 {
		t.Fatalf("expected first-msg at index 0, got ok=%v idx=%d", ok, idx)
	}
	if idx, ok := metaIndexes[messageIndex{"second-msg", 0}]; !ok || idx != 1 {
		t.Fatalf("expected second-msg at index 1, got ok=%v idx=%d", ok, idx)
	}
}

func TestPortalEffectiveServiceAndSequoiaAny(t *testing.T) {
	zlog := zerolog.Nop()
	br := &IMBridge{
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			IMessage:   imessage.PlatformConfig{Platform: "bluebubbles"},
		},
		puppets: make(map[string]*Puppet),
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = &appservice.IntentAPI{UserID: "@bot:example.com"}
	br.puppets["+15551234567"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15551234567"},
		bridge: br,
		MXID:   "@imessage_15551234567:example.com",
		Intent: &appservice.IntentAPI{UserID: "@imessage_15551234567:example.com"},
	}

	portal := &Portal{
		Portal:     &database.Portal{GUID: "any;-;+15551234567"},
		bridge:     br,
		log:        log.DefaultLogger,
		Identifier: imessage.ParseIdentifier("any;-;+15551234567"),
	}

	// Default before any message arrives
	if got := portal.effectiveService(); got != "iMessage" {
		t.Fatalf("expected default effectiveService 'iMessage', got %q", got)
	}

	// Receiving an RCS message on an any;-; chat switches effectiveService and bridge info
	portal.noteMessageService("RCS")
	if got := portal.effectiveService(); got != "RCS" {
		t.Fatalf("expected effectiveService 'RCS', got %q", got)
	}
	_, info := portal.getBridgeInfo()
	if info.Protocol.ID != "imessage-sms" || info.Protocol.DisplayName != "iMessage (RCS)" || info.Channel.Service != "RCS" {
		t.Fatalf("unexpected RCS bridge info: %+v", info)
	}

	// Switching to SMS updates bridge info to SMS
	portal.noteMessageService("SMS")
	_, smsInfo := portal.getBridgeInfo()
	if smsInfo.Protocol.ID != "imessage-sms" || smsInfo.Protocol.DisplayName != "iMessage (SMS)" {
		t.Fatalf("unexpected SMS bridge info: %+v", smsInfo)
	}
}

func TestUpdateAvatarCleansUpTempFile(t *testing.T) {
	tmpDir := t.TempDir()
	tempAvatar := filepath.Join(tmpDir, "bb-avatar-temp.jpg")
	if err := os.WriteFile(tempAvatar, []byte("avatar-bytes"), 0600); err != nil {
		t.Fatal(err)
	}
	nonTempAvatar := filepath.Join(tmpDir, "mac-avatar-keep.jpg")
	if err := os.WriteFile(nonTempAvatar, []byte("avatar-bytes"), 0600); err != nil {
		t.Fatal(err)
	}

	portal := &Portal{
		Portal:     &database.Portal{GUID: "iMessage;+;chat123"},
		Identifier: imessage.ParseIdentifier("iMessage;+;chat123"),
		log:        log.DefaultLogger,
	}

	// Set matching hash so UpdateAvatar returns early without calling UploadBytes,
	// while still running the deferred temp-file cleanup.
	tempAtt := &imessage.Attachment{PathOnDisk: tempAvatar, IsTemp: true}
	data, _ := os.ReadFile(tempAvatar)
	// First verify non-temp with matching hash is NOT deleted.
	portal.UpdateAvatar(&imessage.Attachment{PathOnDisk: nonTempAvatar, IsTemp: false, DownloadError: "stop-before-upload"}, nil)
	if _, err := os.Stat(nonTempAvatar); err != nil {
		t.Fatalf("non-temp avatar should NOT have been deleted: %v", err)
	}

	// Temp attachment MUST be deleted even if Read() fails or returns early.
	_ = data
	tempAtt.DownloadError = "stop-before-upload"
	portal.UpdateAvatar(tempAtt, nil)
	if _, err := os.Stat(tempAvatar); !os.IsNotExist(err) {
		t.Fatalf("expected temp avatar file to be deleted, stat err=%v", err)
	}
}

type fakeGroupAdminAPI struct {
	imessage.API
	groupAdmin bool
}

func (f *fakeGroupAdminAPI) Capabilities() imessage.ConnectorCapabilities {
	return imessage.ConnectorCapabilities{GroupAdmin: f.groupAdmin}
}

func TestPortalPowerLevelsGroupAdmin(t *testing.T) {
	br := &IMBridge{
		user: &User{User: &database.User{MXID: "@alice:example.com"}},
	}
	br.Bot = &appservice.IntentAPI{UserID: "@bot:example.com"}
	br.IM = &fakeGroupAdminAPI{groupAdmin: true}

	imGroup := &Portal{
		Portal:     &database.Portal{GUID: "iMessage;+;chat123"},
		bridge:     br,
		Identifier: imessage.ParseIdentifier("iMessage;+;chat123"),
	}
	pls := imGroup.GetBasePowerLevels()
	if pls.Invite() != 50 || pls.Kick() != 50 || pls.GetUserLevel("@alice:example.com") != 50 {
		t.Fatalf("expected moderator invite/kick power levels for iMessage group, got invite=%d kick=%d user=%d", pls.Invite(), pls.Kick(), pls.GetUserLevel("@alice:example.com"))
	}

	// Existing room with old locked power levels gets upgraded by updatePowerLevels
	oldPLs := &event.PowerLevelsEventContent{Users: map[id.UserID]int{"@bot:example.com": 100}}
	locked := 99
	oldPLs.InvitePtr = &locked
	oldPLs.KickPtr = &locked
	if !imGroup.updatePowerLevels(oldPLs) {
		t.Fatal("expected updatePowerLevels to migrate old locked power levels")
	}
	if oldPLs.Invite() != 50 || oldPLs.Kick() != 50 || oldPLs.GetUserLevel("@alice:example.com") != 50 {
		t.Fatalf("unexpected migrated power levels: invite=%d kick=%d user=%d", oldPLs.Invite(), oldPLs.Kick(), oldPLs.GetUserLevel("@alice:example.com"))
	}

	// SMS group stays locked at 99
	smsGroup := &Portal{
		Portal:     &database.Portal{GUID: "SMS;+;chat456"},
		bridge:     br,
		Identifier: imessage.ParseIdentifier("SMS;+;chat456"),
	}
	smsPLs := smsGroup.GetBasePowerLevels()
	if smsPLs.Invite() != 99 || smsPLs.Kick() != 99 {
		t.Fatalf("expected SMS group to stay locked at 99, got invite=%d kick=%d", smsPLs.Invite(), smsPLs.Kick())
	}

	// Sequoia any;+; group stays locked until its service is confirmed as iMessage
	anyGroup := &Portal{
		Portal:     &database.Portal{GUID: "any;+;chat789"},
		bridge:     br,
		log:        log.DefaultLogger,
		Identifier: imessage.ParseIdentifier("any;+;chat789"),
	}
	if anyGroup.canManageGroup() {
		t.Fatal("expected any;+; group with unknown service not to enable group admin")
	}
	if pls := anyGroup.GetBasePowerLevels(); pls.Invite() != 99 || pls.Kick() != 99 {
		t.Fatalf("expected unknown-service any;+; group locked at 99, got invite=%d kick=%d", pls.Invite(), pls.Kick())
	}
	anyGroup.noteMessageService("SMS")
	if anyGroup.canManageGroup() {
		t.Fatal("expected any;+; group with SMS service not to enable group admin")
	}
	anyGroup.noteMessageService("iMessage")
	if !anyGroup.canManageGroup() {
		t.Fatal("expected any;+; group with confirmed iMessage service to enable group admin")
	}
	if pls := anyGroup.GetBasePowerLevels(); pls.Invite() != 50 || pls.Kick() != 50 {
		t.Fatalf("expected confirmed iMessage any;+; group to allow invite/kick at 50, got invite=%d kick=%d", pls.Invite(), pls.Kick())
	}
}

type fakeTestIMAPI struct {
	imessage.API
	resolvedGUID       string
	backfillMessages   []*imessage.Message
	lastSendFileName   string
	lastSendFilePath   string
	lastSendFileExists bool
	lastSendFileMime   string
	lastSendFileVoice  bool
	sendFileCalled     bool
	lastSendMsgChatID  string
	lastSendMsgText    string
}

func (f *fakeTestIMAPI) Capabilities() imessage.ConnectorCapabilities {
	return imessage.ConnectorCapabilities{MessageSendResponses: true}
}

func (f *fakeTestIMAPI) ResolveIdentifier(identifier string) (string, error) {
	return f.resolvedGUID, nil
}

func (f *fakeTestIMAPI) PrepareDM(guid string) error { return nil }

func (f *fakeTestIMAPI) GetMessagesSinceDate(chatID string, minDate time.Time, backfillID string) ([]*imessage.Message, error) {
	return f.backfillMessages, nil
}

func (f *fakeTestIMAPI) SendBackfillResult(chatID, backfillID string, success bool, idMap map[string][]id.EventID) {
}

func (f *fakeTestIMAPI) SendMessageBridgeResult(chatID, messageID string, eventID id.EventID, success bool) {
}

func (f *fakeTestIMAPI) SendMessage(chatID, text string, replyTo string, replyToPart int, richLink *imessage.RichLink, metadata imessage.MessageMetadata) (*imessage.SendResponse, error) {
	f.lastSendMsgChatID = chatID
	f.lastSendMsgText = text
	return &imessage.SendResponse{GUID: "out-msg-1", Service: "iMessage", ChatGUID: chatID, Time: time.Now()}, nil
}

func (f *fakeTestIMAPI) SendFile(chatID, text, filename string, pathOnDisk string, replyTo string, replyToPart int, mimeType string, voiceMemo bool, metadata imessage.MessageMetadata) (*imessage.SendResponse, error) {
	f.sendFileCalled = true
	f.lastSendFileName = filename
	f.lastSendFilePath = pathOnDisk
	_, statErr := os.Stat(pathOnDisk)
	f.lastSendFileExists = statErr == nil
	f.lastSendFileMime = mimeType
	f.lastSendFileVoice = voiceMemo
	return &imessage.SendResponse{GUID: "sent-file-1", Service: "SMS", ChatGUID: chatID, Time: time.Now()}, nil
}

func (f *fakeTestIMAPI) SendFileCleanup(sendFileDir string) {
	_ = os.RemoveAll(sendFileDir)
}

func TestStartChatReusesExistingRoomWhenResolveReturnsAny(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:startchat_any_reuse_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var sentMatrixRoom id.RoomID
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/send/m.room.message/") {
			// Path: /_matrix/client/v3/rooms/<roomID>/send/m.room.message/<txn>
			parts := strings.Split(r.URL.Path, "/")
			for i, p := range parts {
				if p == "rooms" && i+1 < len(parts) {
					sentMatrixRoom = id.RoomID(parts[i+1])
					break
				}
			}
			_, _ = w.Write([]byte(`{"event_id":"$in-evt-1"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	makeTestIntent := func(mxid id.UserID, serverURL string) *appservice.IntentAPI {
		as := appservice.Create()
		as.HomeserverDomain = "example.com"
		as.Registration = &appservice.Registration{AppToken: "token"}
		client, err := mautrix.NewClient(serverURL, mxid, "token")
		if err != nil {
			t.Fatal(err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		intent.IsCustomPuppet = true
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership("!original-room:example.com", mxid, event.MembershipJoin)
		return intent
	}

	puppetIntent := makeTestIntent("@imessage_15551234567:example.com", mxSrv.URL)
	botIntent := makeTestIntent("@bot:example.com", mxSrv.URL)

	fakeIM := &fakeTestIMAPI{resolvedGUID: "any;-;+15551234567"}
	newBridge := func() *IMBridge {
		zlog := zerolog.Nop()
		b := &IMBridge{
			DB:            db,
			Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
			portalsByGUID: make(map[string]*Portal),
			portalsByMXID: make(map[id.RoomID]*Portal),
			puppets:       make(map[string]*Puppet),
			user:          &User{User: &database.User{MXID: "@me:example.com"}},
			IM:            fakeIM,
		}
		b.Log = log.DefaultLogger
		b.ZLog = &zlog
		b.Bot = botIntent
		b.puppets["+15551234567"] = &Puppet{
			Puppet: &database.Puppet{ID: "+15551234567", Displayname: "Alice"},
			bridge: b,
			MXID:   "@imessage_15551234567:example.com",
			Intent: puppetIntent,
		}
		return b
	}

	br := newBridge()

	// Pre-existing iMessage;-; portal with a Matrix room (pre-Sequoia migration state)
	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;-;+15551234567"
	dbPortal.MXID = id.RoomID("!original-room:example.com")
	dbPortal.Insert(nil)

	mx := &WebsocketCommandHandler{bridge: br, log: log.DefaultLogger}
	resp, err := mx.StartChat(StartDMRequest{
		Identifier:    "+15551234567",
		ActuallyStart: true,
	})
	if err != nil {
		t.Fatalf("StartChat failed: %v", err)
	}
	if resp.RoomID != "!original-room:example.com" || resp.GUID != "any;-;+15551234567" || resp.JustCreated {
		t.Fatalf("expected StartChat to reuse original room and bind to any;-;+15551234567, got %+v", resp)
	}

	// Simulate restart: reload bridge from SQLite and verify BOTH inbound any;-; message
	// and outbound Matrix reply use the original Matrix room and current BlueBubbles chat.
	brReloaded := newBridge()
	inboundPortal := brReloaded.GetPortalByGUID("any;-;+15551234567")
	if inboundPortal.MXID != "!original-room:example.com" {
		t.Fatalf("expected persisted any;-; portal to resolve to original room, got %q", inboundPortal.MXID)
	}
	if legacyAlias := brReloaded.GetPortalByGUID("iMessage;-;+15551234567"); legacyAlias.MXID != "!original-room:example.com" {
		t.Fatalf("expected legacy iMessage;-; alias to also resolve to original room, got %q", legacyAlias.MXID)
	}

	// Inbound message on any;-; lands in the original Matrix room
	inboundPortal.HandleiMessage(&imessage.Message{
		GUID:     "in-any-1",
		ChatGUID: "any;-;+15551234567",
		Service:  "iMessage",
		Sender:   imessage.Identifier{LocalID: "+15551234567", Service: "iMessage"},
		Text:     "hello after sequoia upgrade",
		Time:     time.Now(),
	})
	if sentMatrixRoom != "!original-room:example.com" {
		t.Fatalf("expected inbound message to be sent to !original-room:example.com, got %q", sentMatrixRoom)
	}

	// Outbound Matrix reply in the original room sends to the current BlueBubbles any;-; chat
	outboundPortal := brReloaded.GetPortalByMXID("!original-room:example.com")
	if outboundPortal == nil {
		t.Fatal("expected GetPortalByMXID to return original room portal")
	}
	outboundPortal.HandleMatrixMessage(&event.Event{
		ID:        "$out-evt-1",
		Sender:    "@me:example.com",
		Timestamp: time.Now().UnixMilli(),
		Type:      event.EventMessage,
		Content: event.Content{
			Parsed: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    "reply from matrix",
			},
		},
	})
	if fakeIM.lastSendMsgChatID != "any;-;+15551234567" || fakeIM.lastSendMsgText != "reply from matrix" {
		t.Fatalf("expected outbound reply to target any;-;+15551234567, got chat=%q text=%q", fakeIM.lastSendMsgChatID, fakeIM.lastSendMsgText)
	}
}

func TestAnyPortalPersistsServiceAcrossRestartForOutboundVoice(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:any_service_restart_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	// First run: receive an SMS message on an any;-; portal so its service is persisted.
	br1 := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		IM:            &fakeTestIMAPI{},
	}
	br1.Log = log.DefaultLogger
	br1.ZLog = &zlog

	dbPortal := db.Portal.New()
	dbPortal.GUID = "any;-;+15557654321"
	dbPortal.LastSeenHandle = "any;-;+15557654321"
	dbPortal.Insert(nil)

	p1 := br1.NewPortal(dbPortal)
	p1.noteMessageService("SMS")

	// Simulate restart: brand-new IMBridge loading the portal fresh from SQLite.
	fakeIM := &fakeTestIMAPI{}
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Minimal OggS header so mimetype.Detect sees audio/ogg
		_, _ = w.Write([]byte("OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x13OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00"))
	}))
	defer mediaSrv.Close()

	mxClient, err := mautrix.NewClient(mediaSrv.URL, "@imessage_15557654321:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	br2 := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		IM:            fakeIM,
	}
	br2.Log = log.DefaultLogger
	br2.ZLog = &zlog
	br2.puppets["+15557654321"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557654321"},
		bridge: br2,
		MXID:   "@imessage_15557654321:example.com",
		Intent: &appservice.IntentAPI{Client: mxClient, UserID: "@imessage_15557654321:example.com"},
	}

	reloaded := br2.GetPortalByGUID("any;-;+15557654321")
	if got := reloaded.effectiveService(); got != "SMS" {
		t.Fatalf("expected reloaded any;-; portal to recover persisted service 'SMS', got %q", got)
	}

	// Send an MSC3245 voice message BEFORE any incoming message after restart:
	// must NOT attempt CAF conversion (which would also fail without ffmpeg / send audio/x-caf).
	evt := &event.Event{
		ID: "$voice-out-1",
		Content: event.Content{
			Raw: map[string]any{
				"org.matrix.msc3245.voice": map[string]any{},
			},
		},
	}
	mxc := id.ContentURI{Homeserver: "example.com", FileID: "voice1"}
	if _, err := reloaded.handleMatrixMediaDirect(mxc, nil, "voice.ogg", "", evt, "", 0, nil); err != nil {
		t.Fatalf("handleMatrixMediaDirect failed on SMS any;-; portal after restart: %v", err)
	}
	if !fakeIM.sendFileCalled || fakeIM.lastSendFileVoice || fakeIM.lastSendFileMime == "audio/x-caf" {
		t.Fatalf("expected SMS voice send to skip CAF conversion, called=%v voiceMemo=%v mime=%q", fakeIM.sendFileCalled, fakeIM.lastSendFileVoice, fakeIM.lastSendFileMime)
	}
}

func TestForwardBackfillAndHandleiMessageCleanUpTempAttachments(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:temp_att_cleanup_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	tmpDir := t.TempDir()
	makeFile := func(name string) string {
		p := filepath.Join(tmpDir, name)
		if err := os.WriteFile(p, []byte("payload"), 0600); err != nil {
			t.Fatal(err)
		}
		return p
	}

	bfTemp := makeFile("bf-dup-temp.bin")
	bfKeep := makeFile("bf-dup-keep.bin")
	echoTemp := makeFile("echo-dup-temp.bin")
	echoKeep := makeFile("echo-dup-keep.bin")
	timeoutTemp := makeFile("timeout-dup-temp.bin")

	fakeIM := &fakeTestIMAPI{
		backfillMessages: []*imessage.Message{
			{
				GUID:     "dup-msg-1",
				ChatGUID: "iMessage;-;+15551234567",
				Text:     "already bridged",
				Time:     time.Now(),
				Attachments: []*imessage.Attachment{
					{GUID: "a1", PathOnDisk: bfTemp, IsTemp: true},
					{GUID: "a2", PathOnDisk: bfKeep, IsTemp: false},
				},
			},
		},
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:     db,
		Config: &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		IM:     fakeIM,
		user:   &User{User: &database.User{MXID: "@me:example.com"}},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;-;+15551234567"
	dbPortal.MXID = id.RoomID("!room:example.com")
	dbPortal.Insert(nil)

	existing := db.Message.New()
	existing.PortalGUID = dbPortal.GUID
	existing.GUID = "dup-msg-1"
	existing.Part = 0
	existing.MXID = "$existing-evt"
	existing.SenderGUID = dbPortal.GUID
	existing.Timestamp = time.Now().Add(-time.Minute).UnixMilli()
	existing.Insert(nil)

	portal := &Portal{
		Portal:       dbPortal,
		bridge:       br,
		log:          log.DefaultLogger,
		Identifier:   imessage.ParseIdentifier(dbPortal.GUID),
		messageDedup: map[string]SentMessage{"timeout.jpg": {EventID: "$timeout-evt", Timestamp: time.Now()}},
	}

	// 1. forwardBackfill skips duplicate message and MUST clean up IsTemp attachment while keeping non-temp.
	portal.forwardBackfill()
	if _, err := os.Stat(bfTemp); !os.IsNotExist(err) {
		t.Fatalf("expected forwardBackfill duplicate temp attachment to be deleted, stat err=%v", err)
	}
	if _, err := os.Stat(bfKeep); err != nil {
		t.Fatalf("expected non-temp attachment in forwardBackfill to remain untouched: %v", err)
	}

	// 2. HandleiMessage duplicate echo (e.g. own outbound media echoed back by BlueBubbles) cleans up IsTemp.
	portal.HandleiMessage(&imessage.Message{
		GUID:     "dup-msg-1",
		ChatGUID: dbPortal.GUID,
		IsFromMe: true,
		Time:     time.Now(),
		Attachments: []*imessage.Attachment{
			{GUID: "a3", PathOnDisk: echoTemp, IsTemp: true},
			{GUID: "a4", PathOnDisk: echoKeep, IsTemp: false},
		},
	})
	if _, err := os.Stat(echoTemp); !os.IsNotExist(err) {
		t.Fatalf("expected HandleiMessage duplicate echo temp attachment to be deleted, stat err=%v", err)
	}
	if _, err := os.Stat(echoKeep); err != nil {
		t.Fatalf("expected non-temp attachment in HandleiMessage to remain untouched: %v", err)
	}

	// 3. HandleiMessage timeout-dedup echo (getIntentForMessage returns nil) cleans up IsTemp.
	portal.HandleiMessage(&imessage.Message{
		GUID:     "timeout-echo-guid",
		ChatGUID: dbPortal.GUID,
		IsFromMe: true,
		Time:     time.Now(),
		Attachments: []*imessage.Attachment{
			{GUID: "a5", FileName: "timeout.jpg", PathOnDisk: timeoutTemp, IsTemp: true},
		},
	})
	if _, err := os.Stat(timeoutTemp); !os.IsNotExist(err) {
		t.Fatalf("expected HandleiMessage timeout-dedup temp attachment to be deleted, stat err=%v", err)
	}

	// 4. Expired timeout-dedup entry must NOT match a later message with the same text.
	portal.messageDedup = map[string]SentMessage{
		"hello again": {
			EventID:   "$old-timeout-evt",
			Timestamp: time.Now().Add(-10 * time.Minute),
			ExpiresAt: time.Now().Add(-1 * time.Minute),
		},
	}
	if portal.isDuplicate(db.Message.New(), &imessage.Message{GUID: "later-msg", Text: "hello again", Time: time.Now()}) {
		t.Fatal("expected expired timeout dedup entry not to match later message")
	}
}

func TestNoteMessageServiceUpdatesGroupPowerLevelsImmediately(t *testing.T) {
	var setPLCalled bool
	var gotInvite, gotKick int
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/state/m.room.power_levels"):
			_, _ = w.Write([]byte(`{"invite":99,"kick":99,"users":{"@bot:example.com":100}}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.power_levels"):
			setPLCalled = true
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if v, ok := body["invite"].(float64); ok {
				gotInvite = int(v)
			}
			if v, ok := body["kick"].(float64); ok {
				gotKick = int(v)
			}
			_, _ = w.Write([]byte(`{"event_id":"$pl-evt"}`))
		default:
			_, _ = w.Write([]byte(`{"event_id":"$state-evt"}`))
		}
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{AppToken: "token"}
	as.StateStore.MarkRegistered("@bot:example.com")
	as.StateStore.SetMembership("!grp:example.com", "@bot:example.com", event.MembershipJoin)
	botClient, err := mautrix.NewClient(mxSrv.URL, "@bot:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	botIntent := as.NewIntentAPI("bot")
	botIntent.Client = botClient
	botIntent.UserID = "@bot:example.com"
	botIntent.IsCustomPuppet = true

	zlog := zerolog.Nop()
	br := &IMBridge{
		Config: &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		user:   &User{User: &database.User{MXID: "@alice:example.com"}},
		IM:     &fakeGroupAdminAPI{groupAdmin: true},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = botIntent

	portal := &Portal{
		Portal:        &database.Portal{GUID: "any;+;chat555", MXID: "!grp:example.com"},
		bridge:        br,
		log:           log.DefaultLogger,
		zlog:          zlog,
		Identifier:    imessage.ParseIdentifier("any;+;chat555"),
		serviceLoaded: true,
	}

	portal.noteMessageService("iMessage")
	if !setPLCalled || gotInvite != 50 || gotKick != 50 {
		t.Fatalf("expected power levels to update immediately on iMessage confirmation, called=%v invite=%d kick=%d", setPLCalled, gotInvite, gotKick)
	}
}

func TestOverlappingDMMigrationsPreserveRoomMapping(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:overlap_dm_migration_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		IM:            &fakeTestIMAPI{resolvedGUID: "any;-;+15559990000"},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.puppets["+15559990000"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15559990000"},
		bridge: br,
		MXID:   "@imessage_15559990000:example.com",
		Intent: &appservice.IntentAPI{UserID: "@imessage_15559990000:example.com"},
	}

	dbPortal := db.Portal.New()
	dbPortal.GUID = "iMessage;-;+15559990000"
	dbPortal.MXID = id.RoomID("!keep-this-room:example.com")
	dbPortal.Insert(nil)

	// Run overlapping concurrent bindExistingDMPortal and duplicate reIDInto calls.
	const workers = 8
	start := make(chan struct{})
	done := make(chan *Portal, workers)
	for i := 0; i < workers; i++ {
		go func() {
			<-start
			done <- br.bindExistingDMPortal("any;-;+15559990000", "iMessage")
		}()
	}
	close(start)

	for i := 0; i < workers; i++ {
		p := <-done
		if p == nil || p.MXID != "!keep-this-room:example.com" || p.GUID != "any;-;+15559990000" {
			t.Fatalf("overlapping migration returned unexpected portal: %+v", p)
		}
	}

	// Direct duplicate reIDInto on the already-migrated portal must also be a safe no-op.
	migrated := br.GetPortalByGUID("any;-;+15559990000")
	if !migrated.reIDInto("any;-;+15559990000", nil, true, false) {
		t.Fatal("duplicate reIDInto to same GUID should return true without deleting portal")
	}

	// Verify SQLite still holds the original room mapping under both GUIDs.
	if row := db.Portal.GetByGUID("any;-;+15559990000"); row == nil || row.MXID != "!keep-this-room:example.com" {
		t.Fatalf("expected DB row for any;-;+15559990000 with original room, got %+v", row)
	}
	if row := db.Portal.GetByGUID("iMessage;-;+15559990000"); row == nil || row.MXID != "!keep-this-room:example.com" {
		t.Fatalf("expected DB alias for iMessage;-;+15559990000 with original room, got %+v", row)
	}
}

func TestReIDIntoAliasingScopedToSequoiaAny(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:reid_scope_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	newBridge := func() *IMBridge {
		zlog := zerolog.Nop()
		b := &IMBridge{
			DB:            db,
			Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
			portalsByGUID: make(map[string]*Portal),
			portalsByMXID: make(map[id.RoomID]*Portal),
			IM:            &fakeTestIMAPI{},
		}
		b.Log = log.DefaultLogger
		b.ZLog = &zlog
		return b
	}

	// 1. Non-Sequoia private-chat re-ID (e.g. legacy mac/iOS ReIDPortal or DisableSMSPortals toggle)
	//    must NOT keep the old GUID aliased in portalsByGUID or merged_chat.
	br1 := newBridge()
	legacyRow := db.Portal.New()
	legacyRow.GUID = "iMessage;-;+15550001111"
	legacyRow.Insert(nil)

	legacyPortal := br1.GetPortalByGUID("iMessage;-;+15550001111")
	defer legacyPortal.stopLoop()
	if !br1.ReIDPortal("iMessage;-;+15550001111", "SMS;-;+15550001111", false) {
		t.Fatal("expected legacy ReIDPortal to succeed")
	}
	if _, stillAliased := br1.portalsByGUID["iMessage;-;+15550001111"]; stillAliased {
		t.Fatal("expected old GUID not to remain aliased in portalsByGUID for non-Sequoia re-ID")
	}
	if br1.portalsByGUID["SMS;-;+15550001111"] != legacyPortal {
		t.Fatal("expected new GUID to map to portal in portalsByGUID")
	}
	// Reload from SQLite: new GUID resolves, old GUID does NOT resolve.
	if row := db.Portal.GetByGUID("SMS;-;+15550001111"); row == nil || row.GUID != "SMS;-;+15550001111" {
		t.Fatalf("expected DB lookup for new GUID SMS;-;+15550001111 to succeed, got %+v", row)
	}
	if row := db.Portal.GetByGUID("iMessage;-;+15550001111"); row != nil {
		t.Fatalf("expected old GUID iMessage;-;+15550001111 not to remain aliased in merged_chat, got %+v", row)
	}

	// 2. Sequoia "any;-;" migration MUST preserve the old GUID alias in both memory and merged_chat.
	seqRow := db.Portal.New()
	seqRow.GUID = "iMessage;-;+15550002222"
	seqRow.Insert(nil)

	seqPortal := br1.GetPortalByGUID("iMessage;-;+15550002222")
	defer seqPortal.stopLoop()
	if !seqPortal.reIDInto("any;-;+15550002222", nil, true, false) {
		t.Fatal("expected Sequoia any;-; reIDInto to succeed")
	}
	if br1.portalsByGUID["iMessage;-;+15550002222"] != seqPortal || br1.portalsByGUID["any;-;+15550002222"] != seqPortal {
		t.Fatal("expected Sequoia any;-; migration to keep both old and new GUIDs in portalsByGUID")
	}
	if row := db.Portal.GetByGUID("any;-;+15550002222"); row == nil || row.GUID != "any;-;+15550002222" {
		t.Fatalf("expected DB lookup for any;-;+15550002222 to succeed, got %+v", row)
	}
	if row := db.Portal.GetByGUID("iMessage;-;+15550002222"); row == nil || row.GUID != "any;-;+15550002222" {
		t.Fatalf("expected DB alias for iMessage;-;+15550002222 -> any;-;+15550002222, got %+v", row)
	}
}

func TestDeletedAndReplacedPortalsStopMessageLoop(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:portal_stop_loop_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
		IM:            &fakeTestIMAPI{},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog

	// 1. Direct Delete() stops handleMessageLoop cleanly and is idempotent.
	p1 := br.GetPortalByGUID("iMessage;-;+15553000001")
	p1.Delete()
	select {
	case <-p1.loopDone:
	case <-time.After(time.Second):
		t.Fatal("deleted portal handleMessageLoop did not exit cleanly")
	}
	// Second Delete() must not panic (sync.Once protects close(portal.stop)).
	p1.Delete()
	// Sending an event after stop must not block even when MatrixMessages buffer is full.
	for i := 0; i < cap(p1.MatrixMessages)+5; i++ {
		p1.ReceiveMatrixEvent(nil, &event.Event{ID: id.EventID("$evt")})
	}

	// 2. ReIDPortal replacing an empty target portal stops the replaced target's loop,
	//    while the surviving portal's loop continues running.
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"event_id":"$state-evt"}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{AppToken: "token"}
	as.StateStore.MarkRegistered("@imessage_15553000002:example.com")
	as.StateStore.SetMembership("!room-src:example.com", "@imessage_15553000002:example.com", event.MembershipJoin)
	mxClient, err := mautrix.NewClient(mxSrv.URL, "@imessage_15553000002:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	puppetIntent := as.NewIntentAPI("imessage_15553000002")
	puppetIntent.Client = mxClient
	puppetIntent.UserID = "@imessage_15553000002:example.com"
	puppetIntent.IsCustomPuppet = true
	br.Bot = &appservice.IntentAPI{UserID: "@bot:example.com"}
	br.puppets = map[string]*Puppet{
		"+15553000002": {
			Puppet: &database.Puppet{ID: "+15553000002"},
			bridge: br,
			MXID:   "@imessage_15553000002:example.com",
			Intent: puppetIntent,
		},
	}

	sourceDB := db.Portal.New()
	sourceDB.GUID = "iMessage;-;+15553000002"
	sourceDB.MXID = "!room-src:example.com"
	sourceDB.Insert(nil)

	emptyTargetDB := db.Portal.New()
	emptyTargetDB.GUID = "SMS;-;+15553000002"
	emptyTargetDB.Insert(nil)

	sourcePortal := br.GetPortalByGUID("iMessage;-;+15553000002")
	defer sourcePortal.stopLoop()
	emptyTargetPortal := br.GetPortalByGUID("SMS;-;+15553000002")

	if !br.ReIDPortal("iMessage;-;+15553000002", "SMS;-;+15553000002", false) {
		t.Fatal("expected ReIDPortal replacing empty target portal to succeed")
	}
	select {
	case <-emptyTargetPortal.loopDone:
	case <-time.After(time.Second):
		t.Fatal("replaced empty target portal handleMessageLoop did not exit cleanly")
	}
	select {
	case <-sourcePortal.loopDone:
		t.Fatal("surviving re-ID'd portal handleMessageLoop should still be running")
	default:
	}

	// 3. ReIDPortal where old portal has no room and target portal already exists:
	//    old portal is deleted and its message loop MUST stop, while target stays alive.
	oldNoRoom := br.GetPortalByGUID("iMessage;-;+15553000003")
	existingTarget := br.GetPortalByGUID("SMS;-;+15553000003")
	defer existingTarget.stopLoop()

	if br.ReIDPortal("iMessage;-;+15553000003", "SMS;-;+15553000003", false) {
		t.Fatal("expected ReIDPortal to return false when target already exists and old portal is nuked")
	}
	select {
	case <-oldNoRoom.loopDone:
	case <-time.After(time.Second):
		t.Fatal("nuked old portal handleMessageLoop did not exit cleanly")
	}
	select {
	case <-existingTarget.loopDone:
		t.Fatal("surviving target portal handleMessageLoop should still be running")
	default:
	}

	// 4. Verify secondary GUID deletion removes key from portalsByGUID (doesn't leave nil entry).
	pSec := br.GetPortalByGUID("any;-;+15553000004")
	pSec.addSecondaryGUIDs([]string{"iMessage;-;+15553000004"})
	br.portalsLock.Lock()
	br.portalsByGUID["iMessage;-;+15553000004"] = pSec
	br.portalsLock.Unlock()
	pSec.Delete()
	select {
	case <-pSec.loopDone:
	case <-time.After(time.Second):
		t.Fatal("deleted portal with secondary GUID did not stop its loop")
	}
	if _, exists := br.portalsByGUID["iMessage;-;+15553000004"]; exists {
		t.Fatal("expected deleted secondary GUID to be removed from portalsByGUID instead of set to nil")
	}
}

type recordingBridgeResultIMAPI struct {
	fakeTestIMAPI
	mu      sync.Mutex
	results []struct {
		chatID    string
		messageID string
		success   bool
	}
}

func (r *recordingBridgeResultIMAPI) SendMessageBridgeResult(chatID, messageID string, eventID id.EventID, success bool) {
	r.mu.Lock()
	r.results = append(r.results, struct {
		chatID    string
		messageID string
		success   bool
	}{chatID: chatID, messageID: messageID, success: success})
	r.mu.Unlock()
}

func pausePortalLoop(t *testing.T, portal *Portal) func() {
	t.Helper()
	portal.backfillLock.Lock()
	portal.backfillWait.Add(1)
	select {
	case portal.backfillStart <- struct{}{}:
	case <-time.After(2 * time.Second):
		portal.backfillWait.Done()
		portal.backfillLock.Unlock()
		t.Fatal("timed out waiting for handleMessageLoop to acknowledge pause")
	}
	return func() {
		portal.backfillWait.Done()
		portal.backfillLock.Unlock()
	}
}

func TestEnqueueSynchronizedWithShutdownNoStrandedMessages(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:enqueue_shutdown_sync_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	recIM := &recordingBridgeResultIMAPI{}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		IM:            recIM,
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog

	portal := br.GetPortalByGUID("iMessage;-;+15554000001")
	// Pause the message loop deterministically so queued messages remain buffered until shutdown drains them.
	unpause := pausePortalLoop(t, portal)

	tmpDir := t.TempDir()
	const totalSenders = 40
	attPaths := make([]string, totalSenders)
	for i := 0; i < totalSenders; i++ {
		p := filepath.Join(tmpDir, fmt.Sprintf("att-%d.bin", i))
		if err := os.WriteFile(p, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		attPaths[i] = p
	}

	// Race senders holding the old portal across stopLoop() and after loopDone closes.
	var accepted, rejected atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < totalSenders; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			msg := &imessage.Message{
				GUID:        fmt.Sprintf("msg-%d", i),
				ChatGUID:    portal.GUID,
				Attachments: []*imessage.Attachment{{GUID: fmt.Sprintf("a-%d", i), PathOnDisk: attPaths[i], IsTemp: true}},
			}
			ok, stopped := portal.enqueueMessage(msg, time.Second)
			if ok {
				accepted.Add(1)
			} else {
				if !stopped {
					t.Errorf("expected stopped=true on rejection for msg-%d", i)
				}
				rejected.Add(1)
				msg.CleanupTempAttachments()
			}
		}()
	}

	close(start)
	portal.stopLoop()
	unpause()
	<-portal.loopDone
	wg.Wait()

	// After loopDone closes, a sender still holding the old portal MUST be rejected cleanly.
	latePath := filepath.Join(tmpDir, "late.bin")
	if err := os.WriteFile(latePath, []byte("late"), 0600); err != nil {
		t.Fatal(err)
	}
	lateMsg := &imessage.Message{
		GUID:        "msg-late",
		ChatGUID:    portal.GUID,
		Attachments: []*imessage.Attachment{{GUID: "a-late", PathOnDisk: latePath, IsTemp: true}},
	}
	if ok, stopped := portal.enqueueMessage(lateMsg, time.Second); ok || !stopped {
		t.Fatalf("expected late enqueue on stopped portal to return (false, true), got (%v, %v)", ok, stopped)
	}

	// Zero stranded messages may remain in portal.Messages.
	if rem := len(portal.Messages); rem != 0 {
		t.Fatalf("expected 0 stranded messages in portal.Messages after loopDone, got %d", rem)
	}

	// Every accepted message must have been accounted for by the final drain (temp file deleted + failure result).
	recIM.mu.Lock()
	gotResults := len(recIM.results)
	for _, res := range recIM.results {
		if res.success {
			t.Fatalf("expected drained message result to report success=false, got %+v", res)
		}
	}
	recIM.mu.Unlock()
	if int32(gotResults) != accepted.Load() {
		t.Fatalf("expected %d failed bridge results for accepted messages, got %d (rejected=%d)", accepted.Load(), gotResults, rejected.Load())
	}
	for i, p := range attPaths {
		if _, err := os.Stat(p); !os.IsNotExist(err) {
			t.Fatalf("temp attachment %d (%s) was leaked, stat err=%v", i, p, err)
		}
	}
}

func TestDrainedEditClearsBlueBubblesInflightState(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:drained_edit_bb_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	wsSendCh := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"data":   map[string]any{"private_api": true, "server_version": "1.9.7"},
			})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(map[string]any{"status": 200, "data": []any{}})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_, _, _ = ws.ReadMessage()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"s1","pingInterval":25000,"pingTimeout":20000}`))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40`))
			for frame := range wsSendCh {
				if err := ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	defer close(wsSendCh)

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			IMessage: imessage.PlatformConfig{
				Platform:            "bluebubbles",
				BlueBubblesURL:      srv.URL,
				BlueBubblesPassword: "pw",
			},
		},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = appservice.Create()

	bbAPI, err := bluebubbles.NewBlueBubblesConnector(br)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	br.IM = bbAPI

	ready := make(chan struct{})
	if err := bbAPI.Start(func() { close(ready) }); err != nil {
		t.Fatalf("bbAPI.Start failed: %v", err)
	}
	defer bbAPI.Stop()
	<-ready

	portal := br.GetPortalByGUID("iMessage;-;+15554000002")
	// Pause handleMessageLoop deterministically so the queued edit is discarded by the drain on stop.
	unpause := pausePortalLoop(t, portal)

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	editFrame := fmt.Sprintf(`42["updated-message",{"guid":"edit-drain-1","isFromMe":true,"text":"edited text","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15554000002"}]}]`, baseMs, baseMs+5000)
	wsSendCh <- editFrame

	var firstEdit *imessage.Message
	select {
	case firstEdit = <-bbAPI.MessageChan():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial edit from BlueBubbles")
	}

	if ok, _ := portal.enqueueMessage(firstEdit, time.Second); !ok {
		t.Fatal("failed to enqueue edit onto portal")
	}

	// Stop the portal and release backfillWait so the drain discards firstEdit and
	// reports SendMessageBridgeResult(..., false) back to BlueBubbles.
	portal.Delete()
	unpause()
	select {
	case <-portal.loopDone:
	case <-time.After(time.Second):
		t.Fatal("portal handleMessageLoop did not exit after Delete")
	}

	// Retry the exact same edit timestamp: BlueBubbles must have cleared inflightEdits
	// and MUST emit the edit again.
	wsSendCh <- editFrame
	select {
	case retried := <-bbAPI.MessageChan():
		if retried.GUID != "edit-drain-1" || !retried.IsEdited || retried.Text != "edited text" {
			t.Fatalf("unexpected retried edit: %+v", retried)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected BlueBubbles to accept retried edit timestamp after drained portal reported failure")
	}
}

func TestReIDIntoFailurePreservesSurvivingPortalLookup(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:reid_fail_preserve_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		IM:            &fakeTestIMAPI{},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog

	portal := br.GetPortalByGUID("iMessage;-;+15555000001")
	defer portal.stopLoop()

	// Force UPDATE portal SET guid=... to fail via a SQLite trigger.
	if _, err := rawDB.Exec(`CREATE TRIGGER block_portal_reid BEFORE UPDATE OF guid ON portal BEGIN SELECT RAISE(ABORT, 'simulated reid failure'); END;`); err != nil {
		t.Fatalf("failed to create abort trigger: %v", err)
	}

	if br.ReIDPortal("iMessage;-;+15555000001", "SMS;-;+15555000001", false) {
		t.Fatal("expected ReIDPortal to return false when DB update fails")
	}

	if portal.GUID != "iMessage;-;+15555000001" {
		t.Fatalf("expected surviving portal GUID to stay unchanged, got %q", portal.GUID)
	}
	if br.portalsByGUID["iMessage;-;+15555000001"] != portal {
		t.Fatal("expected surviving portal to remain cached under old GUID")
	}
	if _, hasNew := br.portalsByGUID["SMS;-;+15555000001"]; hasNew {
		t.Fatal("expected failed target GUID not to be cached in portalsByGUID")
	}
	// Fresh DB lookup (simulating restart) MUST still resolve the surviving portal via merged_chat!
	if row := db.Portal.GetByGUID("iMessage;-;+15555000001"); row == nil || row.GUID != "iMessage;-;+15555000001" {
		t.Fatalf("expected fresh DB lookup for surviving portal to succeed after failed ReID, got %+v", row)
	}

	// Also verify atomic rollback when replacing an empty target portal fails on DB UPDATE.
	srcRow := db.Portal.New()
	srcRow.GUID = "iMessage;-;+15555000002"
	srcRow.MXID = "!src-room:example.com"
	srcRow.Insert(nil)
	srcPortal := br.GetPortalByGUID("iMessage;-;+15555000002")
	defer srcPortal.stopLoop()

	emptyTarget := br.GetPortalByGUID("SMS;-;+15555000002")
	defer emptyTarget.stopLoop()

	if br.ReIDPortal("iMessage;-;+15555000002", "SMS;-;+15555000002", false) {
		t.Fatal("expected ReIDPortal replacing empty target to return false when DB update fails")
	}
	if row := db.Portal.GetByGUID("SMS;-;+15555000002"); row == nil {
		t.Fatal("expected empty target portal row to survive via rollback when DB ReID fails")
	}
	select {
	case <-emptyTarget.loopDone:
		t.Fatal("expected empty target portal loop to remain running when DB ReID fails")
	default:
	}
}

func TestMergeTwoRoomFallbackEvictsRetiredMXIDAndForwardsQueuedMessages(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:merge_two_room_fallback_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var mu sync.Mutex
	sentRooms := make([]id.RoomID, 0)
	sentCh := make(chan id.RoomID, 4)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/send/m.room.message/") {
			parts := strings.Split(r.URL.Path, "/")
			for i, p := range parts {
				if p == "rooms" && i+1 < len(parts) {
					roomID := id.RoomID(parts[i+1])
					mu.Lock()
					sentRooms = append(sentRooms, roomID)
					mu.Unlock()
					sentCh <- roomID
					break
				}
			}
			_, _ = w.Write([]byte(`{"event_id":"$merged-evt-1"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	makeIntent := func(mxid id.UserID, rooms ...id.RoomID) *appservice.IntentAPI {
		as := appservice.Create()
		as.HomeserverDomain = "example.com"
		as.Registration = &appservice.Registration{AppToken: "token"}
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "token")
		if err != nil {
			t.Fatal(err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		intent.IsCustomPuppet = true
		as.StateStore.MarkRegistered(mxid)
		for _, room := range rooms {
			as.StateStore.SetMembership(room, mxid, event.MembershipJoin)
		}
		return intent
	}

	survivorRoom := id.RoomID("!survivor:example.com")
	retiredRoom := id.RoomID("!retired:example.com")

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{Software: bridgeconfig.SoftwareStandard},
			},
		},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
		IM:            &fakeTestIMAPI{},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.SpecVersions = mautrix.RespVersions{}
	br.Bot = makeIntent("@bot:example.com", survivorRoom, retiredRoom)
	br.puppets["+15556000001"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15556000001", Displayname: "Alice"},
		bridge: br,
		MXID:   "@imessage_15556000001:example.com",
		Intent: makeIntent("@imessage_15556000001:example.com", survivorRoom, retiredRoom),
	}
	br.puppets["alice@example.com"] = &Puppet{
		Puppet: &database.Puppet{ID: "alice@example.com", Displayname: "Alice"},
		bridge: br,
		MXID:   "@imessage_alice:example.com",
		Intent: makeIntent("@imessage_alice:example.com", survivorRoom, retiredRoom),
	}

	survRow := db.Portal.New()
	survRow.GUID = "iMessage;-;+15556000001"
	survRow.MXID = survivorRoom
	survRow.Insert(nil)

	retRow := db.Portal.New()
	retRow.GUID = "iMessage;-;alice@example.com"
	retRow.MXID = retiredRoom
	retRow.Insert(nil)

	survivor := br.GetPortalByGUID(survRow.GUID)
	defer survivor.stopLoop()
	retired := br.GetPortalByGUID(retRow.GUID)

	// Buffer a message on retired while its loop is deterministically paused so it is guaranteed
	// to be buffered at merge time even under GOMAXPROCS=1.
	unpauseRetired := pausePortalLoop(t, retired)
	queuedMsg := &imessage.Message{
		GUID:     "queued-during-merge-1",
		ChatGUID: retired.GUID,
		Sender:   imessage.Identifier{LocalID: "+15556000001", Service: "iMessage"},
		Service:  "iMessage",
		Text:     "arrived during merge",
		Time:     time.Now(),
	}
	if ok, _ := retired.enqueueMessage(queuedMsg, time.Second); !ok {
		t.Fatal("failed to queue message on retired portal")
	}

	survivor.Merge([]*Portal{retired})
	unpauseRetired()

	select {
	case <-retired.loopDone:
	case <-time.After(time.Second):
		t.Fatal("retired portal handleMessageLoop did not stop after Merge")
	}

	// Survivor remains reachable; retired room MXID lookup MUST be empty.
	if got := br.GetPortalByMXID(survivorRoom); got != survivor {
		t.Fatalf("expected survivor room lookup to return survivor portal, got %+v", got)
	}
	if got := br.GetPortalByMXID(retiredRoom); got != nil {
		t.Fatalf("expected retired room lookup to return nil after fallback merge, got %+v", got)
	}
	if got := br.GetPortalByGUID(retRow.GUID); got != survivor {
		t.Fatalf("expected retired GUID lookup to resolve to survivor portal, got %+v", got)
	}

	// The buffered message from retired MUST be forwarded to and sent into survivorRoom.
	select {
	case gotRoom := <-sentCh:
		if gotRoom != survivorRoom {
			t.Fatalf("expected queued message to be delivered to survivor room %s, got %s", survivorRoom, gotRoom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for merged portal to deliver message buffered on retired portal")
	}
}

func TestReIDIntoNukedOldPortalForwardsQueuedMessages(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:reid_nuke_forward_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	oldRoom := id.RoomID("!reid-old:example.com")
	newRoom := id.RoomID("!reid-new:example.com")
	sentRooms := make(chan id.RoomID, 4)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/send/m.room.message/") {
			parts := strings.Split(r.URL.Path, "/")
			for i, p := range parts {
				if p == "rooms" && i+1 < len(parts) {
					sentRooms <- id.RoomID(parts[i+1])
					break
				}
			}
			_, _ = w.Write([]byte(`{"event_id":"$reid-fwd-evt-1"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	makeIntent := func(mxid id.UserID) *appservice.IntentAPI {
		as := appservice.Create()
		as.HomeserverDomain = "example.com"
		as.Registration = &appservice.Registration{AppToken: "token"}
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "token")
		if err != nil {
			t.Fatal(err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		intent.IsCustomPuppet = true
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(oldRoom, mxid, event.MembershipJoin)
		as.StateStore.SetMembership(newRoom, mxid, event.MembershipJoin)
		return intent
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{Software: bridgeconfig.SoftwareStandard},
			},
		},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
		IM:            &fakeTestIMAPI{},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.SpecVersions = mautrix.RespVersions{}
	br.Bot = makeIntent("@bot:example.com")
	br.puppets["+15558000001"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15558000001", Displayname: "Alice"},
		bridge: br,
		MXID:   "@imessage_15558000001:example.com",
		Intent: makeIntent("@imessage_15558000001:example.com"),
	}
	br.puppets["a@example.com"] = &Puppet{
		Puppet: &database.Puppet{ID: "a@example.com", Displayname: "Alice"},
		bridge: br,
		MXID:   "@imessage_a_example.com:example.com",
		Intent: makeIntent("@imessage_a_example.com:example.com"),
	}

	oldRow := db.Portal.New()
	oldRow.GUID = "iMessage;-;a@example.com"
	oldRow.MXID = oldRoom
	oldRow.Insert(nil)

	newRow := db.Portal.New()
	newRow.GUID = "iMessage;-;+15558000001"
	newRow.MXID = newRoom
	newRow.Insert(nil)

	oldPortal := br.GetPortalByGUID(oldRow.GUID)
	newPortal := br.GetPortalByGUID(newRow.GUID)
	defer newPortal.stopLoop()

	unpauseOld := pausePortalLoop(t, oldPortal)
	if ok, _ := oldPortal.enqueueMessage(&imessage.Message{
		GUID:     "reid-queued-1",
		ChatGUID: oldPortal.GUID,
		Sender:   imessage.Identifier{LocalID: "+15558000001", Service: "iMessage"},
		Service:  "iMessage",
		Text:     "queued before reid nuke",
		Time:     time.Now(),
	}, time.Second); !ok {
		t.Fatal("failed to queue message on oldPortal")
	}

	if br.ReIDPortal(oldRow.GUID, newRow.GUID, false) {
		t.Fatal("expected ReIDPortal to return false when nuking old portal in favor of existing target")
	}
	unpauseOld()
	select {
	case <-oldPortal.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("oldPortal did not stop after being nuked in ReIDPortal")
	}

	select {
	case gotRoom := <-sentRooms:
		if gotRoom != newRoom {
			t.Fatalf("expected queued message to be forwarded to %s, got %s", newRoom, gotRoom)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for queued message to be forwarded to existing target portal")
	}
}

func TestConvertiMessageFailedAttachmentDoesNotSwallowCaption(t *testing.T) {
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "/_matrix/media/") {
			_, _ = w.Write([]byte(`{"content_uri":"mxc://example.com/uploaded123"}`))
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	mxClient, err := mautrix.NewClient(mxSrv.URL, "@imessage_15551234567:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}
	intent := &appservice.IntentAPI{Client: mxClient, UserID: "@imessage_15551234567:example.com"}

	zlog := zerolog.Nop()
	br := &IMBridge{
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				CaptionInMessage: true,
			},
		},
		IM: &fakeTestIMAPI{},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog

	portal := &Portal{
		Portal: &database.Portal{GUID: "iMessage;-;+15551234567", MXID: "!room:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	// 1) Failed attachment + caption with CaptionInMessage=true must NOT merge caption into m.notice.
	failedMsg := &imessage.Message{
		GUID:     "failed-att-with-caption",
		ChatGUID: portal.GUID,
		Text:     "Here is the important caption",
		Attachments: []*imessage.Attachment{
			{GUID: "att-err-1", FileName: "photo.jpg", DownloadError: "BlueBubbles 404 not found"},
		},
	}
	parts := portal.convertiMessage(failedMsg, intent)
	if len(parts) != 2 {
		t.Fatalf("expected 2 separate parts (m.notice + m.text), got %d", len(parts))
	}
	if parts[0].Content.MsgType != event.MsgNotice {
		t.Fatalf("expected part 0 to be m.notice, got %s", parts[0].Content.MsgType)
	}
	if !strings.Contains(parts[0].Content.Body, "BlueBubbles 404 not found") {
		t.Fatalf("expected part 0 body to preserve error notice, got %q", parts[0].Content.Body)
	}
	if parts[0].Content.FileName != "" {
		t.Fatalf("expected part 0 notice FileName to stay empty, got %q", parts[0].Content.FileName)
	}
	if parts[1].Content.MsgType != event.MsgText || parts[1].Content.Body != "Here is the important caption" {
		t.Fatalf("expected part 1 to be m.text with caption, got type=%s body=%q", parts[1].Content.MsgType, parts[1].Content.Body)
	}

	// 2) Failed attachment + subject + text preserves formatted text as separate m.text.
	failedWithSubject := &imessage.Message{
		GUID:     "failed-att-with-subject",
		ChatGUID: portal.GUID,
		Subject:  "Update",
		Text:     "See details",
		Attachments: []*imessage.Attachment{
			{GUID: "att-err-2", FileName: "doc.pdf", DownloadError: "timeout"},
		},
	}
	parts = portal.convertiMessage(failedWithSubject, intent)
	if len(parts) != 2 {
		t.Fatalf("expected 2 parts for failed attachment with subject+text, got %d", len(parts))
	}
	if parts[0].Content.MsgType != event.MsgNotice || parts[1].Content.MsgType != event.MsgText {
		t.Fatalf("unexpected msgtypes: [0]=%s [1]=%s", parts[0].Content.MsgType, parts[1].Content.MsgType)
	}
	if parts[1].Content.Format != event.FormatHTML || !strings.Contains(parts[1].Content.FormattedBody, "<strong>Update</strong>") {
		t.Fatalf("expected part 1 to preserve formatted subject, got format=%s formatted=%q", parts[1].Content.Format, parts[1].Content.FormattedBody)
	}

	// 3) Failed attachment without text still yields only the single m.notice.
	failedNoText := &imessage.Message{
		GUID:     "failed-att-no-text",
		ChatGUID: portal.GUID,
		Attachments: []*imessage.Attachment{
			{GUID: "att-err-3", FileName: "photo.jpg", DownloadError: "missing"},
		},
	}
	parts = portal.convertiMessage(failedNoText, intent)
	if len(parts) != 1 || parts[0].Content.MsgType != event.MsgNotice {
		t.Fatalf("expected 1 m.notice part when no caption text, got %d parts", len(parts))
	}

	// 4) Control: successful single attachment + caption with CaptionInMessage=true still merges into 1 event.
	tmpFile := filepath.Join(t.TempDir(), "photo.png")
	// Minimal valid PNG header so mimetype.Detect identifies image/png.
	pngBytes := []byte{
		0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 'I', 'H', 'D', 'R',
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53, 0xde,
	}
	if err := os.WriteFile(tmpFile, pngBytes, 0600); err != nil {
		t.Fatal(err)
	}
	okMsg := &imessage.Message{
		GUID:     "ok-att-with-caption",
		ChatGUID: portal.GUID,
		Text:     "Combined caption",
		Attachments: []*imessage.Attachment{
			{GUID: "att-ok-1", FileName: "photo.png", PathOnDisk: tmpFile, MimeType: "image/png"},
		},
	}
	parts = portal.convertiMessage(okMsg, intent)
	if len(parts) != 1 {
		t.Fatalf("expected 1 merged part for successful attachment + caption, got %d", len(parts))
	}
	if parts[0].Content.MsgType != event.MsgImage {
		t.Fatalf("expected merged part to be m.image, got %s", parts[0].Content.MsgType)
	}
	if parts[0].Content.FileName != "photo.png" || parts[0].Content.Body != "Combined caption" {
		t.Fatalf("expected FileName='photo.png' Body='Combined caption', got FileName=%q Body=%q", parts[0].Content.FileName, parts[0].Content.Body)
	}
}

func TestHandleMatrixMediaDirectExtensionInference(t *testing.T) {
	pngBytes := []byte{
		0x89, 'P', 'N', 'G', 0x0d, 0x0a, 0x1a, 0x0a,
		0x00, 0x00, 0x00, 0x0d, 'I', 'H', 'D', 'R',
		0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
		0x08, 0x02, 0x00, 0x00, 0x00, 0x90, 0x77, 0x53, 0xde,
	}
	// QuickTime ISO BMFF header ("ftypqt  ") -> mimetype.Detect returns video/quicktime with Extension ".mov".
	qtBytes := []byte{
		0x00, 0x00, 0x00, 0x14, 'f', 't', 'y', 'p',
		'q', 't', ' ', ' ', 0x00, 0x00, 0x02, 0x00,
		'q', 't', ' ', ' ',
	}
	// MP4 ISO BMFF header ("ftypisom") -> video/mp4 with Extension ".mp4".
	mp4Bytes := []byte{
		0x00, 0x00, 0x00, 0x18, 'f', 't', 'y', 'p',
		'i', 's', 'o', 'm', 0x00, 0x00, 0x02, 0x00,
		'i', 's', 'o', 'm', 'm', 'p', '4', '1',
	}
	// Ogg Opus header -> audio/ogg with Extension ".ogg".
	oggBytes := []byte("OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x13OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	// PDF header -> application/pdf (not image/video/audio, must NOT append extension).
	pdfBytes := []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\n")

	mediaPayloads := map[string][]byte{
		"png": pngBytes,
		"qt":  qtBytes,
		"mp4": mp4Bytes,
		"ogg": oggBytes,
		"pdf": pdfBytes,
	}

	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		parts := strings.Split(strings.TrimSuffix(r.URL.Path, "/"), "/")
		fileID := parts[len(parts)-1]
		data, ok := mediaPayloads[fileID]
		if !ok {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(data)
	}))
	defer mediaSrv.Close()

	mxClient, err := mautrix.NewClient(mediaSrv.URL, "@imessage_15551234567:example.com", "token")
	if err != nil {
		t.Fatal(err)
	}

	zlog := zerolog.Nop()
	tests := []struct {
		name         string
		fileID       string
		inFilename   string
		wantFilename string
		wantMime     string
	}{
		{
			name:         "extensionless image appends .png",
			fileID:       "png",
			inFilename:   "image",
			wantFilename: "image.png",
			wantMime:     "image/png",
		},
		{
			name:         "extensionless quicktime video appends .mov not .quicktime",
			fileID:       "qt",
			inFilename:   "clip",
			wantFilename: "clip.mov",
			wantMime:     "video/quicktime",
		},
		{
			name:         "extensionless mp4 video appends .mp4",
			fileID:       "mp4",
			inFilename:   "movie",
			wantFilename: "movie.mp4",
			wantMime:     "video/mp4",
		},
		{
			name:         "extensionless audio/ogg appends .ogg instead of .oga",
			fileID:       "ogg",
			inFilename:   "recording",
			wantFilename: "recording.ogg",
			wantMime:     "audio/ogg",
		},
		{
			name:         "empty filename with image uses file.png fallback",
			fileID:       "png",
			inFilename:   "",
			wantFilename: "file.png",
			wantMime:     "image/png",
		},
		{
			name:         "empty filename with non-media uses file fallback",
			fileID:       "pdf",
			inFilename:   "",
			wantFilename: "file",
			wantMime:     "application/pdf",
		},
		{
			name:         "filename with existing extension is unchanged",
			fileID:       "png",
			inFilename:   "photo.jpeg",
			wantFilename: "photo.jpeg",
			wantMime:     "image/png",
		},
		{
			name:         "extensionless non-media (application/pdf) is unchanged",
			fileID:       "pdf",
			inFilename:   "document",
			wantFilename: "document",
			wantMime:     "application/pdf",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeIM := &fakeTestIMAPI{}
			br := &IMBridge{
				Config:        &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}},
				portalsByGUID: make(map[string]*Portal),
				portalsByMXID: make(map[id.RoomID]*Portal),
				puppets:       make(map[string]*Puppet),
				IM:            fakeIM,
			}
			br.Log = log.DefaultLogger
			br.ZLog = &zlog
			br.puppets["+15551234567"] = &Puppet{
				Puppet: &database.Puppet{ID: "+15551234567"},
				bridge: br,
				MXID:   "@imessage_15551234567:example.com",
				Intent: &appservice.IntentAPI{Client: mxClient, UserID: "@imessage_15551234567:example.com"},
			}
			portal := &Portal{
				Portal:     &database.Portal{GUID: "iMessage;-;+15551234567", MXID: "!room:example.com"},
				Identifier: imessage.ParseIdentifier("iMessage;-;+15551234567"),
				bridge:     br,
				log:        log.DefaultLogger,
			}

			evt := &event.Event{
				ID:      id.EventID("$media-ext-" + tc.fileID),
				Content: event.Content{Raw: map[string]any{}},
			}
			mxc := id.ContentURI{Homeserver: "example.com", FileID: tc.fileID}
			if _, err := portal.handleMatrixMediaDirect(mxc, nil, tc.inFilename, "", evt, "", 0, nil); err != nil {
				t.Fatalf("handleMatrixMediaDirect failed: %v", err)
			}
			if !fakeIM.sendFileCalled {
				t.Fatal("expected SendFile to be called")
			}
			if !fakeIM.lastSendFileExists {
				t.Fatalf("expected temp file %q to exist on disk during SendFile", fakeIM.lastSendFilePath)
			}
			if fakeIM.lastSendFileName != tc.wantFilename {
				t.Fatalf("expected filename %q, got %q", tc.wantFilename, fakeIM.lastSendFileName)
			}
			if gotBase := filepath.Base(fakeIM.lastSendFilePath); gotBase != tc.wantFilename {
				t.Fatalf("expected prepared file basename %q, got %q (path=%q)", tc.wantFilename, gotBase, fakeIM.lastSendFilePath)
			}
			if fakeIM.lastSendFileMime != tc.wantMime {
				t.Fatalf("expected mime %q, got %q", tc.wantMime, fakeIM.lastSendFileMime)
			}
		})
	}
}

type fakeReactionTapbackAPI struct {
	imessage.API
	caps         imessage.ConnectorCapabilities
	classicCalls []imessage.TapbackType
	customCalls  []string
	nextGUID     int
}

func (f *fakeReactionTapbackAPI) Capabilities() imessage.ConnectorCapabilities {
	return f.caps
}

func (f *fakeReactionTapbackAPI) SendTapback(chatID, targetGUID string, targetPart int, tapback imessage.TapbackType, remove bool) (*imessage.SendResponse, error) {
	f.classicCalls = append(f.classicCalls, tapback)
	f.nextGUID++
	return &imessage.SendResponse{
		GUID:     fmt.Sprintf("classic-%d", f.nextGUID),
		ChatGUID: chatID,
	}, nil
}

func (f *fakeReactionTapbackAPI) SendCustomEmojiTapback(chatID, targetGUID string, targetPart int, emoji string, remove bool) (*imessage.SendResponse, error) {
	f.customCalls = append(f.customCalls, emoji)
	f.nextGUID++
	return &imessage.SendResponse{
		GUID:     fmt.Sprintf("custom-%d", f.nextGUID),
		ChatGUID: chatID,
	}, nil
}

func TestHandleMatrixReactionUnicodeAndSMSFallback(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "reactions.db"), "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"event_id":"$redact"}`))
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

	fakeIM := &fakeReactionTapbackAPI{
		caps: imessage.ConnectorCapabilities{
			SendTapbacks:             true,
			SendCustomEmojiTapbacks:  true,
			MessageStatusCheckpoints: true,
		},
	}

	zlog := zerolog.Nop()
	base := &bridgeconfig.BaseConfig{}
	br := &IMBridge{
		DB:     db,
		Config: &config.Config{BaseConfig: base},
		IM:     fakeIM,
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bot = botIntent

	setupPortal := func(guid string, roomID id.RoomID, msgGUID string, msgMXID id.EventID) *Portal {
		as.StateStore.SetMembership(roomID, "@bot:example.com", event.MembershipJoin)
		dbPortal := db.Portal.New()
		dbPortal.GUID = guid
		dbPortal.MXID = roomID
		dbPortal.Insert(nil)

		dbMsg := db.Message.New()
		dbMsg.PortalGUID = guid
		dbMsg.GUID = msgGUID
		dbMsg.Part = 0
		dbMsg.MXID = msgMXID
		dbMsg.SenderGUID = guid
		dbMsg.Timestamp = 1700000000000
		dbMsg.Insert(nil)

		return &Portal{
			Portal:     dbPortal,
			bridge:     br,
			log:        log.DefaultLogger,
			zlog:       zlog,
			Identifier: imessage.ParseIdentifier(guid),
		}
	}

	reactEvent := func(evtID id.EventID, roomID id.RoomID, targetMXID id.EventID, key string) *event.Event {
		return &event.Event{
			ID:     evtID,
			RoomID: roomID,
			Type:   event.EventReaction,
			Content: event.Content{
				Parsed: &event.ReactionEventContent{
					RelatesTo: event.RelatesTo{
						Type:    event.RelAnnotation,
						EventID: targetMXID,
						Key:     key,
					},
				},
			},
		}
	}

	// 1. iMessage group with custom emoji enabled preserves variants and keeps exact classic glyphs classic.
	imPortal := setupPortal("iMessage;+;grp1", "!im:example.com", "im-msg-1", "$im-msg-1")
	imPortal.HandleMatrixReaction(reactEvent("$r1", "!im:example.com", "$im-msg-1", "❤️"))
	if len(fakeIM.classicCalls) != 1 || fakeIM.classicCalls[0] != imessage.TapbackLove || len(fakeIM.customCalls) != 0 {
		t.Fatalf("expected ❤️ to send classic TapbackLove, classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}

	// Replacing ❤️ with 💙 must send custom emoji 💙 (not fold to TapbackLove and be dropped as duplicate).
	imPortal.HandleMatrixReaction(reactEvent("$r2", "!im:example.com", "$im-msg-1", "💙"))
	if len(fakeIM.customCalls) != 1 || fakeIM.customCalls[0] != "💙" {
		t.Fatalf("expected 💙 to send custom emoji tapback, classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}
	stored := db.Tapback.GetByGUID(imPortal.GUID, "im-msg-1", 0, "")
	if stored == nil || stored.Type != imessage.TapbackCustomEmoji || stored.Emoji != "💙" || stored.MXID != "$r2" {
		t.Fatalf("unexpected stored tapback after 💙: %+v", stored)
	}

	// Replacing 💙 with 👍🏽 and then ❤️🔥 preserves both exact Unicode sequences.
	imPortal.HandleMatrixReaction(reactEvent("$r3", "!im:example.com", "$im-msg-1", "👍🏽"))
	imPortal.HandleMatrixReaction(reactEvent("$r4", "!im:example.com", "$im-msg-1", "❤️🔥"))
	if len(fakeIM.customCalls) != 3 || fakeIM.customCalls[1] != "👍🏽" || fakeIM.customCalls[2] != "❤️🔥" {
		t.Fatalf("expected 👍🏽 and ❤️🔥 custom calls, got %v", fakeIM.customCalls)
	}

	// Invalid custom emoji (ASCII / mxc:// / leading '-') must be rejected without calling connector.
	imPortal.HandleMatrixReaction(reactEvent("$r5", "!im:example.com", "$im-msg-1", "mxc://example.com/img"))
	imPortal.HandleMatrixReaction(reactEvent("$r6", "!im:example.com", "$im-msg-1", "-🔥"))
	if len(fakeIM.customCalls) != 3 || len(fakeIM.classicCalls) != 1 {
		t.Fatalf("invalid custom reactions should not reach connector: classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}

	// 2. Explicit SMS chat must fall back to classic folding and reject non-classic emoji.
	fakeIM.classicCalls = nil
	fakeIM.customCalls = nil
	smsPortal := setupPortal("SMS;+;grp2", "!sms:example.com", "sms-msg-1", "$sms-msg-1")
	smsPortal.HandleMatrixReaction(reactEvent("$sr1", "!sms:example.com", "$sms-msg-1", "💙"))
	smsPortal.HandleMatrixReaction(reactEvent("$sr2", "!sms:example.com", "$sms-msg-1", "👍🏽"))
	smsPortal.HandleMatrixReaction(reactEvent("$sr3", "!sms:example.com", "$sms-msg-1", "🔥"))
	if len(fakeIM.customCalls) != 0 {
		t.Fatalf("SMS portal must never send custom emoji tapbacks, got %v", fakeIM.customCalls)
	}
	if len(fakeIM.classicCalls) != 2 || fakeIM.classicCalls[0] != imessage.TapbackLove || fakeIM.classicCalls[1] != imessage.TapbackLike {
		t.Fatalf("expected SMS portal to fold 💙->love and 👍🏽->like and drop 🔥, got %v", fakeIM.classicCalls)
	}

	// 3. Unified "any;+;" chat resolved to SMS via noteMessageService("SMS") also falls back to classic folding.
	fakeIM.classicCalls = nil
	fakeIM.customCalls = nil
	anySMSPortal := setupPortal("any;+;grp3", "!anysms:example.com", "anysms-msg-1", "$anysms-msg-1")
	anySMSPortal.noteMessageService("SMS")
	anySMSPortal.HandleMatrixReaction(reactEvent("$asr1", "!anysms:example.com", "$anysms-msg-1", "🤣"))
	anySMSPortal.HandleMatrixReaction(reactEvent("$asr2", "!anysms:example.com", "$anysms-msg-1", "🔥"))
	if len(fakeIM.customCalls) != 0 || len(fakeIM.classicCalls) != 1 || fakeIM.classicCalls[0] != imessage.TapbackLaugh {
		t.Fatalf("resolved SMS any-portal should fold 🤣->laugh and reject 🔥: classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}

	// 4. Unresolved "any;+;" portal keeps custom emoji reactions enabled.
	fakeIM.classicCalls = nil
	fakeIM.customCalls = nil
	anyPortal := setupPortal("any;+;grp4", "!any:example.com", "any-msg-1", "$any-msg-1")
	anyPortal.HandleMatrixReaction(reactEvent("$ar1", "!any:example.com", "$any-msg-1", "🤣"))
	if len(fakeIM.customCalls) != 1 || fakeIM.customCalls[0] != "🤣" || len(fakeIM.classicCalls) != 0 {
		t.Fatalf("unresolved any-portal should preserve 🤣 as custom emoji: classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}

	// 5. Explicit RCS and resolved-RCS "any;+;" chats fall back to classic folding like SMS.
	fakeIM.classicCalls = nil
	fakeIM.customCalls = nil
	rcsPortal := setupPortal("RCS;+;grp5", "!rcs:example.com", "rcs-msg-1", "$rcs-msg-1")
	rcsPortal.HandleMatrixReaction(reactEvent("$rcsr1", "!rcs:example.com", "$rcs-msg-1", "💙"))
	rcsPortal.HandleMatrixReaction(reactEvent("$rcsr2", "!rcs:example.com", "$rcs-msg-1", "🔥"))
	if len(fakeIM.customCalls) != 0 || len(fakeIM.classicCalls) != 1 || fakeIM.classicCalls[0] != imessage.TapbackLove {
		t.Fatalf("RCS portal should fold 💙->love and drop 🔥: classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}

	fakeIM.classicCalls = nil
	fakeIM.customCalls = nil
	anyRCSPortal := setupPortal("any;+;grp6", "!anyrcs:example.com", "anyrcs-msg-1", "$anyrcs-msg-1")
	anyRCSPortal.noteMessageService("RCS")
	anyRCSPortal.HandleMatrixReaction(reactEvent("$arcsr1", "!anyrcs:example.com", "$anyrcs-msg-1", "👍🏽"))
	anyRCSPortal.HandleMatrixReaction(reactEvent("$arcsr2", "!anyrcs:example.com", "$anyrcs-msg-1", "🔥"))
	if len(fakeIM.customCalls) != 0 || len(fakeIM.classicCalls) != 1 || fakeIM.classicCalls[0] != imessage.TapbackLike {
		t.Fatalf("resolved RCS any-portal should fold 👍🏽->like and drop 🔥: classic=%v custom=%v", fakeIM.classicCalls, fakeIM.customCalls)
	}
}

type timeoutThenSucceedIMAPI struct {
	fakeTestIMAPI
	sendCount int
}

func (f *timeoutThenSucceedIMAPI) SendMessage(chatID, text string, replyTo string, replyToPart int, richLink *imessage.RichLink, metadata imessage.MessageMetadata) (*imessage.SendResponse, error) {
	f.sendCount++
	if f.sendCount == 1 {
		return nil, imessage.ErrSendTimeout
	}
	return &imessage.SendResponse{
		GUID:     fmt.Sprintf("bb-sent-%d", f.sendCount),
		Service:  "iMessage",
		ChatGUID: chatID,
		Time:     time.Now(),
	}, nil
}

func TestTimeoutDedupDoesNotEnableBodyMatchingForSubsequentSends(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:timeout_dedup_regression_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var (
		mu         sync.Mutex
		sentBodies []string
		nextEvtID  int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.room.message/") {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$mx-msg-%d", nextEvtID)
			if msgtype, _ := body["msgtype"].(string); msgtype == string(event.MsgText) {
				if text, ok := body["body"].(string); ok {
					sentBodies = append(sentBodies, text)
				}
			}
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/") {
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$mx-other-%d", nextEvtID)
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID, custom bool) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		intent.IsCustomPuppet = custom
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!timeout-dedup:example.com")
	dpIntent := makeIntent("@me:example.com", roomID, true)
	botIntent := makeIntent("@bot:example.com", roomID, false)

	zlog := zerolog.Nop()
	imAPI := &timeoutThenSucceedIMAPI{}
	br := &IMBridge{
		DB:            db,
		IM:            imAPI,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = botIntent
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:               &database.User{MXID: "@me:example.com"},
		bridge:             br,
		log:                log.DefaultLogger,
		DoublePuppetIntent: dpIntent,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15559001111")
	portal.MXID = roomID
	portal.Update(nil)
	br.portalsByMXID[portal.MXID] = portal
	puppetMXID := id.UserID("@imessage_15559001111:example.com")
	br.puppets["+15559001111"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15559001111", Displayname: "Friend"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, roomID, false),
	}

	makeMatrixEvt := func(evtID id.EventID, body string) *event.Event {
		return &event.Event{
			ID:        evtID,
			RoomID:    portal.MXID,
			Sender:    "@me:example.com",
			Type:      event.EventMessage,
			Timestamp: time.Now().UnixMilli(),
			Content: event.Content{
				Parsed: &event.MessageEventContent{
					MsgType: event.MsgText,
					Body:    body,
				},
			},
		}
	}

	// 1. First send times out -> allocates timeout dedup entry.
	portal.HandleMatrixMessage(makeMatrixEvt("$evt-timeout", "late message"))
	// Late echo of the timed-out send arrives within expiry window -> must be matched as echo, not re-bridged.
	portal.HandleiMessage(&imessage.Message{
		GUID:     "bb-late-echo",
		ChatGUID: portal.GUID,
		IsFromMe: true,
		ItemType: imessage.ItemTypeMessage,
		Text:     "late message",
		Time:     time.Now(),
	})
	if dbLate := db.Message.GetByGUID(portal.GUID, "bb-late-echo", 0); dbLate == nil || dbLate.MXID != "$evt-timeout" {
		t.Fatalf("expected late echo of timed-out send to map to $evt-timeout, got %+v", dbLate)
	}
	mu.Lock()
	afterLateCount := len(sentBodies)
	mu.Unlock()
	if afterLateCount != 0 {
		t.Fatalf("expected late echo to be deduplicated without sending Matrix message, got %v", sentBodies)
	}

	// 2. Subsequent successful send of "OK" from Matrix -> GUID "bb-sent-2" stored in DB.
	portal.HandleMatrixMessage(makeMatrixEvt("$evt-ok-matrix", "OK"))
	if dbOK1 := db.Message.GetByGUID(portal.GUID, "bb-sent-2", 0); dbOK1 == nil || dbOK1.MXID != "$evt-ok-matrix" {
		t.Fatalf("expected successful Matrix send to store bb-sent-2 -> $evt-ok-matrix, got %+v", dbOK1)
	}

	// 3. Echo of Matrix's "OK" arrives with the matching GUID -> ignored by GUID.
	portal.HandleiMessage(&imessage.Message{
		GUID:     "bb-sent-2",
		ChatGUID: portal.GUID,
		IsFromMe: true,
		ItemType: imessage.ItemTypeMessage,
		Text:     "OK",
		Time:     time.Now(),
	})
	mu.Lock()
	afterEchoCount := len(sentBodies)
	mu.Unlock()
	if afterEchoCount != 0 {
		t.Fatalf("expected GUID echo of Matrix OK not to emit a new Matrix message, got %v", sentBodies)
	}

	// 4. Independent "OK" sent from Messages with a different GUID -> MUST be bridged to Matrix.
	portal.HandleiMessage(&imessage.Message{
		GUID:     "bb-messages-ok-new",
		ChatGUID: portal.GUID,
		IsFromMe: true,
		ItemType: imessage.ItemTypeMessage,
		Text:     "OK",
		Time:     time.Now(),
	})
	mu.Lock()
	gotBodies := append([]string(nil), sentBodies...)
	mu.Unlock()
	if len(gotBodies) != 1 || gotBodies[0] != "OK" {
		t.Fatalf("expected independent Messages \"OK\" to be bridged to Matrix, got sentBodies=%v", gotBodies)
	}
	dbOK2 := db.Message.GetByGUID(portal.GUID, "bb-messages-ok-new", 0)
	if dbOK2 == nil || dbOK2.MXID == "" || dbOK2.MXID == "$evt-ok-matrix" {
		t.Fatalf("expected distinct DB mapping for independent Messages OK, got %+v", dbOK2)
	}
}

func TestForwardBackfillReactionOnlyBatch(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:forward_backfill_reaction_only_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	type sentReaction struct {
		EventID string
		Target  string
		Key     string
		RelType string
	}
	var (
		mu            sync.Mutex
		sentReactions []sentReaction
		nextEvtID     int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.reaction/") {
			var payload struct {
				RelatesTo struct {
					EventID string `json:"event_id"`
					Key     string `json:"key"`
					RelType string `json:"rel_type"`
				} `json:"m.relates_to"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$react-%d", nextEvtID)
			sentReactions = append(sentReactions, sentReaction{
				EventID: evtID,
				Target:  payload.RelatesTo.EventID,
				Key:     payload.RelatesTo.Key,
				RelType: payload.RelatesTo.RelType,
			})
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!backfill-reaction-only:example.com")
	sender := imessage.ParseIdentifier("iMessage;-;+15558881111")
	targetTime := time.Now().Add(-2 * time.Minute)

	fakeIM := &fakeTestIMAPI{
		backfillMessages: []*imessage.Message{
			{
				GUID:     "target-msg-1",
				ChatGUID: "iMessage;-;+15558881111",
				Sender:   sender,
				ItemType: imessage.ItemTypeMessage,
				Text:     "already bridged target",
				Time:     targetTime,
			},
			{
				GUID:     "tapback-unseen-1",
				ChatGUID: "iMessage;-;+15558881111",
				Sender:   sender,
				ItemType: imessage.ItemTypeMessage,
				Time:     targetTime.Add(30 * time.Second),
				Tapback: &imessage.Tapback{
					TargetGUID: "target-msg-1",
					TargetPart: 0,
					Type:       imessage.TapbackLove,
				},
			},
		},
	}

	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            fakeIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", roomID)
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15558881111")
	portal.MXID = roomID
	portal.Update(nil)
	br.portalsByMXID[portal.MXID] = portal

	puppetMXID := id.UserID("@imessage_15558881111:example.com")
	br.puppets["+15558881111"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15558881111", Displayname: "Friend"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, roomID),
	}

	// Seed the stored target message in DB.
	storedTarget := db.Message.New()
	storedTarget.PortalGUID = portal.GUID
	storedTarget.GUID = "target-msg-1"
	storedTarget.Part = 0
	storedTarget.MXID = "$target-evt-1"
	storedTarget.SenderGUID = sender.String()
	storedTarget.Timestamp = targetTime.UnixMilli()
	storedTarget.Insert(nil)

	// 1. Forward-backfill batch where ordinary message is already stored and only unseen tapback remains.
	portal.forwardBackfill()

	mu.Lock()
	gotAfterFirst := append([]sentReaction(nil), sentReactions...)
	mu.Unlock()
	if len(gotAfterFirst) != 1 {
		t.Fatalf("expected 1 Matrix reaction from reaction-only forward backfill, got %d: %+v", len(gotAfterFirst), gotAfterFirst)
	}
	if gotAfterFirst[0].Target != "$target-evt-1" || gotAfterFirst[0].RelType != string(event.RelAnnotation) || gotAfterFirst[0].Key != imessage.TapbackLove.Emoji() {
		t.Fatalf("unexpected reaction event payload: %+v", gotAfterFirst[0])
	}
	storedTapback := db.Tapback.GetByTapbackGUID(portal.GUID, "tapback-unseen-1")
	if storedTapback == nil || storedTapback.MessageGUID != "target-msg-1" || storedTapback.MXID != id.EventID(gotAfterFirst[0].EventID) {
		t.Fatalf("expected stored tapback mapping for tapback-unseen-1, got %+v", storedTapback)
	}

	// 2. Repeat the exact same forward-backfill batch -> room must still contain exactly one reaction.
	portal.forwardBackfill()

	mu.Lock()
	gotAfterRepeat := append([]sentReaction(nil), sentReactions...)
	mu.Unlock()
	if len(gotAfterRepeat) != 1 {
		t.Fatalf("expected repeated reaction-only backfill to remain idempotent (1 reaction), got %d: %+v", len(gotAfterRepeat), gotAfterRepeat)
	}
}

func TestForwardBackfillReplacementReactionRedactsAndUpdates(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:forward_backfill_replace_reaction_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	type sentReaction struct {
		EventID string
		Target  string
		Key     string
	}
	var (
		mu              sync.Mutex
		sentReactions   []sentReaction
		redactedIDs     []string
		rejectRedact403 bool
		nextEvtID       int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.reaction/") {
			var payload struct {
				RelatesTo struct {
					EventID string `json:"event_id"`
					Key     string `json:"key"`
				} `json:"m.relates_to"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$react-%d", nextEvtID)
			sentReactions = append(sentReactions, sentReaction{
				EventID: evtID,
				Target:  payload.RelatesTo.EventID,
				Key:     payload.RelatesTo.Key,
			})
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/redact/") {
			// Path format: /_matrix/client/v3/rooms/<room>/redact/<eventID>/<txnID>
			parts := strings.Split(r.URL.Path, "/redact/")
			if len(parts) == 2 {
				evAndTxn := strings.SplitN(parts[1], "/", 2)
				mu.Lock()
				if rejectRedact403 {
					mu.Unlock()
					w.WriteHeader(http.StatusForbidden)
					_, _ = w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"redaction temporarily forbidden"}`))
					return
				}
				redactedIDs = append(redactedIDs, evAndTxn[0])
				nextEvtID++
				evtID := fmt.Sprintf("$redact-%d", nextEvtID)
				mu.Unlock()
				_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
				return
			}
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!backfill-replace-reaction:example.com")
	sender := imessage.ParseIdentifier("iMessage;-;+15558882222")
	targetTime := time.Now().Add(-3 * time.Minute)

	fakeIM := &fakeTestIMAPI{}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            fakeIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", roomID)
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15558882222")
	portal.MXID = roomID
	portal.Update(nil)
	br.portalsByMXID[portal.MXID] = portal

	puppetMXID := id.UserID("@imessage_15558882222:example.com")
	br.puppets["+15558882222"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15558882222", Displayname: "Friend"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, roomID),
	}

	storedTarget := db.Message.New()
	storedTarget.PortalGUID = portal.GUID
	storedTarget.GUID = "target-replace-1"
	storedTarget.Part = 0
	storedTarget.MXID = "$target-replace-evt-1"
	storedTarget.SenderGUID = sender.String()
	storedTarget.Timestamp = targetTime.UnixMilli()
	storedTarget.Insert(nil)

	// 1. Backfill initial ❤️ reaction.
	fakeIM.backfillMessages = []*imessage.Message{
		{
			GUID:     "tapback-love-1",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(10 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-1",
				TargetPart: 0,
				Type:       imessage.TapbackLove,
			},
		},
	}
	portal.forwardBackfill()

	mu.Lock()
	if len(sentReactions) != 1 || sentReactions[0].Key != imessage.TapbackLove.Emoji() {
		mu.Unlock()
		t.Fatalf("expected 1 ❤️ reaction after first backfill, got %+v", sentReactions)
	}
	loveEventID := sentReactions[0].EventID
	mu.Unlock()

	// 2. Backfill replacement 👍 reaction from the same sender on the same message.
	fakeIM.backfillMessages = []*imessage.Message{
		{
			GUID:     "tapback-like-1",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(20 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-1",
				TargetPart: 0,
				Type:       imessage.TapbackLike,
			},
		},
	}
	portal.forwardBackfill()

	mu.Lock()
	afterReplaceReactions := append([]sentReaction(nil), sentReactions...)
	afterReplaceRedacts := append([]string(nil), redactedIDs...)
	mu.Unlock()
	if len(afterReplaceReactions) != 2 || afterReplaceReactions[1].Key != imessage.TapbackLike.Emoji() {
		t.Fatalf("expected 2 total reactions (❤️ then 👍), got %+v", afterReplaceReactions)
	}
	if len(afterReplaceRedacts) != 1 || afterReplaceRedacts[0] != loveEventID {
		t.Fatalf("expected previous ❤️ event %q to be redacted, got redacts=%v", loveEventID, afterReplaceRedacts)
	}
	updated := db.Tapback.GetByGUID(portal.GUID, "target-replace-1", 0, sender.String())
	if updated == nil || updated.GUID != "tapback-like-1" || updated.Type != imessage.TapbackLike || updated.MXID != id.EventID(afterReplaceReactions[1].EventID) {
		t.Fatalf("expected DB tapback mapping updated to 👍, got %+v", updated)
	}

	// 3. Replay the exact 👍 batch: must send NO additional reaction or redaction.
	portal.forwardBackfill()

	mu.Lock()
	afterReplayReactions := len(sentReactions)
	afterReplayRedacts := len(redactedIDs)
	mu.Unlock()
	if afterReplayReactions != 2 || afterReplayRedacts != 1 {
		t.Fatalf("expected replaying replacement batch to send no additional events, got reactions=%d redacts=%d", afterReplayReactions, afterReplayRedacts)
	}

	// 4. Single batch containing ❤️ followed by 👍 from the same sender collapses to 👍 only.
	storedTarget2 := db.Message.New()
	storedTarget2.PortalGUID = portal.GUID
	storedTarget2.GUID = "target-replace-2"
	storedTarget2.Part = 0
	storedTarget2.MXID = "$target-replace-evt-2"
	storedTarget2.SenderGUID = sender.String()
	storedTarget2.Timestamp = targetTime.Add(30 * time.Second).UnixMilli()
	storedTarget2.Insert(nil)

	fakeIM.backfillMessages = []*imessage.Message{
		{
			GUID:     "tapback-samebatch-love",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(40 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-2",
				TargetPart: 0,
				Type:       imessage.TapbackLove,
			},
		},
		{
			GUID:     "tapback-samebatch-like",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(50 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-2",
				TargetPart: 0,
				Type:       imessage.TapbackLike,
			},
		},
	}
	portal.forwardBackfill()

	mu.Lock()
	finalReactions := append([]sentReaction(nil), sentReactions...)
	mu.Unlock()
	if len(finalReactions) != 3 || finalReactions[2].Target != "$target-replace-evt-2" || finalReactions[2].Key != imessage.TapbackLike.Emoji() {
		t.Fatalf("expected same-batch replacement to emit only final 👍 reaction, got %+v", finalReactions)
	}
	stored2 := db.Tapback.GetByGUID(portal.GUID, "target-replace-2", 0, sender.String())
	if stored2 == nil || stored2.GUID != "tapback-samebatch-like" || stored2.Type != imessage.TapbackLike {
		t.Fatalf("expected DB tapback for target-replace-2 to store final 👍, got %+v", stored2)
	}

	// 4b. Replaying the same-batch ❤️ -> 👍 batch must leave 👍 mapped and issue zero sends or redactions.
	portal.forwardBackfill()

	mu.Lock()
	afterSameBatchReplayReactions := len(sentReactions)
	afterSameBatchReplayRedacts := len(redactedIDs)
	mu.Unlock()
	if afterSameBatchReplayReactions != 3 || afterSameBatchReplayRedacts != 1 {
		t.Fatalf("expected replaying same-batch ❤️->👍 to issue zero sends or redactions, got reactions=%d redacts=%d", afterSameBatchReplayReactions, afterSameBatchReplayRedacts)
	}
	stored2After := db.Tapback.GetByGUID(portal.GUID, "target-replace-2", 0, sender.String())
	if stored2After == nil || stored2After.GUID != "tapback-samebatch-like" || stored2After.Type != imessage.TapbackLike {
		t.Fatalf("expected 👍 to remain mapped after replaying same-batch ❤️->👍, got %+v", stored2After)
	}

	// 5. Failed redaction (HTTP 403) during replacement retains cleanup state so replay redacts ❤️ without sending a second 👍.
	storedTarget3 := db.Message.New()
	storedTarget3.PortalGUID = portal.GUID
	storedTarget3.GUID = "target-replace-3"
	storedTarget3.Part = 0
	storedTarget3.MXID = "$target-replace-evt-3"
	storedTarget3.SenderGUID = sender.String()
	storedTarget3.Timestamp = targetTime.Add(60 * time.Second).UnixMilli()
	storedTarget3.Insert(nil)

	fakeIM.backfillMessages = []*imessage.Message{
		{
			GUID:     "tapback-failredact-love",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(70 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-3",
				TargetPart: 0,
				Type:       imessage.TapbackLove,
			},
		},
	}
	portal.forwardBackfill()

	mu.Lock()
	if len(sentReactions) != 4 || sentReactions[3].Key != imessage.TapbackLove.Emoji() {
		mu.Unlock()
		t.Fatalf("expected ❤️ on target-replace-3, got %+v", sentReactions)
	}
	love3EventID := sentReactions[3].EventID
	rejectRedact403 = true
	mu.Unlock()

	// Replacement 👍 succeeds, but redacting ❤️ fails with HTTP 403.
	fakeIM.backfillMessages = []*imessage.Message{
		{
			GUID:     "tapback-failredact-like",
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(80 * time.Second),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-replace-3",
				TargetPart: 0,
				Type:       imessage.TapbackLike,
			},
		},
	}
	portal.forwardBackfill()

	mu.Lock()
	reactionsAfter403 := len(sentReactions)
	redactsAfter403 := len(redactedIDs)
	rejectRedact403 = false
	mu.Unlock()
	if reactionsAfter403 != 5 || redactsAfter403 != 1 {
		t.Fatalf("expected 👍 sent and ❤️ redaction rejected (403), got reactions=%d redacts=%d", reactionsAfter403, redactsAfter403)
	}

	// Now redactions are allowed: replaying the 👍 batch must redact ❤️ WITHOUT sending a second 👍.
	portal.forwardBackfill()

	mu.Lock()
	reactionsAfterRetry := len(sentReactions)
	redactsAfterRetry := append([]string(nil), redactedIDs...)
	mu.Unlock()
	if reactionsAfterRetry != 5 {
		t.Fatalf("expected replay after 403 redaction NOT to send a second 👍, got reactions=%d", reactionsAfterRetry)
	}
	if len(redactsAfterRetry) != 2 || redactsAfterRetry[1] != love3EventID {
		t.Fatalf("expected replay to redact pending ❤️ event %q, got redacts=%v", love3EventID, redactsAfterRetry)
	}

	// Replaying a third time must issue zero sends and zero redactions.
	portal.forwardBackfill()
	mu.Lock()
	reactionsAfterFinal := len(sentReactions)
	redactsAfterFinal := len(redactedIDs)
	mu.Unlock()
	if reactionsAfterFinal != 5 || redactsAfterFinal != 2 {
		t.Fatalf("expected subsequent replay after cleanup to be a no-op, got reactions=%d redacts=%d", reactionsAfterFinal, redactsAfterFinal)
	}
}

func TestPendingTapbackRedactionLiveCleanupNotFoundAndAttemptCap(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:pending_tapback_redaction_policy_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var (
		mu             sync.Mutex
		redactStatus   int // 0 => 200 OK, 404 => M_NOT_FOUND, 403 => M_FORBIDDEN
		redactAttempts []string
		nextEvtID      int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.reaction/") {
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$live-react-%d", nextEvtID)
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/redact/") {
			parts := strings.Split(r.URL.Path, "/redact/")
			evAndTxn := strings.SplitN(parts[1], "/", 2)
			mu.Lock()
			redactAttempts = append(redactAttempts, evAndTxn[0])
			status := redactStatus
			nextEvtID++
			evtID := fmt.Sprintf("$live-redact-%d", nextEvtID)
			mu.Unlock()
			switch status {
			case http.StatusNotFound:
				w.WriteHeader(http.StatusNotFound)
				_, _ = w.Write([]byte(`{"errcode":"M_NOT_FOUND","error":"Event not found"}`))
			case http.StatusForbidden:
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"Cannot redact"}`))
			default:
				_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			}
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!pending-redact-policy:example.com")
	sender := imessage.ParseIdentifier("iMessage;-;+15558883333")
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            &fakeTestIMAPI{},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", roomID)
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15558883333")
	portal.MXID = roomID
	portal.Update(nil)
	br.portalsByMXID[portal.MXID] = portal

	puppetMXID := id.UserID("@imessage_15558883333:example.com")
	puppetIntent := makeIntent(puppetMXID, roomID)
	br.puppets["+15558883333"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15558883333", Displayname: "Friend"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: puppetIntent,
	}

	seedTarget := func(guid string, mxid id.EventID) {
		m := db.Message.New()
		m.PortalGUID = portal.GUID
		m.GUID = guid
		m.Part = 0
		m.MXID = mxid
		m.SenderGUID = sender.String()
		m.Timestamp = time.Now().Add(-time.Minute).UnixMilli()
		m.Insert(nil)
	}
	seedTapback := func(targetGUID, tbGUID string, typ imessage.TapbackType, mxid id.EventID) {
		tb := db.Tapback.New()
		tb.PortalGUID = portal.GUID
		tb.MessageGUID = targetGUID
		tb.MessagePart = 0
		tb.SenderGUID = sender.String()
		tb.GUID = tbGUID
		tb.Type = typ
		tb.MXID = mxid
		tb.Insert(nil)
	}

	// 1. M_NOT_FOUND clears pending redaction immediately without retrying.
	keyNotFound := tapbackBatchKey{targetGUID: "t-notfound", targetPart: 0, senderGUID: sender.String()}
	mu.Lock()
	redactStatus = http.StatusNotFound
	redactAttempts = nil
	mu.Unlock()
	portal.redactReplacedTapbacks(keyNotFound, puppetIntent, sender.LocalID, "$already-gone")
	if pending := portal.getPendingTapbackRedactions(keyNotFound); len(pending) != 0 {
		t.Fatalf("expected M_NOT_FOUND to clear pending redaction, got %+v", pending)
	}

	// 2. Permanent M_FORBIDDEN retries up to maxPendingTapbackRedactionAttempts then drops.
	keyForbidden := tapbackBatchKey{targetGUID: "t-forbidden", targetPart: 0, senderGUID: sender.String()}
	mu.Lock()
	redactStatus = http.StatusForbidden
	redactAttempts = nil
	mu.Unlock()
	for i := 0; i < maxPendingTapbackRedactionAttempts+2; i++ {
		if i == 0 {
			portal.redactReplacedTapbacks(keyForbidden, puppetIntent, sender.LocalID, "$perm-forbidden")
		} else {
			portal.redactReplacedTapbacks(keyForbidden, puppetIntent, sender.LocalID)
		}
	}
	mu.Lock()
	gotForbiddenAttempts := len(redactAttempts)
	mu.Unlock()
	if gotForbiddenAttempts != maxPendingTapbackRedactionAttempts {
		t.Fatalf("expected permanent M_FORBIDDEN to stop after %d attempts, got %d", maxPendingTapbackRedactionAttempts, gotForbiddenAttempts)
	}
	if pending := portal.getPendingTapbackRedactions(keyForbidden); len(pending) != 0 {
		t.Fatalf("expected pending redaction entry to be cleared after attempt cap, got %+v", pending)
	}

	// 3. Live HandleiMessageTapback replace drains pending redactions from earlier backfill.
	seedTarget("t-live-replace", "$t-live-replace")
	seedTapback("t-live-replace", "tb-live-1", imessage.TapbackLike, "$live-like-1")
	keyLiveReplace := tapbackBatchKey{targetGUID: "t-live-replace", targetPart: 0, senderGUID: sender.String()}
	portal.setPendingTapbackRedactions(keyLiveReplace, []pendingTapbackRedaction{{EventID: "$stale-love-1", Attempts: 1}})
	mu.Lock()
	redactStatus = 0
	redactAttempts = nil
	mu.Unlock()

	portal.HandleiMessageTapback(&imessage.Message{
		GUID:     "tb-live-2",
		ChatGUID: portal.GUID,
		Sender:   sender,
		Time:     time.Now(),
		Tapback: &imessage.Tapback{
			TargetGUID: "t-live-replace",
			TargetPart: 0,
			Type:       imessage.TapbackLaugh,
		},
	})
	mu.Lock()
	replaceRedacts := append([]string(nil), redactAttempts...)
	mu.Unlock()
	if len(replaceRedacts) != 2 || replaceRedacts[0] != "$stale-love-1" || replaceRedacts[1] != "$live-like-1" {
		t.Fatalf("expected live replace to redact both pending $stale-love-1 and replaced $live-like-1, got %v", replaceRedacts)
	}
	if pending := portal.getPendingTapbackRedactions(keyLiveReplace); len(pending) != 0 {
		t.Fatalf("expected pending redactions cleared after live replace, got %+v", pending)
	}

	// 4. Live HandleiMessageTapback remove retains failed redactions for retry and clears KV once they succeed.
	seedTarget("t-live-remove", "$t-live-remove")
	seedTapback("t-live-remove", "tb-rem-1", imessage.TapbackLike, "$live-rem-like")
	keyLiveRemove := tapbackBatchKey{targetGUID: "t-live-remove", targetPart: 0, senderGUID: sender.String()}
	portal.setPendingTapbackRedactions(keyLiveRemove, []pendingTapbackRedaction{{EventID: "$stale-rem-love", Attempts: 1}})
	mu.Lock()
	redactStatus = http.StatusForbidden
	redactAttempts = nil
	mu.Unlock()

	portal.HandleiMessageTapback(&imessage.Message{
		GUID:     "tb-rem-2",
		ChatGUID: portal.GUID,
		Sender:   sender,
		Time:     time.Now(),
		Tapback: &imessage.Tapback{
			TargetGUID: "t-live-remove",
			TargetPart: 0,
			Type:       imessage.TapbackLike,
			Remove:     true,
		},
	})
	mu.Lock()
	removeRedacts := append([]string(nil), redactAttempts...)
	redactStatus = 0
	redactAttempts = nil
	mu.Unlock()
	if len(removeRedacts) != 2 || removeRedacts[0] != "$stale-rem-love" || removeRedacts[1] != "$live-rem-like" {
		t.Fatalf("expected live remove to attempt redacting pending $stale-rem-love and $live-rem-like, got %v", removeRedacts)
	}
	if db.Tapback.GetByGUID(portal.GUID, "t-live-remove", 0, sender.String()) != nil {
		t.Fatal("expected tapback row to be deleted on live remove")
	}
	if pending := portal.getPendingTapbackRedactions(keyLiveRemove); len(pending) != 2 {
		t.Fatalf("expected failed remove redactions retained for retry, got %+v", pending)
	}

	// Subsequent remove/event once redactions succeed clears both pending redactions and removes the KV entry.
	portal.HandleiMessageTapback(&imessage.Message{
		GUID:     "tb-rem-3",
		ChatGUID: portal.GUID,
		Sender:   sender,
		Time:     time.Now(),
		Tapback: &imessage.Tapback{
			TargetGUID: "t-live-remove",
			TargetPart: 0,
			Type:       imessage.TapbackLike,
			Remove:     true,
		},
	})
	mu.Lock()
	retryRemoveRedacts := append([]string(nil), redactAttempts...)
	mu.Unlock()
	if len(retryRemoveRedacts) != 2 || retryRemoveRedacts[0] != "$stale-rem-love" || retryRemoveRedacts[1] != "$live-rem-like" {
		t.Fatalf("expected retry to redact both failed remove events, got %v", retryRemoveRedacts)
	}
	if pending := portal.getPendingTapbackRedactions(keyLiveRemove); len(pending) != 0 {
		t.Fatalf("expected pending redaction KV cleared once redactions succeed, got %+v", pending)
	}
}

type recordingOutboundIMAPI struct {
	fakeTestIMAPI
	mu    sync.Mutex
	sends []struct {
		chatID string
		text   string
	}
	notify chan struct{}
}

func (r *recordingOutboundIMAPI) SendMessage(chatID, text string, replyTo string, replyToPart int, richLink *imessage.RichLink, metadata imessage.MessageMetadata) (*imessage.SendResponse, error) {
	r.mu.Lock()
	r.sends = append(r.sends, struct {
		chatID string
		text   string
	}{chatID: chatID, text: text})
	r.mu.Unlock()
	select {
	case r.notify <- struct{}{}:
	default:
	}
	return &imessage.SendResponse{
		GUID:     fmt.Sprintf("sent-%d", len(r.sends)),
		Service:  "iMessage",
		ChatGUID: chatID,
		Time:     time.Now(),
	}, nil
}

func TestPortalRedirectDrainsQueuedOutboundMatrixMessage(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:portal_redirect_outbound_drain_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var (
		mu             sync.Mutex
		statusPayloads []map[string]any
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/com.beeper.message_send_status/") {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			statusPayloads = append(statusPayloads, body)
			mu.Unlock()
		}
		_, _ = w.Write([]byte(`{"event_id":"$mx-evt"}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, rooms ...id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		for _, roomID := range rooms {
			as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		}
		return intent
	}

	recIM := &recordingOutboundIMAPI{notify: make(chan struct{}, 4)}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            recIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:                "@me:example.com",
				UsernameTemplate:    "imessage_{{.}}",
				MessageStatusEvents: true,
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", "!retired:example.com", "!survivor:example.com", "!deleted:example.com")
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	puppetMXID := id.UserID("@imessage_15557000001:example.com")
	br.puppets["+15557000001"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557000001", Displayname: "Peer"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, "!retired:example.com", "!survivor:example.com", "!deleted:example.com"),
	}

	// 1. Pause retired portal loop, enqueue an outbound Matrix message, redirect into survivor, then resume.
	retired := br.GetPortalByGUID("SMS;-;+15557000001")
	retired.MXID = "!retired:example.com"
	retired.Update(nil)

	survivor := br.GetPortalByGUID("iMessage;-;+15557000001")
	survivor.MXID = "!survivor:example.com"
	survivor.Update(nil)
	defer survivor.stopLoop()

	unpause := pausePortalLoop(t, retired)

	outboundEvt := &event.Event{
		ID:        "$mx-outbound-1",
		RoomID:    retired.MXID,
		Sender:    "@me:example.com",
		Type:      event.EventMessage,
		Timestamp: time.Now().UnixMilli(),
		Content: event.Content{
			Parsed: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    "hello across merge",
			},
		},
	}
	retired.ReceiveMatrixEvent(nil, outboundEvt)
	retired.stopLoopInto(survivor)
	unpause()

	select {
	case <-retired.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("retired portal handleMessageLoop did not exit")
	}

	select {
	case <-recIM.notify:
	case <-time.After(2 * time.Second):
		t.Fatal("expected queued outbound Matrix message to be delivered to surviving portal")
	}

	// Stop survivor to flush its loop before asserting exact-once delivery.
	survivor.stopLoop()
	select {
	case <-survivor.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("survivor portal handleMessageLoop did not exit")
	}

	recIM.mu.Lock()
	gotSends := append([]struct {
		chatID string
		text   string
	}(nil), recIM.sends...)
	recIM.mu.Unlock()
	if len(gotSends) != 1 || gotSends[0].chatID != survivor.GUID || gotSends[0].text != "hello across merge" {
		t.Fatalf("expected exactly one outbound send to survivor %s, got %+v", survivor.GUID, gotSends)
	}

	// 2. Portal stopped without a redirect target emits an explicit failure status for queued outbound message.
	deleted := br.GetPortalByGUID("any;-;+15557000001")
	deleted.MXID = "!deleted:example.com"
	deleted.Update(nil)

	unpauseDeleted := pausePortalLoop(t, deleted)
	deleted.ReceiveMatrixEvent(nil, &event.Event{
		ID:        "$mx-outbound-orphan",
		RoomID:    deleted.MXID,
		Sender:    "@me:example.com",
		Type:      event.EventMessage,
		Timestamp: time.Now().UnixMilli(),
		Content: event.Content{
			Parsed: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    "no target",
			},
		},
	})
	deleted.stopLoop()
	unpauseDeleted()

	select {
	case <-deleted.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("deleted portal handleMessageLoop did not exit")
	}

	mu.Lock()
	gotStatuses := append([]map[string]any(nil), statusPayloads...)
	mu.Unlock()
	var foundFailure bool
	for _, st := range gotStatuses {
		if rel, ok := st["m.relates_to"].(map[string]any); ok && rel["event_id"] == "$mx-outbound-orphan" {
			foundFailure = true
		}
	}
	if !foundFailure {
		t.Fatalf("expected explicit failure status for undeliverable drained Matrix message, got %+v", gotStatuses)
	}

	// 3. Event arriving via ReceiveMatrixEvent right after stopLoop() (without redirect target)
	//    also emits an explicit failure status consistently with drained events.
	deleted.ReceiveMatrixEvent(nil, &event.Event{
		ID:        "$mx-outbound-post-stop",
		RoomID:    deleted.MXID,
		Sender:    "@me:example.com",
		Type:      event.EventMessage,
		Timestamp: time.Now().UnixMilli(),
		Content: event.Content{
			Parsed: &event.MessageEventContent{
				MsgType: event.MsgText,
				Body:    "after stop",
			},
		},
	})
	mu.Lock()
	gotPostStopStatuses := append([]map[string]any(nil), statusPayloads...)
	mu.Unlock()
	var foundPostStopFailure bool
	for _, st := range gotPostStopStatuses {
		if rel, ok := st["m.relates_to"].(map[string]any); ok && rel["event_id"] == "$mx-outbound-post-stop" {
			foundPostStopFailure = true
		}
	}
	if !foundPostStopFailure {
		t.Fatalf("expected explicit failure status for post-stop ReceiveMatrixEvent, got %+v", gotPostStopStatuses)
	}
}

func TestHandleMessageRevokeMultipartPartialRedactionFailure(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:multipart_revoke_partial_fail_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var (
		mu              sync.Mutex
		failCaptionOnce = true
		redacted        []string
		nextEvtID       int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/redact/") {
			parts := strings.Split(r.URL.Path, "/redact/")
			evAndTxn := strings.SplitN(parts[1], "/", 2)
			targetID := evAndTxn[0]

			mu.Lock()
			if targetID == "$caption-evt" && failCaptionOnce {
				failCaptionOnce = false
				mu.Unlock()
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"temporary homeserver error"}`))
				return
			}
			redacted = append(redacted, targetID)
			nextEvtID++
			evtID := fmt.Sprintf("$redact-%d", nextEvtID)
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!revoke-multipart:example.com")
	sender := imessage.ParseIdentifier("iMessage;-;+15557000002")
	recIM := &recordingBridgeResultIMAPI{}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            recIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", roomID)
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15557000002")
	portal.MXID = roomID
	portal.Update(nil)
	defer portal.stopLoop()

	puppetMXID := id.UserID("@imessage_15557000002:example.com")
	br.puppets["+15557000002"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557000002", Displayname: "Sender"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, roomID),
	}

	// Seed a photo (part 0) and a separately bridged caption (part 1) sharing one GUID.
	ts := time.Now().Add(-time.Minute).UnixMilli()
	photoPart := db.Message.New()
	photoPart.PortalGUID = portal.GUID
	photoPart.GUID = "msg-photo-caption"
	photoPart.Part = 0
	photoPart.MXID = "$photo-evt"
	photoPart.SenderGUID = sender.String()
	photoPart.Timestamp = ts
	photoPart.Insert(nil)

	captionPart := db.Message.New()
	captionPart.PortalGUID = portal.GUID
	captionPart.GUID = "msg-photo-caption"
	captionPart.Part = 1
	captionPart.MXID = "$caption-evt"
	captionPart.SenderGUID = sender.String()
	captionPart.Timestamp = ts
	captionPart.Insert(nil)

	retractMsg := &imessage.Message{
		GUID:        "msg-photo-caption",
		ChatGUID:    portal.GUID,
		Sender:      sender,
		ItemType:    imessage.ItemTypeMessage,
		IsRetracted: true,
		Time:        time.Now(),
	}

	// 1. First unsend attempt: photo redaction succeeds, caption redaction returns HTTP 500.
	//    Must report failure, delete only part 0, and leave part 1 retryable in DB.
	portal.HandleiMessage(retractMsg)

	recIM.mu.Lock()
	firstResults := append([]struct {
		chatID    string
		messageID string
		success   bool
	}(nil), recIM.results...)
	recIM.mu.Unlock()
	if len(firstResults) != 1 || firstResults[0].success {
		t.Fatalf("expected failed bridge result on partial redaction failure, got %+v", firstResults)
	}
	if db.Message.GetByGUID(portal.GUID, "msg-photo-caption", 0) != nil {
		t.Fatal("expected redacted photo part 0 to be deleted from DB")
	}
	if db.Message.GetByGUID(portal.GUID, "msg-photo-caption", 1) == nil {
		t.Fatal("expected failed caption part 1 to remain in DB for retry")
	}

	// 2. Retry unsend: caption redaction now succeeds, bridge reports success, both parts are gone.
	portal.HandleiMessage(retractMsg)

	recIM.mu.Lock()
	secondResults := append([]struct {
		chatID    string
		messageID string
		success   bool
	}(nil), recIM.results...)
	recIM.mu.Unlock()
	if len(secondResults) != 2 || !secondResults[1].success {
		t.Fatalf("expected second revoke retry to succeed after both parts redacted, got %+v", secondResults)
	}
	remaining, remErr := db.Message.GetAllByGUID(portal.GUID, "msg-photo-caption")
	if remErr != nil {
		t.Fatalf("GetAllByGUID failed: %v", remErr)
	}
	if len(remaining) != 0 {
		t.Fatalf("expected all message parts deleted after full redaction, got %+v", remaining)
	}
	mu.Lock()
	gotRedacted := append([]string(nil), redacted...)
	mu.Unlock()
	if len(gotRedacted) != 2 || gotRedacted[0] != "$photo-evt" || gotRedacted[1] != "$caption-evt" {
		t.Fatalf("expected both photo and caption redacted exactly once, got %v", gotRedacted)
	}

	// 3. Replaying the explicit retraction through HandleiMessage after all mappings are gone
	//    must still acknowledge success and issue no additional Matrix redactions.
	portal.HandleiMessage(retractMsg)

	recIM.mu.Lock()
	thirdResults := append([]struct {
		chatID    string
		messageID string
		success   bool
	}(nil), recIM.results...)
	recIM.mu.Unlock()
	if len(thirdResults) != 3 || !thirdResults[2].success {
		t.Fatalf("expected replayed HandleiMessage retraction with 0 stored parts to report success, got %+v", thirdResults)
	}
	mu.Lock()
	afterThirdRedacts := len(redacted)
	mu.Unlock()
	if afterThirdRedacts != 2 {
		t.Fatalf("expected no additional redactions on replayed completed unsend, got %d", afterThirdRedacts)
	}

	// 4. Unreadable DB (closed database) must report failure through HandleiMessage so the unsend remains retryable.
	_ = rawDB.Close()
	if _, err := db.Message.GetAllByGUID(portal.GUID, "msg-photo-caption"); err == nil {
		t.Fatal("expected GetAllByGUID to return an error when database is closed")
	}
	portal.HandleiMessage(retractMsg)

	recIM.mu.Lock()
	fourthResults := append([]struct {
		chatID    string
		messageID string
		success   bool
	}(nil), recIM.results...)
	recIM.mu.Unlock()
	if len(fourthResults) != 4 || fourthResults[3].success {
		t.Fatalf("expected HandleiMessage retraction on closed DB to report failure, got %+v", fourthResults)
	}
	mu.Lock()
	afterClosedRedacts := len(redacted)
	mu.Unlock()
	if afterClosedRedacts != 2 {
		t.Fatalf("expected no additional redactions on closed-DB failure, got %d", afterClosedRedacts)
	}
}

func TestForwardBackfillAddThenRemoveSameBatchAndPendingRedactionSweep(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:forward_backfill_add_remove_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	var (
		mu            sync.Mutex
		sentReactions []string
		redactedIDs   []string
		nextEvtID     int
	)
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.reaction/") {
			var payload struct {
				RelatesTo struct {
					Key string `json:"key"`
				} `json:"m.relates_to"`
			}
			_ = json.NewDecoder(r.Body).Decode(&payload)
			mu.Lock()
			nextEvtID++
			evtID := fmt.Sprintf("$react-%d", nextEvtID)
			sentReactions = append(sentReactions, payload.RelatesTo.Key)
			mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/redact/") {
			parts := strings.Split(r.URL.Path, "/redact/")
			evAndTxn := strings.SplitN(parts[1], "/", 2)
			targetID := evAndTxn[0]
			mu.Lock()
			redactedIDs = append(redactedIDs, targetID)
			nextEvtID++
			evtID := fmt.Sprintf("$redact-%d", nextEvtID)
			mu.Unlock()
			if strings.Contains(targetID, "forbidden") {
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"Cannot redact"}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	defer mxSrv.Close()

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID, roomID id.RoomID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok")
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		return intent
	}

	roomID := id.RoomID("!backfill-add-remove:example.com")
	sender := imessage.ParseIdentifier("iMessage;-;+15558884444")
	targetTime := time.Now().Add(-3 * time.Minute)

	fakeIM := &fakeTestIMAPI{}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            fakeIM,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:             "@me:example.com",
				UsernameTemplate: "imessage_{{.}}",
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com", roomID)
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}

	portal := br.GetPortalByGUID("iMessage;-;+15558884444")
	portal.MXID = roomID
	portal.Update(nil)
	br.portalsByMXID[portal.MXID] = portal
	defer portal.stopLoop()

	puppetMXID := id.UserID("@imessage_15558884444:example.com")
	br.puppets["+15558884444"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15558884444", Displayname: "Friend"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID, roomID),
	}

	storedTarget := db.Message.New()
	storedTarget.PortalGUID = portal.GUID
	storedTarget.GUID = "target-add-remove-1"
	storedTarget.Part = 0
	storedTarget.MXID = "$target-add-remove-evt-1"
	storedTarget.SenderGUID = sender.String()
	storedTarget.Timestamp = targetTime.UnixMilli()
	storedTarget.Insert(nil)

	tapbackMsg := func(guid string, offset time.Duration, typ imessage.TapbackType, remove bool) *imessage.Message {
		return &imessage.Message{
			GUID:     guid,
			ChatGUID: portal.GUID,
			Sender:   sender,
			ItemType: imessage.ItemTypeMessage,
			Time:     targetTime.Add(offset),
			Tapback: &imessage.Tapback{
				TargetGUID: "target-add-remove-1",
				TargetPart: 0,
				Type:       typ,
				Remove:     remove,
			},
		}
	}

	// 1. [add ❤️, remove ❤️] in one forward-backfill batch must not resurrect ❤️.
	fakeIM.backfillMessages = []*imessage.Message{
		tapbackMsg("tapback-add-love", 10*time.Second, imessage.TapbackLove, false),
		tapbackMsg("tapback-remove-love", 20*time.Second, imessage.TapbackLove, true),
	}
	portal.forwardBackfill()

	mu.Lock()
	gotReactions := append([]string(nil), sentReactions...)
	mu.Unlock()
	if len(gotReactions) != 0 {
		t.Fatalf("expected no reaction emitted for [add, remove] batch, got %v", gotReactions)
	}
	if tb := db.Tapback.GetByGUID(portal.GUID, "target-add-remove-1", 0, sender.String()); tb != nil {
		t.Fatalf("expected no stored tapback after [add, remove] batch, got %+v", tb)
	}

	// 2. A reaction stored before the batch is redacted when the batch ends in a removal.
	fakeIM.backfillMessages = []*imessage.Message{
		tapbackMsg("tapback-add-like", 30*time.Second, imessage.TapbackLike, false),
	}
	portal.forwardBackfill()
	stored := db.Tapback.GetByGUID(portal.GUID, "target-add-remove-1", 0, sender.String())
	if stored == nil {
		t.Fatal("expected 👍 tapback to be stored")
	}
	fakeIM.backfillMessages = []*imessage.Message{
		tapbackMsg("tapback-add-laugh", 40*time.Second, imessage.TapbackLaugh, false),
		tapbackMsg("tapback-remove-laugh", 50*time.Second, imessage.TapbackLaugh, true),
	}
	portal.forwardBackfill()

	mu.Lock()
	gotReactions = append([]string(nil), sentReactions...)
	gotRedacts := append([]string(nil), redactedIDs...)
	mu.Unlock()
	if len(gotReactions) != 1 || gotReactions[0] != imessage.TapbackLike.Emoji() {
		t.Fatalf("expected only the stored 👍 to have been emitted, got %v", gotReactions)
	}
	if len(gotRedacts) != 1 || gotRedacts[0] != string(stored.MXID) {
		t.Fatalf("expected stored 👍 %s to be redacted by trailing removal, got %v", stored.MXID, gotRedacts)
	}
	if tb := db.Tapback.GetByGUID(portal.GUID, "target-add-remove-1", 0, sender.String()); tb != nil {
		t.Fatalf("expected stored tapback deleted after trailing removal, got %+v", tb)
	}

	// 3. Orphaned pending_tapback_redaction:* entries are retried, expired or dropped by the sweep.
	now := time.Now()
	orphanKey := tapbackBatchKey{targetGUID: "target-orphan", targetPart: 0, senderGUID: sender.String()}
	expiredKey := tapbackBatchKey{targetGUID: "target-expired", targetPart: 0, senderGUID: sender.String()}
	forbiddenKey := tapbackBatchKey{targetGUID: "target-forbidden", targetPart: 0, senderGUID: sender.String()}
	legacyKey := tapbackBatchKey{targetGUID: "target-legacy", targetPart: 0, senderGUID: sender.String()}
	portal.setPendingTapbackRedactions(orphanKey, []pendingTapbackRedaction{{EventID: "$orphan", Attempts: 1, FirstFailedAt: now.Add(-time.Hour).UnixMilli()}})
	portal.setPendingTapbackRedactions(expiredKey, []pendingTapbackRedaction{{EventID: "$expired", Attempts: 1, FirstFailedAt: now.Add(-pendingTapbackRedactionTTL - time.Hour).UnixMilli()}})
	portal.setPendingTapbackRedactions(forbiddenKey, []pendingTapbackRedaction{
		{EventID: "$forbidden-retry", Attempts: 1, FirstFailedAt: now.Add(-time.Hour).UnixMilli()},
		{EventID: "$forbidden-capped", Attempts: maxPendingTapbackRedactionAttempts - 1, FirstFailedAt: now.Add(-time.Hour).UnixMilli()},
	})
	db.KV.Set(portal.pendingTapbackRedactionKVKey(legacyKey), `["$legacy-forbidden"]`)
	missingPortalKey := database.KVPendingTapbackRedactionPrefix + `["iMessage;-;+15550000000","t",0,"s"]`
	db.KV.Set(missingPortalKey, `[{"event_id":"$missing","attempts":1,"first_failed_at":1}]`)

	mu.Lock()
	redactedIDs = nil
	mu.Unlock()
	br.sweepPendingTapbackRedactions(now)

	mu.Lock()
	sweptRedacts := append([]string(nil), redactedIDs...)
	mu.Unlock()
	sort.Strings(sweptRedacts)
	expectedRedacts := []string{"$forbidden-capped", "$forbidden-retry", "$legacy-forbidden", "$orphan"}
	if strings.Join(sweptRedacts, ",") != strings.Join(expectedRedacts, ",") {
		t.Fatalf("expected sweep to retry %v (not expired/missing-portal entries), got %v", expectedRedacts, sweptRedacts)
	}
	if got := portal.getPendingTapbackRedactions(orphanKey); len(got) != 0 {
		t.Fatalf("expected successfully redacted orphan to be cleared, got %+v", got)
	}
	if got := portal.getPendingTapbackRedactions(expiredKey); len(got) != 0 {
		t.Fatalf("expected expired pending redaction to be pruned, got %+v", got)
	}
	if got := db.KV.Get(missingPortalKey); got != "" {
		t.Fatalf("expected pending redaction for missing portal to be dropped, got %q", got)
	}
	gotForbidden := portal.getPendingTapbackRedactions(forbiddenKey)
	if len(gotForbidden) != 1 || gotForbidden[0].EventID != "$forbidden-retry" || gotForbidden[0].Attempts != 2 {
		t.Fatalf("expected only uncapped failing entry to remain with incremented attempts, got %+v", gotForbidden)
	}
	gotLegacy := portal.getPendingTapbackRedactions(legacyKey)
	if len(gotLegacy) != 1 || gotLegacy[0].FirstFailedAt != now.UnixMilli() || gotLegacy[0].Attempts != 1 {
		t.Fatalf("expected legacy entry to be stamped and retained, got %+v", gotLegacy)
	}

	// Once the legacy entry's stamped age passes the TTL it is pruned without another attempt.
	mu.Lock()
	redactedIDs = nil
	mu.Unlock()
	br.sweepPendingTapbackRedactions(now.Add(pendingTapbackRedactionTTL + time.Minute))
	if got := portal.getPendingTapbackRedactions(legacyKey); len(got) != 0 {
		t.Fatalf("expected legacy entry to expire after TTL, got %+v", got)
	}
	if got := portal.getPendingTapbackRedactions(forbiddenKey); len(got) != 0 {
		t.Fatalf("expected remaining failing entry to expire after TTL, got %+v", got)
	}
	mu.Lock()
	afterExpiryRedacts := len(redactedIDs)
	mu.Unlock()
	if afterExpiryRedacts != 0 {
		t.Fatalf("expected no redaction attempts for expired entries, got %d", afterExpiryRedacts)
	}
}

type redirectTestRecorder struct {
	mu       sync.Mutex
	statuses []struct {
		roomID  string
		eventID string
	}
	messages []struct {
		roomID string
		sender string
	}
	redactions []struct {
		roomID  string
		eventID string
		sender  string
	}
	nextEvtID int
}

func (r *redirectTestRecorder) statusesFor(eventID string) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var rooms []string
	for _, st := range r.statuses {
		if st.eventID == eventID {
			rooms = append(rooms, st.roomID)
		}
	}
	return rooms
}

type redirectTestIMAPI struct {
	recordingOutboundIMAPI
	groupNames chan [2]string
	results    chan bool
}

func (f *redirectTestIMAPI) Capabilities() imessage.ConnectorCapabilities {
	return imessage.ConnectorCapabilities{MessageSendResponses: true, GroupAdmin: true}
}

func (f *redirectTestIMAPI) SetGroupName(chatID, name string) error {
	f.groupNames <- [2]string{chatID, name}
	return nil
}
func (f *redirectTestIMAPI) AddGroupParticipant(chatID, address string) error    { return nil }
func (f *redirectTestIMAPI) RemoveGroupParticipant(chatID, address string) error { return nil }
func (f *redirectTestIMAPI) SetGroupAvatar(chatID, filename string, data []byte) error {
	return nil
}
func (f *redirectTestIMAPI) RemoveGroupAvatar(chatID string) error { return nil }
func (f *redirectTestIMAPI) LeaveGroup(chatID string) error        { return nil }

func (f *redirectTestIMAPI) SendMessageBridgeResult(chatID, messageID string, eventID id.EventID, success bool) {
	select {
	case f.results <- success:
	default:
	}
}

func newRedirectTestBridge(t *testing.T, dbName string, rooms ...id.RoomID) (*IMBridge, *redirectTestIMAPI, *redirectTestRecorder, func(id.UserID) *appservice.IntentAPI) {
	t.Helper()
	rawDB, err := dbutil.NewWithDialect("file:"+dbName+"?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() { _ = rawDB.Close() })
	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	rec := &redirectTestRecorder{}
	roomFromPath := func(path string) string {
		parts := strings.SplitN(strings.SplitN(path, "/rooms/", 2)[1], "/", 2)
		room, _ := url.PathUnescape(parts[0])
		return room
	}
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// Each intent authenticates with "tok-<localpart>" so requests can be attributed.
		sender := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer tok-")
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/rooms/") {
			room := roomFromPath(r.URL.Path)
			rec.mu.Lock()
			rec.nextEvtID++
			evtID := fmt.Sprintf("$srv-%d", rec.nextEvtID)
			switch {
			case strings.Contains(r.URL.Path, "/send/com.beeper.message_send_status/"):
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				rel, _ := body["m.relates_to"].(map[string]any)
				relID, _ := rel["event_id"].(string)
				rec.statuses = append(rec.statuses, struct {
					roomID  string
					eventID string
				}{room, relID})
			case strings.Contains(r.URL.Path, "/send/m.room.message/"):
				rec.messages = append(rec.messages, struct {
					roomID string
					sender string
				}{room, sender})
			case strings.Contains(r.URL.Path, "/redact/"):
				target, _ := url.PathUnescape(strings.SplitN(strings.SplitN(r.URL.Path, "/redact/", 2)[1], "/", 2)[0])
				rec.redactions = append(rec.redactions, struct {
					roomID  string
					eventID string
					sender  string
				}{room, target, sender})
			}
			rec.mu.Unlock()
			_, _ = fmt.Fprintf(w, `{"event_id":%q}`, evtID)
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(mxSrv.Close)

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{
		SenderLocalpart: "imessagebot",
		AppToken:        "app-token",
	}
	if err := as.SetHomeserverURL(mxSrv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	makeIntent := func(mxid id.UserID) *appservice.IntentAPI {
		client, err := mautrix.NewClient(mxSrv.URL, mxid, "tok-"+mxid.Localpart())
		if err != nil {
			t.Fatalf("NewClient failed: %v", err)
		}
		intent := as.NewIntentAPI(mxid.Localpart())
		intent.Client = client
		intent.UserID = mxid
		as.StateStore.MarkRegistered(mxid)
		for _, roomID := range rooms {
			as.StateStore.SetMembership(roomID, mxid, event.MembershipJoin)
		}
		return intent
	}

	im := &redirectTestIMAPI{
		recordingOutboundIMAPI: recordingOutboundIMAPI{notify: make(chan struct{}, 4)},
		groupNames:             make(chan [2]string, 4),
		results:                make(chan bool, 4),
	}
	zlog := zerolog.Nop()
	br := &IMBridge{
		DB:            db,
		IM:            im,
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:                "@me:example.com",
				UsernameTemplate:    "imessage_{{.}}",
				MessageStatusEvents: true,
			},
		},
	}
	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.AS = as
	br.Bot = makeIntent("@bot:example.com")
	br.SpecVersions = mautrix.RespVersions{}
	br.user = &User{
		User:   &database.User{MXID: "@me:example.com"},
		bridge: br,
		log:    log.DefaultLogger,
	}
	return br, im, rec, makeIntent
}

// redirectOutboundEvent queues evt on retired while its loop is paused, redirects retired into
// survivor, and waits until survivor has sent it to iMessage and finished handling it.
func redirectOutboundEvent(t *testing.T, im *redirectTestIMAPI, retired, survivor *Portal, evt *event.Event) {
	t.Helper()
	unpause := pausePortalLoop(t, retired)
	retired.ReceiveMatrixEvent(nil, evt)
	retired.stopLoopInto(survivor)
	unpause()
	select {
	case <-retired.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("retired portal handleMessageLoop did not exit")
	}
	select {
	case <-im.notify:
	case <-time.After(2 * time.Second):
		t.Fatal("expected redirected outbound Matrix message to be sent by survivor")
	}
	// Flush the survivor's loop so HandleMatrixMessage has fully completed.
	unpauseSurvivor := pausePortalLoop(t, survivor)
	unpauseSurvivor()
}

func newOutboundTextEvent(evtID id.EventID, roomID id.RoomID, body string) *event.Event {
	return &event.Event{
		ID:        evtID,
		RoomID:    roomID,
		Sender:    "@me:example.com",
		Type:      event.EventMessage,
		Timestamp: time.Now().UnixMilli(),
		Content: event.Content{
			Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: body},
		},
	}
}

func TestRedirectedOutboundMatrixMessageMergedRoom(t *testing.T) {
	merged := id.RoomID("!merged:example.com")
	br, im, rec, makeIntent := newRedirectTestBridge(t, "redirect_outbound_merged_room_test", merged)
	br.puppets["+15557100001"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557100001", Displayname: "Peer"},
		bridge: br,
		MXID:   "@imessage_15557100001:example.com",
		Intent: makeIntent("@imessage_15557100001:example.com"),
	}

	// Hungry BeeperMergeRooms: both portals end up sharing the merged room.
	retired := br.GetPortalByGUID("SMS;-;+15557100001")
	retired.MXID = merged
	survivor := br.GetPortalByGUID("iMessage;-;+15557100001")
	survivor.MXID = merged
	survivor.Update(nil)
	defer survivor.stopLoop()

	evt := newOutboundTextEvent("$merged-outbound", merged, "hello merged")
	redirectOutboundEvent(t, im, retired, survivor, evt)

	dbMsg := br.DB.Message.GetByGUID(survivor.GUID, "sent-1", 0)
	if dbMsg == nil || dbMsg.MXID != evt.ID {
		t.Fatalf("expected merged-room redirect to map sent-1 to %s, got %+v", evt.ID, dbMsg)
	}
	if rooms := rec.statusesFor(string(evt.ID)); len(rooms) != 1 || rooms[0] != string(merged) {
		t.Fatalf("expected success status for %s in merged room, got %v", evt.ID, rooms)
	}
}

func TestRedirectedOutboundMatrixMessageCrossRoom(t *testing.T) {
	retiredRoom := id.RoomID("!retired:example.com")
	survivorRoom := id.RoomID("!survivor:example.com")
	br, im, rec, makeIntent := newRedirectTestBridge(t, "redirect_outbound_cross_room_test", retiredRoom, survivorRoom)
	br.puppets["+15557100002"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557100002", Displayname: "Peer"},
		bridge: br,
		MXID:   "@imessage_15557100002:example.com",
		Intent: makeIntent("@imessage_15557100002:example.com"),
	}
	br.user.DoublePuppetIntent = makeIntent("@me:example.com")

	// reIDInto nuke / non-Hungry merge: rooms are not merged.
	retired := br.GetPortalByGUID("SMS;-;+15557100002")
	retired.MXID = retiredRoom
	retired.Update(nil)
	survivor := br.GetPortalByGUID("iMessage;-;+15557100002")
	survivor.MXID = survivorRoom
	survivor.Update(nil)
	defer survivor.stopLoop()

	evt := newOutboundTextEvent("$cross-outbound", retiredRoom, "hello across rooms")
	redirectOutboundEvent(t, im, retired, survivor, evt)

	im.mu.Lock()
	sends := append([]struct {
		chatID string
		text   string
	}(nil), im.sends...)
	im.mu.Unlock()
	if len(sends) != 1 || sends[0].chatID != survivor.GUID {
		t.Fatalf("expected one send to survivor %s, got %+v", survivor.GUID, sends)
	}
	if dbMsg := br.DB.Message.GetByGUID(survivor.GUID, "sent-1", 0); dbMsg != nil {
		t.Fatalf("expected foreign-room event not to be recorded as survivor mapping, got %+v", dbMsg)
	}
	if dbMsg := br.DB.Message.GetByMXID(evt.ID); dbMsg != nil {
		t.Fatalf("expected no DB message mapped to foreign event %s, got %+v", evt.ID, dbMsg)
	}
	if rooms := rec.statusesFor(string(evt.ID)); len(rooms) != 0 {
		t.Fatalf("expected no status events referencing foreign event %s, got rooms %v", evt.ID, rooms)
	}

	// Errors for foreign-room events must not reference the missing event in the survivor room.
	survivor.sendErrorMessage(evt, errors.New("boom"), "boom", true, status.MsgStatusPermFailure, "")
	if rooms := rec.statusesFor(string(evt.ID)); len(rooms) != 0 {
		t.Fatalf("expected no error status referencing foreign event %s, got rooms %v", evt.ID, rooms)
	}

	// Unsupported checkpoints for redirected foreign-room reactions/redactions must not either,
	// while same-room events still get their status event.
	foreignReaction := &event.Event{ID: "$cross-reaction", RoomID: retiredRoom, Sender: "@me:example.com", Type: event.EventReaction}
	survivor.sendUnsupportedCheckpoint(foreignReaction, status.MsgStepRemote, errors.New("reactions are not supported"))
	if rooms := rec.statusesFor(string(foreignReaction.ID)); len(rooms) != 0 {
		t.Fatalf("expected no unsupported status referencing foreign event %s, got rooms %v", foreignReaction.ID, rooms)
	}
	localReaction := &event.Event{ID: "$local-reaction", RoomID: survivorRoom, Sender: "@me:example.com", Type: event.EventReaction}
	survivor.sendUnsupportedCheckpoint(localReaction, status.MsgStepRemote, errors.New("reactions are not supported"))
	if rooms := rec.statusesFor(string(localReaction.ID)); len(rooms) != 1 || rooms[0] != string(survivorRoom) {
		t.Fatalf("expected unsupported status for same-room event in survivor room, got rooms %v", rooms)
	}

	// The iMessage echo must bridge cleanly into the surviving room instead of being suppressed.
	rec.mu.Lock()
	rec.messages = nil
	rec.mu.Unlock()
	survivor.HandleiMessage(&imessage.Message{
		GUID:     "sent-1",
		ChatGUID: survivor.GUID,
		IsFromMe: true,
		ItemType: imessage.ItemTypeMessage,
		Text:     "hello across rooms",
		Service:  "iMessage",
		Time:     time.Now(),
	})
	rec.mu.Lock()
	echoMessages := append([]struct {
		roomID string
		sender string
	}(nil), rec.messages...)
	rec.mu.Unlock()
	if len(echoMessages) != 1 || echoMessages[0].roomID != string(survivorRoom) {
		t.Fatalf("expected echo bridged into survivor room, got %+v", echoMessages)
	}
	dbMsg := br.DB.Message.GetByGUID(survivor.GUID, "sent-1", 0)
	if dbMsg == nil || dbMsg.MXID == "" || dbMsg.MXID == evt.ID {
		t.Fatalf("expected echo mapped to a new survivor-room event, got %+v", dbMsg)
	}
}

func TestHandleMatrixMetaRedirectsFromStoppedPortal(t *testing.T) {
	oldRoom := id.RoomID("!old-group:example.com")
	newRoom := id.RoomID("!new-group:example.com")
	br, im, _, _ := newRedirectTestBridge(t, "redirect_matrix_meta_test", oldRoom, newRoom)

	retired := br.GetPortalByGUID("iMessage;+;chat-old")
	retired.MXID = oldRoom
	retired.Update(nil)
	survivor := br.GetPortalByGUID("iMessage;+;chat-new")
	survivor.MXID = newRoom
	survivor.Update(nil)
	defer survivor.stopLoop()

	retired.stopLoopInto(survivor)
	select {
	case <-retired.loopDone:
	case <-time.After(2 * time.Second):
		t.Fatal("retired portal handleMessageLoop did not exit")
	}

	retired.HandleMatrixMeta(br.user, &event.Event{
		ID:     "$rename",
		RoomID: oldRoom,
		Sender: "@me:example.com",
		Type:   event.StateRoomName,
		Content: event.Content{
			Parsed: &event.RoomNameEventContent{Name: "Renamed group"},
		},
	})
	select {
	case got := <-im.groupNames:
		if got[0] != survivor.GUID || got[1] != "Renamed group" {
			t.Fatalf("expected rename redirected to %s, got %v", survivor.GUID, got)
		}
		unpause := pausePortalLoop(t, survivor)
		unpause()
	case <-time.After(2 * time.Second):
		t.Fatal("expected Matrix meta event on stopped portal to be redirected to surviving portal")
	}
}

func TestHandleMessageRevokeOwnMessageWithoutDoublePuppet(t *testing.T) {
	roomID := id.RoomID("!revoke-no-dp:example.com")
	br, im, rec, makeIntent := newRedirectTestBridge(t, "revoke_without_double_puppet_test", roomID)
	puppetMXID := id.UserID("@imessage_15557100003:example.com")
	br.puppets["+15557100003"] = &Puppet{
		Puppet: &database.Puppet{ID: "+15557100003", Displayname: "Peer"},
		bridge: br,
		MXID:   puppetMXID,
		Intent: makeIntent(puppetMXID),
	}
	if br.user.getDoublePuppetIntent() != nil {
		t.Fatal("expected double puppeting to be disabled")
	}

	portal := br.GetPortalByGUID("iMessage;-;+15557100003")
	portal.MXID = roomID
	portal.Update(nil)
	defer portal.stopLoop()

	// A message the user sent from Matrix, mapped to its Matrix event.
	sent := br.DB.Message.New()
	sent.PortalGUID = portal.GUID
	sent.GUID = "msg-from-matrix"
	sent.MXID = "$matrix-sent"
	sent.Timestamp = time.Now().Add(-time.Minute).UnixMilli()
	sent.Insert(nil)

	portal.HandleiMessage(&imessage.Message{
		GUID:        "msg-from-matrix",
		ChatGUID:    portal.GUID,
		IsFromMe:    true,
		IsRetracted: true,
		ItemType:    imessage.ItemTypeMessage,
		Time:        time.Now(),
	})

	select {
	case success := <-im.results:
		if !success {
			t.Fatal("expected successful bridge result for retraction without double puppeting")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected bridge result for retraction")
	}
	rec.mu.Lock()
	redactions := append([]struct {
		roomID  string
		eventID string
		sender  string
	}(nil), rec.redactions...)
	rec.mu.Unlock()
	if len(redactions) != 1 || redactions[0].eventID != "$matrix-sent" || redactions[0].roomID != string(roomID) {
		t.Fatalf("expected $matrix-sent redacted via portal main intent, got %+v", redactions)
	}
	if redactions[0].sender != puppetMXID.Localpart() {
		t.Fatalf("expected redaction sent as portal main intent %s, got %q", puppetMXID, redactions[0].sender)
	}
	if br.DB.Message.GetByGUID(portal.GUID, "msg-from-matrix", 0) != nil {
		t.Fatal("expected revoked message mapping to be deleted")
	}
}
