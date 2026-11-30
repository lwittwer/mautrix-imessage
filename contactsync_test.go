package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"gopkg.in/yaml.v3"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/sqlstatestore"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

type fakeContactSyncIMAPI struct {
	imessage.API

	mu               sync.Mutex
	contacts         map[string]*imessage.Contact
	refreshErr       error
	refreshCount     int
	getContactCalls  []string
	getChatInfoCalls int
}

func (f *fakeContactSyncIMAPI) Capabilities() imessage.ConnectorCapabilities {
	return imessage.ConnectorCapabilities{}
}

func (f *fakeContactSyncIMAPI) RefreshContactList() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refreshCount++
	return f.refreshErr
}

func (f *fakeContactSyncIMAPI) GetContactInfo(identifier string) (*imessage.Contact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getContactCalls = append(f.getContactCalls, identifier)
	c, ok := f.contacts[identifier]
	if !ok || c == nil {
		return nil, errors.New("no contacts found for address")
	}
	return c, nil
}

func (f *fakeContactSyncIMAPI) GetChatInfo(chatID, threadID string) (*imessage.ChatInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getChatInfoCalls++
	return nil, errors.New("not implemented")
}

func (f *fakeContactSyncIMAPI) GetGroupAvatar(chatID string) (*imessage.Attachment, error) {
	return nil, nil
}

func newContactSyncTestDB(t *testing.T) *database.Database {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "bridge.db")
	rawDB, err := dbutil.NewWithDialect(dbPath+"?_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() { _ = rawDB.Close() })

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}
	return db
}

func newContactSyncTestBridge(t *testing.T, db *database.Database, platform, homeserverURL string, imAPI imessage.API) (*IMBridge, *bytes.Buffer) {
	t.Helper()
	var logBuf bytes.Buffer
	zlog := zerolog.New(&logBuf).Level(zerolog.DebugLevel)

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	if err := as.SetHomeserverURL(homeserverURL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}
	as.Registration = &appservice.Registration{
		AppToken:        "test-as-token",
		SenderLocalpart: "imessagebot",
	}

	var bridgeCfg config.BridgeConfig
	if err := yaml.Unmarshal([]byte("username_template: \"imessage_{{.}}\"\ndisplayname_template: \"{{.}}\"\nprivate_chat_portal_meta: always\n"), &bridgeCfg); err != nil {
		t.Fatalf("failed to unmarshal test bridge config: %v", err)
	}

	br := &IMBridge{
		DB: db,
		IM: imAPI,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{
					Address: homeserverURL,
					Domain:  "example.com",
				},
			},
			IMessage: imessage.PlatformConfig{
				Platform: platform,
			},
			Bridge: bridgeCfg,
		},
		portalsByGUID: make(map[string]*Portal),
		portalsByMXID: make(map[id.RoomID]*Portal),
		puppets:       make(map[string]*Puppet),
		user:          &User{User: &database.User{MXID: "@me:example.com"}},
	}
	stateStore := sqlstatestore.NewSQLStateStore(db.Database, dbutil.NoopLogger, true)
	if err := stateStore.Upgrade(); err != nil {
		t.Fatalf("state store upgrade failed: %v", err)
	}
	as.StateStore = stateStore

	br.Log = log.DefaultLogger
	br.ZLog = &zlog
	br.Bridge.Config.Bridge = &br.Config.Bridge
	br.StateStore = stateStore
	br.AS = as
	br.Bot = as.BotIntent()
	br.user.bridge = br
	br.user.log = log.DefaultLogger
	as.StateStore.MarkRegistered(br.Bot.UserID)
	return br, &logBuf
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal(msg)
}

func insertDBPuppet(db *database.Database, localID, displayname string, avatarURL id.ContentURI) *database.Puppet {
	p := db.Puppet.New()
	p.ID = localID
	p.Displayname = displayname
	p.AvatarURL = avatarURL
	p.Insert()
	return p
}

func insertDBPortal(db *database.Database, guid string, mxid id.RoomID, name string, avatarURL id.ContentURI) *database.Portal {
	p := db.Portal.New()
	p.GUID = guid
	p.MXID = mxid
	p.Name = name
	p.AvatarURL = avatarURL
	p.Insert(nil)
	return p
}

// minimalValidPNG is a valid 1x1 PNG so mimetype.Detect identifies image/png.
var minimalValidPNG = []byte{
	0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a,
	0x00, 0x00, 0x00, 0x0d, 0x49, 0x48, 0x44, 0x52,
	0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01,
	0x08, 0x06, 0x00, 0x00, 0x00, 0x1f, 0x15, 0xc4,
	0x89, 0x00, 0x00, 0x00, 0x0a, 0x49, 0x44, 0x41,
	0x54, 0x78, 0x9c, 0x63, 0x00, 0x01, 0x00, 0x00,
	0x05, 0x00, 0x01, 0x0d, 0x0a, 0x2d, 0xb4, 0x00,
	0x00, 0x00, 0x00, 0x49, 0x45, 0x4e, 0x44, 0xae,
	0x42, 0x60, 0x82,
}

func TestPuppetUpdatePortalMetaDeduplicatesAliasedPortals(t *testing.T) {
	db := newContactSyncTestDB(t)

	var roomNameCalls atomic.Int32
	var roomAvatarCalls atomic.Int32
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.name"):
			roomNameCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$name-evt"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.avatar"):
			roomAvatarCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$avatar-evt"}`))
		default:
			_, _ = w.Write([]byte(`{"event_id":"$other-evt"}`))
		}
	}))
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	avatarURI, _ := id.ParseContentURI("mxc://example.com/alice-avatar")
	insertDBPuppet(db, "+15551112222", "Alice", avatarURI)
	puppet := br.GetPuppetByLocalID("+15551112222")
	br.AS.StateStore.MarkRegistered(puppet.MXID)

	dbPortal := insertDBPortal(db, "any;-;+15551112222", "!dm-alice:example.com", "+15551112222", id.ContentURI{})
	portal := br.GetPortalByGUIDIfExists(dbPortal.GUID)
	if portal == nil {
		t.Fatal("expected portal to load")
	}
	br.AS.StateStore.SetMembership(portal.MXID, puppet.MXID, event.MembershipJoin)

	// Alias the same portal under iMessage, SMS, and RCS GUIDs (like merged/migrated DMs).
	br.portalsLock.Lock()
	br.portalsByGUID["iMessage;-;+15551112222"] = portal
	br.portalsByGUID["SMS;-;+15551112222"] = portal
	br.portalsByGUID["RCS;-;+15551112222"] = portal
	br.portalsLock.Unlock()

	portalCountBefore := db.Portal.Count()

	puppet.updatePortalName()
	puppet.updatePortalAvatar()

	if got := roomNameCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 SetRoomName call across aliased portal, got %d", got)
	}
	if got := roomAvatarCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 SetRoomAvatar call across aliased portal, got %d", got)
	}
	if db.Portal.Count() != portalCountBefore {
		t.Fatalf("expected no new portals created, before=%d after=%d", portalCountBefore, db.Portal.Count())
	}

	// Second call must be a no-op since portal metadata already matches.
	puppet.updatePortalName()
	puppet.updatePortalAvatar()
	if got := roomNameCalls.Load(); got != 1 {
		t.Fatalf("expected second updatePortalName to be a no-op, got %d calls", got)
	}
	if got := roomAvatarCalls.Load(); got != 1 {
		t.Fatalf("expected second updatePortalAvatar to be a no-op, got %d calls", got)
	}
}

func TestPuppetUpdatePortalMetaSkipsEmptyAndPreservesDBOnFailure(t *testing.T) {
	db := newContactSyncTestDB(t)

	var failWrites atomic.Bool
	failWrites.Store(true)
	var nameAttempts atomic.Int32
	var avatarAttempts atomic.Int32

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.name"):
			nameAttempts.Add(1)
			if failWrites.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"boom"}`))
				return
			}
			_, _ = w.Write([]byte(`{"event_id":"$name-ok"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.avatar"):
			avatarAttempts.Add(1)
			if failWrites.Load() {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"boom"}`))
				return
			}
			_, _ = w.Write([]byte(`{"event_id":"$avatar-ok"}`))
		default:
			_, _ = w.Write([]byte(`{"event_id":"$other"}`))
		}
	}))
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15553334444": {FirstName: "New", LastName: "Name"},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, imAPI)

	// Empty displayname and empty avatar must skip without calling Matrix.
	insertDBPuppet(db, "+15553334444", "", id.ContentURI{})
	puppet := br.GetPuppetByLocalID("+15553334444")
	br.AS.StateStore.MarkRegistered(puppet.MXID)

	oldAvatar, _ := id.ParseContentURI("mxc://example.com/old-avatar")
	insertDBPortal(db, "iMessage;-;+15553334444", "!dm-err:example.com", "Old Name", oldAvatar)
	portal := br.GetPortalByGUIDIfExists("iMessage;-;+15553334444")
	br.AS.StateStore.SetMembership(portal.MXID, puppet.MXID, event.MembershipJoin)

	puppet.updatePortalName()
	puppet.updatePortalAvatar()
	if nameAttempts.Load() != 0 || avatarAttempts.Load() != 0 {
		t.Fatalf("expected empty puppet metadata to skip room updates, got name=%d avatar=%d", nameAttempts.Load(), avatarAttempts.Load())
	}

	// Non-empty puppet metadata with failing SetRoomName / SetRoomAvatar must NOT overwrite DB state.
	newAvatar, _ := id.ParseContentURI("mxc://example.com/new-avatar")
	puppet.Displayname = "New Name"
	puppet.AvatarURL = newAvatar

	puppet.updatePortalName()
	puppet.updatePortalAvatar()

	if nameAttempts.Load() != 1 || avatarAttempts.Load() != 1 {
		t.Fatalf("expected 1 failed attempt each, got name=%d avatar=%d", nameAttempts.Load(), avatarAttempts.Load())
	}
	if portal.Name != "Old Name" {
		t.Fatalf("expected in-memory portal.Name to stay 'Old Name' on failure, got %q", portal.Name)
	}
	if portal.AvatarURL != oldAvatar {
		t.Fatalf("expected in-memory portal.AvatarURL to stay %q on failure, got %q", oldAvatar, portal.AvatarURL)
	}
	reloaded := db.Portal.GetByGUID("iMessage;-;+15553334444")
	if reloaded.Name != "Old Name" || reloaded.AvatarURL != oldAvatar {
		t.Fatalf("expected DB portal metadata to remain unchanged on failure, got name=%q avatar=%q", reloaded.Name, reloaded.AvatarURL)
	}

	// Once homeserver recovers, syncBlueBubblesContactProfiles reconciles the DM
	// room synchronously even though the puppet's own fields didn't change.
	failWrites.Store(false)
	br.syncBlueBubblesContactProfiles()

	reloaded = db.Portal.GetByGUID("iMessage;-;+15553334444")
	if reloaded.Name != "New Name" || reloaded.AvatarURL != newAvatar {
		t.Fatalf("expected DM portal metadata to reconcile synchronously after recovery, got name=%q avatar=%q", reloaded.Name, reloaded.AvatarURL)
	}

	if nameAttempts.Load() != 2 || avatarAttempts.Load() != 2 {
		t.Fatalf("expected exactly 1 retry attempt each after recovery, got name=%d avatar=%d", nameAttempts.Load(), avatarAttempts.Load())
	}
}

func TestCreateMatrixRoomDMNoRaceOrRedundantMetaUpdates(t *testing.T) {
	db := newContactSyncTestDB(t)

	var roomNameCalls atomic.Int32
	var roomAvatarCalls atomic.Int32
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/createRoom"):
			_, _ = w.Write([]byte(`{"room_id":"!created-dm:example.com"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.name"):
			roomNameCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$rn"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.avatar"):
			roomAvatarCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$ra"}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/displayname"):
			_, _ = w.Write([]byte(`{"displayname":"Alice"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/displayname"):
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/avatar_url"):
			_, _ = w.Write([]byte(`{"avatar_url":"mxc://example.com/alice"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/avatar_url"):
			_, _ = w.Write([]byte(`{}`))
		case strings.Contains(r.URL.Path, "/register"):
			_, _ = w.Write([]byte(`{"user_id":"@ok:example.com"}`))
		default:
			_, _ = w.Write([]byte(`{"event_id":"$ok"}`))
		}
	}))
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15558881234": {FirstName: "Alice"},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, imAPI)

	avatarURI, _ := id.ParseContentURI("mxc://example.com/alice")
	insertDBPuppet(db, "+15558881234", "Alice", avatarURI)
	puppet := br.GetPuppetByLocalID("+15558881234")
	br.AS.StateStore.MarkRegistered(puppet.MXID)

	portal := br.GetPortalByGUID("iMessage;-;+15558881234")
	if err := portal.CreateMatrixRoom(nil, nil); err != nil {
		t.Fatalf("CreateMatrixRoom failed: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	if portal.MXID != "!created-dm:example.com" {
		t.Fatalf("expected created room ID, got %q", portal.MXID)
	}
	if portal.Name != "Alice" || portal.AvatarURL != avatarURI {
		t.Fatalf("expected portal metadata from puppet, got name=%q avatar=%q", portal.Name, portal.AvatarURL)
	}
	if roomNameCalls.Load() != 0 || roomAvatarCalls.Load() != 0 {
		t.Fatalf("expected zero redundant SetRoomName/SetRoomAvatar calls during CreateMatrixRoom, got name=%d avatar=%d", roomNameCalls.Load(), roomAvatarCalls.Load())
	}
}

func TestPuppetSyncWithContactAvoidsDuplicateGoroutinesAndNoPortalCreation(t *testing.T) {
	db := newContactSyncTestDB(t)

	var setDisplayNameCalls atomic.Int32
	var setAvatarCalls atomic.Int32
	var roomNameCalls atomic.Int32
	var roomAvatarCalls atomic.Int32

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/displayname"):
			_, _ = w.Write([]byte(`{"displayname":""}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/displayname"):
			setDisplayNameCalls.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/avatar_url"):
			_, _ = w.Write([]byte(`{"avatar_url":""}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/avatar_url"):
			setAvatarCalls.Add(1)
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/_matrix/media/"):
			_, _ = w.Write([]byte(`{"content_uri":"mxc://example.com/uploaded-png"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.name"):
			roomNameCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$rn"}`))
		case r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/m.room.avatar"):
			roomAvatarCalls.Add(1)
			_, _ = w.Write([]byte(`{"event_id":"$ra"}`))
		default:
			_, _ = w.Write([]byte(`{"event_id":"$ok"}`))
		}
	}))
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	// Case 1: Puppet with no DM portal -> SyncWithContact must NOT create any portal.
	insertDBPuppet(db, "+15550001111", "", id.ContentURI{})
	orphanPuppet := br.GetPuppetByLocalID("+15550001111")
	br.AS.StateStore.MarkRegistered(orphanPuppet.MXID)
	orphanPuppet.SyncWithContact(&imessage.Contact{FirstName: "NoPortal", Avatar: minimalValidPNG})
	time.Sleep(50 * time.Millisecond)
	if db.Portal.Count() != 0 {
		t.Fatalf("expected SyncWithContact not to create portals, got %d", db.Portal.Count())
	}

	// Case 2: Puppet with DM portal -> when UpdateName & UpdateAvatar already ran, no duplicate room updates.
	insertDBPuppet(db, "+15552223333", "", id.ContentURI{})
	puppet := br.GetPuppetByLocalID("+15552223333")
	br.AS.StateStore.MarkRegistered(puppet.MXID)
	insertDBPortal(db, "iMessage;-;+15552223333", "!dm-dedup:example.com", "+15552223333", id.ContentURI{})
	portal := br.GetPortalByGUIDIfExists("iMessage;-;+15552223333")
	br.AS.StateStore.SetMembership(portal.MXID, puppet.MXID, event.MembershipJoin)

	contact := &imessage.Contact{FirstName: "Bob", Avatar: minimalValidPNG}
	puppet.SyncWithContact(contact)

	waitUntil(t, 2*time.Second, func() bool {
		reloaded := db.Portal.GetByGUID("iMessage;-;+15552223333")
		return reloaded.Name == "Bob" && reloaded.AvatarURL.String() == "mxc://example.com/uploaded-png"
	}, "expected DM portal name and avatar to update")

	// Give any stray duplicate goroutine time to fire if one had been launched.
	time.Sleep(50 * time.Millisecond)
	if got := roomNameCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 SetRoomName call (no duplicate goroutine), got %d", got)
	}
	if got := roomAvatarCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 SetRoomAvatar call (no duplicate goroutine), got %d", got)
	}
	if setDisplayNameCalls.Load() != 2 || setAvatarCalls.Load() != 2 {
		t.Fatalf("expected 1 profile update per puppet (2 total), got name=%d avatar=%d", setDisplayNameCalls.Load(), setAvatarCalls.Load())
	}
}

type mockGroupMatrixServer struct {
	mu              sync.Mutex
	joinedMembers   map[id.RoomID]map[id.UserID]mautrix.JoinedMember
	memberStates    map[id.RoomID]map[id.UserID]map[string]any
	failPut         bool
	ignorePutWrite  bool
	joinOrInviteCnt int
	joinedMembersCt int
	stateGetCount   int
	statePutCount   int
	lastPutBody     map[string]any
	putBodies       []map[string]any
}

func newMockGroupMatrixServer() *mockGroupMatrixServer {
	return &mockGroupMatrixServer{
		joinedMembers: make(map[id.RoomID]map[id.UserID]mautrix.JoinedMember),
		memberStates:  make(map[id.RoomID]map[id.UserID]map[string]any),
	}
}

func (m *mockGroupMatrixServer) setMember(roomID id.RoomID, userID id.UserID, inJoined bool, state map[string]any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.memberStates[roomID] == nil {
		m.memberStates[roomID] = make(map[id.UserID]map[string]any)
	}
	copied := make(map[string]any, len(state))
	for k, v := range state {
		copied[k] = v
	}
	m.memberStates[roomID][userID] = copied

	if m.joinedMembers[roomID] == nil {
		m.joinedMembers[roomID] = make(map[id.UserID]mautrix.JoinedMember)
	}
	if inJoined {
		dn, _ := state["displayname"].(string)
		av, _ := state["avatar_url"].(string)
		m.joinedMembers[roomID][userID] = mautrix.JoinedMember{
			DisplayName: dn,
			AvatarURL:   av,
		}
	} else {
		delete(m.joinedMembers[roomID], userID)
	}
}

func (m *mockGroupMatrixServer) handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path

		// Reject/track any accidental /join or /invite calls.
		if strings.HasSuffix(path, "/join") || strings.HasSuffix(path, "/invite") {
			m.mu.Lock()
			m.joinOrInviteCnt++
			m.mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"join/invite should never be called"}`))
			return
		}

		// Handle profile/register endpoints used by puppet sync.
		switch {
		case strings.Contains(path, "/register"):
			_, _ = w.Write([]byte(`{"user_id":"@ok:example.com"}`))
			return
		case r.Method == http.MethodGet && strings.Contains(path, "/displayname"):
			_, _ = w.Write([]byte(`{"displayname":""}`))
			return
		case r.Method == http.MethodPut && strings.Contains(path, "/displayname"):
			_, _ = w.Write([]byte(`{}`))
			return
		case r.Method == http.MethodGet && strings.Contains(path, "/avatar_url"):
			_, _ = w.Write([]byte(`{"avatar_url":""}`))
			return
		case r.Method == http.MethodPut && strings.Contains(path, "/avatar_url"):
			_, _ = w.Write([]byte(`{}`))
			return
		case r.Method == http.MethodPost && strings.Contains(path, "/_matrix/media/"):
			_, _ = w.Write([]byte(`{"content_uri":"mxc://example.com/synced-photo"}`))
			return
		}

		// /_matrix/client/v3/rooms/<roomID>/joined_members
		if r.Method == http.MethodGet && strings.HasSuffix(path, "/joined_members") {
			parts := strings.Split(path, "/")
			var roomID id.RoomID
			for i, p := range parts {
				if p == "rooms" && i+1 < len(parts) {
					roomID = id.RoomID(parts[i+1])
					break
				}
			}
			m.mu.Lock()
			m.joinedMembersCt++
			joined := make(map[id.UserID]mautrix.JoinedMember)
			for uid, jm := range m.joinedMembers[roomID] {
				joined[uid] = jm
			}
			m.mu.Unlock()
			_ = json.NewEncoder(w).Encode(mautrix.RespJoinedMembers{Joined: joined})
			return
		}

		// /_matrix/client/v3/rooms/<roomID>/state/m.room.member/<userID>
		if strings.Contains(path, "/state/m.room.member/") {
			parts := strings.Split(path, "/")
			var roomID id.RoomID
			var userID id.UserID
			for i, p := range parts {
				if p == "rooms" && i+1 < len(parts) {
					roomID = id.RoomID(parts[i+1])
				}
				if p == "m.room.member" && i+1 < len(parts) {
					userID = id.UserID(parts[i+1])
				}
			}
			if r.Method == http.MethodGet {
				m.mu.Lock()
				m.stateGetCount++
				st := m.memberStates[roomID][userID]
				copied := make(map[string]any, len(st))
				for k, v := range st {
					copied[k] = v
				}
				m.mu.Unlock()
				if st == nil {
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"errcode":"M_NOT_FOUND","error":"not found"}`))
					return
				}
				_ = json.NewEncoder(w).Encode(copied)
				return
			}
			if r.Method == http.MethodPut {
				var body map[string]any
				_ = json.NewDecoder(r.Body).Decode(&body)
				m.mu.Lock()
				m.statePutCount++
				m.lastPutBody = body
				m.putBodies = append(m.putBodies, body)
				fail := m.failPut
				ignore := m.ignorePutWrite
				if !fail && !ignore {
					if m.memberStates[roomID] == nil {
						m.memberStates[roomID] = make(map[id.UserID]map[string]any)
					}
					copied := make(map[string]any, len(body))
					for k, v := range body {
						copied[k] = v
					}
					m.memberStates[roomID][userID] = copied
					if m.joinedMembers[roomID] == nil {
						m.joinedMembers[roomID] = make(map[id.UserID]mautrix.JoinedMember)
					}
					if mem, _ := body["membership"].(string); mem == "join" {
						dn, _ := body["displayname"].(string)
						av, _ := body["avatar_url"].(string)
						m.joinedMembers[roomID][userID] = mautrix.JoinedMember{
							DisplayName: dn,
							AvatarURL:   av,
						}
					}
				}
				m.mu.Unlock()
				if fail {
					w.WriteHeader(http.StatusInternalServerError)
					_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"write failed"}`))
					return
				}
				_, _ = w.Write([]byte(`{"event_id":"$member-evt"}`))
				return
			}
		}

		// Message send (for command replies) or other state events.
		_, _ = w.Write([]byte(`{"event_id":"$generic-evt"}`))
	})
}

func TestSyncBlueBubblesContactProfilesGatedOnPlatform(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15551111111": {FirstName: "Alice"},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "mac-nosip", mxSrv.URL, imAPI)
	insertDBPuppet(db, "+15551111111", "+15551111111", id.ContentURI{})
	insertDBPortal(db, "iMessage;+;chat123", "!grp:example.com", "Group", id.ContentURI{})

	br.syncBlueBubblesContactProfiles()
	if len(imAPI.getContactCalls) != 0 {
		t.Fatalf("expected non-bluebubbles platform to skip GetContactInfo, got %v", imAPI.getContactCalls)
	}
	if mockMX.joinedMembersCt != 0 || mockMX.stateGetCount != 0 || mockMX.statePutCount != 0 {
		t.Fatalf("expected non-bluebubbles platform to make zero Matrix calls")
	}
}

func TestSyncBlueBubblesContactProfilesDoesNotCreatePortalsOrGhosts(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15551111111": {FirstName: "Alice", Avatar: minimalValidPNG},
			"+15559999999": {FirstName: "UnknownGhost", Avatar: minimalValidPNG},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, imAPI)

	// Only +15551111111 exists as a puppet; only a group portal exists.
	insertDBPuppet(db, "+15551111111", "+15551111111", id.ContentURI{})
	insertDBPortal(db, "iMessage;+;chat123", "!grp:example.com", "Group", id.ContentURI{})

	aliceMXID := br.FormatPuppetMXID("+15551111111")
	unknownMXID := br.FormatPuppetMXID("+15559999999")
	mockMX.setMember("!grp:example.com", aliceMXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15551111111",
	})
	mockMX.setMember("!grp:example.com", unknownMXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15559999999",
	})

	br.syncBlueBubblesContactProfiles()

	puppets := db.Puppet.GetAll()
	if len(puppets) != 1 || puppets[0].ID != "+15551111111" {
		t.Fatalf("expected only existing puppet in DB (no new ghosts), got %d", len(puppets))
	}
	if puppets[0].Displayname != "Alice" {
		t.Fatalf("expected existing puppet displayname synced to 'Alice', got %q", puppets[0].Displayname)
	}
	if puppets[0].AvatarURL.String() != "mxc://example.com/synced-photo" {
		t.Fatalf("expected existing puppet avatar synced, got %q", puppets[0].AvatarURL.String())
	}
	if db.Portal.Count() != 1 {
		t.Fatalf("expected no new portals created, got %d", db.Portal.Count())
	}
	if mockMX.joinOrInviteCnt != 0 {
		t.Fatalf("expected zero join/invite requests, got %d", mockMX.joinOrInviteCnt)
	}
	if mockMX.statePutCount != 1 {
		t.Fatalf("expected 1 group member state update for Alice only, got %d", mockMX.statePutCount)
	}
}

func TestSyncBlueBubblesGroupProfilesStaleNamePhotoAndExtensionPreservation(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, logBuf := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	newAvatar, _ := id.ParseContentURI("mxc://example.com/alice-new")
	insertDBPuppet(db, "+15551111111", "Alice New", newAvatar)
	puppet := br.GetPuppetByLocalID("+15551111111")

	insertDBPortal(db, "iMessage;+;group1", "!grp1:example.com", "Family", id.ContentURI{})
	// Also insert a DM portal and a group portal without MXID to verify both are ignored.
	insertDBPortal(db, "iMessage;-;+15551111111", "!dm1:example.com", "Alice", id.ContentURI{})
	insertDBPortal(db, "iMessage;+;group-no-room", "", "Pending", id.ContentURI{})

	mockMX.setMember("!grp1:example.com", puppet.MXID, true, map[string]any{
		"membership":                       "join",
		"displayname":                      "+15551111111",
		"avatar_url":                       "mxc://example.com/alice-old",
		"is_direct":                        false,
		"join_authorised_via_users_server": "@bot:example.com",
		"com.beeper.custom_ext":            map[string]any{"nested": "keep", "version": float64(2)},
	})

	stats := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})

	if stats.RoomsChecked != 1 || stats.MembersChecked != 1 || stats.MembersStale != 1 || stats.MembersUpdated != 1 || stats.MembersFailed != 0 || stats.ReadbackMismatches != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if mockMX.joinOrInviteCnt != 0 {
		t.Fatalf("expected zero join/invite calls, got %d", mockMX.joinOrInviteCnt)
	}
	if mockMX.joinedMembersCt != 1 {
		t.Fatalf("expected JoinedMembers called only for existing group room with MXID, got %d", mockMX.joinedMembersCt)
	}
	// 1 fresh GET before PUT + 1 readback GET after PUT
	if mockMX.stateGetCount != 2 || mockMX.statePutCount != 1 {
		t.Fatalf("expected 2 state GETs and 1 state PUT, got gets=%d puts=%d", mockMX.stateGetCount, mockMX.statePutCount)
	}

	put := mockMX.lastPutBody
	if put["membership"] != "join" {
		t.Fatalf("expected membership=join, got %v", put["membership"])
	}
	if put["displayname"] != "Alice New" {
		t.Fatalf("expected displayname='Alice New', got %v", put["displayname"])
	}
	if put["avatar_url"] != "mxc://example.com/alice-new" {
		t.Fatalf("expected avatar_url updated, got %v", put["avatar_url"])
	}
	if put["join_authorised_via_users_server"] != "@bot:example.com" {
		t.Fatalf("expected join_authorised_via_users_server preserved, got %v", put["join_authorised_via_users_server"])
	}
	if put["is_direct"] != false {
		t.Fatalf("expected is_direct preserved, got %v", put["is_direct"])
	}
	ext, ok := put["com.beeper.custom_ext"].(map[string]any)
	if !ok || ext["nested"] != "keep" || ext["version"] != float64(2) {
		t.Fatalf("expected unknown extension field preserved, got %#v", put["com.beeper.custom_ext"])
	}
	if !strings.Contains(logBuf.String(), `"members_updated":1`) {
		t.Fatalf("expected summary log with members_updated=1, got:\n%s", logBuf.String())
	}
	cachedMember := br.AS.StateStore.GetMember("!grp1:example.com", puppet.MXID)
	if cachedMember == nil || cachedMember.Displayname != "Alice New" || string(cachedMember.AvatarURL) != "mxc://example.com/alice-new" {
		t.Fatalf("expected appservice StateStore member cache updated, got %+v", cachedMember)
	}
}

func TestSyncBlueBubblesGroupProfilesMissingSourcePhotoRetainsExistingAvatar(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	// Puppet has displayname but NO avatar URL.
	insertDBPuppet(db, "+15552222222", "Bob Updated", id.ContentURI{})
	puppet := br.GetPuppetByLocalID("+15552222222")
	insertDBPortal(db, "iMessage;+;group2", "!grp2:example.com", "Work", id.ContentURI{})

	mockMX.setMember("!grp2:example.com", puppet.MXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15552222222",
		"avatar_url":  "mxc://example.com/existing-room-photo",
		"org.custom":  "preserve-me",
	})

	stats := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if stats.MembersUpdated != 1 || stats.MembersFailed != 0 || stats.ReadbackMismatches != 0 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if mockMX.lastPutBody["displayname"] != "Bob Updated" {
		t.Fatalf("expected displayname updated, got %v", mockMX.lastPutBody["displayname"])
	}
	if mockMX.lastPutBody["avatar_url"] != "mxc://example.com/existing-room-photo" {
		t.Fatalf("expected existing room avatar_url retained when source has none, got %v", mockMX.lastPutBody["avatar_url"])
	}
	if mockMX.lastPutBody["org.custom"] != "preserve-me" {
		t.Fatalf("expected extension field preserved, got %v", mockMX.lastPutBody["org.custom"])
	}

	// Second run must be idempotent even though puppet has empty avatar and room has existing avatar.
	prevGets := mockMX.stateGetCount
	prevPuts := mockMX.statePutCount
	stats2 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if stats2.MembersStale != 0 || stats2.MembersUpdated != 0 {
		t.Fatalf("expected idempotent second run, got %+v", stats2)
	}
	if mockMX.stateGetCount != prevGets || mockMX.statePutCount != prevPuts {
		t.Fatalf("expected zero additional StateEvent GET/PUT calls on idempotent run")
	}
}

func TestSyncBlueBubblesGroupProfilesIdempotency(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	avatar, _ := id.ParseContentURI("mxc://example.com/carol")
	insertDBPuppet(db, "+15553333333", "Carol", avatar)
	puppet := br.GetPuppetByLocalID("+15553333333")
	insertDBPortal(db, "iMessage;+;group3", "!grp3:example.com", "Friends", id.ContentURI{})

	mockMX.setMember("!grp3:example.com", puppet.MXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15553333333",
	})

	s1 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if s1.MembersUpdated != 1 || mockMX.statePutCount != 1 {
		t.Fatalf("expected first pass to update once, stats=%+v puts=%d", s1, mockMX.statePutCount)
	}

	s2 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if s2.MembersStale != 0 || s2.MembersUpdated != 0 || mockMX.statePutCount != 1 || mockMX.stateGetCount != 2 {
		t.Fatalf("expected second pass to be completely idempotent, stats=%+v gets=%d puts=%d", s2, mockMX.stateGetCount, mockMX.statePutCount)
	}
}

func TestSyncBlueBubblesGroupProfilesSkipsLeftAndInvitedMembers(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	insertDBPuppet(db, "+15554444441", "Left Normal", id.ContentURI{})
	insertDBPuppet(db, "+15554444442", "Left Race", id.ContentURI{})
	insertDBPuppet(db, "+15554444443", "Invited Race", id.ContentURI{})
	pLeftNormal := br.GetPuppetByLocalID("+15554444441")
	pLeftRace := br.GetPuppetByLocalID("+15554444442")
	pInvitedRace := br.GetPuppetByLocalID("+15554444443")

	insertDBPortal(db, "iMessage;+;group4", "!grp4:example.com", "Room", id.ContentURI{})

	// pLeftNormal is not in joined_members at all.
	mockMX.setMember("!grp4:example.com", pLeftNormal.MXID, false, map[string]any{
		"membership":  "leave",
		"displayname": "+15554444441",
	})
	// pLeftRace and pInvitedRace appear stale in joined_members, but fresh state is leave/invite.
	mockMX.setMember("!grp4:example.com", pLeftRace.MXID, true, map[string]any{
		"membership":  "leave",
		"displayname": "+15554444442",
	})
	mockMX.setMember("!grp4:example.com", pInvitedRace.MXID, true, map[string]any{
		"membership":  "invite",
		"displayname": "+15554444443",
	})

	stats := br.syncBlueBubblesGroupProfiles([]*Puppet{pLeftNormal, pLeftRace, pInvitedRace})
	if stats.MembersChecked != 2 || stats.MembersStale != 2 || stats.MembersSkipped != 2 || stats.MembersUpdated != 0 || stats.MembersFailed != 0 {
		t.Fatalf("expected left/invited members to be skipped without failure, got %+v", stats)
	}
	if mockMX.statePutCount != 0 {
		t.Fatalf("expected zero state PUTs for left/invited members, got %d", mockMX.statePutCount)
	}
	if mockMX.joinOrInviteCnt != 0 {
		t.Fatalf("expected zero join/invite calls, got %d", mockMX.joinOrInviteCnt)
	}
}

func TestSyncBlueBubblesGroupProfilesWriteFailureRetry(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	avatar, _ := id.ParseContentURI("mxc://example.com/dave")
	insertDBPuppet(db, "+15555555555", "Dave", avatar)
	puppet := br.GetPuppetByLocalID("+15555555555")
	insertDBPortal(db, "iMessage;+;group5", "!grp5:example.com", "Team", id.ContentURI{})

	mockMX.setMember("!grp5:example.com", puppet.MXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15555555555",
	})

	// Pass 1: PUT fails with 500.
	mockMX.failPut = true
	s1 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if s1.MembersFailed != 1 || s1.MembersUpdated != 0 {
		t.Fatalf("expected pass 1 failure, got %+v", s1)
	}

	// Pass 2: PUT succeeds -> retry reconciles profile and verifies readback.
	mockMX.failPut = false
	s2 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if s2.MembersUpdated != 1 || s2.MembersFailed != 0 || s2.ReadbackMismatches != 0 {
		t.Fatalf("expected pass 2 retry to succeed, got %+v", s2)
	}
	if mockMX.statePutCount != 2 {
		t.Fatalf("expected 2 total PUT attempts (1 failed + 1 retry), got %d", mockMX.statePutCount)
	}

	// Pass 3: idempotent no-op.
	s3 := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if s3.MembersStale != 0 || s3.MembersUpdated != 0 || mockMX.statePutCount != 2 {
		t.Fatalf("expected pass 3 to be idempotent, got %+v puts=%d", s3, mockMX.statePutCount)
	}
}

func TestSyncBlueBubblesGroupProfilesReadbackMismatch(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mockMX.ignorePutWrite = true // PUT returns 200, but homeserver state remains stale
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	br, logBuf := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, &fakeContactSyncIMAPI{})

	avatar, _ := id.ParseContentURI("mxc://example.com/eve")
	insertDBPuppet(db, "+15556666666", "Eve", avatar)
	puppet := br.GetPuppetByLocalID("+15556666666")
	insertDBPortal(db, "iMessage;+;group6", "!grp6:example.com", "Club", id.ContentURI{})

	mockMX.setMember("!grp6:example.com", puppet.MXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15556666666",
	})

	stats := br.syncBlueBubblesGroupProfiles([]*Puppet{puppet})
	if stats.ReadbackMismatches != 1 || stats.MembersFailed != 1 || stats.MembersUpdated != 0 {
		t.Fatalf("expected readback mismatch to be detected and counted as failed, got %+v", stats)
	}
	if !strings.Contains(logBuf.String(), "readback mismatch") {
		t.Fatalf("expected warning log for readback mismatch, got:\n%s", logBuf.String())
	}
}

func TestRefreshContactsAndSyncCommandsReconcileProfiles(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	var replyMu sync.Mutex
	var replies []string

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/send/m.room.message/") {
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			if text, ok := body["body"].(string); ok {
				replyMu.Lock()
				replies = append(replies, text)
				replyMu.Unlock()
			}
			_, _ = w.Write([]byte(`{"event_id":"$reply"}`))
			return
		}
		mockMX.handler().ServeHTTP(w, r)
	}))
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15557777777": {FirstName: "Frank"},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, imAPI)
	br.AS.StateStore.SetMembership("!mgmt:example.com", br.Bot.UserID, event.MembershipJoin)
	br.AS.StateStore.SetMembership("!grp7:example.com", br.Bot.UserID, event.MembershipJoin)
	br.AS.StateStore.SetMembership("!grp7:example.com", br.user.MXID, event.MembershipJoin)

	insertDBPuppet(db, "+15557777777", "+15557777777", id.ContentURI{})
	insertDBPortal(db, "iMessage;+;group7", "!grp7:example.com", "Squad", id.ContentURI{})
	frankMXID := br.FormatPuppetMXID("+15557777777")
	mockMX.setMember("!grp7:example.com", frankMXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15557777777",
	})

	ce := &WrappedCommandEvent{
		Event: &commands.Event{
			Bot:     br.Bot,
			Bridge:  &br.Bridge,
			RoomID:  "!mgmt:example.com",
			Command: "refresh-contacts",
			ZLog:    br.ZLog,
			Log:     br.Log,
		},
		Bridge: br,
		User:   br.user,
	}

	// Failure in RefreshContactList should NOT sync profiles.
	imAPI.refreshErr = errors.New("temporary outage")
	fnRefreshContacts(ce)
	if mockMX.statePutCount != 0 {
		t.Fatalf("expected no profile sync when RefreshContactList fails, got %d puts", mockMX.statePutCount)
	}

	// Success in RefreshContactList should sync puppet and group profile asynchronously.
	imAPI.refreshErr = nil
	fnRefreshContacts(ce)
	waitUntil(t, 3*time.Second, func() bool {
		replyMu.Lock()
		defer replyMu.Unlock()
		for _, r := range replies {
			if strings.Contains(r, "Finished reconciling contact profiles.") {
				return true
			}
		}
		return false
	}, "expected refresh-contacts background profile reconciliation to finish")

	mockMX.mu.Lock()
	putsAfterRefresh := mockMX.statePutCount
	joinsAfterRefresh := mockMX.joinOrInviteCnt
	mockMX.mu.Unlock()
	if putsAfterRefresh != 1 {
		t.Fatalf("expected refresh-contacts to reconcile group member state, got %d puts", putsAfterRefresh)
	}
	if joinsAfterRefresh != 0 {
		t.Fatalf("expected refresh-contacts to make zero join/invite calls, got %d", joinsAfterRefresh)
	}
	if reloaded := db.Puppet.Get("+15557777777"); reloaded.Displayname != "Frank" {
		t.Fatalf("expected puppet displayname updated to Frank, got %q", reloaded.Displayname)
	}

	// Now update contact to "Franklin" and run `sync` command.
	imAPI.mu.Lock()
	imAPI.contacts["+15557777777"] = &imessage.Contact{FirstName: "Franklin"}
	imAPI.mu.Unlock()

	ce.Command = "sync"
	fnSync(ce)

	waitUntil(t, 3*time.Second, func() bool {
		return !br.syncInProgress.Load()
	}, "expected fnSync goroutine to finish")

	mockMX.mu.Lock()
	putsAfterSync := mockMX.statePutCount
	lastPutName := mockMX.lastPutBody["displayname"]
	mockMX.mu.Unlock()
	if putsAfterSync != 2 {
		t.Fatalf("expected sync command to reconcile group member state to Franklin, got %d puts", putsAfterSync)
	}
	if lastPutName != "Franklin" {
		t.Fatalf("expected group member displayname updated to Franklin, got %v", lastPutName)
	}

	replyMu.Lock()
	defer replyMu.Unlock()
	joinedReplies := strings.Join(replies, "\n")
	for _, want := range []string{"Failed to refresh contacts", "Contacts list updated!", "Finished reconciling contact profiles.", fmt.Sprintf("Attempted sync for %d portal rooms.", 1)} {
		if !strings.Contains(joinedReplies, want) {
			t.Fatalf("expected command replies to contain %q, got:\n%s", want, joinedReplies)
		}
	}
}

func TestOnContactsRefreshedReconcilesProfiles(t *testing.T) {
	db := newContactSyncTestDB(t)
	mockMX := newMockGroupMatrixServer()
	mxSrv := httptest.NewServer(mockMX.handler())
	defer mxSrv.Close()

	imAPI := &fakeContactSyncIMAPI{
		contacts: map[string]*imessage.Contact{
			"+15558888888": {FirstName: "Grace"},
		},
	}
	br, _ := newContactSyncTestBridge(t, db, "bluebubbles", mxSrv.URL, imAPI)
	br.ready = make(chan struct{})
	br.stop = make(chan struct{})
	br.AS.StateStore.SetMembership("!grp8:example.com", br.Bot.UserID, event.MembershipJoin)
	br.AS.StateStore.SetMembership("!grp8:example.com", br.user.MXID, event.MembershipJoin)

	insertDBPuppet(db, "+15558888888", "+15558888888", id.ContentURI{})
	insertDBPortal(db, "iMessage;+;group8", "!grp8:example.com", "Team", id.ContentURI{})
	graceMXID := br.FormatPuppetMXID("+15558888888")
	mockMX.setMember("!grp8:example.com", graceMXID, true, map[string]any{
		"membership":  "join",
		"displayname": "+15558888888",
	})

	// When stopped before ready, OnContactsRefreshed exits without syncing.
	br.markStopped()
	br.OnContactsRefreshed()
	mockMX.mu.Lock()
	putsWhileStopped := mockMX.statePutCount
	mockMX.mu.Unlock()
	if putsWhileStopped != 0 {
		t.Fatalf("expected no state updates when bridge is stopped before ready, got %d", putsWhileStopped)
	}

	// Once ready, OnContactsRefreshed reconciles puppet and group member profiles.
	br.stop = make(chan struct{})
	br.stopOnce = sync.Once{}
	br.markReady()
	br.OnContactsRefreshed()

	mockMX.mu.Lock()
	putsAfterReady := mockMX.statePutCount
	lastPutName := mockMX.lastPutBody["displayname"]
	mockMX.mu.Unlock()
	if putsAfterReady != 1 {
		t.Fatalf("expected OnContactsRefreshed to reconcile group member state once, got %d puts", putsAfterReady)
	}
	if lastPutName != "Grace" {
		t.Fatalf("expected group member displayname updated to Grace, got %v", lastPutName)
	}
	if reloaded := db.Puppet.Get("+15558888888"); reloaded.Displayname != "Grace" {
		t.Fatalf("expected puppet displayname updated to Grace, got %q", reloaded.Displayname)
	}
}
