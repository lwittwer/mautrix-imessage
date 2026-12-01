package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
)

// fakeDirectChatsServer is a homeserver that serves m.direct, login and whoami.
// Only tokens in validTokens are accepted; each login issues the next token in
// sequence and invalidates nothing on its own.
type fakeDirectChatsServer struct {
	mu          sync.Mutex
	direct      map[id.UserID][]id.RoomID // nil means no m.direct account data
	validTokens map[string]bool
	puts        []map[id.UserID][]id.RoomID
	putTokens   []string
	getTokens   []string
	logins      atomic.Int32
	failLogin   bool
	// invalidateOnCreateMXC makes the token used to allocate an MXC invalid
	// right after the allocation, simulating expiry before an async upload.
	invalidateOnCreateMXC bool
	// requests records "METHOD path token" for room and media requests.
	requests []string
	uploaded chan string
	// rejectDirectPuts makes every m.direct PUT fail with M_UNKNOWN_TOKEN even
	// for valid tokens, like hungryserv does for double puppets.
	rejectDirectPuts bool
	// invalidateAfterDirectGet invalidates the token used by the next m.direct
	// GET right after it succeeds, simulating another login before the PUT.
	invalidateAfterDirectGet bool
	// failStateType makes room state PUTs of this event type fail with a 500.
	failStateType string
	// stateBodies maps "path user_id token" to the body of each room state PUT.
	stateBodies map[string]json.RawMessage
}

func (f *fakeDirectChatsServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	f.mu.Lock()
	defer f.mu.Unlock()
	token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if r.URL.Path == "/_matrix/client/v3/login" {
		if f.failLogin {
			f.logins.Add(1)
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"errcode":"M_FORBIDDEN","error":"Invalid password"}`))
			return
		}
		n := f.logins.Add(1)
		newToken := fmt.Sprintf("relogin-token-%d", n)
		f.validTokens[newToken] = true
		_, _ = fmt.Fprintf(w, `{"user_id":"@alice:example.com","access_token":%q,"device_id":"imessage"}`, newToken)
		return
	}
	if !f.validTokens[token] {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"Unrecognized access token"}`))
		return
	}
	switch {
	case r.URL.Path == "/_matrix/client/v3/account/whoami":
		_, _ = w.Write([]byte(`{"user_id":"@alice:example.com"}`))
	case strings.HasSuffix(r.URL.Path, "/account_data/m.direct") && r.Method == http.MethodGet:
		f.getTokens = append(f.getTokens, token)
		if f.direct == nil {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"errcode":"M_NOT_FOUND","error":"Account data not found"}`))
			return
		}
		_ = json.NewEncoder(w).Encode(f.direct)
		if f.invalidateAfterDirectGet {
			f.invalidateAfterDirectGet = false
			delete(f.validTokens, token)
		}
	case strings.HasSuffix(r.URL.Path, "/account_data/m.direct") && r.Method == http.MethodPut && f.rejectDirectPuts:
		f.putTokens = append(f.putTokens, token)
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid access token passed"}`))
	case strings.HasSuffix(r.URL.Path, "/account_data/m.direct") && r.Method == http.MethodPut:
		body, _ := io.ReadAll(r.Body)
		var chats map[id.UserID][]id.RoomID
		_ = json.Unmarshal(body, &chats)
		f.direct = chats
		f.puts = append(f.puts, chats)
		f.putTokens = append(f.putTokens, token)
		_, _ = w.Write([]byte(`{}`))
	case strings.HasPrefix(r.URL.Path, "/_matrix/client/v3/rooms/"):
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+" "+token)
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/state/") {
			if f.failStateType != "" && strings.Contains(r.URL.Path, "/state/"+f.failStateType+"/") {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN","error":"boom"}`))
				return
			}
			body, _ := io.ReadAll(r.Body)
			if f.stateBodies == nil {
				f.stateBodies = make(map[string]json.RawMessage)
			}
			f.stateBodies[r.URL.Path+" "+r.URL.Query().Get("user_id")+" "+token] = body
		}
		_, _ = w.Write([]byte(`{"event_id":"$sent"}`))
	case r.URL.Path == "/_matrix/media/v1/create":
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+" "+token)
		if f.invalidateOnCreateMXC {
			delete(f.validTokens, token)
		}
		_, _ = w.Write([]byte(`{"content_uri":"mxc://example.com/async1"}`))
	case strings.HasPrefix(r.URL.Path, "/_matrix/media/v3/upload"):
		f.requests = append(f.requests, r.Method+" "+r.URL.Path+" "+token)
		if f.uploaded != nil {
			f.uploaded <- r.URL.Path + " " + token
		}
		_, _ = w.Write([]byte(`{"content_uri":"mxc://example.com/sync1"}`))
	default:
		http.NotFound(w, r)
	}
}

func (f *fakeDirectChatsServer) requestLog() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.requests...)
}

func (f *fakeDirectChatsServer) putCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.puts)
}

func (f *fakeDirectChatsServer) lastPut() map[id.UserID][]id.RoomID {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.puts) == 0 {
		return nil
	}
	return f.puts[len(f.puts)-1]
}

var directChatsTestDBCounter atomic.Int32

func newDirectChatsTestUser(t *testing.T, fake *fakeDirectChatsServer, token string) (*IMBridge, *User) {
	t.Helper()
	dbName := fmt.Sprintf("file:directchats_test_%d?mode=memory&cache=shared&_foreign_keys=on", directChatsTestDBCounter.Add(1))
	rawDB, err := dbutil.NewWithDialect(dbName, "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() { _ = rawDB.Close() })
	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	as := appservice.Create()
	as.HomeserverDomain = "example.com"
	as.Registration = &appservice.Registration{SenderLocalpart: "imessagebot", AppToken: "app-token"}
	if err := as.SetHomeserverURL(srv.URL); err != nil {
		t.Fatalf("SetHomeserverURL failed: %v", err)
	}

	cfg := &config.Config{
		BaseConfig: &bridgeconfig.BaseConfig{
			Homeserver: bridgeconfig.HomeserverConfig{Domain: "example.com", Software: bridgeconfig.SoftwareHungry},
		},
		Bridge: config.BridgeConfig{
			User:                  "@alice:example.com",
			UsernameTemplate:      "imessage_{{.}}",
			SyncDirectChatList:    true,
			LoginSharedSecret:     "shared-secret",
			DoublePuppetServerURL: srv.URL,
		},
	}
	cfg.BaseConfig.Bridge = &cfg.Bridge
	if err := cfg.Bridge.UnmarshalYAML(func(any) error { return nil }); err != nil {
		t.Fatalf("UnmarshalYAML failed: %v", err)
	}

	br := &IMBridge{DB: db, Config: cfg}
	br.Log = log.DefaultLogger
	br.AS = as

	dbUser := db.User.New()
	dbUser.MXID = "@alice:example.com"
	dbUser.AccessToken = token
	dbUser.Insert()
	user := br.NewUser(dbUser)
	intent, err := user.newDoublePuppetIntent(token)
	if err != nil {
		t.Fatalf("newDoublePuppetIntent failed: %v", err)
	}
	user.DoublePuppetIntent = intent
	return br, user
}

func insertTestPortal(br *IMBridge, guid string, mxid id.RoomID) {
	portal := br.DB.Portal.New()
	portal.GUID = guid
	portal.MXID = mxid
	portal.Insert(nil)
}

func TestGetDirectChatsUsesContactGhosts(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	insertTestPortal(br, "iMessage;-;+15550001", "!imsg:example.com")
	insertTestPortal(br, "SMS;-;+15550001", "!sms:example.com")
	insertTestPortal(br, "iMessage;-;bob@example.com", "!bob:example.com")
	insertTestPortal(br, "iMessage;-;+15550002", "")
	insertTestPortal(br, "iMessage;+;chat123", "!group:example.com")

	chats := user.getDirectChats()
	alice := br.FormatPuppetMXID("+15550001")
	bob := br.FormatPuppetMXID("bob@example.com")
	if len(chats) != 2 {
		t.Fatalf("expected 2 ghosts, got %v", chats)
	}
	if !directChatsEqual(map[id.UserID][]id.RoomID{alice: chats[alice]}, map[id.UserID][]id.RoomID{alice: {"!imsg:example.com", "!sms:example.com"}}) {
		t.Fatalf("expected both services' rooms for %s, got %v", alice, chats[alice])
	}
	if len(chats[bob]) != 1 || chats[bob][0] != "!bob:example.com" {
		t.Fatalf("expected bob's room for %s, got %v", bob, chats[bob])
	}
	if _, ok := br.ParsePuppetMXID(alice); !ok {
		t.Fatalf("expected %s to parse as a bridge ghost", alice)
	}
}

func TestUpdateDirectChatsFullSyncRepairsList(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	insertTestPortal(br, "iMessage;-;+15550001", "!dm1:example.com")
	insertTestPortal(br, "iMessage;-;+15550002", "!dm2:example.com")
	dm1 := br.FormatPuppetMXID("+15550001")
	dm2 := br.FormatPuppetMXID("+15550002")
	stale := br.FormatPuppetMXID("+15559999")
	fake.direct = map[id.UserID][]id.RoomID{
		"@friend:example.com": {"!human:example.com"},
		dm1:                   {"!dm1:example.com"},
		stale:                 {"!old:example.com"},
	}

	user.UpdateDirectChats(nil)

	want := map[id.UserID][]id.RoomID{
		"@friend:example.com": {"!human:example.com"},
		dm1:                   {"!dm1:example.com"},
		dm2:                   {"!dm2:example.com"},
	}
	if got := fake.lastPut(); !directChatsEqual(got, want) {
		t.Fatalf("unexpected m.direct after full sync:\n got  %v\n want %v", got, want)
	}

	// A second resync with nothing to change must not write.
	user.UpdateDirectChats(nil)
	if n := fake.putCount(); n != 1 {
		t.Fatalf("expected no PUT when m.direct is already correct, got %d PUTs", n)
	}
}

func TestUpdateDirectChatsFullSyncSkipsEmptyPortalTable(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	fake.direct = map[id.UserID][]id.RoomID{br.FormatPuppetMXID("+15550001"): {"!dm1:example.com"}}

	user.UpdateDirectChats(nil)

	if n := fake.putCount(); n != 0 || len(fake.getTokens) != 0 {
		t.Fatalf("expected no requests with an empty portal table, got %d GETs and %d PUTs", len(fake.getTokens), n)
	}
}

func TestUpdateDirectChatsCreatesMissingAccountData(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	dm1 := br.FormatPuppetMXID("+15550001")

	user.UpdateDirectChats(map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}})

	if got := fake.lastPut(); !directChatsEqual(got, map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}}) {
		t.Fatalf("expected m.direct to be created on M_NOT_FOUND, got %v", got)
	}
}

func TestUpdateDirectChatsReloginsOnUnknownToken(t *testing.T) {
	// The stored token has been invalidated on the server.
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}, direct: map[id.UserID][]id.RoomID{}}
	br, user := newDirectChatsTestUser(t, fake, "dead-token")
	dm1 := br.FormatPuppetMXID("+15550001")

	user.UpdateDirectChats(map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}})

	if n := fake.logins.Load(); n != 1 {
		t.Fatalf("expected exactly 1 relogin, got %d", n)
	}
	if got := fake.lastPut(); !directChatsEqual(got, map[id.UserID][]id.RoomID{dm1: {"!dm1:example.com"}}) {
		t.Fatalf("expected retried update to write m.direct, got %v", got)
	}
	if fake.putTokens[0] != "relogin-token-1" {
		t.Fatalf("expected retry to use the new token, got %s", fake.putTokens[0])
	}
	if intent := user.CustomIntent(); intent == nil || intent.AccessToken != "relogin-token-1" {
		t.Fatalf("expected double puppet intent to switch to the new token, got %+v", intent)
	}
	if reloaded := br.DB.User.GetByMXID("@alice:example.com"); reloaded == nil || reloaded.AccessToken != "relogin-token-1" {
		t.Fatalf("expected new token to be persisted, got %+v", reloaded)
	}
}

func TestTryReloginDeduplicatesConcurrentFailures(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}}
	_, user := newDirectChatsTestUser(t, fake, "dead-token")

	var wg sync.WaitGroup
	var successes atomic.Int32
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if user.tryRelogin("dead-token", mautrix.MUnknownToken, "concurrent test") {
				successes.Add(1)
			}
		}()
	}
	wg.Wait()

	if n := fake.logins.Load(); n != 1 {
		t.Fatalf("expected concurrent failures with the same token to cause 1 login, got %d", n)
	}
	if n := successes.Load(); n != 8 {
		t.Fatalf("expected all callers to see a usable token, got %d", n)
	}
}

func TestTryReloginRespectsLogout(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}}
	_, user := newDirectChatsTestUser(t, fake, "dead-token")
	if err := user.SwitchCustomMXID("", ""); err != nil {
		t.Fatalf("logout failed: %v", err)
	}

	if user.tryRelogin("dead-token", mautrix.MUnknownToken, "after logout") {
		t.Fatal("expected tryRelogin to refuse after manual logout")
	}
	if n := fake.logins.Load(); n != 0 {
		t.Fatalf("expected no login after manual logout, got %d", n)
	}
}

func TestRefreshedDoublePuppetIntentOnlyForUnknownToken(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}}
	br, user := newDirectChatsTestUser(t, fake, "dead-token")
	intent := user.CustomIntent()

	if got := user.refreshedDoublePuppetIntent(intent, mautrix.MForbidden, "test"); got != nil {
		t.Fatalf("expected no retry for M_FORBIDDEN, got %+v", got)
	}
	if got := user.refreshedDoublePuppetIntent(br.AS.BotIntent(), mautrix.MUnknownToken, "test"); got != nil {
		t.Fatalf("expected no retry for a non-double-puppet intent, got %+v", got)
	}
	if fake.logins.Load() != 0 {
		t.Fatal("expected no login for requests that shouldn't be retried")
	}

	got := user.refreshedDoublePuppetIntent(intent, fmt.Errorf("upload failed: %w", mautrix.MUnknownToken), "test")
	if got == nil || got.AccessToken != "relogin-token-1" {
		t.Fatalf("expected refreshed intent with new token, got %+v", got)
	}
}

func TestUpdateDirectChatsIncrementalKeepsExistingRooms(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{"good-token": true}}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	insertTestPortal(br, "iMessage;-;+15550001", "!imsg:example.com")
	insertTestPortal(br, "SMS;-;+15550001", "!sms:example.com")
	ghost := br.FormatPuppetMXID("+15550001")

	user.UpdateDirectChats(nil)
	user.UpdateDirectChats(map[id.UserID][]id.RoomID{ghost: {"!sms:example.com"}})
	user.UpdateDirectChats(map[id.UserID][]id.RoomID{ghost: {"!new:example.com"}})

	want := map[id.UserID][]id.RoomID{ghost: {"!imsg:example.com", "!sms:example.com", "!new:example.com"}}
	if got := fake.lastPut(); !directChatsEqual(got, want) {
		t.Fatalf("expected incremental updates to keep existing rooms:\n got  %v\n want %v", got, want)
	}
	// The one-room update for an already-listed room must not write.
	if n := fake.putCount(); n != 2 {
		t.Fatalf("expected 2 PUTs (full sync, new room), got %d", n)
	}
}

func TestTryReloginCooldownAfterFailure(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}, failLogin: true}
	_, user := newDirectChatsTestUser(t, fake, "dead-token")

	for i := 0; i < 5; i++ {
		if user.tryRelogin("dead-token", mautrix.MUnknownToken, "cooldown test") {
			t.Fatal("expected relogin to fail")
		}
	}
	if n := fake.logins.Load(); n != 1 {
		t.Fatalf("expected 1 login attempt during the cooldown, got %d", n)
	}

	user.doublePuppetSwitchLock.Lock()
	user.reloginFailedAt = user.reloginFailedAt.Add(-reloginFailureCooldown)
	user.doublePuppetSwitchLock.Unlock()
	user.tryRelogin("dead-token", mautrix.MUnknownToken, "cooldown test")
	if n := fake.logins.Load(); n != 2 {
		t.Fatalf("expected another login attempt after the cooldown, got %d", n)
	}
}

func newDoublePuppetTestPortal(br *IMBridge, user *User) *Portal {
	br.user = user
	portal := &Portal{Portal: br.DB.Portal.New(), bridge: br, log: br.Log.Sub("Portal")}
	portal.GUID = "iMessage;-;+15550001"
	portal.MXID = "!room:example.com"
	return portal
}

func countRequests(requests []string, prefix, token string) int {
	n := 0
	for _, req := range requests {
		if strings.HasPrefix(req, prefix) && strings.HasSuffix(req, " "+token) {
			n++
		}
	}
	return n
}

func TestSendMessageRetriesAfterRelogin(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}}
	br, user := newDirectChatsTestUser(t, fake, "dead-token")
	portal := newDoublePuppetTestPortal(br, user)

	resp, err := portal.sendMessage(user.CustomIntent(), event.EventMessage, &event.MessageEventContent{MsgType: event.MsgText, Body: "hi"}, nil, 1234)
	if err != nil {
		t.Fatalf("expected sendMessage to succeed after relogin, got %v", err)
	}
	if resp.EventID != "$sent" {
		t.Fatalf("unexpected event ID %s", resp.EventID)
	}
	if n := countRequests(fake.requestLog(), "PUT /_matrix/client/v3/rooms/!room:example.com/send/", "relogin-token-1"); n != 1 {
		t.Fatalf("expected the message to be sent once with the new token, got %d: %v", n, fake.requestLog())
	}
}

func TestUploadMediaRetriesAfterRelogin(t *testing.T) {
	fake := &fakeDirectChatsServer{validTokens: map[string]bool{}}
	br, user := newDirectChatsTestUser(t, fake, "dead-token")
	portal := newDoublePuppetTestPortal(br, user)

	mxc, err := portal.uploadMedia(user.CustomIntent(), mautrix.ReqUploadMedia{ContentBytes: []byte("data"), ContentType: "text/plain"}, "msg1")
	if err != nil {
		t.Fatalf("expected upload to succeed after relogin, got %v", err)
	}
	if mxc.String() != "mxc://example.com/sync1" {
		t.Fatalf("unexpected MXC %s", mxc)
	}
	if n := countRequests(fake.requestLog(), "POST /_matrix/media/v3/upload", "relogin-token-1"); n != 1 {
		t.Fatalf("expected one upload with the new token, got %v", fake.requestLog())
	}
}

func TestAsyncUploadMediaRetriesIntoSameMXC(t *testing.T) {
	fake := &fakeDirectChatsServer{
		validTokens:           map[string]bool{"good-token": true},
		invalidateOnCreateMXC: true,
		uploaded:              make(chan string, 2),
	}
	br, user := newDirectChatsTestUser(t, fake, "good-token")
	br.Config.Homeserver.AsyncMedia = true
	portal := newDoublePuppetTestPortal(br, user)

	mxc, err := portal.uploadMedia(user.CustomIntent(), mautrix.ReqUploadMedia{ContentBytes: []byte("data"), ContentType: "text/plain"}, "msg1")
	if err != nil {
		t.Fatalf("expected MXC allocation to succeed, got %v", err)
	}
	if mxc.String() != "mxc://example.com/async1" {
		t.Fatalf("unexpected MXC %s", mxc)
	}
	select {
	case got := <-fake.uploaded:
		if got != "/_matrix/media/v3/upload/example.com/async1 relogin-token-1" {
			t.Fatalf("expected background upload into the allocated MXC with the new token, got %q", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for background upload; requests: %v", fake.requestLog())
	}
}
