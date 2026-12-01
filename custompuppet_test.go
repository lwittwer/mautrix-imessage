package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
)

func TestLogoutMatrixClearsAndPersistsAcrossRestart(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:custompuppet_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				User:              "@alice:example.com",
				LoginSharedSecret: "super-secret",
			},
		},
	}
	br.Log = log.DefaultLogger

	dbUser := db.User.New()
	dbUser.MXID = "@alice:example.com"
	dbUser.AccessToken = "active-token"
	dbUser.Insert()

	user := br.NewUser(dbUser)
	user.DoublePuppetIntent = &appservice.IntentAPI{}

	// Non-empty mismatching MXID must still be rejected.
	if err := user.SwitchCustomMXID("other-token", "@bob:example.com"); err == nil {
		t.Fatal("expected mismatching mxid error")
	}

	// commands.CommandLogoutMatrix invokes SwitchCustomMXID("", "").
	if err := user.SwitchCustomMXID("", ""); err != nil {
		t.Fatalf("expected logout-matrix SwitchCustomMXID(\"\", \"\") to succeed, got: %v", err)
	}
	if user.AccessToken != "" || user.DoublePuppetIntent != nil {
		t.Fatalf("expected in-memory double puppet to be cleared, got token=%q intent=%v", user.AccessToken, user.DoublePuppetIntent)
	}

	reloadedDBUser := db.User.GetByMXID("@alice:example.com")
	if reloadedDBUser == nil || reloadedDBUser.AccessToken != "" {
		t.Fatalf("expected cleared access token to be persisted, got %+v", reloadedDBUser)
	}
	if got := db.KV.Get(database.KVDoublePuppetLoggedOut); got != "true" {
		t.Fatalf("expected KVDoublePuppetLoggedOut='true', got %q", got)
	}

	// Simulate bridge restart with LoginSharedSecret configured: initDoublePuppet must NOT auto-login again.
	restartedUser := br.NewUser(reloadedDBUser)
	restartedUser.initDoublePuppet()
	if restartedUser.DoublePuppetIntent != nil || restartedUser.AccessToken != "" {
		t.Fatalf("expected manual logout to persist across restart even with shared secret, got token=%q intent=%v", restartedUser.AccessToken, restartedUser.DoublePuppetIntent)
	}
}

func TestParseCreateGroupArgs(t *testing.T) {
	addrs, msg := parseCreateGroupArgs("+15551111111 alice@example.com -- Hello   everyone!")
	if len(addrs) != 2 || addrs[0] != "+15551111111" || addrs[1] != "alice@example.com" || msg != "Hello   everyone!" {
		t.Fatalf("unexpected parse result: addrs=%v msg=%q", addrs, msg)
	}

	addrs2, msg2 := parseCreateGroupArgs("+15551111111 +15552222222")
	if len(addrs2) != 2 || msg2 != "" {
		t.Fatalf("unexpected parse result without message: addrs=%v msg=%q", addrs2, msg2)
	}

	addrs3, msg3 := parseCreateGroupArgs("+15551111111 +15552222222 --")
	if len(addrs3) != 2 || msg3 != "" {
		t.Fatalf("unexpected parse result with trailing --: addrs=%v msg=%q", addrs3, msg3)
	}
}

func TestUpdateDirectChatsConcurrentLogoutDoesNotPanic(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:custompuppet_logout_race_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	getEntered := make(chan struct{})
	releaseGet := make(chan struct{})
	var getCount, putCount, putAfterLogout atomic.Int32
	var loggedOut atomic.Bool

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "/account_data/m.direct") {
			switch r.Method {
			case http.MethodGet:
				if getCount.Add(1) == 1 {
					close(getEntered)
					<-releaseGet
				}
				_, _ = w.Write([]byte(`{"@other:example.com":["!other:example.com"]}`))
				return
			case http.MethodPut:
				if loggedOut.Load() {
					putAfterLogout.Add(1)
				}
				putCount.Add(1)
				_, _ = w.Write([]byte(`{}`))
				return
			}
		}
		http.NotFound(w, r)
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
	client, err := mautrix.NewClient(mxSrv.URL, "@alice:example.com", "active-token")
	if err != nil {
		t.Fatalf("mautrix.NewClient failed: %v", err)
	}
	dpIntent := as.NewIntentAPI("custom")
	dpIntent.Client = client
	dpIntent.UserID = "@alice:example.com"
	dpIntent.IsCustomPuppet = true

	cfg := &config.Config{
		BaseConfig: &bridgeconfig.BaseConfig{
			Homeserver: bridgeconfig.HomeserverConfig{
				Domain:   "example.com",
				Software: bridgeconfig.SoftwareStandard,
			},
		},
		Bridge: config.BridgeConfig{
			User:               "@alice:example.com",
			UsernameTemplate:   "imessage_{{.}}",
			SyncDirectChatList: true,
		},
	}
	cfg.BaseConfig.Bridge = &cfg.Bridge
	if err := cfg.Bridge.UnmarshalYAML(func(any) error { return nil }); err != nil {
		t.Fatalf("UnmarshalYAML failed: %v", err)
	}

	br := &IMBridge{
		DB:     db,
		Config: cfg,
	}
	br.Log = log.DefaultLogger
	br.AS = as

	dbUser := db.User.New()
	dbUser.MXID = "@alice:example.com"
	dbUser.AccessToken = "active-token"
	dbUser.Insert()

	user := br.NewUser(dbUser)
	user.DoublePuppetIntent = dpIntent

	updateDone := make(chan struct{})
	go func() {
		defer close(updateDone)
		user.UpdateDirectChats(map[id.UserID][]id.RoomID{
			"@imessage_1:example.com": {"!dm1:example.com"},
		})
	}()

	select {
	case <-getEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UpdateDirectChats GET")
	}

	// Start logout-matrix while UpdateDirectChats is paused between GET and PUT.
	// Logout must wait for the in-progress update so no PUT happens after logout returns.
	logoutErrCh := make(chan error, 1)
	go func() {
		err := user.SwitchCustomMXID("", "")
		loggedOut.Store(true)
		logoutErrCh <- err
	}()

	// Give logout goroutine a brief moment to block on doublePuppetSwitchLock before releasing GET.
	select {
	case err := <-logoutErrCh:
		t.Fatalf("expected logout to wait for in-progress UpdateDirectChats, returned early with err=%v", err)
	case <-time.After(20 * time.Millisecond):
	}
	close(releaseGet)

	select {
	case <-updateDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UpdateDirectChats to finish")
	}
	select {
	case err := <-logoutErrCh:
		if err != nil {
			t.Fatalf("SwitchCustomMXID logout failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for logout to finish")
	}

	if got := putAfterLogout.Load(); got != 0 {
		t.Fatalf("expected 0 PUT requests after logout completed, got %d", got)
	}
	if got := putCount.Load(); got != 1 {
		t.Fatalf("expected in-progress UpdateDirectChats to complete 1 PUT before logout, got %d", got)
	}
	if user.CustomIntent() != nil {
		t.Fatalf("expected CustomIntent to be nil after logout, got %v", user.CustomIntent())
	}

	// Subsequent update must observe the logged-out state and perform no HTTP requests.
	getsBefore := getCount.Load()
	putsBefore := putCount.Load()
	user.UpdateDirectChats(map[id.UserID][]id.RoomID{
		"@imessage_2:example.com": {"!dm2:example.com"},
	})
	if getCount.Load() != getsBefore || putCount.Load() != putsBefore {
		t.Fatalf("expected logged-out UpdateDirectChats to skip HTTP calls, got GET=%d PUT=%d", getCount.Load()-getsBefore, putCount.Load()-putsBefore)
	}
}

func TestDoublePuppetSwitchFailureTryReloginAndConcurrentUpdate(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("file:custompuppet_edge_cases_test?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	defer rawDB.Close()

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}

	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/_matrix/client/v3/login":
			_, _ = w.Write([]byte(`{"user_id":"@alice:example.com","access_token":"relogin-token","device_id":"imessage"}`))
		case "/_matrix/client/v3/account/whoami":
			auth := r.Header.Get("Authorization")
			if auth == "Bearer good-token" || auth == "Bearer relogin-token" {
				_, _ = w.Write([]byte(`{"user_id":"@alice:example.com"}`))
				return
			}
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"errcode":"M_UNKNOWN_TOKEN","error":"Invalid access token"}`))
		default:
			http.NotFound(w, r)
		}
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

	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{Software: bridgeconfig.SoftwareStandard},
			},
			Bridge: config.BridgeConfig{
				User:                  "@alice:example.com",
				LoginSharedSecret:     "shared-secret",
				DoublePuppetServerURL: mxSrv.URL,
			},
		},
	}
	br.Log = log.DefaultLogger
	br.AS = as

	dbUser := db.User.New()
	dbUser.MXID = "@alice:example.com"
	dbUser.Insert()

	user := br.NewUser(dbUser)

	// 1. Valid login succeeds and persists.
	if err := user.SwitchCustomMXID("good-token", "@alice:example.com"); err != nil {
		t.Fatalf("initial SwitchCustomMXID failed: %v", err)
	}
	prevIntent := user.CustomIntent()
	if prevIntent == nil || prevIntent.AccessToken != "good-token" {
		t.Fatalf("expected active intent with good-token, got %+v", prevIntent)
	}

	// 2. Mistyped token switch fails WITHOUT clearing existing working token/intent or desyncing DB.
	if err := user.SwitchCustomMXID("mistyped-token", "@alice:example.com"); err == nil {
		t.Fatal("expected mistyped token SwitchCustomMXID to fail")
	}
	if gotIntent := user.CustomIntent(); gotIntent != prevIntent || gotIntent.AccessToken != "good-token" {
		t.Fatalf("expected previous intent to remain intact after failed switch, got %+v", gotIntent)
	}
	if reloaded := db.User.GetByMXID("@alice:example.com"); reloaded == nil || reloaded.AccessToken != "good-token" {
		t.Fatalf("expected DB token to remain good-token after failed switch, got %+v", reloaded)
	}

	// 3. tryRelogin updates BOTH AccessToken (DB + memory) AND DoublePuppetIntent.
	if !user.tryRelogin("good-token", mautrix.MUnknownToken, "test action") {
		t.Fatal("expected tryRelogin to succeed")
	}
	if gotIntent := user.CustomIntent(); gotIntent == nil || gotIntent.AccessToken != "relogin-token" {
		t.Fatalf("expected tryRelogin to replace DoublePuppetIntent with relogin-token, got %+v", gotIntent)
	}
	if reloaded := db.User.GetByMXID("@alice:example.com"); reloaded == nil || reloaded.AccessToken != "relogin-token" {
		t.Fatalf("expected tryRelogin to persist relogin-token in DB, got %+v", reloaded)
	}

	// 4. Concurrent SetManagementRoom and SwitchCustomMXID pass under -race and keep DB consistent.
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 20; i++ {
			user.SetManagementRoom("!mgmt:example.com")
		}
	}()
	for i := 0; i < 10; i++ {
		if err := user.SwitchCustomMXID("good-token", "@alice:example.com"); err != nil {
			t.Fatalf("concurrent SwitchCustomMXID failed: %v", err)
		}
	}
	<-done
	reloaded := db.User.GetByMXID("@alice:example.com")
	if reloaded == nil || reloaded.AccessToken != "good-token" || reloaded.ManagementRoom != "!mgmt:example.com" {
		t.Fatalf("expected consistent DB row after concurrent updates, got %+v", reloaded)
	}
}

var _ = id.UserID("")
