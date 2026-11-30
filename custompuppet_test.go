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
	var getCount, putCount atomic.Int32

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

	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{Software: bridgeconfig.SoftwareStandard},
			},
			Bridge: config.BridgeConfig{
				User:               "@alice:example.com",
				UsernameTemplate:   "imessage_{{.}}",
				SyncDirectChatList: true,
			},
		},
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

	// Run logout-matrix while UpdateDirectChats is paused between GET and PUT.
	if err := user.SwitchCustomMXID("", ""); err != nil {
		t.Fatalf("SwitchCustomMXID logout failed: %v", err)
	}
	close(releaseGet)

	select {
	case <-updateDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UpdateDirectChats to finish")
	}

	if got := putCount.Load(); got != 0 {
		t.Fatalf("expected UpdateDirectChats to cancel PUT after logout, got %d PUT(s)", got)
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

var _ = id.UserID("")
