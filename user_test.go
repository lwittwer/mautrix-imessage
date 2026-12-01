package main

import (
	"fmt"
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
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

func newTestUserDB(t *testing.T, name string) *database.Database {
	t.Helper()
	rawDB, err := dbutil.NewWithDialect("file:"+name+"?mode=memory&cache=shared&_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatalf("failed to open sqlite db: %v", err)
	}
	t.Cleanup(func() {
		_ = rawDB.Close()
	})

	db := database.New(rawDB, log.DefaultLogger)
	if err := db.Upgrade(); err != nil {
		t.Fatalf("database upgrade failed: %v", err)
	}
	return db
}

func TestGetIUserLazyInitBeforeStartAndConcurrent(t *testing.T) {
	db := newTestUserDB(t, "user_lazy_init_test")
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				User: "@alice:example.com",
			},
		},
	}
	br.Log = log.DefaultLogger

	// Simulate early Matrix events arriving after DB.Upgrade() and EventProcessor.Start()
	// but before IMBridge.Start() runs.
	const workers = 16
	results := make([]*User, workers)
	extResults := make([]*User, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			results[i] = br.GetIUser("@alice:example.com", true).(*User)
			extResults[i] = br.GetIUser("@bob:example.com", true).(*User)
		}()
	}
	wg.Wait()

	primary := br.ensureUser()
	if primary == nil || primary.MXID != "@alice:example.com" {
		t.Fatalf("expected primary user @alice:example.com, got %+v", primary)
	}
	for i, got := range results {
		if got != primary {
			t.Fatalf("worker %d got different primary user pointer: %p != %p", i, got, primary)
		}
	}
	if !primary.IsLoggedIn() {
		t.Fatal("expected primary user to report IsLoggedIn() == true")
	}

	// Verify the user row was actually persisted in the upgraded database.
	dbUser := db.User.GetByMXID("@alice:example.com")
	if dbUser == nil || dbUser.MXID != "@alice:example.com" {
		t.Fatalf("expected primary user to be persisted in db, got %+v", dbUser)
	}

	// Verify external user caching and create=false behavior.
	firstExt := extResults[0]
	if firstExt == nil || firstExt.MXID != "@bob:example.com" || firstExt.IsLoggedIn() {
		t.Fatalf("unexpected external user: %+v", firstExt)
	}
	for i, got := range extResults {
		if got != firstExt {
			t.Fatalf("worker %d got different external user pointer: %p != %p", i, got, firstExt)
		}
	}
	if got := br.GetIUser("@nobody:example.com", false); got != nil {
		t.Fatalf("expected nil for unknown user with create=false, got %+v", got)
	}
}

func TestHandleMatrixTypingBeforeStartDoesNotPanic(t *testing.T) {
	db := newTestUserDB(t, "typing_lazy_init_test")
	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				User: "@alice:example.com",
			},
		},
	}
	br.Log = log.DefaultLogger

	portal := &Portal{
		Portal: &database.Portal{
			GUID: "iMessage;-;+15551234567",
		},
		Identifier: imessage.ParseIdentifier("iMessage;-;+15551234567"),
		bridge:     br,
		log:        log.DefaultLogger,
	}

	// Should lazily load br.user instead of panicking on nil br.user.
	portal.HandleMatrixTyping([]id.UserID{"@other:example.com"})
	if br.user == nil || br.user.MXID != "@alice:example.com" {
		t.Fatalf("expected HandleMatrixTyping to initialize br.user, got %+v", br.user)
	}
}

func TestReadyGateDelaysEarlyHandlersUntilStartupCompletes(t *testing.T) {
	db := newTestUserDB(t, "ready_gate_test")
	br := &IMBridge{
		DB:    db,
		ready: make(chan struct{}),
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				User: "@alice:example.com",
			},
		},
	}
	br.Log = log.DefaultLogger

	portal := &Portal{
		Portal: &database.Portal{
			GUID: "iMessage;-;+15551234567",
		},
		Identifier: imessage.ParseIdentifier("iMessage;-;+15551234567"),
		bridge:     br,
		log:        log.DefaultLogger,
	}

	userDone := make(chan *User, 1)
	go func() {
		userDone <- br.GetIUser("@alice:example.com", true).(*User)
	}()

	typingDone := make(chan struct{}, 1)
	go func() {
		portal.HandleMatrixTyping([]id.UserID{"@other:example.com"})
		typingDone <- struct{}{}
	}()

	// Neither handler should proceed before markReady().
	select {
	case u := <-userDone:
		t.Fatalf("GetIUser returned before markReady(): %+v", u)
	case <-typingDone:
		t.Fatal("HandleMatrixTyping returned before markReady()")
	case <-time.After(30 * time.Millisecond):
	}

	// Simulate Start() loading the user and populating double-puppet state before markReady().
	user := br.ensureUser()
	dpIntent := &appservice.IntentAPI{}
	user.AccessToken = "double-puppet-token"
	user.DoublePuppetIntent = dpIntent
	user.Update()
	br.markReady()
	// Calling markReady() again (e.g. via defer/Stop) must be idempotent.
	br.markReady()

	select {
	case got := <-userDone:
		if got != user {
			t.Fatalf("expected primary user %p, got %p", user, got)
		}
		if got.AccessToken != "double-puppet-token" || got.DoublePuppetIntent != dpIntent {
			t.Fatalf("expected double-puppet fields initialized before GetIUser returned, got token=%q intent=%v", got.AccessToken, got.DoublePuppetIntent)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for GetIUser after markReady()")
	}

	select {
	case <-typingDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for HandleMatrixTyping after markReady()")
	}
}

func TestReadyGateDropsEarlyHandlersOnStop(t *testing.T) {
	br := &IMBridge{
		ready: make(chan struct{}),
		stop:  make(chan struct{}),
		Config: &config.Config{
			Bridge: config.BridgeConfig{
				User: "@alice:example.com",
			},
		},
	}
	br.Log = log.DefaultLogger

	portal := &Portal{
		Portal: &database.Portal{
			GUID: "iMessage;-;+15551234567",
		},
		Identifier: imessage.ParseIdentifier("iMessage;-;+15551234567"),
		bridge:     br,
		log:        log.DefaultLogger,
	}

	userDone := make(chan bridge.User, 1)
	go func() {
		userDone <- br.GetIUser("@alice:example.com", true)
	}()

	typingDone := make(chan struct{}, 1)
	go func() {
		portal.HandleMatrixTyping([]id.UserID{"@alice:example.com"})
		typingDone <- struct{}{}
	}()

	select {
	case u := <-userDone:
		t.Fatalf("GetIUser returned before markStopped(): %+v", u)
	case <-typingDone:
		t.Fatal("HandleMatrixTyping returned before markStopped()")
	case <-time.After(30 * time.Millisecond):
	}

	br.markStopped()
	// Calling markStopped() again must be idempotent.
	br.markStopped()

	select {
	case got := <-userDone:
		if got == nil {
			t.Fatal("expected non-nil blocked user from GetIUser(..., true) after markStopped()")
		}
		if got.GetPermissionLevel() != bridgeconfig.PermissionLevelBlock || got.IsLoggedIn() || got.GetMXID() != "@alice:example.com" {
			t.Fatalf("expected blocked user for @alice:example.com, got perm=%v loggedIn=%v mxid=%s",
				got.GetPermissionLevel(), got.IsLoggedIn(), got.GetMXID())
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for GetIUser after markStopped()")
	}

	select {
	case <-typingDone:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for HandleMatrixTyping after markStopped()")
	}

	// Even if ready is later closed (e.g. deferred markReady()), stopped stays sticky.
	br.markReady()
	if got := br.GetIUser("@alice:example.com", false); got != nil {
		t.Fatalf("expected nil from GetIUser(..., false) once stopped, got %+v", got)
	}
	if got := br.GetIUser("@alice:example.com", true); got == nil || got.GetPermissionLevel() != bridgeconfig.PermissionLevelBlock {
		t.Fatalf("expected blocked user from GetIUser(..., true) once stopped, got %+v", got)
	}
	if br.user != nil {
		t.Fatalf("expected dropped handlers not to load br.user during shutdown, got %+v", br.user)
	}
}

func TestGetSpaceRoomConcurrentCreatesSingleSpace(t *testing.T) {
	db := newTestUserDB(t, "user_space_room_concurrent_test")

	var createCount atomic.Int32
	mxSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/createRoom") {
			n := createCount.Add(1)
			// Widen the window for concurrent callers to observe an empty SpaceRoom.
			time.Sleep(20 * time.Millisecond)
			_, _ = fmt.Fprintf(w, `{"room_id":"!space-%d:example.com"}`, n)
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
	client, err := mautrix.NewClient(mxSrv.URL, "@bot:example.com", "tok")
	if err != nil {
		t.Fatalf("NewClient failed: %v", err)
	}
	bot := as.NewIntentAPI("bot")
	bot.Client = client
	bot.UserID = "@bot:example.com"
	as.StateStore.MarkRegistered(bot.UserID)

	br := &IMBridge{
		DB: db,
		Config: &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{},
			Bridge: config.BridgeConfig{
				User:                    "@alice:example.com",
				PersonalFilteringSpaces: true,
			},
		},
	}
	br.Log = log.DefaultLogger
	br.AS = as
	br.Bot = bot
	user := br.ensureUser()

	const workers = 16
	results := make([]id.RoomID, workers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		i := i
		go func() {
			defer wg.Done()
			<-start
			results[i] = user.GetSpaceRoom()
		}()
	}
	close(start)
	wg.Wait()

	if got := createCount.Load(); got != 1 {
		t.Fatalf("expected exactly one space room creation, got %d", got)
	}
	for i, roomID := range results {
		if roomID != "!space-1:example.com" {
			t.Fatalf("worker %d got space room %q, expected !space-1:example.com", i, roomID)
		}
	}
	if dbUser := db.User.GetByMXID("@alice:example.com"); dbUser == nil || dbUser.SpaceRoom != "!space-1:example.com" {
		t.Fatalf("expected space room persisted, got %+v", dbUser)
	}
}
