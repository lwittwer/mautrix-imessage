package main

import (
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

func withSharedSecret(cfg *config.Config) {
	cfg.Bridge.LoginSharedSecret = "shared-secret"
}

// setDoublePuppetToken gives the user a double puppet token without checking
// it, as a stored token that may have expired since.
func setDoublePuppetToken(t *testing.T, br *IMBridge, token string) *User {
	t.Helper()
	user := br.ensureUser()
	intent, err := user.newDoublePuppetIntent(token)
	if err != nil {
		t.Fatal(err)
	}
	user.AccessToken, user.DoublePuppetIntent = token, intent
	user.Update()
	return user
}

func loginsOf(hs *fakeHS) int { return hs.count(on("login"), succeeded) }

// Matrix events can arrive before Start has loaded the user (PR #36 stage 1
// hangs). GetIUser must load the user once, from any goroutine.
func TestPrimaryUserLoadsOnceUnderConcurrentLookups(t *testing.T) {
	t.Parallel()
	br, _, _ := newUnstartedTestBridge(t)
	br.markReady()
	const workers = 16
	primary, external := make([]bridge.User, workers), make([]bridge.User, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			primary[i] = br.GetIUser(testUser, true)
			external[i] = br.GetIUser("@bob:example.com", true)
		}()
	}
	wg.Wait()
	user := br.ensureUser()
	for i := range workers {
		if primary[i] != user || external[i] != external[0] {
			t.Fatalf("worker %d got a different user object", i)
		}
	}
	if !user.IsLoggedIn() || external[0].IsLoggedIn() || external[0].GetMXID() != "@bob:example.com" {
		t.Fatalf("unexpected users: primary logged in %v, external %+v", user.IsLoggedIn(), external[0])
	}
	if row := br.DB.User.GetByMXID(testUser); row == nil {
		t.Fatal("expected the primary user to be stored")
	}
	if got := br.GetIUser("@nobody:example.com", false); got != nil {
		t.Fatalf("expected no user for an unknown ID without create, got %+v", got)
	}
}

// Matrix handlers that arrive before Start finishes wait for it, and are
// dropped (seeing a blocked user) if the bridge stops first.
func TestReadyGate(t *testing.T) {
	t.Parallel()
	for _, stop := range []bool{false, true} {
		t.Run(map[bool]string{false: "ready", true: "stopped"}[stop], func(t *testing.T) {
			br, im, _ := newUnstartedTestBridge(t)
			portal := br.GetPortalByGUID("iMessage;-;+15551234567")
			users := make(chan bridge.User, 1)
			typed := make(chan struct{})
			go func() { users <- br.GetIUser(testUser, true) }()
			go func() {
				portal.HandleMatrixTyping([]id.UserID{testUser})
				close(typed)
			}()
			// Neither may load the user or send anything before the gate opens:
			// the stopped case checks that nothing ran at all.
			if stop {
				br.Stop()
			} else {
				startTestBridge(br)
			}
			br.markReady() // idempotent, and must not undo a stop
			var got bridge.User
			select {
			case got = <-users:
			case <-time.After(2 * time.Second):
				t.Fatal("GetIUser didn't return")
			}
			waitClosed(t, typed, "HandleMatrixTyping")
			if stop {
				if got.GetPermissionLevel() != bridgeconfig.PermissionLevelBlock || got.IsLoggedIn() || br.user != nil {
					t.Fatalf("expected a blocked user and no loaded user after stop, got %+v", got)
				}
				if typing := sentOf[SentTyping](im); len(typing) != 0 {
					t.Fatalf("expected no typing sent after stop, got %+v", typing)
				}
				if br.GetIUser(testUser, false) != nil {
					t.Fatal("expected no user without create after stop")
				}
				return
			}
			if got != br.user {
				t.Fatalf("expected the primary user, got %+v", got)
			}
			if typing := sentOf[SentTyping](im); len(typing) != 1 || !typing[0].Typing {
				t.Fatalf("expected the typing notification to reach iMessage, got %+v", typing)
			}
		})
	}
}

// Typing that arrives once the bridge is ready but before anything loaded the
// user loads it rather than reading a nil user.
func TestTypingLoadsUser(t *testing.T) {
	t.Parallel()
	br, im, _ := newUnstartedTestBridge(t)
	portal := br.GetPortalByGUID("iMessage;-;+15551234567")
	br.markReady()
	portal.HandleMatrixTyping([]id.UserID{testUser})
	if typing := sentOf[SentTyping](im); len(typing) != 1 || !typing[0].Typing || br.user == nil {
		t.Fatalf("expected typing sent with the user loaded, got %+v", typing)
	}
}

func TestGetSpaceRoomCreatesOneSpace(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withBridge(func(c *config.BridgeConfig) { c.PersonalFilteringSpaces = true }))
	entered, release := hs.gate(on("createRoom"))
	user := br.ensureUser()
	const workers = 8
	results := make([]id.RoomID, workers)
	var started, done sync.WaitGroup
	for i := range workers {
		started.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			started.Done()
			results[i] = user.GetSpaceRoom()
		}()
	}
	started.Wait()
	<-entered
	release()
	done.Wait()
	if n := hs.count(on("createRoom")); n != 1 {
		t.Fatalf("expected one space to be created, got %d", n)
	}
	for i, room := range results {
		if room == "" || room != results[0] {
			t.Fatalf("worker %d got space %q, want %q", i, room, results[0])
		}
	}
	if row := br.DB.User.GetByMXID(testUser); row.SpaceRoom != results[0] {
		t.Fatalf("expected the space to be stored, got %q", row.SpaceRoom)
	}
}

func TestDoublePuppetLoginAndLogout(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withSharedSecret)
	user := loginDoublePuppet(t, br, hs, "good-token")

	if err := user.SwitchCustomMXID("other-token", "@bob:example.com"); err == nil {
		t.Fatal("expected a token for another user to be rejected")
	}
	// A mistyped token fails without losing the working one.
	if err := user.SwitchCustomMXID("mistyped-token", testUser); err == nil {
		t.Fatal("expected an invalid token to be rejected")
	}
	if intent := user.CustomIntent(); intent == nil || intent.AccessToken != "good-token" {
		t.Fatalf("expected the working token to stay, got %+v", intent)
	}
	if row := br.DB.User.GetByMXID(testUser); row.AccessToken != "good-token" {
		t.Fatalf("expected the stored token to stay, got %q", row.AccessToken)
	}

	// Concurrent writes to the user row keep it consistent (run with -race).
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 20 {
			user.SetManagementRoom("!mgmt:example.com")
		}
	}()
	for range 10 {
		if err := user.SwitchCustomMXID("good-token", testUser); err != nil {
			t.Fatal(err)
		}
	}
	wg.Wait()
	if row := br.DB.User.GetByMXID(testUser); row.AccessToken != "good-token" || row.ManagementRoom != "!mgmt:example.com" {
		t.Fatalf("inconsistent user row: %+v", row)
	}

	// logout-matrix clears the token, and a restart doesn't log back in with
	// the shared secret.
	if err := user.SwitchCustomMXID("", ""); err != nil {
		t.Fatal(err)
	}
	if user.CustomIntent() != nil || br.DB.User.GetByMXID(testUser).AccessToken != "" {
		t.Fatal("expected logout to clear the double puppet")
	}
	restarted := restartBridge(t, br, hs, withSharedSecret)
	restarted.ensureUser().initDoublePuppet()
	if restarted.ensureUser().CustomIntent() != nil || loginsOf(hs) != 0 {
		t.Fatalf("expected the logout to survive a restart, got %d logins", loginsOf(hs))
	}
}

func TestDoublePuppetRelogin(t *testing.T) {
	t.Parallel()
	t.Run("replaces the token and intent", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		if !user.tryRelogin("dead-token", mautrix.MUnknownToken, "test") {
			t.Fatal("expected the relogin to succeed")
		}
		token := user.CustomIntent().AccessToken
		if token == "dead-token" || br.DB.User.GetByMXID(testUser).AccessToken != token {
			t.Fatalf("expected the new token %q to be used and stored", token)
		}
		if loginsOf(hs) != 1 {
			t.Fatalf("expected one login, got %d", loginsOf(hs))
		}
	})
	t.Run("concurrent failures log in once", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		var wg sync.WaitGroup
		results := make([]bool, 8)
		for i := range results {
			wg.Add(1)
			go func() {
				defer wg.Done()
				results[i] = user.tryRelogin("dead-token", mautrix.MUnknownToken, "test")
			}()
		}
		wg.Wait()
		for i, ok := range results {
			if !ok {
				t.Fatalf("caller %d didn't get a usable token", i)
			}
		}
		if loginsOf(hs) != 1 {
			t.Fatalf("expected one login, got %d", loginsOf(hs))
		}
	})
	t.Run("not after logout", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		if err := user.SwitchCustomMXID("", ""); err != nil {
			t.Fatal(err)
		}
		if user.tryRelogin("dead-token", mautrix.MUnknownToken, "test") || hs.count(on("login")) != 0 {
			t.Fatal("expected no relogin after a manual logout")
		}
	})
	t.Run("cooldown after a failed login", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		hs.fail(on("login"), http.StatusForbidden, "M_FORBIDDEN")
		user := setDoublePuppetToken(t, br, "dead-token")
		for range 5 {
			if user.tryRelogin("dead-token", mautrix.MUnknownToken, "test") {
				t.Fatal("expected the relogin to fail")
			}
		}
		if n := hs.count(on("login")); n != 1 {
			t.Fatalf("expected one login attempt during the cooldown, got %d", n)
		}
		user.doublePuppetSwitchLock.Lock()
		user.reloginFailedAt = user.reloginFailedAt.Add(-reloginFailureCooldown)
		user.doublePuppetSwitchLock.Unlock()
		user.tryRelogin("dead-token", mautrix.MUnknownToken, "test")
		if n := hs.count(on("login")); n != 2 {
			t.Fatalf("expected another attempt after the cooldown, got %d", n)
		}
	})
	t.Run("only for unknown tokens on the double puppet", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		intent := user.CustomIntent()
		if user.refreshedDoublePuppetIntent(intent, mautrix.MForbidden, "test") != nil ||
			user.refreshedDoublePuppetIntent(br.Bot, mautrix.MUnknownToken, "test") != nil || hs.count(on("login")) != 0 {
			t.Fatal("expected no relogin for other errors or other intents")
		}
		got := user.refreshedDoublePuppetIntent(intent, fmt.Errorf("upload: %w", mautrix.MUnknownToken), "test")
		if got == nil || got.AccessToken == "dead-token" {
			t.Fatalf("expected a refreshed intent, got %+v", got)
		}
	})
}

// Sends and uploads made as the double puppet log in again and retry once
// when the token was invalidated.
func TestDoublePuppetRequestsRetryAfterRelogin(t *testing.T) {
	t.Parallel()
	sentWithNewToken := func(hs *fakeHS, route string) int {
		return hs.count(on(route), succeeded, func(r hsRequest) bool {
			return r.Actor == testUser && strings.HasPrefix(r.Token, "login-token-")
		})
	}
	t.Run("message", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		portal := seedPortal(t, br, "iMessage;-;+15550001", "!room:example.com")
		if _, err := portal.sendMessage(user.CustomIntent(), event.EventMessage, &event.MessageEventContent{MsgType: event.MsgText, Body: "hi"}, nil, 1234); err != nil {
			t.Fatal(err)
		}
		if n := sentWithNewToken(hs, "send"); n != 1 {
			t.Fatalf("expected one send with the new token, got %d", n)
		}
	})
	t.Run("upload", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret)
		user := setDoublePuppetToken(t, br, "dead-token")
		portal := seedPortal(t, br, "iMessage;-;+15550001", "!room:example.com")
		if _, err := portal.uploadMedia(user.CustomIntent(), mautrix.ReqUploadMedia{ContentBytes: []byte("data"), ContentType: "text/plain"}, "msg1"); err != nil {
			t.Fatal(err)
		}
		if n := sentWithNewToken(hs, "upload"); n != 1 {
			t.Fatalf("expected one upload with the new token, got %d", n)
		}
	})
	t.Run("async upload into the allocated MXC", func(t *testing.T) {
		br, _, hs := newTestBridge(t, withSharedSecret, func(cfg *config.Config) { cfg.Homeserver.AsyncMedia = true })
		hs.addToken("good-token", testUser)
		user := setDoublePuppetToken(t, br, "good-token")
		// The token expires right after the MXC is allocated.
		hs.afterOnce(on("create_mxc"), func(r hsRequest) { hs.revokeToken(r.Token) })
		portal := seedPortal(t, br, "iMessage;-;+15550001", "!room:example.com")
		mxc, err := portal.uploadMedia(user.CustomIntent(), mautrix.ReqUploadMedia{ContentBytes: []byte("data"), ContentType: "text/plain"}, "msg1")
		if err != nil {
			t.Fatal(err)
		}
		waitUntil(t, func() bool {
			return hs.count(on("upload"), succeeded, func(r hsRequest) bool { return r.Key == mxc.FileID && strings.HasPrefix(r.Token, "login-token-") }) == 1
		}, "the background upload into the allocated MXC with the new token")
	})
}

func TestParseCreateGroupArgs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		in    string
		addrs []string
		msg   string
	}{
		{"+15551111111 alice@example.com -- Hello   everyone!", []string{"+15551111111", "alice@example.com"}, "Hello   everyone!"},
		{"+15551111111 +15552222222", []string{"+15551111111", "+15552222222"}, ""},
		{"+15551111111 +15552222222 --", []string{"+15551111111", "+15552222222"}, ""},
	} {
		addrs, msg := parseCreateGroupArgs(tc.in)
		if strings.Join(addrs, ",") != strings.Join(tc.addrs, ",") || msg != tc.msg {
			t.Errorf("parseCreateGroupArgs(%q) = %v, %q", tc.in, addrs, msg)
		}
	}
}

func TestEditGhostTargetRequiresUserOrRoom(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	if _, err := br.WebsocketHandler.handleEditGhost("edit_ghost", EditGhostRequest{}); err == nil {
		t.Fatal("expected an error when neither user_id nor room_id is set")
	}
}

// Names set through edit_ghost are stored and win over contact names and
// start_dm hints until they are reset (issue #68).
func TestEditGhostName(t *testing.T) {
	t.Parallel()
	const handle = "+15553334444"
	putName := func(r hsRequest) bool { return on("profile", "displayname")(r) && isPut(r) }
	edit := func(t *testing.T, br *IMBridge, req EditGhostRequest) error {
		t.Helper()
		req.UserID = br.FormatPuppetMXID(handle)
		_, err := br.WebsocketHandler.handleEditGhost("edit_ghost", req)
		return err
	}
	named := func(name string) EditGhostRequest {
		return EditGhostRequest{ProfileOverride: ProfileOverride{Displayname: name}}
	}
	expect := func(t *testing.T, br *IMBridge, name string, overridden bool) {
		t.Helper()
		br.background.Wait()
		puppet, stored := br.GetPuppetByLocalID(handle), br.DB.Puppet.Get(handle)
		if puppet.Displayname != name || puppet.NameOverridden != overridden {
			t.Errorf("expected the ghost to have name %q (overridden %t), got %q (%t)", name, overridden, puppet.Displayname, puppet.NameOverridden)
		}
		if stored.Displayname != name || stored.NameOverridden != overridden {
			t.Errorf("expected the database to have name %q (overridden %t), got %q (%t)", name, overridden, stored.Displayname, stored.NameOverridden)
		}
	}
	setup := func(t *testing.T, name string) (*IMBridge, *fakeIM, *fakeHS) {
		t.Helper()
		br, im, hs := newTestBridge(t)
		seedPuppet(br, handle, name, id.ContentURI{})
		return br, im, hs
	}
	mustEdit := func(t *testing.T, br *IMBridge, req EditGhostRequest) {
		t.Helper()
		if err := edit(t, br, req); err != nil {
			t.Fatal(err)
		}
	}
	alice := &imessage.Contact{FirstName: "Alice"}

	t.Run("survives contact sync and restart", func(t *testing.T) {
		t.Parallel()
		br, im, hs := setup(t, "Alice")
		im.setContact(handle, alice)
		mustEdit(t, br, named("Custom"))
		br.GetPuppetByLocalID(handle).Sync()
		expect(t, br, "Custom", true)
		br = restartBridge(t, br, hs)
		br.GetPuppetByLocalID(handle).Sync()
		expect(t, br, "Custom", true)
	})
	t.Run("same name is still protected", func(t *testing.T) {
		t.Parallel()
		br, _, _ := setup(t, "Alice")
		mustEdit(t, br, named("Alice"))
		br.GetPuppetByLocalID(handle).SyncWithContact(&imessage.Contact{FirstName: "Bob"})
		expect(t, br, "Alice", true)
	})
	t.Run("avatar-only edit doesn't protect the name", func(t *testing.T) {
		t.Parallel()
		br, _, _ := setup(t, "Alice")
		mustEdit(t, br, EditGhostRequest{ProfileOverride: ProfileOverride{PhotoURL: "mxc://example.com/custom"}})
		expect(t, br, "Alice", false)
	})
	t.Run("failed edit", func(t *testing.T) {
		t.Parallel()
		br, _, hs := setup(t, "Alice")
		unfail := hs.fail(putName, http.StatusForbidden, "M_FORBIDDEN")
		if err := edit(t, br, named("Custom")); err == nil {
			t.Error("expected a failed edit to return an error")
		}
		expect(t, br, "Alice", false)
		unfail()
		mustEdit(t, br, named("Custom"))
		hs.fail(putName, http.StatusForbidden, "M_FORBIDDEN")
		if err := edit(t, br, named("Other")); err == nil {
			t.Error("expected a failed edit to return an error")
		}
		expect(t, br, "Custom", true)
	})
	t.Run("start_dm", func(t *testing.T) {
		t.Parallel()
		br, _, _ := setup(t, "Alice")
		portal := br.GetPortalByGUID("iMessage;-;" + handle)
		startDM := func() {
			portal.roomCreateLock.Lock() // as CreateMatrixRoom does
			defer portal.roomCreateLock.Unlock()
			portal.preCreateDMSync(&ProfileOverride{Displayname: "Hint"})
		}
		startDM()
		expect(t, br, "Hint", false)
		mustEdit(t, br, named("Custom"))
		startDM()
		expect(t, br, "Custom", true)
		if portal.Name != "Custom" {
			t.Errorf("expected the room to take the edited name, got %q", portal.Name)
		}
	})
	t.Run("reset", func(t *testing.T) {
		t.Parallel()
		br, im, _ := setup(t, "Alice")
		mustEdit(t, br, named("Custom"))
		mustEdit(t, br, EditGhostRequest{Reset: true})
		expect(t, br, handle, false) // no contact: back to the handle
		im.setContact(handle, alice)
		mustEdit(t, br, named("Custom"))
		mustEdit(t, br, EditGhostRequest{Reset: true})
		expect(t, br, "Alice", false)
	})
	t.Run("reset unnamed contact uses the ghost handle", func(t *testing.T) {
		t.Parallel()
		br, im, _ := setup(t, "Alice")
		im.setContact(handle, &imessage.Contact{Phones: []string{handle}, Emails: []string{"other@example.com"}})
		mustEdit(t, br, named("Custom"))
		mustEdit(t, br, EditGhostRequest{Reset: true})
		expect(t, br, handle, false)
	})
	custom, reset := named("Custom"), EditGhostRequest{Reset: true}
	for _, tc := range []struct {
		name        string
		first, next EditGhostRequest
		restart     bool
	}{
		{"retry edit", custom, custom, false},
		{"retry reset", reset, reset, false},
		{"restart then retry edit", custom, custom, true},
		{"restart then retry reset", reset, reset, true},
		{"restart then undo edit", custom, reset, true},
		{"restart then undo reset", reset, custom, true},
	} {
		t.Run("failed name save/"+tc.name, func(t *testing.T) {
			t.Parallel()
			br, im, hs := setup(t, "Alice")
			im.setContact(handle, alice)
			guid := "iMessage;-;" + handle
			br.GetPortalByGUID(guid)
			before, accepted := "Alice", "Custom"
			if tc.first.Reset {
				mustEdit(t, br, custom)
				br.background.Wait()
				before, accepted = "Custom", "Alice"
			}
			checkProfile := func(want string) {
				t.Helper()
				br.background.Wait()
				profile, err := br.GetPuppetByLocalID(handle).Intent.GetOwnDisplayName()
				if err != nil {
					t.Fatal(err)
				}
				if profile.DisplayName != want {
					t.Errorf("Matrix name = %q, want %q", profile.DisplayName, want)
				}
				if got := br.GetPortalByGUID(guid).Name; got != want {
					t.Errorf("DM name = %q, want %q", got, want)
				}
			}
			if _, err := br.DB.Exec(`CREATE TRIGGER block_name BEFORE UPDATE ON puppet BEGIN SELECT RAISE(ABORT, 'write failed'); END`); err != nil {
				t.Fatal(err)
			}
			puts := hs.count(putName, succeeded)
			if err := edit(t, br, tc.first); err == nil || !strings.Contains(err.Error(), "write failed") {
				t.Fatalf("expected name save error, got %v", err)
			}
			checkProfile(accepted)
			if stored := br.DB.Puppet.Get(handle); stored.Displayname != before || stored.NameOverridden != tc.first.Reset {
				t.Fatalf("unexpected stored name after failed save: %q (%t)", stored.Displayname, stored.NameOverridden)
			}
			if _, err := br.DB.Exec("DROP TRIGGER block_name"); err != nil {
				t.Fatal(err)
			}
			if tc.restart {
				br = restartBridge(t, br, hs)
			}
			mustEdit(t, br, tc.next)
			want, wantPuts := accepted, 1
			if tc.next.Reset != tc.first.Reset {
				want, wantPuts = before, 2
			}
			expect(t, br, want, !tc.next.Reset)
			checkProfile(want)
			if got := hs.count(putName, succeeded) - puts; got != wantPuts {
				t.Errorf("Matrix name updates = %d, want %d", got, wantPuts)
			}
		})
	}
	t.Run("failed reset keeps the edited name", func(t *testing.T) {
		t.Parallel()
		br, im, hs := setup(t, "Alice")
		mustEdit(t, br, named("Custom"))
		im.setContact(handle, &imessage.Contact{FirstName: "Alice", Avatar: minimalPNG})
		hs.fail(putName, http.StatusForbidden, "M_FORBIDDEN")
		if err := edit(t, br, EditGhostRequest{Reset: true}); err == nil {
			t.Error("expected a failed reset to return an error")
		}
		expect(t, br, "Custom", true)
	})
}
