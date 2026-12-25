package main

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

const (
	shortCode    = "22395"
	filteredCode = shortCode + "(smsft)"
)

// filteredRoom is a DM room made before ghosts ignored SMS filter suffixes:
// the suffixed ghost created it, and the bot was only invited.
type filteredRoom struct {
	br         *IMBridge
	im         *fakeIM
	hs         *fakeHS
	portal     *Portal
	ghost, old id.UserID
}

func newFilteredRoom(t *testing.T, opts ...func(*config.Config)) *filteredRoom {
	t.Helper()
	br, im, hs := newTestBridge(t, append(opts, withPortalMetaAlways)...)
	r := &filteredRoom{br: br, im: im, hs: hs, ghost: br.FormatPuppetMXID(shortCode), old: br.FormatPuppetMXID(filteredCode)}
	row := br.DB.Puppet.New()
	row.ID, row.Displayname = filteredCode, filteredCode
	row.Insert()
	r.portal = seedPortal(t, br, "SMS;-;"+filteredCode, room)
	r.portal.Name = filteredCode
	r.portal.Update(nil)
	setJoined(hs, room, r.old, map[string]any{"membership": "join"})
	setJoined(hs, room, testUser, map[string]any{"membership": "join"})
	setJoined(hs, room, hsBot, map[string]any{"membership": "invite"})
	hs.setState(room, "m.room.name", "", map[string]any{"name": filteredCode})
	hs.setState(room, "m.room.power_levels", "", map[string]any{
		"users": map[string]any{string(r.old): 100, string(hsBot): 100}, "state_default": 99, "invite": 99,
	})
	// Like a real homeserver, refuse users who aren't in the room. Rules are
	// matched with the homeserver locked.
	hs.fail(func(req hsRequest) bool {
		if req.Room != room {
			return false
		}
		membership := decodeJSON(hs.room(room).state[[2]string{"m.room.member", string(req.Actor)}])["membership"]
		return membership != "join" && (req.Route != "join" || membership != "invite")
	}, http.StatusForbidden, "M_FORBIDDEN")
	return r
}

func (r *filteredRoom) startup() {
	r.br.StartupSync()
	r.br.background.Wait()
}

func (r *filteredRoom) membership(user id.UserID) any {
	return r.hs.state(room, "m.room.member", string(user))["membership"]
}

func (r *filteredRoom) level(user id.UserID) any {
	return r.hs.state(room, "m.room.power_levels", "")["users"].(map[string]any)[string(user)]
}

func (r *filteredRoom) expectHandedOver(t *testing.T, name string) {
	t.Helper()
	if stored := r.br.DB.Portal.GetByMXID(room); stored == nil {
		t.Fatal("expected the portal to survive")
	} else if stored.Name != name {
		t.Errorf("expected the portal to be named %q, got %q", name, stored.Name)
	}
	if got := r.hs.state(room, "m.room.name", "")["name"]; got != name {
		t.Errorf("expected the room to be named %q, got %q", name, got)
	}
	if ghost, old := r.membership(r.ghost), r.membership(r.old); ghost != "join" || old != "leave" {
		t.Errorf("expected the plain ghost to replace the suffixed one, got memberships %v and %v", ghost, old)
	}
	if level := r.level(r.ghost); level != float64(100) {
		t.Errorf("expected the plain ghost to have power level 100, got %v", level)
	}
}

var putPowerLevels = func(req hsRequest) bool { return on("state", "m.room.power_levels")(req) && isPut(req) }

// Every filter category of a sender shares the plain handle's ghost and
// contact, including in new rooms (issue #66).
func TestFilteredSenderSharesGhost(t *testing.T) {
	t.Parallel()
	br, im, _ := newTestBridge(t)
	im.setContact(shortCode, &imessage.Contact{FirstName: "Bank"})
	plain := br.GetPuppetByLocalID(shortCode)
	for _, handle := range []string{filteredCode, shortCode + "(smsft_fi)", shortCode + "(smsft)(smsft)"} {
		if br.GetPuppetByLocalID(handle) != plain || br.GetPuppetByMXID(br.FormatPuppetMXID(handle)) != plain {
			t.Errorf("expected %s to use the plain ghost", handle)
		}
	}
	portal := br.GetPortalByGUID("SMS;-;" + filteredCode)
	if err := portal.CreateMatrixRoom(nil, nil); err != nil {
		t.Fatal(err)
	}
	if portal.GUID != "SMS;-;"+filteredCode || portal.Name != "Bank" || portal.MainIntent().UserID != plain.MXID {
		t.Errorf("expected a room for the filtered chat named after the contact, got %q %q %q", portal.GUID, portal.Name, portal.MainIntent().UserID)
	}
}

// Startup moves an existing suffixed room to the plain ghost before anything
// can take the plain ghost's 403 for a deleted room.
func TestStartupHandsOverFilteredRoom(t *testing.T) {
	t.Parallel()
	t.Run("short code without a contact", func(t *testing.T) {
		t.Parallel()
		r := newFilteredRoom(t)
		r.startup()
		r.expectHandedOver(t, shortCode)
		log := r.hs.log(succeeded, func(req hsRequest) bool { return putPowerLevels(req) || on("leave")(req) })
		if len(log) != 2 || log[0].Route != "state" || log[1].Actor != r.old {
			t.Errorf("expected the suffixed ghost to leave after the power level grant, got %+v", log)
		}
		r.startup()
		r.expectHandedOver(t, shortCode)
		if n := r.hs.count(putPowerLevels) + r.hs.count(on("leave")) + r.hs.count(on("invite")); n != 3 {
			t.Errorf("expected nothing left to hand over on the next start, got %d requests in total", n)
		}
	})
	t.Run("unchanged plain ghost with a contact", func(t *testing.T) {
		t.Parallel()
		r := newFilteredRoom(t)
		avatar := id.MustParseContentURI("mxc://example.com/bank")
		r.im.setContact(shortCode, &imessage.Contact{FirstName: "Bank"})
		seedPuppet(r.br, shortCode, "Bank", avatar)
		r.startup()
		r.expectHandedOver(t, "Bank")
		if got := r.hs.state(room, "m.room.avatar", "")["url"]; got != avatar.String() {
			t.Errorf("expected the room to take the plain ghost's avatar, got %v", got)
		}
	})
	t.Run("bot can't grant power", func(t *testing.T) {
		t.Parallel()
		r := newFilteredRoom(t)
		r.hs.fail(func(req hsRequest) bool { return putPowerLevels(req) && req.Actor == hsBot }, http.StatusForbidden, "M_FORBIDDEN")
		r.startup()
		r.expectHandedOver(t, shortCode)
	})
	t.Run("bot can't invite", func(t *testing.T) {
		t.Parallel()
		r := newFilteredRoom(t)
		r.hs.fail(func(req hsRequest) bool { return on("invite")(req) && req.Actor == hsBot }, http.StatusForbidden, "M_FORBIDDEN")
		r.startup()
		r.expectHandedOver(t, shortCode)
	})
	for name, step := range map[string]func(hsRequest) bool{"invite": on("invite"), "power levels": putPowerLevels} {
		t.Run("retries after a failure: "+name, func(t *testing.T) {
			t.Parallel()
			r := newFilteredRoom(t)
			unfail := r.hs.fail(step, http.StatusForbidden, "M_FORBIDDEN")
			r.startup()
			if r.br.DB.Portal.GetByMXID(room) == nil {
				t.Fatal("expected the portal to survive a failed handover")
			}
			if got := r.membership(r.old); got != "join" {
				t.Fatalf("expected the suffixed ghost to stay, got %v", got)
			}
			unfail()
			r.startup()
			r.expectHandedOver(t, shortCode)
		})
	}
}

// Live delivery can precede startup's first handover attempt.
func TestFilteredRoomBeforeStartup(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.im.Emit(imessage.MessageEvent{Message: &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "code", ChatGUID: r.portal.GUID, Sender: imessage.Identifier{LocalID: filteredCode, Service: "SMS"}, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "Your code is 1234"},
	}})
	go r.br.IMHandler.Start()
	waitUntil(t, func() bool { return len(r.hs.events(room, "m.room.message")) == 1 }, "the message to be bridged")
	if sender := r.hs.events(room, "m.room.message")[0].Sender; sender != r.old {
		t.Errorf("expected the joined ghost to send it, got %s", sender)
	}
	r.startup()
	r.expectHandedOver(t, shortCode)
}

// edit_ghost finds a short code's ghost by user ID, which looks the same as
// that of a phone number.
func TestEditFilteredGhostByUserID(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.startup()
	if got, want := r.br.GetPuppetByMXID(r.ghost), r.portal.GetDMPuppet(); got != want {
		t.Fatalf("expected the ghost of %s, got %s", want.ID, got.ID)
	}
	if got := r.br.GetPuppetByMXID(r.br.FormatPuppetMXID("+15551234567")); got.ID != "+15551234567" {
		t.Fatalf("expected a phone number to keep its plus, got %s", got.ID)
	}
}

// Name and avatar changes of the plain ghost reach suffixed rooms, and contact
// sync ignores the stored suffixed ghosts.
func TestContactSyncWithFilteredRoom(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.startup()
	r.im.setContact(shortCode, &imessage.Contact{FirstName: "Bank", Avatar: minimalPNG})
	r.im.setContact(filteredCode, &imessage.Contact{FirstName: "Wrong"})
	r.br.syncBlueBubblesContactProfiles()
	r.br.background.Wait()
	r.expectHandedOver(t, "Bank")
	if got := r.hs.state(room, "m.room.avatar", "")["url"]; got != r.br.GetPuppetByLocalID(shortCode).AvatarURL.String() {
		t.Errorf("expected the room to take the plain ghost's avatar, got %v", got)
	}
	if reqs := r.hs.log(on("profile"), func(req hsRequest) bool { return req.Actor == r.old }); len(reqs) != 0 {
		t.Errorf("expected the suffixed ghost's profile left alone, got %+v", reqs)
	}
}

// Deleting a room that wasn't handed over takes the suffixed ghost out too.
func TestCleanupLeavesWithFilteredGhost(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.portal.Cleanup(false)
	leaves := r.hs.log(on("leave"))
	if !slices.ContainsFunc(leaves, func(req hsRequest) bool { return req.Actor == r.old }) {
		t.Fatalf("expected the suffixed ghost to leave, got %+v", leaves)
	}
}

func TestFilteredShortCodeLeadingZero(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	br.GetPuppetByLocalID("1234") // The unpadded code belongs to a different sender.
	ghost := br.GetPuppetByLocalID("01234(smsft)")
	if got := br.GetPuppetByMXID(ghost.MXID); got != ghost {
		t.Fatalf("lookup of %s did not return the original ghost", ghost.MXID)
	}
}

func TestConcurrentFilteredRoomCreation(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	im.setContact(shortCode, &imessage.Contact{FirstName: "Bank"})
	// Register first so both rooms can start syncing the profile together.
	ghost := br.GetPuppetByLocalID(shortCode)
	if err := ghost.Intent.EnsureRegistered(); err != nil {
		t.Fatal(err)
	}
	portals := []*Portal{
		br.GetPortalByGUID("SMS;-;" + filteredCode),
		br.GetPortalByGUID("SMS;-;" + shortCode + "(smsfp)"),
	}
	start := make(chan struct{})
	done := make(chan error, len(portals))
	for _, portal := range portals {
		go func() {
			<-start
			done <- portal.CreateMatrixRoom(nil, nil)
		}()
	}
	close(start)
	for range portals {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	br.background.Wait()
	if writes := hs.count(on("profile", "displayname"), isPut); writes != 1 {
		t.Errorf("expected one shared display name update, got %d", writes)
	}
	for _, portal := range portals {
		if portal.Name != "Bank" || portal.MainIntent().UserID != ghost.MXID {
			t.Errorf("unexpected profile for %s: %q (%s)", portal.GUID, portal.Name, portal.MainIntent().UserID)
		}
	}
}

func filteredTestMessage(p *Portal, guid string, at time.Time) *imessage.Text {
	return &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: guid, Time: at, ChatGUID: p.GUID, Sender: p.Identifier},
		MessageContent: imessage.MessageContent{Body: guid},
	}
}

func TestFilteredRoomFallsBackUntilSync(t *testing.T) {
	for name, fail := range map[string]func(hsRequest) bool{"invite": on("invite"), "power": putPowerLevels} {
		for _, history := range []bool{false, true} {
			mode := "live"
			if history {
				mode = "history"
			}
			t.Run(name+"/"+mode, func(t *testing.T) {
				t.Parallel()
				r := newFilteredRoom(t)
				r.br.Config.Bridge.Backfill.Enable = history
				restore := r.hs.fail(fail, http.StatusForbidden, "M_FORBIDDEN")
				seedMessage(r.br, r.portal, "old", 0, "$old")
				now := time.Now()
				older := filteredTestMessage(r.portal, "offline", now.Add(-time.Second*2))
				a, b := filteredTestMessage(r.portal, "A", now.Add(-time.Second)), filteredTestMessage(r.portal, "B", now)
				b.Sender.LocalID = shortCode
				r.im.setHistory(older)
				if history {
					r.startup()
				}
				go r.br.IMHandler.Start()
				r.im.Emit(imessage.MessageEvent{Message: a})
				waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "A") != nil }, "A from the original ghost")
				if !history {
					r.startup()
				}
				r.im.Emit(imessage.MessageEvent{Message: b})
				waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "B") != nil }, "B from the original ghost")
				if r.portal.MainIntent().UserID != r.old || r.portal.roomFeaturesIntent().UserID != r.old {
					t.Fatal("inconsistent fallback sender")
				}
				r.im.setHistory(older, a, b)
				restore()
				r.br.periodicSyncOnce()
				r.br.background.Wait()
				r.expectHandedOver(t, shortCode)
				r.startup()
				r.im.Emit(imessage.MessageEvent{Message: filteredTestMessage(r.portal, "C", now.Add(time.Second))})
				waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "C") != nil }, "C from the plain ghost")
				want := []string{"A", "B", "C"}
				if history {
					want = append([]string{"offline"}, want...)
				}
				got := r.hs.events(room, "m.room.message")
				if len(got) != len(want) {
					t.Fatalf("expected %v, got %d events", want, len(got))
				}
				for i, body := range want {
					sender := r.old
					if body == "C" {
						sender = r.ghost
					}
					if got[i].Sender != sender || got[i].JSON()["body"] != body {
						t.Errorf("event %d: got %s from %s, expected %s from %s", i, got[i].JSON()["body"], got[i].Sender, body, sender)
					}
				}
				if r.hs.count(func(req hsRequest) bool { return req.Actor == r.old && req.Route == "join" }) != 0 {
					t.Fatal("rejoined the legacy ghost")
				}
			})
		}
	}
}

func TestFilteredRoomRepublishesCreator(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.br.DB.KV.Set(database.KVBridgeInfoVersion, database.ExpectedBridgeInfoVersion)
	r.portal.Name = "Bank"
	r.portal.Update(nil)
	seedPuppet(r.br, shortCode, "Bank", id.ContentURI{})
	key := r.portal.getBridgeInfoStateKey()
	r.hs.setState(room, "m.bridge", key, map[string]any{"creator": string(r.old)})
	restore := r.hs.fail(func(req hsRequest) bool { return on("state", "m.bridge")(req) && isPut(req) }, http.StatusForbidden, "M_FORBIDDEN")
	r.startup()
	if r.membership(r.old) != "join" {
		t.Fatal("lost retry marker after bridge info failure")
	}
	go r.br.IMHandler.Start()
	r.im.Emit(imessage.MessageEvent{Message: filteredTestMessage(r.portal, "live", time.Now())})
	waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "live") != nil }, "plain ghost during metadata failure")
	if got := r.hs.events(room, "m.room.message"); len(got) != 1 || got[0].Sender != r.ghost {
		t.Fatal("metadata failure blocked plain sender")
	}
	restore()
	r.br.periodicSyncOnce()
	for _, typ := range []string{"m.bridge", "uk.half-shot.bridge"} {
		if got := r.hs.state(room, typ, key)["creator"]; got != string(r.ghost) {
			t.Errorf("%s creator = %v", typ, got)
		}
	}
	writes := r.hs.count(on("state", "m.bridge"), isPut)
	r.br = restartBridge(t, r.br, r.hs, withPortalMetaAlways)
	r.startup()
	if r.membership(r.old) != "leave" || r.hs.count(on("state", "m.bridge"), isPut) != writes {
		t.Fatal("handover did not finish exactly once")
	}
}

func TestFilteredRoomAvatarHandover(t *testing.T) {
	for _, tc := range []struct{ name, route string }{
		{"absent avatar", "state"}, {"failed avatar upload", "upload"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newFilteredRoom(t)
			old := id.MustParseContentURI("mxc://example.com/old")
			r.portal.AvatarURL, r.portal.AvatarHash = old, &[32]byte{1}
			r.portal.Update(nil)
			r.hs.setState(room, "m.room.avatar", "", map[string]any{"url": old.String()})
			if tc.route == "upload" {
				r.im.setContact(shortCode, &imessage.Contact{FirstName: "Bank", Avatar: minimalPNG})
			}
			restore := r.hs.fail(func(req hsRequest) bool {
				return req.Route == tc.route && (tc.route == "upload" || req.Type == "m.room.avatar" && isPut(req))
			}, http.StatusForbidden, "M_FORBIDDEN")
			r.startup()
			if r.membership(r.old) != "join" || r.hs.state(room, "m.room.avatar", "")["url"] != old.String() || r.br.DB.Portal.GetByMXID(room).AvatarURL != old {
				t.Fatal("failed sync cleared the previous avatar or lost retry marker")
			}
			restore()
			r.startup()
			stored := r.br.DB.Portal.GetByMXID(room)
			want := r.portal.GetDMPuppet().GetAvatarURL()
			if want.IsEmpty() != (tc.route == "state") || stored.AvatarURL != want || r.portal.AvatarURL != want || r.hs.state(room, "m.room.avatar", "")["url"] != want.String() || (stored.AvatarHash == nil) != want.IsEmpty() || r.membership(r.old) != "leave" {
				t.Fatalf("wrong avatar after retry: stored %v, want %v", stored.AvatarURL, want)
			}
		})
	}
}

func TestFilteredRoomCleanupOnFailedHandover(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	setJoined(r.hs, room, testUser, map[string]any{"membership": "leave"})
	r.hs.fail(on("invite"), http.StatusForbidden, "M_FORBIDDEN")
	r.startup()
	if r.br.DB.Portal.GetByMXID(room) != nil || r.membership(r.old) != "leave" {
		t.Fatal("abandoned room survived failed handover")
	}
}

func TestFilteredRoomHandoverOnlyUpdatesItsRoom(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	other := seedPortal(t, r.br, "SMS;-;"+shortCode+"(smsfp)", "!other:example.com")
	r.im.setContact(shortCode, &imessage.Contact{FirstName: "Bank", Avatar: minimalPNG})
	if _, ok := r.portal.syncFilteredRoom(true); !ok {
		t.Fatal("failed migration")
	}
	r.br.background.Wait()
	if other.Name != "" || !other.AvatarURL.IsEmpty() {
		t.Fatal("migration changed another room")
	}
	r.expectHandedOver(t, "Bank")
}

func TestFilteredPortalCandidates(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	const handle = "a%_[]*'@example.com"
	want := seedPortal(t, br, "SMS;-;"+handle+"(smsft)(smsfp)", room)
	if !want.reID("any;-;" + handle + "(smsft)(smsfp)") {
		t.Fatal("failed to migrate portal")
	}
	if br.GetPortalByGUIDIfExists("SMS;-;"+handle+"(smsft)(smsfp)") != want {
		t.Fatal("lost SMS alias")
	}
	seedPortal(t, br, "SMS;-;"+handle+"(smsft)extra", "!invalid:example.com")
	seedPortal(t, br, "SMS;-;axz[]*'@example.com(smsft)", "!other:example.com")
	seedPortal(t, br, "SMS;+;"+handle+"(smsft)", "!group:example.com")
	second := seedPortal(t, br, "RCS;-;"+handle+"(smsft_fi)", "!rcs:example.com")
	if got := br.filteredPortals(handle); len(got) != 2 || !slices.Contains(got, want) || !slices.Contains(got, second) {
		t.Fatalf("expected only the two filtered DMs, got %v", got)
	}
}

func TestFilteredRoomRestartMembership(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.startup()
	r.br = restartBridge(t, r.br, r.hs, withPortalMetaAlways)
	r.br.StateStore.SetMembership(room, r.ghost, "leave")
	r.br.StateStore.SetMembership(room, hsBot, "leave")
	n := r.hs.count()
	r.startup()
	reads := 0
	for _, req := range r.hs.log()[n:] {
		switch req.Route {
		case "join", "invite", "leave":
			t.Errorf("redundant %s for %s", req.Route, req.Actor)
		case "joined_members":
			reads++
		}
	}
	if reads != 1 {
		t.Fatalf("expected one fresh membership check, got %d", reads)
	}
	r.br = restartBridge(t, r.br, r.hs, withPortalMetaAlways)
	r.br.StateStore.SetMembership(room, r.ghost, "join")
	setJoined(r.hs, room, r.ghost, map[string]any{"membership": "leave"})
	r.startup()
	if r.membership(r.ghost) != "join" || r.br.DB.Portal.GetByMXID(room) == nil {
		t.Fatal("stale cached join prevented recovery")
	}
}

func TestFilteredRoomSwitchBetweenSends(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	restore := r.hs.fail(on("invite"), http.StatusForbidden, "M_FORBIDDEN")
	r.startup()
	restore()
	entered, release := r.hs.gate(on("send", "m.room.message"))
	defer release()
	go r.br.IMHandler.Start()
	r.im.Emit(imessage.MessageEvent{Message: filteredTestMessage(r.portal, "A", time.Now())})
	waitClosed(t, entered, "old sender to start delivery")
	done := make(chan struct{})
	go func() { defer close(done); r.portal.Sync(false) }()
	waitUntil(t, func() bool {
		if r.portal.backfillLock.TryLock() {
			r.portal.backfillLock.Unlock()
			return false
		}
		return true
	}, "sync to wait for the in-flight send")
	if r.membership(r.old) != "join" {
		t.Fatal("retired a sender in use")
	}
	release()
	waitClosed(t, done, "sender switch")
	r.im.Emit(imessage.MessageEvent{Message: filteredTestMessage(r.portal, "B", time.Now())})
	waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "B") != nil }, "delivery after switch")
	got := r.hs.events(room, "m.room.message")
	if len(got) != 2 || got[0].Sender != r.old || got[1].Sender != r.ghost {
		t.Fatal("sender switch lost or reordered deliveries")
	}
}

func TestFilteredRoomNoConfirmedSender(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	setJoined(r.hs, room, r.old, map[string]any{"membership": "leave"})
	r.hs.fail(on("invite"), http.StatusForbidden, "M_FORBIDDEN")
	r.startup()
	if r.br.DB.Portal.GetByMXID(room) == nil || r.membership(r.old) != "leave" {
		t.Fatal("a forbidden membership read deleted the portal or revived its old ghost")
	}
}

func TestFilteredRoomSyncReinvitesUser(t *testing.T) {
	for _, mode := range []string{"manual", "periodic"} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			r := newFilteredRoom(t)
			r.startup()
			seedMessage(r.br, r.portal, "prior", 0, "$prior")
			setJoined(r.hs, room, testUser, map[string]any{"membership": "leave"})
			r.br.StateStore.SetMembership(room, testUser, "leave")
			reads := r.hs.count(on("joined_members"))
			if mode == "manual" {
				r.portal.sync(false, joinedMembersSnapshot{})
			} else {
				r.br.periodicSyncOnce()
			}
			if r.br.DB.Portal.GetByMXID(room) == nil || r.br.DB.Message.GetLastByGUID(r.portal.GUID, "prior") == nil {
				t.Fatal("sync deleted the portal or its messages")
			}
			if r.membership(testUser) != "invite" {
				t.Fatal("sync did not re-invite the user")
			}
			if r.hs.count(on("joined_members")) != reads {
				t.Fatal("sync rechecked membership for a completed migration")
			}
		})
	}
}

func TestFilteredRoomStopWaitsForPeriodicRepair(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	bridgeWrite := func(req hsRequest) bool { return on("state", "m.bridge")(req) && isPut(req) }
	restore := r.hs.fail(bridgeWrite, http.StatusForbidden, "M_FORBIDDEN")
	r.startup()
	restore()
	entered, release := r.hs.gate(bridgeWrite)
	defer release()
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.br.periodicSyncOnce()
	}()
	waitClosed(t, entered, "periodic bridge info repair")
	r.checkStopWaitsForRepair(t, release)
	waitClosed(t, done, "periodic sync to return")
}

func TestFilteredRoomStopWaitsForStartupRepair(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.br.wsOnConnectWait.Add(1)
	entered, release := r.hs.gate(func(req hsRequest) bool { return on("state", "m.bridge")(req) && isPut(req) })
	defer release()
	r.br.Start()
	waitClosed(t, entered, "startup bridge info repair")
	r.checkStopWaitsForRepair(t, release)
}

func (r *filteredRoom) checkStopWaitsForRepair(t *testing.T, release func()) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		r.br.Stop()
	}()
	waitClosed(t, r.br.stop, "shutdown to start")
	select {
	case <-stopped:
		t.Fatal("Stop returned during bridge info repair")
	case <-time.After(50 * time.Millisecond):
	}
	release()
	waitClosed(t, stopped, "shutdown to drain repair")
	if err := r.br.DB.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFilteredRoomTransientMembershipFailure(t *testing.T) {
	for _, phase := range []string{"initial", "startup", "confirmed"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			r := newFilteredRoom(t)
			if phase == "confirmed" && r.portal.MainIntent().UserID != r.old {
				t.Fatal("expected the joined legacy sender")
			}
			restore := r.hs.fail(func(req hsRequest) bool {
				return req.Route == "joined_members" && req.Actor == r.old
			}, http.StatusInternalServerError, "M_UNKNOWN")
			if phase == "initial" {
				r.portal.MainIntent()
			} else {
				// Keep the plain ghost out and the bot invited during startup.
				allow := r.hs.fail(func(req hsRequest) bool {
					return req.Route == "invite" || req.Route == "join"
				}, http.StatusForbidden, "M_FORBIDDEN")
				r.startup()
				allow()
				if phase == "confirmed" && r.portal.MainIntent().UserID != r.old {
					t.Fatal("transient error displaced a confirmed sender")
				}
			}
			restore()
			if got := r.portal.MainIntent().UserID; got != r.old {
				t.Fatalf("sender after recovery = %s, want %s", got, r.old)
			}
			go r.br.IMHandler.Start()
			r.im.Emit(imessage.MessageEvent{Message: filteredTestMessage(r.portal, "live", time.Now())})
			waitUntil(t, func() bool { return r.br.DB.Message.GetLastByGUID(r.portal.GUID, "live") != nil }, "delivery before next sync")
			if got := r.hs.events(room, "m.room.message"); len(got) != 1 || got[0].Sender != r.old {
				t.Fatal("expected one live message from the joined legacy sender")
			}
		})
	}
}

func TestFilteredRoomInvitedBot(t *testing.T) {
	for _, phase := range []string{"complete", "needs power", "bot join fails"} {
		t.Run(phase, func(t *testing.T) {
			t.Parallel()
			r := newFilteredRoom(t)
			setJoined(r.hs, room, r.ghost, map[string]any{"membership": "join"})
			if phase == "complete" {
				setJoined(r.hs, room, r.old, map[string]any{"membership": "leave"})
				r.hs.setState(room, "m.room.power_levels", "", map[string]any{
					"users": map[string]any{string(r.ghost): 100, string(hsBot): 100},
				})
			}
			botJoin := func(req hsRequest) bool { return req.Route == "join" && req.Actor == hsBot }
			if phase == "bot join fails" {
				r.hs.fail(botJoin, http.StatusForbidden, "M_FORBIDDEN")
			}
			r.startup()
			if phase == "complete" {
				if r.hs.count(botJoin) != 0 || r.membership(hsBot) != "invite" {
					t.Fatal("startup pulled the invited bot into an empowered DM")
				}
				return
			}
			r.expectHandedOver(t, shortCode)
			want := hsBot
			if phase == "bot join fails" {
				want = r.old
			}
			if writes := r.hs.log(putPowerLevels, succeeded); len(writes) != 1 || writes[0].Actor != want {
				t.Fatalf("expected power repair by %s, got %+v", want, writes)
			}
		})
	}
}

func TestRetiredPortalDropsHandover(t *testing.T) {
	t.Parallel()
	r := newFilteredRoom(t)
	r.im.setContact(shortCode, &imessage.Contact{FirstName: "Bank"})
	guid := r.portal.GUID
	entered, release := r.hs.gate(func(req hsRequest) bool { return on("state", "m.room.name")(req) && isPut(req) })
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.portal.syncFilteredRoom(true)
	}()
	waitClosed(t, entered, "handover room rename")
	r.portal.Delete()
	r.br.GetPortalByGUID(guid)
	release()
	waitClosed(t, done, "handover")
	if row := r.br.DB.Portal.GetByGUID(guid); row == nil || row.MXID != "" || row.Name != "" {
		t.Fatalf("handover overwrote the replacement portal: %+v", row)
	}
	if r.hs.count(on("state", "m.bridge"), isPut) != 0 || r.membership(r.old) != "join" {
		t.Fatal("handover published bridge info or removed the old ghost after deletion")
	}
}
