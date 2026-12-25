package main

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

func withPortalMetaAlways(cfg *config.Config) {
	cfg.Bridge.PrivateChatPortalMeta = config.PrivateChatPortalMetaAlways
}

// seedPuppet stores a puppet with a profile and returns it loaded.
func seedPuppet(br *IMBridge, handle, name string, avatar id.ContentURI) *Puppet {
	row := br.DB.Puppet.New()
	row.ID, row.Displayname, row.AvatarURL = handle, name, avatar
	row.Insert()
	return br.GetPuppetByLocalID(handle)
}

func setJoined(hs *fakeHS, room id.RoomID, user id.UserID, content map[string]any) {
	hs.setState(room, "m.room.member", string(user), content)
}

// A DM portal reachable under several GUIDs (merged or migrated chats) gets
// one room name and avatar write, and none once it matches.
func TestPuppetUpdatesAliasedDMOnce(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	avatar := id.MustParseContentURI("mxc://example.com/alice-avatar")
	puppet := seedPuppet(br, "+15551112222", "Alice", avatar)
	portal := seedPortal(t, br, "any;-;+15551112222", room)
	br.portalsLock.Lock()
	for _, guid := range []string{"iMessage;-;+15551112222", "SMS;-;+15551112222", "RCS;-;+15551112222"} {
		br.portalsByGUID[guid] = portal
	}
	br.portalsLock.Unlock()
	for range 2 {
		puppet.updatePortalNameValue(puppet.Displayname)
		puppet.updatePortalAvatarValue(puppet.AvatarURL, copyAvatarHash(puppet.AvatarHash))
	}
	if names, avatars := hs.count(on("state", "m.room.name")), hs.count(on("state", "m.room.avatar")); names != 1 || avatars != 1 {
		t.Fatalf("expected one name and one avatar write, got %d and %d", names, avatars)
	}
	if hs.state(room, "m.room.name", "")["name"] != "Alice" || br.DB.Portal.Count() != 1 {
		t.Fatal("expected the room to be renamed without creating portals")
	}
}

func TestPuppetDMMetaSkipsEmptyAndKeepsDBOnFailure(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t, withPortalMetaAlways)
	im.setContact("+15553334444", &imessage.Contact{FirstName: "New", LastName: "Name"})
	puppet := seedPuppet(br, "+15553334444", "", id.ContentURI{})
	oldAvatar := id.MustParseContentURI("mxc://example.com/old-avatar")
	row := br.DB.Portal.New()
	row.GUID, row.MXID, row.Name, row.AvatarURL = "iMessage;-;+15553334444", room, "Old Name", oldAvatar
	row.Insert(nil)
	portal := br.GetPortalByGUIDIfExists(row.GUID)
	nameWrites := func() int { return hs.count(on("state", "m.room.name")) }
	avatarWrites := func() int { return hs.count(on("state", "m.room.avatar")) }

	// An empty profile changes nothing.
	puppet.updatePortalNameValue(puppet.Displayname)
	puppet.updatePortalAvatarValue(puppet.AvatarURL, nil)
	if nameWrites() != 0 || avatarWrites() != 0 {
		t.Fatal("expected an empty profile to skip room updates")
	}

	// Failed writes leave the stored metadata alone.
	clearName := hs.fail(on("state", "m.room.name"), http.StatusInternalServerError, "M_UNKNOWN")
	clearAvatar := hs.fail(on("state", "m.room.avatar"), http.StatusInternalServerError, "M_UNKNOWN")
	newAvatar := id.MustParseContentURI("mxc://example.com/new-avatar")
	puppet.Displayname, puppet.AvatarURL = "New Name", newAvatar
	puppet.updatePortalNameValue(puppet.Displayname)
	puppet.updatePortalAvatarValue(puppet.AvatarURL, nil)
	stored := br.DB.Portal.GetByGUID(row.GUID)
	if portal.Name != "Old Name" || portal.AvatarURL != oldAvatar || stored.Name != "Old Name" || stored.AvatarURL != oldAvatar {
		t.Fatalf("expected the old metadata to stay after failed writes, got %q %q", stored.Name, stored.AvatarURL)
	}

	// A contact sync after recovery reconciles the room even though the
	// puppet itself didn't change.
	clearName()
	clearAvatar()
	br.syncBlueBubblesContactProfiles()
	stored = br.DB.Portal.GetByGUID(row.GUID)
	if stored.Name != "New Name" || stored.AvatarURL != newAvatar || nameWrites() != 2 || avatarWrites() != 2 {
		t.Fatalf("expected one retry of each write, got %q %q after %d/%d writes", stored.Name, stored.AvatarURL, nameWrites(), avatarWrites())
	}
}

func TestContactSyncPersistsSuccessfulFieldsTogether(t *testing.T) {
	for _, fail := range []string{"none", "m.room.name", "m.room.avatar"} {
		t.Run(fail, func(t *testing.T) {
			t.Parallel()
			br, im, hs := newTestBridge(t, withPortalMetaAlways)
			const handle = "+15553334444"
			avatar := id.MustParseContentURI("mxc://example.com/avatar")
			seedPuppet(br, handle, "Alice", avatar)
			im.setContact(handle, &imessage.Contact{FirstName: "Alice"})
			portal := seedPortal(t, br, "SMS;-;"+handle, room)
			wantName, wantAvatar := "Alice", avatar
			if fail != "none" {
				hs.fail(on("state", fail), http.StatusForbidden, "M_FORBIDDEN")
				if fail == "m.room.name" {
					wantName = ""
				} else {
					wantAvatar = id.ContentURI{}
				}
			}
			br.syncBlueBubblesContactProfiles()
			br.background.Wait()
			stored := br.DB.Portal.GetByGUID(portal.GUID)
			if stored.Name != wantName || stored.AvatarURL != wantAvatar {
				t.Fatalf("stored profile = %q %v, want %q %v", stored.Name, stored.AvatarURL, wantName, wantAvatar)
			}
			if got := hs.count(on("state", "m.bridge"), isPut); got != 1 {
				t.Fatalf("got %d bridge info writes, want one", got)
			}
		})
	}
}

// A new DM room carries its name and avatar from the start, without separate
// state writes afterwards.
func TestCreateDMRoomTakesPuppetMetadata(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t, withPortalMetaAlways)
	im.setContact("+15558881234", &imessage.Contact{FirstName: "Alice"})
	avatar := id.MustParseContentURI("mxc://example.com/alice")
	seedPuppet(br, "+15558881234", "Alice", avatar)
	portal := br.GetPortalByGUID("iMessage;-;+15558881234")
	if err := portal.CreateMatrixRoom(nil, nil); err != nil {
		t.Fatal(err)
	}
	if portal.MXID == "" || portal.Name != "Alice" || portal.AvatarURL != avatar {
		t.Fatalf("expected the room to take the puppet's metadata, got %q %q %q", portal.MXID, portal.Name, portal.AvatarURL)
	}
	br.background.Wait() // any portal updates run in the background
	if hs.state(portal.MXID, "m.room.name", "")["name"] != "Alice" {
		t.Fatalf("expected the room to be created with its name, got %v", hs.state(portal.MXID, "m.room.name", ""))
	}
	if n := hs.count(on("state", "m.room.name")) + hs.count(on("state", "m.room.avatar")); n != 0 {
		t.Fatalf("expected no separate name or avatar writes, got %d", n)
	}
}

func TestPuppetSyncWithContact(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	// A puppet without a DM gets a profile but no portal.
	seedPuppet(br, "+15550001111", "", id.ContentURI{}).SyncWithContact(&imessage.Contact{FirstName: "NoPortal", Avatar: minimalPNG})
	br.background.Wait() // portal updates run in the background
	if br.DB.Portal.Count() != 0 {
		t.Fatal("expected no portal to be created")
	}
	// A puppet with a DM updates the room once.
	puppet := seedPuppet(br, "+15552223333", "", id.ContentURI{})
	seedPortal(t, br, "iMessage;-;+15552223333", room)
	puppet.SyncWithContact(&imessage.Contact{FirstName: "Bob", Avatar: minimalPNG})
	br.background.Wait()
	if stored := br.DB.Portal.GetByGUID("iMessage;-;+15552223333"); stored.Name != "Bob" || stored.AvatarURL != puppet.AvatarURL {
		t.Fatalf("expected the DM room's name and avatar to follow the contact, got %q %q", stored.Name, stored.AvatarURL)
	}
	if names, avatars := hs.count(on("state", "m.room.name")), hs.count(on("state", "m.room.avatar")); names != 1 || avatars != 1 {
		t.Fatalf("expected one name and one avatar write, got %d and %d", names, avatars)
	}
	if names, avatars := hs.count(on("profile", "displayname"), isPut), hs.count(on("profile", "avatar_url"), isPut); names != 2 || avatars != 2 {
		t.Fatalf("expected one profile update per puppet, got %d names and %d avatars", names, avatars)
	}
}

// Contact sync updates existing puppets and their group member profiles; it
// never creates portals or ghosts, and never joins anyone.
func TestContactSyncDoesNotCreatePortalsOrGhosts(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	im.setContact("+15551111111", &imessage.Contact{FirstName: "Alice", Avatar: minimalPNG})
	im.setContact("+15559999999", &imessage.Contact{FirstName: "Unknown", Avatar: minimalPNG})
	seedPuppet(br, "+15551111111", "+15551111111", id.ContentURI{})
	seedPortal(t, br, "iMessage;+;chat123", room)
	for _, handle := range []string{"+15551111111", "+15559999999"} {
		setJoined(hs, room, br.FormatPuppetMXID(handle), map[string]any{"membership": "join", "displayname": handle})
	}

	br.syncBlueBubblesContactProfiles()

	puppets := br.DB.Puppet.GetAll()
	if len(puppets) != 1 || puppets[0].Displayname != "Alice" || puppets[0].AvatarURL.IsEmpty() {
		t.Fatalf("expected only the existing puppet, with the contact's profile, got %+v", puppets)
	}
	if br.DB.Portal.Count() != 1 {
		t.Fatal("expected no new portals")
	}
	if n := hs.count(on("join")); n != 0 {
		t.Fatalf("expected no joins, got %d", n)
	}
	writes := hs.log(on("state", "m.room.member"), isPut)
	if len(writes) != 1 || writes[0].Key != string(br.FormatPuppetMXID("+15551111111")) {
		t.Fatalf("expected one member update for Alice, got %+v", writes)
	}
}

func TestSyncGroupMemberProfiles(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		avatar     string // puppet avatar; "" for none
		member     map[string]any
		leaveAfter bool // the member leaves after the joined-members snapshot
		failPut    bool
		wantPuts   int
		wantFields map[string]any
	}{{
		name:   "stale name and photo, unknown fields preserved",
		avatar: "mxc://example.com/new",
		member: map[string]any{"membership": "join", "displayname": "+1", "avatar_url": "mxc://example.com/old",
			"join_authorised_via_users_server": "@bot:example.com", "com.beeper.ext": map[string]any{"k": "v"}},
		wantPuts: 1,
		wantFields: map[string]any{"membership": "join", "displayname": "New", "avatar_url": "mxc://example.com/new",
			"join_authorised_via_users_server": "@bot:example.com", "com.beeper.ext": map[string]any{"k": "v"}},
	}, {
		name:       "missing source photo keeps room avatar",
		member:     map[string]any{"membership": "join", "displayname": "+1", "avatar_url": "mxc://example.com/room"},
		wantPuts:   1,
		wantFields: map[string]any{"displayname": "New", "avatar_url": "mxc://example.com/room"},
	}, {
		name:   "already current is a no-op",
		avatar: "mxc://example.com/new",
		member: map[string]any{"membership": "join", "displayname": "New", "avatar_url": "mxc://example.com/new"},
	}, {
		name:   "not joined is skipped",
		member: map[string]any{"membership": "leave", "displayname": "+1"},
	}, {
		name:       "left since the joined members snapshot is not re-joined",
		member:     map[string]any{"membership": "join", "displayname": "+1"},
		leaveAfter: true,
	}, {
		name:     "write failure leaves the state store untouched",
		member:   map[string]any{"membership": "join", "displayname": "+1"},
		failPut:  true,
		wantPuts: 1,
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			br, _, hs := newTestBridge(t)
			puppet := seedPuppet(br, "+1", "New", id.MustParseContentURI(tc.avatar))
			seedPortal(t, br, "iMessage;+;grp", room)
			// DM rooms and groups without a room are ignored.
			seedPortal(t, br, "iMessage;-;+1", "!dm:example.com")
			seedPortal(t, br, "iMessage;+;pending", "")
			setJoined(hs, room, puppet.MXID, tc.member)
			if tc.leaveAfter {
				hs.afterOnce(on("joined_members"), func(hsRequest) {
					setJoined(hs, room, puppet.MXID, map[string]any{"membership": "leave", "displayname": "+1"})
				})
			}
			if tc.failPut {
				hs.fail(func(r hsRequest) bool { return on("state", "m.room.member")(r) && isPut(r) }, http.StatusInternalServerError, "M_UNKNOWN")
			}
			sync := func() { br.syncGroupMemberProfiles(map[id.UserID]*Puppet{puppet.MXID: puppet}, nil) }
			sync()
			if tc.wantPuts > 0 && !tc.failPut {
				// The state store caches the merged profile.
				cached := br.AS.StateStore.GetMember(room, puppet.MXID)
				if cached.Displayname != "New" || string(cached.AvatarURL) != tc.wantFields["avatar_url"] {
					t.Fatalf("state store member = %+v", cached)
				}
			}
			if !tc.failPut {
				sync() // idempotent
			}
			writes := hs.log(on("state", "m.room.member"), isPut, func(r hsRequest) bool { return r.Key == string(puppet.MXID) })
			if len(writes) != tc.wantPuts || hs.count(on("join")) != 0 {
				t.Fatalf("expected %d member writes and no joins, got %d writes and %d joins", tc.wantPuts, len(writes), hs.count(on("join")))
			}
			for key, want := range tc.wantFields {
				if got := writes[len(writes)-1].JSON()[key]; !reflect.DeepEqual(got, want) {
					t.Errorf("%s = %#v, want %#v", key, got, want)
				}
			}
		})
	}
}

// A leave recorded in the state store after the joined-members snapshot must
// not make the membership re-read join the ghost back.
func TestSyncGroupMemberProfileDoesNotRejoinAfterLeave(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t)
	puppet := seedPuppet(br, "+1", "New", id.ContentURI{})
	setJoined(hs, room, puppet.MXID, map[string]any{"membership": "leave", "displayname": "+1"})
	br.AS.StateStore.SetMembership(room, puppet.MXID, "leave")
	br.syncGroupMemberProfile(room, puppet, "+1", "")
	if hs.count(on("join")) != 0 || hs.count(on("state", "m.room.member"), isPut) != 0 {
		t.Fatal("expected no join and no member write")
	}
}

func TestContactCommandsReconcileProfiles(t *testing.T) {
	t.Parallel()
	const mgmt = id.RoomID("!mgmt:example.com")
	br, im, hs := newTestBridge(t)
	im.setContact("+15557777777", &imessage.Contact{FirstName: "Frank"})
	seedPuppet(br, "+15557777777", "+15557777777", id.ContentURI{})
	seedPortal(t, br, "iMessage;+;group7", room)
	frank := br.FormatPuppetMXID("+15557777777")
	setJoined(hs, room, frank, map[string]any{"membership": "join", "displayname": "+15557777777"})
	ce := &WrappedCommandEvent{
		Event:  &commands.Event{Bot: br.Bot, Bridge: &br.Bridge, RoomID: mgmt, ZLog: br.ZLog, Log: br.Log},
		Bridge: br,
	}
	replies := func() string {
		var out []string
		for _, evt := range hs.events(mgmt, "m.room.message") {
			out = append(out, evt.JSON()["body"].(string))
		}
		return strings.Join(out, "\n")
	}
	memberWrites := func() []hsRequest {
		return hs.log(on("state", "m.room.member"), isPut, func(r hsRequest) bool { return r.Key == string(frank) })
	}

	// A failed contact refresh doesn't sync profiles.
	im.refreshErr = errorString("temporary outage")
	fnRefreshContacts(ce)
	if len(memberWrites()) != 0 || !strings.Contains(replies(), "Failed to refresh contacts") {
		t.Fatalf("expected a failure reply and no sync, got %q", replies())
	}
	im.refreshErr = nil
	fnRefreshContacts(ce)
	waitUntil(t, func() bool { return strings.Contains(replies(), "Finished reconciling contact profiles.") }, "the background profile sync")
	if writes := memberWrites(); len(writes) != 1 || br.DB.Puppet.Get("+15557777777").Displayname != "Frank" {
		t.Fatalf("expected Frank's profile synced, got %d member writes", len(writes))
	}
	if n := hs.count(on("join"), func(r hsRequest) bool { return r.Room == room }); n != 0 {
		t.Fatalf("expected refresh-contacts to join nobody to the group, got %d joins", n)
	}

	im.setContact("+15557777777", &imessage.Contact{FirstName: "Franklin"})
	// A second sync while one is running is refused rather than run twice
	// concurrently (e5f2e9a, PR #1 review).
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.room.member")(r) && isPut(r) })
	fnSync(ce)
	waitClosed(t, entered, "the sync's member write")
	fnSync(ce)
	refused := strings.Contains(replies(), "A sync is already in progress.")
	release()
	if !refused {
		t.Fatalf("expected an overlapping sync to be refused, got %q", replies())
	}
	waitUntil(t, func() bool { return strings.Contains(replies(), "Attempted sync for 1 portal rooms.") }, "the sync command")
	if writes := memberWrites(); len(writes) != 2 || writes[1].JSON()["displayname"] != "Franklin" {
		t.Fatalf("expected the group member renamed to Franklin, got %d writes", len(writes))
	}
}

// The connector's own contact refreshes reconcile profiles once the bridge is
// ready, and not at all if it stopped first.
func TestOnContactsRefreshed(t *testing.T) {
	t.Parallel()
	for _, stopped := range []bool{true, false} {
		br, im, hs := newUnstartedTestBridge(t)
		im.setContact("+15558888888", &imessage.Contact{FirstName: "Grace"})
		seedPuppet(br, "+15558888888", "+15558888888", id.ContentURI{})
		seedPortal(t, br, "iMessage;+;group8", room)
		setJoined(hs, room, br.FormatPuppetMXID("+15558888888"), map[string]any{"membership": "join", "displayname": "+15558888888"})
		if stopped {
			br.Stop()
		} else {
			startTestBridge(br)
		}
		br.OnContactsRefreshed()
		writes := hs.log(on("state", "m.room.member"), isPut)
		if stopped && len(writes) != 0 {
			t.Fatalf("expected no sync after stop, got %d writes", len(writes))
		}
		if !stopped && (len(writes) != 1 || writes[0].JSON()["displayname"] != "Grace" || br.DB.Puppet.Get("+15558888888").Displayname != "Grace") {
			t.Fatalf("expected Grace's profile synced, got %d writes", len(writes))
		}
	}
}

func isPut(r hsRequest) bool { return r.Method == http.MethodPut }

type errorString string

func (e errorString) Error() string { return string(e) }

// A profile update still in flight when Stop drains the background jobs must
// not start a portal update afterwards: the database may already be closed
// (PR #41 review).
func TestProfileUpdateAfterStopSkipsPortals(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	puppet := seedPuppet(br, "+15552224444", "", id.ContentURI{})
	seedPortal(t, br, "iMessage;-;+15552224444", room)
	entered, release := hs.gate(func(r hsRequest) bool { return on("profile", "displayname")(r) && isPut(r) })
	done := make(chan error)
	go func() {
		_, err := puppet.UpdateNameDirect("Carol")
		done <- err
	}()
	<-entered
	br.Stop()
	release()
	if err := <-done; err != nil {
		t.Fatalf("expected the profile itself to be updated: %v", err)
	}
	br.background.Wait() // a job started after the drain would run here
	if n := hs.count(on("state", "m.room.name")); n != 0 {
		t.Fatalf("expected no portal rename after Stop, got %d", n)
	}
}

// Stop waits for a portal update that already started before returning, so
// the database outlives it.
func TestStopWaitsForStartedPortalUpdate(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t, withPortalMetaAlways)
	puppet := seedPuppet(br, "+15552225555", "", id.ContentURI{})
	seedPortal(t, br, "iMessage;-;+15552225555", room)
	entered, release := hs.gate(func(r hsRequest) bool { return on("state", "m.room.name")(r) && isPut(r) })
	if _, err := puppet.UpdateNameDirect("Dana"); err != nil {
		t.Fatalf("expected the profile to be updated: %v", err)
	}
	<-entered
	stopped := make(chan struct{})
	go func() { defer close(stopped); br.Stop() }()
	waitUntil(t, func() bool { return blockedIn("stopBackground", "sync.(*WaitGroup).Wait(") }, "Stop to wait for the rename")
	select {
	case <-stopped:
		t.Fatal("Stop returned while the portal rename was still running")
	default:
	}
	release()
	waitClosed(t, stopped, "Stop to return")
	if n := hs.count(on("state", "m.room.name")); n != 1 {
		t.Fatalf("expected the rename to finish before Stop returned, got %d writes", n)
	}
}

// Stop cancels a remote avatar download instead of waiting out the fetch
// timeout (PR #41 review).
func TestStopCancelsAvatarDownload(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	puppet := seedPuppet(br, "+15552226666", "", id.ContentURI{})
	requested, cancelled := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(requested)
		select {
		case <-r.Context().Done():
			close(cancelled)
		case <-release:
		}
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(release) })
	puppet.SyncWithProfileOverride(ProfileOverride{PhotoURL: srv.URL + "/avatar.png"})
	waitClosed(t, requested, "the avatar request")
	stopped := make(chan struct{})
	go func() { defer close(stopped); br.Stop() }()
	waitClosed(t, cancelled, "Stop to cancel the avatar request")
	waitClosed(t, stopped, "Stop to return")
}

// Stop cancels the Matrix upload and profile write of a downloaded remote
// avatar instead of waiting out the client's request timeout (issue #45).
func TestStopCancelsAvatarUpload(t *testing.T) {
	t.Parallel()
	for name, stall := range map[string]func(hsRequest) bool{
		"upload":  on("upload"),
		"profile": func(r hsRequest) bool { return on("profile", "avatar_url")(r) && isPut(r) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			br, _, hs := newTestBridge(t)
			br.AS.DefaultHTTPRetries = 4 // as in production
			puppet := seedPuppet(br, "+15552227777", "", id.ContentURI{})
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "image/png")
				if _, err := w.Write([]byte("\x89PNG\r\n\x1a\navatar")); err != nil {
					t.Errorf("write response: %v", err)
				}
			}))
			t.Cleanup(srv.Close)
			entered, _ := hs.gate(stall)
			puppet.SyncWithProfileOverride(ProfileOverride{PhotoURL: srv.URL + "/avatar.png"})
			waitClosed(t, entered, "the stalled "+name)
			stopped := make(chan struct{})
			go func() { defer close(stopped); br.Stop() }()
			waitClosed(t, stopped, "Stop to return without releasing the "+name)
		})
	}
}

// A member removed from a group who messages again must be re-joined to send
// it. Before stage 6 the membership cache was written as "join" whatever was
// sent, so the bridge thought the removed ghost was still in the room and
// skipped the join.
func TestRemovedMemberRejoinsToSend(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;+;grp", room)
	const member = "+15553330000"
	puppet := seedPuppet(br, member, "Member", id.ContentURI{})
	setJoined(hs, room, puppet.MXID, map[string]any{"membership": "join", "displayname": "Member"})
	br.AS.StateStore.SetMembership(room, puppet.MXID, "join")

	portal.HandleiMessage(&imessage.MemberChange{
		MessageHeader: imessage.MessageHeader{GUID: "remove-1", ChatGUID: portal.GUID, Sender: friendID, Service: "iMessage", Time: time.Now()},
		Member:        imessage.Identifier{LocalID: member, Service: "iMessage"},
		Action:        imessage.MemberRemoved,
	})
	if got := hs.state(room, "m.room.member", string(puppet.MXID)); got["membership"] != "leave" {
		t.Fatalf("expected the member to leave, got %v", got)
	}
	msg := incomingText(portal.GUID, "back-1", member, "I'm back")
	portal.HandleiMessage(msg)
	if got := hs.state(room, "m.room.member", string(puppet.MXID)); got["membership"] != "join" {
		t.Fatalf("expected the member re-joined before sending, got %v", got)
	}
	if evts := hs.events(room, "m.room.message"); len(evts) != 1 || evts[0].Sender != puppet.MXID {
		t.Fatalf("expected the message from the member, got %d events", len(evts))
	}
}

// withContacts gives every group member in the fixture a contact name, and
// leaves the name in each group room stale so profile sync has work to do.
func (f *syncFixture) withContacts(extra ...string) {
	for _, guid := range []string{"iMessage;+;chat0", "iMessage;+;chat1"} {
		f.im.mu.Lock()
		members := f.im.chatInfo[guid].Members
		f.im.mu.Unlock()
		for _, handle := range members {
			f.im.setContact(handle, &imessage.Contact{FirstName: "Name " + handle})
		}
	}
	for _, handle := range extra {
		f.im.setContact(handle, &imessage.Contact{FirstName: "Name " + handle})
	}
	for _, roomID := range f.groups {
		for key, content := range f.memberStates(roomID) {
			if _, isPuppet := f.br.ParsePuppetMXID(id.UserID(key)); isPuppet && content["membership"] == "join" {
				setJoined(f.hs, roomID, id.UserID(key), map[string]any{"membership": "join", "displayname": "stale"})
			}
		}
	}
}

func (f *syncFixture) memberStates(roomID id.RoomID) map[string]map[string]any {
	f.hs.mu.Lock()
	defer f.hs.mu.Unlock()
	out := make(map[string]map[string]any)
	for key, raw := range f.hs.room(roomID).state {
		if key[0] == "m.room.member" {
			out[key[1]] = decodeJSON(raw)
		}
	}
	return out
}

// startup runs the startup sync and the contact profile sync after it, as
// Start does.
func (f *syncFixture) startup() joinedMembersSnapshot {
	members := f.br.StartupSync()
	f.br.syncContactProfiles(members)
	return members
}

func (f *syncFixture) joinedMembersGets(roomID id.RoomID) int {
	return f.hs.count(on("joined_members"), func(r hsRequest) bool { return r.Room == roomID })
}

func (f *syncFixture) memberName(roomID id.RoomID, handle string) any {
	return f.hs.state(roomID, "m.room.member", string(f.br.FormatPuppetMXID(handle)))["displayname"]
}

// Startup fetches each room's joined members once and reuses them for
// participant and group profile sync.
func TestStartupSyncFetchesJoinedMembersOnce(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.withContacts()
	members := f.startup()
	for _, roomID := range append(f.dms, f.groups...) {
		if n := f.joinedMembersGets(roomID); n != 1 {
			t.Errorf("%s: expected one joined_members fetch, got %d", roomID, n)
		}
	}
	if name := f.memberName(f.groups[0], "+15550000011"); name != "Name +15550000011" {
		t.Fatalf("expected the stale group member name rewritten, got %v", name)
	}
	// Participant sync must not have trimmed the shared member lists.
	for _, roomID := range f.groups {
		if _, ok := members[roomID][hsBot]; !ok {
			t.Fatalf("%s: expected the bot left in the snapshot, got %v", roomID, members[roomID])
		}
		if _, ok := members[roomID][testUser]; !ok {
			t.Fatalf("%s: expected the user left in the snapshot, got %v", roomID, members[roomID])
		}
	}
}

// A member who left the chat is kicked during startup sync, and the group's
// members are fetched again for profile sync so the kicked ghost isn't
// touched.
func TestStartupSyncKickRefetchesMembers(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	const gone = "+15550000019"
	roomID := f.groups[0]
	setJoined(f.hs, roomID, f.br.FormatPuppetMXID(gone), map[string]any{"membership": "join"})
	f.withContacts(gone)
	// The ghost has a stored puppet, so profile sync would consider it if the
	// stale snapshot still listed it as joined.
	f.br.GetPuppetByLocalID(gone)
	members := f.startup()
	goneMXID := f.br.FormatPuppetMXID(gone)
	if got := f.hs.state(roomID, "m.room.member", string(goneMXID))["membership"]; got != "leave" {
		t.Fatalf("expected %s kicked, got membership %v", goneMXID, got)
	}
	if n := f.hs.count(on("state", "m.room.member"), func(r hsRequest) bool { return r.Key == string(goneMXID) }); n != 0 {
		t.Fatalf("expected profile sync not to touch the kicked ghost, got %d member state requests", n)
	}
	if _, ok := members[roomID]; ok {
		t.Fatal("expected the changed room dropped from the snapshot")
	}
	if n, other := f.joinedMembersGets(roomID), f.joinedMembersGets(f.groups[1]); n != 2 || other != 1 {
		t.Fatalf("expected a re-fetch only for the changed room, got %d and %d", n, other)
	}
	if name := f.memberName(roomID, "+15550000011"); name != "Name +15550000011" {
		t.Fatalf("expected the remaining member's profile synced, got %v", name)
	}
}

// A member added to the chat is joined during startup sync and gets its
// profile in the room.
func TestStartupSyncJoinsNewParticipant(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	const added = "+15550000023"
	roomID := f.groups[1]
	f.im.mu.Lock()
	info := f.im.chatInfo["iMessage;+;chat1"]
	info.Members = append(info.Members, added)
	f.im.mu.Unlock()
	// A stale name left from an earlier stay in the room, which the join
	// keeps, so only profile sync of the re-fetched members fixes it.
	f.hs.setState(roomID, "m.room.member", string(f.br.FormatPuppetMXID(added)), map[string]any{"membership": "leave", "displayname": "stale"})
	f.withContacts()
	members := f.startup()
	if got := f.hs.state(roomID, "m.room.member", string(f.br.FormatPuppetMXID(added)))["membership"]; got != "join" {
		t.Fatalf("expected the new participant joined, got membership %v", got)
	}
	if _, ok := members[roomID]; ok {
		t.Fatal("expected the changed room dropped from the snapshot")
	}
	if n := f.joinedMembersGets(roomID); n != 2 {
		t.Fatalf("expected the changed room's members fetched again, got %d fetches", n)
	}
	if name := f.memberName(roomID, added); name != "Name "+added {
		t.Fatalf("expected the new participant's profile in the room, got %v", name)
	}
}

// Without a snapshot, contact profile sync fetches each group's members.
func TestContactProfileSyncWithoutSnapshot(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.withContacts()
	// The contacts' puppets exist after a first sync.
	for _, handle := range []string{"+15550000011", "+15550000012", "+15550000021", "+15550000022"} {
		f.br.GetPuppetByLocalID(handle).Sync()
	}
	f.br.syncBlueBubblesContactProfiles()
	for _, roomID := range f.groups {
		if n := f.joinedMembersGets(roomID); n != 1 {
			t.Errorf("%s: expected one joined_members fetch, got %d", roomID, n)
		}
	}
	if name := f.memberName(f.groups[1], "+15550000022"); name != "Name +15550000022" {
		t.Fatalf("expected the stale group member name rewritten, got %v", name)
	}
}
