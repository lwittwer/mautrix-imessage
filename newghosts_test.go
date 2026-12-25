package main

import (
	"fmt"
	"net/http"
	"testing"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

// newGroup is a group whose n members have a contact name and photo, but no
// ghost yet.
func newGroup(br *IMBridge, im *fakeIM, n int) (*Portal, []string) {
	const chat = "iMessage;+;newgroup"
	members := make([]string, n)
	for i := range members {
		members[i] = fmt.Sprintf("+1555000%04d", i)
		avatar := append(append([]byte{}, minimalPNG...), byte(i))
		im.setContact(members[i], &imessage.Contact{FirstName: fmt.Sprintf("Member %d", i), Avatar: avatar})
	}
	im.mu.Lock()
	im.chatInfo[chat] = &imessage.ChatInfo{Identifier: imessage.ParseIdentifier(chat), DisplayName: "Group", Members: members}
	im.mu.Unlock()
	return br.GetPortalByGUID(chat), members
}

func by(match func(hsRequest) bool, user id.UserID) func(hsRequest) bool {
	return func(r hsRequest) bool { return r.Actor == user && match(r) }
}

// checkGhosts checks that every member has its name and photo on Matrix and in
// the database, and is in the room.
func checkGhosts(t *testing.T, br *IMBridge, hs *fakeHS, portal *Portal, members []string) {
	t.Helper()
	for i, member := range members {
		puppet := br.GetPuppetByLocalID(member)
		name := fmt.Sprintf("Member %d", i)
		hs.mu.Lock()
		profile := hs.profiles[puppet.MXID]
		gotName, gotAvatar := profile["displayname"], profile["avatar_url"]
		hs.mu.Unlock()
		stored := br.DB.Puppet.Get(member)
		if gotName != name || stored.Displayname != name {
			t.Errorf("member %d is named %v on Matrix and %q in the database", i, gotName, stored.Displayname)
		}
		if stored.AvatarURL.IsEmpty() || stored.AvatarHash == nil || gotAvatar != stored.AvatarURL.String() {
			t.Errorf("member %d has photo %v on Matrix and %s in the database", i, gotAvatar, stored.AvatarURL)
		}
		if hs.state(portal.MXID, "m.room.member", puppet.MXID.String())["membership"] != "join" {
			t.Errorf("member %d isn't in the room", i)
		}
	}
}

// New members' ghosts are set up side by side, but only so many at once.
func TestNewGroupSetsUpGhostsInParallel(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	portal, members := newGroup(br, im, maxParallelPuppetSetups+2)
	entered := make([]<-chan struct{}, len(members))
	release := make([]func(), len(members))
	for i, member := range members {
		entered[i], release[i] = hs.gate(by(on("register"), br.FormatPuppetMXID(member)))
	}
	done := make(chan error, 1)
	go func() { done <- portal.CreateMatrixRoom(nil, nil) }()
	for i := range maxParallelPuppetSetups {
		waitClosed(t, entered[i], "a ghost to start while the ones before it wait")
	}
	for i := maxParallelPuppetSetups; i < len(members); i++ {
		select {
		case <-entered[i]:
			t.Fatalf("member %d started past the limit", i)
		default:
		}
	}
	release[1]()
	waitClosed(t, entered[maxParallelPuppetSetups], "the next ghost to take the free slot")
	for _, release := range release {
		release()
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	checkGhosts(t, br, hs, portal, members)
}

// A member listed twice is set up once, not twice at the same time.
func TestNewGroupWithDuplicateMembers(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	portal, members := newGroup(br, im, 2)
	info := *im.chatInfo[portal.GUID]
	info.Members = []string{members[0], members[0], members[1], members[0]}
	if err := portal.CreateMatrixRoom(&info, nil); err != nil {
		t.Fatal(err)
	}
	checkGhosts(t, br, hs, portal, members)
	for _, match := range []func(hsRequest) bool{on("register"), on("upload"), on("join")} {
		if n := hs.count(by(match, br.FormatPuppetMXID(members[0]))); n != 1 {
			t.Errorf("expected one request for the duplicate member, got %d", n)
		}
	}
}

// A ghost whose setup is rejected is retried before the room is finished, and
// doesn't affect the others. Later syncs of the group cost no ghost requests.
func TestNewGroupRetriesFailedGhost(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	portal, members := newGroup(br, im, 4)
	hs.failOnce(by(on("register"), br.FormatPuppetMXID(members[0])), http.StatusTooManyRequests, "M_LIMIT_EXCEEDED")
	hs.failOnce(by(on("profile", "displayname"), br.FormatPuppetMXID(members[1])), http.StatusTooManyRequests, "M_LIMIT_EXCEEDED")
	hs.failOnce(by(on("upload"), br.FormatPuppetMXID(members[2])), http.StatusTooManyRequests, "M_LIMIT_EXCEEDED")
	if err := portal.CreateMatrixRoom(nil, nil); err != nil {
		t.Fatal(err)
	}
	checkGhosts(t, br, hs, portal, members)

	before := hs.count()
	portal.SyncParticipants(im.chatInfo[portal.GUID])
	if n := hs.count() - before; n != 1 {
		t.Errorf("expected only the member list request for an unchanged group, got %d requests", n)
	}
}
