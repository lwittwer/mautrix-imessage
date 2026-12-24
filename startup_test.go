package main

import (
	"errors"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

// chatListIM answers chat list queries with list.
type chatListIM struct {
	*fakeIM
	list func(call int) ([]imessage.ChatIdentifier, error)
}

func (c *chatListIM) GetChatsWithMessagesAfter(time.Time) ([]imessage.ChatIdentifier, error) {
	c.call("GetChatsWithMessagesAfter")
	return c.list(c.callCount("GetChatsWithMessagesAfter"))
}

func (f *syncFixture) listChats(guids ...string) {
	var chats []imessage.ChatIdentifier
	for _, guid := range guids {
		chats = append(chats, imessage.ChatIdentifier{ChatGUID: guid})
	}
	f.br.IM = &chatListIM{fakeIM: f.im, list: func(int) ([]imessage.ChatIdentifier, error) { return chats, nil }}
}

// syncOrder returns the rooms in the order startup sync checked their members.
func (f *syncFixture) syncOrder() (rooms []id.RoomID) {
	for _, req := range f.hs.log(on("joined_members")) {
		rooms = append(rooms, req.Room)
	}
	return rooms
}

// Startup sync takes portals by recent activity, so a message missed while the
// bridge was down doesn't wait for every quiet portal. A chat listed under a
// GUID merged into another portal counts for that portal, once.
func TestStartupSyncRecentlyActiveFirst(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	const listedAs = "iMessage;-;+15550000002"
	if f.br.bindExistingDMPortal("any;-;+15550000002", "iMessage") != f.portals[1] || f.portals[1].GUID == listedAs {
		t.Fatalf("expected the DM moved off %s, got %s", listedAs, f.portals[1].GUID)
	}
	f.listChats("iMessage;+;chat1", listedAs, "any;-;+15550000002")
	f.br.StartupSync()
	// The unlisted portals follow in stored order.
	if got, want := f.syncOrder(), []id.RoomID{f.groups[1], f.dms[1], f.dms[0], f.groups[0]}; !slices.Equal(got, want) {
		t.Fatalf("synced %v, want %v", got, want)
	}
	if n := f.im.callCount("GetChatsWithMessagesAfter"); n != 1 {
		t.Fatalf("expected one chat list query, got %d", n)
	}
	if n := f.im.callCount("GetChatInfo"); n != len(f.groups) {
		t.Fatalf("expected one sync per group, got %d chat info queries", n)
	}
	if n := f.hs.count(on("createRoom")); n != 0 {
		t.Fatalf("expected no new rooms, got %d", n)
	}
}

// Without a chat list, portals sync in stored order and the list is fetched
// after them, so new chats are still found.
func TestStartupSyncChatListFailure(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	const unknown = "iMessage;-;+15550000099"
	f.br.IM = &chatListIM{fakeIM: f.im, list: func(call int) ([]imessage.ChatIdentifier, error) {
		if call == 1 {
			return nil, errors.New("chat list unavailable")
		}
		return []imessage.ChatIdentifier{{ChatGUID: "iMessage;+;chat1"}, {ChatGUID: unknown}}, nil
	}}
	f.br.StartupSync()
	if got, want := f.syncOrder(), append(slices.Clone(f.dms), f.groups...); !slices.Equal(got, want) {
		t.Fatalf("synced %v, want %v", got, want)
	}
	if n := f.hs.count(on("createRoom")); n != 1 || f.br.GetPortalByGUID(unknown).MXID == "" {
		t.Fatalf("expected a room for the new chat only, got %d created", n)
	}
}

// The chat list is fetched before the portals sync, so what changes meanwhile
// must not make it open rooms for chats that have one, or miss any.
func TestStartupSyncChatListOutdated(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID = "iMessage;+;chat0", "iMessage;+;chat-new"
	cases := map[string]struct {
		during  func(t *testing.T, f *syncFixture)
		created int
	}{
		"moved to a new GUID": {func(t *testing.T, f *syncFixture) {
			if !f.portals[2].reID(newGUID) {
				t.Error("expected the portal moved")
			}
		}, 0},
		"retired into another portal": {func(t *testing.T, f *syncFixture) {
			seedPortal(t, f.br, newGUID, "!survivor:example.com")
			if f.portals[2].reID(newGUID) {
				t.Error("expected the portal retired")
			}
		}, 0},
		// As before: a chat whose room the user left gets a new one if active.
		"room emptied": {func(_ *testing.T, f *syncFixture) {
			f.hs.setState(f.groups[0], "m.room.member", string(testUser), map[string]any{"membership": "leave"})
		}, 1},
		// The live message opens the room, as at any other time.
		"unlisted chat became active": {func(_ *testing.T, f *syncFixture) {
			const from = "+15550000099"
			f.br.IMHandler.handleMessage(incomingText("iMessage;-;"+from, "live-1", from, "hi"), false)
		}, 1},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newSyncFixture(t)
			f.listChats("iMessage;+;chat1", oldGUID)
			entered, release := f.hs.gate(on("joined_members"))
			done := make(chan struct{})
			go func() {
				defer close(done)
				f.br.StartupSync()
			}()
			waitClosed(t, entered, "the first portal's sync")
			tc.during(t, f)
			release()
			waitClosed(t, done, "startup sync")
			if n := f.hs.count(on("createRoom")); n != tc.created {
				t.Fatalf("expected %d new rooms, got %d", tc.created, n)
			}
		})
	}
}
