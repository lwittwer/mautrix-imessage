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
// GUID merged into another portal counts for that portal.
func TestStartupSyncRecentlyActiveFirst(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	const listedAs = "iMessage;-;+15550000002"
	if f.br.bindExistingDMPortal("any;-;+15550000002", "iMessage") != f.portals[1] || f.portals[1].GUID == listedAs {
		t.Fatalf("expected the DM moved off %s, got %s", listedAs, f.portals[1].GUID)
	}
	f.listChats("iMessage;-;+15550000099", "iMessage;+;chat1", listedAs, "any;-;+15550000002")
	f.br.StartupSync()
	// The unlisted portals follow in stored order.
	if got, want := f.syncOrder(), []id.RoomID{f.groups[1], f.dms[1], f.dms[0], f.groups[0]}; !slices.Equal(got[:len(want)], want) {
		t.Fatalf("synced %v, want %v first", got, want)
	}
	if n := f.hs.count(on("createRoom")); n != 1 {
		t.Fatalf("expected a room for the new chat only, got %d", n)
	}
}

// The list that orders the portals can be minutes old once they are synced, so
// new chats are looked up in a fresh one. That finds a chat whose first event
// during the sync was a tapback, which opens no room itself, and doesn't open
// a second room for a chat that changed GUID.
func TestStartupSyncFindsChatsActiveDuringSync(t *testing.T) {
	t.Parallel()
	const oldGUID, newGUID, from = "iMessage;+;chat0", "iMessage;+;chat-new", "+15550000099"
	for name, firstErr := range map[string]error{"listed": nil, "first list failed": errors.New("chat list unavailable")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newSyncFixture(t)
			f.br.IM = &chatListIM{fakeIM: f.im, list: func(call int) ([]imessage.ChatIdentifier, error) {
				if call == 1 {
					return []imessage.ChatIdentifier{{ChatGUID: oldGUID}}, firstErr
				}
				return []imessage.ChatIdentifier{{ChatGUID: "iMessage;-;" + from}, {ChatGUID: newGUID}}, nil
			}}
			entered, release := f.hs.gate(on("joined_members"))
			done := make(chan struct{})
			go func() {
				defer close(done)
				f.br.StartupSync()
			}()
			waitClosed(t, entered, "the first portal's sync")
			f.br.IMHandler.handleMessage(&imessage.Tapback{
				MessageHeader: imessage.MessageHeader{GUID: "tapback-1", ChatGUID: "iMessage;-;" + from, Sender: imessage.Identifier{LocalID: from, Service: "iMessage"}, Time: time.Now()},
				Target:        imessage.PartRef{GUID: "old"},
				Type:          imessage.TapbackLove,
			}, false)
			if n := f.hs.count(on("createRoom")); n != 0 {
				t.Errorf("expected no room for a tapback, got %d", n)
			}
			if !f.portals[2].reID(newGUID) {
				t.Error("expected the portal moved")
			}
			release()
			waitClosed(t, done, "startup sync")
			if n := f.hs.count(on("createRoom")); n != 1 || f.br.GetPortalByGUID("iMessage;-;"+from).MXID == "" {
				t.Fatalf("expected a room for the new chat only, got %d created", n)
			}
			first := f.groups[0]
			if firstErr != nil {
				first = f.dms[0]
			}
			if got := f.syncOrder(); got[0] != first {
				t.Fatalf("synced %s first, want %s", got[0], first)
			}
		})
	}
}

// Stop doesn't wait for a chat list still being fetched, and the sync it
// interrupts opens no rooms and drops no portals.
func TestStopDuringStartupChatList(t *testing.T) {
	t.Parallel()
	f := newSyncFixture(t)
	f.br.stop = make(chan struct{})
	listing := make(chan struct{})
	f.br.IM = &chatListIM{fakeIM: f.im, list: func(call int) ([]imessage.ChatIdentifier, error) {
		if call == 1 {
			close(listing)
			<-f.br.stop // as the connector's requests, which Stop cancels
		}
		return nil, errors.New("connector stopped")
	}}
	synced, stopped := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(synced)
		f.br.StartupSync()
	}()
	waitClosed(t, listing, "the chat list query")
	go func() {
		defer close(stopped)
		f.br.Stop()
	}()
	waitClosed(t, stopped, "Stop to return")
	waitClosed(t, synced, "startup sync to return")
	if n := f.hs.count(on("createRoom")); n != 0 {
		t.Fatalf("expected no new rooms, got %d", n)
	}
	if n := f.br.DB.Portal.Count(); n != len(f.portals) {
		t.Fatalf("expected every portal kept, got %d", n)
	}
}
