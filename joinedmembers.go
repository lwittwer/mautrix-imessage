package main

import (
	"sync"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// joinedMembersMaxAge bounds how long a missed membership event can go
// unnoticed.
const joinedMembersMaxAge = 12 * time.Hour

// joinedMembersCache keeps each room's last fetched joined members, so the
// hourly sync doesn't fetch lists that haven't changed. A room is forgotten
// when a membership event arrives for it, and every room when the homeserver
// websocket connects, as events may have been missed while it was down. Without
// the websocket, the homeserver retries transactions until they are delivered,
// so only joinedMembersMaxAge applies there.
//
// The cache must never decide that a portal is empty: see CleanupIfEmpty.
type joinedMembersCache struct {
	mu    sync.Mutex
	rooms map[id.RoomID]*cachedMembers
}

type cachedMembers struct {
	fetchedAt time.Time // zero until the fetch succeeds
	joined    map[id.UserID]mautrix.JoinedMember
}

func (c *joinedMembersCache) forget(roomID id.RoomID) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.rooms, roomID)
}

func (c *joinedMembersCache) clear() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.rooms)
}

func (c *joinedMembersCache) get(roomID id.RoomID) (map[id.UserID]mautrix.JoinedMember, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry := c.rooms[roomID]
	if entry == nil || entry.fetchedAt.IsZero() || time.Since(entry.fetchedAt) >= joinedMembersMaxAge {
		return nil, false
	}
	return entry.joined, true
}

// forgetChangedMembers handles every m.room.member event the homeserver sends.
func (br *IMBridge) forgetChangedMembers(evt *event.Event) {
	br.joinedMembers.forget(evt.RoomID)
}

// getJoinedMembers returns the room's joined members, fetching them if the
// cached ones may be out of date. The returned map must not be modified.
func (br *IMBridge) getJoinedMembers(intent *appservice.IntentAPI, roomID id.RoomID) (map[id.UserID]mautrix.JoinedMember, error) {
	if joined, ok := br.joinedMembers.get(roomID); ok {
		return joined, nil
	}
	return br.fetchJoinedMembers(intent, roomID)
}

// fetchJoinedMembers always asks the homeserver. The returned map must not be
// modified.
func (br *IMBridge) fetchJoinedMembers(intent *appservice.IntentAPI, roomID id.RoomID) (map[id.UserID]mautrix.JoinedMember, error) {
	c := &br.joinedMembers
	// The entry goes in before the request: if the room is forgotten in the
	// meantime, the response may predate the change and must not be cached.
	entry := &cachedMembers{}
	c.mu.Lock()
	if c.rooms == nil {
		c.rooms = make(map[id.RoomID]*cachedMembers)
	}
	c.rooms[roomID] = entry
	c.mu.Unlock()

	resp, err := intent.JoinedMembers(roomID)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	// entry may be unreachable by now, in which case this does nothing.
	// Round drops the monotonic clock, which stops while a Mac sleeps.
	entry.joined, entry.fetchedAt = resp.Joined, time.Now().Round(0)
	c.mu.Unlock()
	return resp.Joined, nil
}
