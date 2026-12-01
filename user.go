// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2022 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package main

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	log "maunium.net/go/maulogger/v2"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

type User struct {
	*database.User

	bridge *IMBridge
	log    log.Logger

	DoublePuppetIntent     *appservice.IntentAPI
	doublePuppetMu         sync.RWMutex
	doublePuppetSwitchLock sync.RWMutex
	dbUpdateMu             sync.Mutex
	// directChatsLock serializes m.direct read-modify-write cycles so concurrent
	// updates can't overwrite each other. Acquire it before doublePuppetSwitchLock.
	directChatsLock sync.Mutex
	// reloginFailedToken and reloginFailedAt record the last failed relogin for
	// tryRelogin's cooldown. Guarded by doublePuppetSwitchLock (write lock).
	reloginFailedToken string
	reloginFailedAt    time.Time

	mgmtCreateLock sync.Mutex

	// spaceLock serializes GetSpaceRoom so concurrent callers can't create
	// duplicate space rooms, and guards spaceMembershipChecked.
	spaceLock              sync.Mutex
	spaceMembershipChecked bool

	BackfillQueue  *BackfillQueue
	backfillStatus BackfillStatus
	backfillError  error
}

var _ bridge.User = (*User)(nil)

// blockedUser is returned by GetIUser(..., true) when the bridge is stopping so
// callers that assume create=true returns a non-nil bridge.User (such as
// mautrix-go's crypto allowKeyShare) never panic and cleanly reject the request
// without reading br.user or relay config.
type blockedUser id.UserID

var _ bridge.User = blockedUser("")

func (u blockedUser) GetPermissionLevel() bridgeconfig.PermissionLevel {
	return bridgeconfig.PermissionLevelBlock
}
func (u blockedUser) IsLoggedIn() bool                      { return false }
func (u blockedUser) GetManagementRoomID() id.RoomID        { return "" }
func (u blockedUser) SetManagementRoom(id.RoomID)           {}
func (u blockedUser) GetMXID() id.UserID                    { return id.UserID(u) }
func (u blockedUser) GetIDoublePuppet() bridge.DoublePuppet { return nil }
func (u blockedUser) GetIGhost() bridge.Ghost               { return nil }

func (user *User) GetPermissionLevel() bridgeconfig.PermissionLevel {
	if user == user.bridge.user {
		return bridgeconfig.PermissionLevelAdmin
	} else if user.bridge.Config.Bridge.Relay.IsWhitelisted(user.MXID) {
		return bridgeconfig.PermissionLevelRelay
	}
	return bridgeconfig.PermissionLevelBlock
}

func (user *User) IsLoggedIn() bool {
	return user == user.bridge.user
}

func (user *User) Update() {
	if user == nil || user.User == nil {
		return
	}
	user.dbUpdateMu.Lock()
	defer user.dbUpdateMu.Unlock()
	user.doublePuppetMu.RLock()
	snapshot := *user.User
	user.doublePuppetMu.RUnlock()
	snapshot.Update()
}

func (user *User) GetManagementRoomID() id.RoomID {
	user.doublePuppetMu.RLock()
	roomID := user.ManagementRoom
	user.doublePuppetMu.RUnlock()
	return roomID
}

func (user *User) SetManagementRoom(roomID id.RoomID) {
	user.doublePuppetMu.Lock()
	user.ManagementRoom = roomID
	user.doublePuppetMu.Unlock()
	user.Update()
}

func (user *User) GetMXID() id.UserID {
	return user.MXID
}

func (user *User) GetCommandState() map[string]interface{} {
	return nil
}

func (user *User) GetIDoublePuppet() bridge.DoublePuppet {
	if user == user.bridge.user {
		return user
	}
	return nil
}

func (user *User) GetIGhost() bridge.Ghost {
	return nil
}

func (br *IMBridge) loadDBUser() *User {
	dbUser := br.DB.User.GetByMXID(br.Config.Bridge.User)
	if dbUser == nil {
		dbUser = br.DB.User.New()
		dbUser.MXID = br.Config.Bridge.User
		dbUser.Insert()
	}
	user := br.NewUser(dbUser)
	return user
}

func (br *IMBridge) NewUser(dbUser *database.User) *User {
	user := &User{
		User:   dbUser,
		bridge: br,
		log:    br.Log.Sub("User").Sub(string(dbUser.MXID)),
	}

	return user
}

// getDirectChats builds the bridge's m.direct entries from the portal table.
// It reads database rows only, so it doesn't create portal or puppet objects.
func (user *User) getDirectChats() map[id.UserID][]id.RoomID {
	res := make(map[id.UserID][]id.RoomID)
	privateChats := user.bridge.DB.Portal.FindPrivateChats()
	for _, portal := range privateChats {
		if len(portal.MXID) == 0 {
			continue
		}
		parsed := imessage.ParseIdentifier(portal.GUID)
		if parsed.IsGroup || parsed.LocalID == "" {
			continue
		}
		puppetMXID := user.bridge.FormatPuppetMXID(parsed.LocalID)
		res[puppetMXID] = appendRoomIfMissing(res[puppetMXID], portal.MXID)
	}
	return res
}

func appendRoomIfMissing(rooms []id.RoomID, roomID id.RoomID) []id.RoomID {
	for _, existing := range rooms {
		if existing == roomID {
			return rooms
		}
	}
	return append(rooms, roomID)
}

func (user *User) getDoublePuppetIntent() *appservice.IntentAPI {
	if user == nil {
		return nil
	}
	user.doublePuppetMu.RLock()
	intent := user.DoublePuppetIntent
	user.doublePuppetMu.RUnlock()
	return intent
}

// UpdateDirectChats adds the given DM rooms to the user's m.direct list,
// keeping rooms already listed for the same ghosts. With nil, it instead
// rebuilds all of the bridge's entries from the portal table, which repairs
// entries lost to earlier failures and drops rooms the bridge no longer has.
func (user *User) UpdateDirectChats(chats map[id.UserID][]id.RoomID) {
	if !user.bridge.Config.Bridge.SyncDirectChatList {
		return
	}
	user.directChatsLock.Lock()
	defer user.directChatsLock.Unlock()

	fullSync := chats == nil
	if fullSync {
		chats = user.getDirectChats()
		if len(chats) == 0 {
			// Never replace the list with an empty one: on a fresh database this
			// would drop every existing entry for this bridge's ghosts.
			user.log.Debugln("No private chat portals, skipping m.direct resync")
			return
		}
	}
	failedToken, err := user.updateDirectChatsOnce(chats, fullSync)
	if err != nil && failedToken != "" && errors.Is(err, mautrix.MUnknownToken) &&
		user.tryRelogin(failedToken, err, "updating m.direct") {
		_, err = user.updateDirectChatsOnce(chats, fullSync)
	}
	if err != nil {
		user.log.Warnln("Failed to update m.direct list:", err)
	}
}

// updateDirectChatsOnce makes one attempt at updating m.direct. When the GET
// (or the asmux request) fails, it returns the access token it used, so the
// caller can relogin if that token was rejected. A PUT rejected with
// M_UNKNOWN_TOKEN returns the token only if a second GET is rejected too.
func (user *User) updateDirectChatsOnce(chats map[id.UserID][]id.RoomID, fullSync bool) (usedToken string, err error) {
	// Hold the read lock across the homeserver read-modify-write so a concurrent
	// logout or token switch waits for this update instead of letting an old token
	// write after logout. Wait time is bounded by the HTTP client timeout, and new
	// m.direct updates queue behind any pending writer via RWMutex fairness.
	user.doublePuppetSwitchLock.RLock()
	defer user.doublePuppetSwitchLock.RUnlock()

	intent := user.getDoublePuppetIntent()
	if intent == nil {
		return "", nil
	}
	usedToken = intent.AccessToken
	method := http.MethodPatch
	if fullSync {
		method = http.MethodPut
	}
	if user.bridge.Config.Homeserver.Software == "asmux" {
		user.log.Debugln("Updating m.direct list on homeserver")
		url := intent.BuildClientURL("unstable", "com.beeper.asmux", "dms")
		_, err = intent.MakeFullRequest(mautrix.FullRequest{
			Method:      method,
			URL:         url,
			RequestJSON: chats,
			Headers:     http.Header{"X-Asmux-Auth": {user.bridge.AS.Registration.AppToken}},
		})
		return
	}

	existingChats := make(map[id.UserID][]id.RoomID)
	err = intent.GetAccountData(event.AccountDataDirectChats.Type, &existingChats)
	if errors.Is(err, mautrix.MNotFound) {
		existingChats = make(map[id.UserID][]id.RoomID)
	} else if err != nil {
		return usedToken, fmt.Errorf("failed to get m.direct list to update it: %w", err)
	}
	newChats := make(map[id.UserID][]id.RoomID, len(existingChats)+len(chats))
	for userID, rooms := range chats {
		newChats[userID] = rooms
	}
	for userID, rooms := range existingChats {
		if _, ok := user.bridge.ParsePuppetMXID(userID); !ok {
			// This is not a ghost user, include it in the new list
			newChats[userID] = rooms
		} else if !fullSync {
			// This is a ghost user, but we're not replacing the whole list, so keep
			// its existing rooms too. Only a full sync prunes rooms.
			merged := append([]id.RoomID(nil), rooms...)
			for _, roomID := range newChats[userID] {
				merged = appendRoomIfMissing(merged, roomID)
			}
			newChats[userID] = merged
		}
	}
	if directChatsEqual(existingChats, newChats) {
		return usedToken, nil
	}
	user.log.Debugln("Updating m.direct list on homeserver")
	err = intent.SetAccountData(event.AccountDataDirectChats.Type, &newChats)
	if err == nil {
		return usedToken, nil
	}
	err = fmt.Errorf("failed to set m.direct list: %w", err)
	if !errors.Is(err, mautrix.MUnknownToken) {
		return usedToken, err
	}
	// Hungryserv rejects m.direct writes from double puppets with
	// M_UNKNOWN_TOKEN even though the token is valid, and relogging in there
	// would only replace the token on the fixed device ID. Check the token
	// again with a GET: only if that is rejected too was the token really
	// invalidated (for example by another login since the first GET), so only
	// then return it for the caller to relogin and retry.
	var recheck map[id.UserID][]id.RoomID
	recheckErr := intent.GetAccountData(event.AccountDataDirectChats.Type, &recheck)
	if errors.Is(recheckErr, mautrix.MUnknownToken) {
		return usedToken, err
	}
	return "", err
}

// directChatsEqual reports whether two m.direct maps hold the same rooms for
// the same users, ignoring room order.
func directChatsEqual(a, b map[id.UserID][]id.RoomID) bool {
	if len(a) != len(b) {
		return false
	}
	for userID, aRooms := range a {
		bRooms, ok := b[userID]
		if !ok || len(aRooms) != len(bRooms) {
			return false
		}
		seen := make(map[id.RoomID]int, len(aRooms))
		for _, roomID := range aRooms {
			seen[roomID]++
		}
		for _, roomID := range bRooms {
			if seen[roomID] == 0 {
				return false
			}
			seen[roomID]--
		}
	}
	return true
}

func (user *User) ensureInvited(intent *appservice.IntentAPI, roomID id.RoomID, isDirect bool) (ok bool) {
	extraContent := map[string]interface{}{}
	if isDirect {
		extraContent["is_direct"] = true
	}
	if user.getDoublePuppetIntent() != nil {
		extraContent["fi.mau.will_auto_accept"] = true
	}
	_, err := intent.InviteUser(roomID, &mautrix.ReqInviteUser{UserID: user.MXID}, extraContent)
	var httpErr mautrix.HTTPError
	if err != nil && errors.As(err, &httpErr) && httpErr.RespError != nil && strings.Contains(httpErr.RespError.Err, "is already in the room") {
		user.bridge.StateStore.SetMembership(roomID, user.MXID, event.MembershipJoin)
		ok = true
		return
	} else if err != nil {
		user.log.Warnfln("Failed to invite user to %s: %v", roomID, err)
	} else {
		ok = true
	}

	if dpIntent := user.getDoublePuppetIntent(); dpIntent != nil {
		err = user.retryAsDoublePuppet(dpIntent, "joining room", func(intent *appservice.IntentAPI) error {
			return intent.EnsureJoined(roomID)
		})
		if err != nil {
			user.log.Warnfln("Failed to auto-join %s as %s: %v", roomID, user.MXID, err)
		}
	}
	return
}

func (user *User) GetSpaceRoom() id.RoomID {
	if !user.bridge.Config.Bridge.PersonalFilteringSpaces {
		return ""
	}

	user.spaceLock.Lock()
	defer user.spaceLock.Unlock()

	user.doublePuppetMu.RLock()
	spaceRoom := user.SpaceRoom
	user.doublePuppetMu.RUnlock()

	if len(spaceRoom) == 0 {
		name := "iMessage"
		if user.bridge.Config.IMessage.Platform == "android" {
			name = "Android SMS"
		}
		resp, err := user.bridge.Bot.CreateRoom(&mautrix.ReqCreateRoom{
			Visibility: "private",
			Name:       name,
			Topic:      fmt.Sprintf("Your %s bridged chats", name),
			InitialState: []*event.Event{{
				Type: event.StateRoomAvatar,
				Content: event.Content{
					Parsed: &event.RoomAvatarEventContent{
						URL: user.bridge.Config.AppService.Bot.ParsedAvatar,
					},
				},
			}},
			CreationContent: map[string]interface{}{
				"type": event.RoomTypeSpace,
			},
			PowerLevelOverride: &event.PowerLevelsEventContent{
				Users: map[id.UserID]int{
					user.bridge.Bot.UserID: 9001,
					user.MXID:              100,
				},
			},
			RoomVersion: "11",
		})

		if err != nil {
			user.log.Errorln("Failed to auto-create space room:", err)
		} else {
			user.doublePuppetMu.Lock()
			user.SpaceRoom = resp.RoomID
			spaceRoom = resp.RoomID
			user.doublePuppetMu.Unlock()
			user.Update()
			user.ensureInvited(user.bridge.Bot, spaceRoom, false)
		}
	} else if !user.spaceMembershipChecked && !user.bridge.StateStore.IsInRoom(spaceRoom, user.MXID) {
		user.ensureInvited(user.bridge.Bot, spaceRoom, false)
	}
	user.spaceMembershipChecked = true

	return spaceRoom
}
