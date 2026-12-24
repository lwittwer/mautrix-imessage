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
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

// OnContactsRefreshed reconciles profiles after the connector refreshes its
// contact cache on its own schedule.
func (br *IMBridge) OnContactsRefreshed() {
	if br.waitReady() {
		br.syncBlueBubblesContactProfiles()
	}
}

// syncBlueBubblesContactProfiles reconciles existing puppet profiles, their DM
// room metadata, and their joined m.room.member state in existing group portals
// from the contact cache without creating any new portals or ghosts.
func (br *IMBridge) syncBlueBubblesContactProfiles() {
	br.syncContactProfiles(nil)
}

// syncContactProfiles is syncBlueBubblesContactProfiles reusing the group
// rooms' joined members from members where it has them.
func (br *IMBridge) syncContactProfiles(members joinedMembersSnapshot) {
	br.contactProfileSyncLock.Lock()
	defer br.contactProfileSyncLock.Unlock()

	matched := make(map[id.UserID]*Puppet)
	for _, puppet := range br.GetAllPuppets() {
		if imessage.StripSMSFilterSuffix(puppet.ID) != puppet.ID {
			// Replaced by the plain ghost, which may match the same contact.
			continue
		}
		contact, err := br.IM.GetContactInfo(puppet.ID)
		if err != nil || contact == nil {
			continue
		}
		if err = puppet.Intent.EnsureRegistered(); err != nil {
			puppet.log.Warnln("Failed to ensure registered during contact profile sync:", err)
		}
		nameUpdated, avatarUpdated := puppet.syncWithContact(contact)
		name, avatar, hash := puppet.profileSnapshot()
		// Reconcile DM room metadata even when the puppet itself didn't change.
		doName, doAvatar := !nameUpdated && name != "", !avatarUpdated && !avatar.IsEmpty()
		if doName || doAvatar {
			puppet.updatePortalMeta(func(p *Portal) func() {
				return applyProfileRepair(p, doName, name, doAvatar, avatar, hash)
			})
		}
		if name != "" || !avatar.IsEmpty() {
			matched[puppet.MXID] = puppet
		}
	}
	br.ZLog.Debug().Int("matched", len(matched)).Msg("Synced contact profiles for existing puppets")
	br.syncGroupMemberProfiles(matched, members)
}

func applyProfileRepair(p *Portal, doName bool, name string, doAvatar bool, avatar id.ContentURI, hash *[32]byte) func() {
	var setName, setAvatar func()
	if doName {
		setName = applyName(p, name)
	}
	if doAvatar {
		setAvatar = applyAvatar(p, avatar, hash)
	}
	if setName == nil && setAvatar == nil {
		return nil
	}
	return func() {
		if setName != nil {
			setName()
		}
		if setAvatar != nil {
			setAvatar()
		}
	}
}

// syncGroupMemberProfiles rewrites stale per-room member profiles of matched
// puppets in existing group rooms, fetching the joined members of rooms that
// members doesn't have.
func (br *IMBridge) syncGroupMemberProfiles(puppets map[id.UserID]*Puppet, members joinedMembersSnapshot) {
	if len(puppets) == 0 {
		return
	}
	seenRooms := make(map[id.RoomID]bool)
	for _, portal := range br.GetAllPortals() {
		if !portal.Identifier.IsGroup || portal.MXID == "" || seenRooms[portal.MXID] {
			continue
		}
		seenRooms[portal.MXID] = true
		joined, ok := members[portal.MXID]
		if !ok {
			resp, err := br.Bot.JoinedMembers(portal.MXID)
			if err != nil {
				br.ZLog.Warn().Err(err).Stringer("room_id", portal.MXID).Msg("Failed to fetch joined members for group profile sync")
				continue
			}
			joined = resp.Joined
		}
		for userID, member := range joined {
			if puppet, ok := puppets[userID]; ok {
				br.syncGroupMemberProfile(portal.MXID, puppet, member.DisplayName, member.AvatarURL)
			}
		}
	}
}

// syncGroupMemberProfile rewrites one puppet's member state in a group room if
// it is stale. It re-reads the state with the raw client (IntentAPI.StateEvent
// would EnsureJoined first) so a member who left since the joined-members
// snapshot is never re-joined, and keeps unknown fields intact.
func (br *IMBridge) syncGroupMemberProfile(roomID id.RoomID, puppet *Puppet, currentName, currentAvatar string) {
	wantName, profileAvatar, _ := puppet.profileSnapshot()
	wantAvatar := profileAvatar.String()
	if profileAvatar.IsEmpty() {
		wantAvatar = ""
	}
	if (wantName == "" || wantName == currentName) && (wantAvatar == "" || wantAvatar == currentAvatar) {
		return
	}
	log := br.ZLog.With().Stringer("room_id", roomID).Stringer("user_id", puppet.MXID).Logger()
	var state map[string]any
	if err := puppet.Intent.Client.StateEvent(roomID, event.StateMember, puppet.MXID.String(), &state); err != nil {
		log.Warn().Err(err).Msg("Failed to fetch member state before group profile update")
		return
	} else if state["membership"] != string(event.MembershipJoin) {
		return
	}
	if wantName != "" {
		state["displayname"] = wantName
	}
	if wantAvatar != "" {
		state["avatar_url"] = wantAvatar
	}
	if _, err := puppet.Intent.SendStateEvent(roomID, event.StateMember, puppet.MXID.String(), state); err != nil {
		log.Warn().Err(err).Msg("Failed to update member profile in group room")
		return
	}
	// Cache the merged profile: a field we didn't change keeps its room value.
	name, _ := state["displayname"].(string)
	avatar, _ := state["avatar_url"].(string)
	br.AS.StateStore.SetMember(roomID, puppet.MXID, &event.MemberEventContent{
		Membership:  event.MembershipJoin,
		Displayname: name,
		AvatarURL:   id.ContentURIString(avatar),
	})
}
