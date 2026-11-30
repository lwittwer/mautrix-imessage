// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2024 Tulir Asokan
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

var _ imessage.ContactsRefreshedListener = (*IMBridge)(nil)

type groupProfileSyncStats struct {
	RoomsChecked       int
	RoomsFailed        int
	MembersChecked     int
	MembersStale       int
	MembersUpdated     int
	MembersSkipped     int
	MembersFailed      int
	ReadbackMismatches int
}

// OnContactsRefreshed reconciles existing puppet profiles and room metadata
// after a connector refreshes its contact cache outside of PeriodicSync.
func (br *IMBridge) OnContactsRefreshed() {
	if br == nil || !br.waitReady() {
		return
	}
	br.syncBlueBubblesContactProfiles()
}

// syncBlueBubblesContactProfiles reconciles existing puppet profiles, their DM
// room metadata, and their joined m.room.member state in existing group portals
// from the BlueBubbles contact cache without creating any new portals or ghosts.
func (br *IMBridge) syncBlueBubblesContactProfiles() {
	if br == nil || br.Config == nil || br.Config.IMessage.Platform != "bluebubbles" || br.IM == nil || br.DB == nil {
		return
	}

	br.contactProfileSyncLock.Lock()
	defer br.contactProfileSyncLock.Unlock()

	puppets := br.GetAllPuppets()
	if len(puppets) == 0 {
		return
	}

	matched := make([]*Puppet, 0, len(puppets))
	for _, puppet := range puppets {
		if puppet == nil || puppet.ID == "" {
			continue
		}
		contact, err := br.IM.GetContactInfo(puppet.ID)
		if err != nil || contact == nil {
			continue
		}
		if puppet.Intent != nil {
			if err := puppet.Intent.EnsureRegistered(); err != nil {
				puppet.log.Warnln("Failed to ensure registered during contact profile sync:", err)
			}
		}
		nameUpdated, avatarUpdated := puppet.syncWithContact(contact)
		// Reconcile existing DM room metadata synchronously even when the puppet's
		// own fields didn't change (avoiding duplicate updates when UpdateName or
		// UpdateAvatar already triggered one).
		if !nameUpdated && puppet.Displayname != "" {
			puppet.updatePortalNameValue(puppet.Displayname)
		}
		if !avatarUpdated && !puppet.AvatarURL.IsEmpty() {
			puppet.updatePortalAvatarValue(puppet.AvatarURL, copyAvatarHash(puppet.AvatarHash))
		}
		matched = append(matched, puppet)
	}

	if br.ZLog != nil {
		br.ZLog.Debug().
			Int("puppets", len(puppets)).
			Int("matched", len(matched)).
			Msg("Synced BlueBubbles contact profiles for existing puppets")
	}

	br.syncBlueBubblesGroupProfiles(matched)
}

// syncBlueBubblesGroupProfiles reconciles stale joined m.room.member state for
// matched puppets across existing group portals without joining rooms or
// creating portals/ghosts.
func (br *IMBridge) syncBlueBubblesGroupProfiles(contacts []*Puppet) groupProfileSyncStats {
	var stats groupProfileSyncStats
	if br == nil || br.Config == nil || br.Config.IMessage.Platform != "bluebubbles" || br.DB == nil {
		return stats
	}
	if len(contacts) == 0 || br.Bot == nil || br.Bot.Client == nil {
		return stats
	}

	puppetsByMXID := make(map[id.UserID]*Puppet, len(contacts))
	for _, puppet := range contacts {
		if puppet == nil || puppet.MXID == "" {
			continue
		}
		if puppet.Displayname == "" && puppet.AvatarURL.IsEmpty() {
			continue
		}
		puppetsByMXID[puppet.MXID] = puppet
	}
	if len(puppetsByMXID) == 0 {
		return stats
	}

	seenRooms := make(map[id.RoomID]bool)
	for _, portal := range br.GetAllPortals() {
		if portal == nil || !portal.Identifier.IsGroup || portal.MXID == "" {
			continue
		}
		if seenRooms[portal.MXID] {
			continue
		}
		seenRooms[portal.MXID] = true
		stats.RoomsChecked++

		joinedResp, err := br.Bot.Client.JoinedMembers(portal.MXID)
		if err != nil {
			stats.RoomsFailed++
			if br.ZLog != nil {
				br.ZLog.Warn().Err(err).
					Str("room_id", portal.MXID.String()).
					Str("portal_guid", portal.GUID).
					Msg("Failed to fetch joined members for BlueBubbles group profile reconciliation")
			}
			continue
		}
		if joinedResp == nil {
			continue
		}

		for userID, member := range joinedResp.Joined {
			puppet, ok := puppetsByMXID[userID]
			if !ok || puppet == nil || puppet.Intent == nil || puppet.Intent.Client == nil {
				continue
			}
			stats.MembersChecked++

			desiredName := puppet.Displayname
			desiredAvatar := ""
			if !puppet.AvatarURL.IsEmpty() {
				desiredAvatar = puppet.AvatarURL.String()
			}

			nameStale := desiredName != "" && member.DisplayName != desiredName
			avatarStale := desiredAvatar != "" && member.AvatarURL != desiredAvatar
			if !nameStale && !avatarStale {
				continue
			}
			stats.MembersStale++

			var rawState map[string]any
			if err := puppet.Intent.Client.StateEvent(portal.MXID, event.StateMember, userID.String(), &rawState); err != nil {
				stats.MembersFailed++
				if br.ZLog != nil {
					br.ZLog.Warn().Err(err).
						Str("room_id", portal.MXID.String()).
						Str("user_id", userID.String()).
						Msg("Failed to fetch current member state before group profile update")
				}
				continue
			}

			membership, _ := rawState["membership"].(string)
			if membership != string(event.MembershipJoin) {
				stats.MembersSkipped++
				if br.ZLog != nil {
					br.ZLog.Debug().
						Str("room_id", portal.MXID.String()).
						Str("user_id", userID.String()).
						Str("membership", membership).
						Msg("Skipping group profile update for non-joined member")
				}
				continue
			}

			currentName, _ := rawState["displayname"].(string)
			currentAvatar, _ := rawState["avatar_url"].(string)

			targetName := currentName
			if desiredName != "" {
				targetName = desiredName
			}
			targetAvatar := currentAvatar
			if desiredAvatar != "" {
				targetAvatar = desiredAvatar
			}

			if currentName == targetName && currentAvatar == targetAvatar {
				stats.MembersSkipped++
				continue
			}

			updatedState := make(map[string]any, len(rawState)+2)
			for k, v := range rawState {
				updatedState[k] = v
			}
			if desiredName != "" {
				updatedState["displayname"] = targetName
			}
			if desiredAvatar != "" {
				updatedState["avatar_url"] = targetAvatar
			}

			if _, err := puppet.Intent.Client.SendStateEvent(portal.MXID, event.StateMember, userID.String(), updatedState); err != nil {
				stats.MembersFailed++
				if br.ZLog != nil {
					br.ZLog.Warn().Err(err).
						Str("room_id", portal.MXID.String()).
						Str("user_id", userID.String()).
						Msg("Failed to update member profile state in group room")
				}
				continue
			}

			var verifyState map[string]any
			if err := puppet.Intent.Client.StateEvent(portal.MXID, event.StateMember, userID.String(), &verifyState); err != nil {
				stats.MembersFailed++
				if br.ZLog != nil {
					br.ZLog.Warn().Err(err).
						Str("room_id", portal.MXID.String()).
						Str("user_id", userID.String()).
						Msg("Failed to read back member state after group profile update")
				}
				continue
			}

			verifiedMembership, _ := verifyState["membership"].(string)
			verifiedName, _ := verifyState["displayname"].(string)
			verifiedAvatar, _ := verifyState["avatar_url"].(string)

			if verifiedMembership != string(event.MembershipJoin) || verifiedName != targetName || verifiedAvatar != targetAvatar {
				stats.ReadbackMismatches++
				stats.MembersFailed++
				if br.ZLog != nil {
					br.ZLog.Warn().
						Str("room_id", portal.MXID.String()).
						Str("user_id", userID.String()).
						Str("expected_membership", string(event.MembershipJoin)).
						Str("actual_membership", verifiedMembership).
						Str("expected_displayname", targetName).
						Str("actual_displayname", verifiedName).
						Str("expected_avatar_url", targetAvatar).
						Str("actual_avatar_url", verifiedAvatar).
						Msg("Group member profile state readback mismatch after update")
				}
				continue
			}

			if br.AS != nil && br.AS.StateStore != nil {
				br.AS.StateStore.SetMember(portal.MXID, userID, &event.MemberEventContent{
					Membership:  event.MembershipJoin,
					Displayname: verifiedName,
					AvatarURL:   id.ContentURIString(verifiedAvatar),
				})
			}

			stats.MembersUpdated++
		}
	}

	if br.ZLog != nil && stats.RoomsChecked > 0 {
		br.ZLog.Info().
			Int("rooms_checked", stats.RoomsChecked).
			Int("rooms_failed", stats.RoomsFailed).
			Int("members_checked", stats.MembersChecked).
			Int("members_stale", stats.MembersStale).
			Int("members_updated", stats.MembersUpdated).
			Int("members_skipped", stats.MembersSkipped).
			Int("members_failed", stats.MembersFailed).
			Int("readback_mismatches", stats.ReadbackMismatches).
			Msg("Finished BlueBubbles group member profile reconciliation")
	}

	return stats
}
