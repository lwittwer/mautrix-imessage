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
	"strings"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

type WrappedCommandEvent struct {
	*commands.Event
	Bridge *IMBridge
	Portal *Portal
}

func command(name, args, description string, inPortal bool, fn func(*WrappedCommandEvent)) *commands.FullHandler {
	return &commands.FullHandler{
		Name: name,
		Help: commands.HelpMeta{
			Section:     commands.HelpSection{Name: "Managing portals", Order: 15},
			Description: description,
			Args:        args,
		},
		RequiresPortal: inPortal,
		Func: func(ce *commands.Event) {
			portal, _ := ce.Portal.(*Portal)
			br, ok := ce.Bridge.Child.(*IMBridge)
			if !ok {
				ce.Reply("Internal error: unexpected bridge type %T", ce.Bridge.Child)
				return
			}
			fn(&WrappedCommandEvent{ce, br, portal})
		},
	}
}

func (br *IMBridge) RegisterCommands() {
	proc, ok := br.CommandProcessor.(*commands.Processor)
	if !ok {
		br.ZLog.Fatal().Type("processor", br.CommandProcessor).Msg("Unexpected command processor type")
	}
	proc.AddHandlers(bridgeCommands()...)
}

func bridgeCommands() []commands.Handler {
	return []commands.Handler{
		commands.CommandLoginMatrix,
		commands.CommandLogoutMatrix,
		commands.CommandDiscardMegolmSession,
		commands.CommandSetPowerLevel,
		withAliases(command("health", "", "Shows BlueBubbles server, Private API and websocket status.", false, fnHealth), "status"),
		command("pm", "<_phone or email_>", "Creates a new PM with the specified number or address.", false, fnPM),
		command("create-group", "<_address1_> <_address2_> [...] -- <_initial message_>", "Creates a new group chat.", false, fnCreateGroup),
		command("group-rename", "<_new name_>", "Renames the current group chat.", true, fnGroupRename),
		command("group-add", "<_phone or email_>", "Adds a participant to the current group chat.", true, fnGroupAdd),
		command("group-remove", "<_phone or email_>", "Removes a participant from the current group chat.", true, fnGroupRemove),
		command("group-leave", "", "Leaves the current group chat.", true, fnGroupLeave),
		command("sync", "", "Refreshes contacts and resyncs existing portal rooms.", false, fnSync),
		command("search-contacts", "<_search terms_>", "Searches contacts by name, phone and email.", false, fnSearchContacts),
		command("refresh-contacts", "", "Reloads cached contacts.", false, fnRefreshContacts),
	}
}

func withAliases(h *commands.FullHandler, aliases ...string) *commands.FullHandler {
	h.Aliases = aliases
	return h
}

func roomLink(ce *WrappedCommandEvent, roomID id.RoomID) string {
	return fmt.Sprintf("[%s](%s)", roomID, roomID.URI(ce.Bridge.Config.Homeserver.Domain).MatrixToURL())
}

func fnPM(ce *WrappedCommandEvent) {
	if ce.RawArgs == "" {
		ce.Reply("**Usage:** `pm <phone number or email>`")
		return
	}
	dm, err := ce.Bridge.WebsocketHandler.StartChat(StartDMRequest{Identifier: ce.RawArgs, ActuallyStart: true})
	if err != nil {
		ce.Reply("Failed to start PM: %s", err)
		return
	}
	ce.Reply("Created portal room %s and invited you to it.", roomLink(ce, dm.RoomID))
}

func fnSearchContacts(ce *WrappedCommandEvent) {
	term := strings.TrimSpace(ce.RawArgs)
	if term == "" {
		ce.Reply("**Usage:** `search-contacts <search terms>`")
		return
	}
	contacts, err := ce.Bridge.IM.SearchContactList(term)
	switch {
	case err != nil:
		ce.Reply("Failed to search contacts: %s", err)
	case len(contacts) == 0:
		ce.Reply("No contacts found for search `%s`", term)
	default:
		var b strings.Builder
		fmt.Fprintf(&b, "Found %d contacts:\n", len(contacts))
		for _, contact := range contacts {
			fmt.Fprintf(&b, "**%s**\n", contact.Name())
			for _, addr := range append(contact.Phones, contact.Emails...) {
				fmt.Fprintf(&b, "- %s\n", addr)
			}
		}
		ce.Reply(b.String())
	}
}

func fnRefreshContacts(ce *WrappedCommandEvent) {
	if err := ce.Bridge.IM.RefreshContactList(); err != nil {
		ce.Reply("Failed to refresh contacts: %s", err)
		return
	}
	ce.Reply("Contacts list updated! Reconciling puppet and group profiles in the background…")
	go func() {
		ce.Bridge.syncBlueBubblesContactProfiles()
		ce.Reply("Finished reconciling contact profiles.")
	}()
}

// parseCreateGroupArgs splits "a b c -- message" into addresses and message.
func parseCreateGroupArgs(rawArgs string) (addresses []string, initialMessage string) {
	addrPart, msg, _ := strings.Cut(" "+strings.TrimSpace(rawArgs)+" ", " -- ")
	return strings.Fields(addrPart), strings.TrimSpace(msg)
}

func fnCreateGroup(ce *WrappedCommandEvent) {
	addresses, initialMessage := parseCreateGroupArgs(ce.RawArgs)
	if len(addresses) < 2 || initialMessage == "" {
		ce.Reply("**Usage:** `create-group <address1> <address2> [...] -- <initial message>`")
		return
	}
	guids := make([]string, len(addresses))
	for i, identifier := range addresses {
		guids[i] = identifier
		if !imessage.IsResolvedChatGUID(identifier) {
			resolved, err := ce.Bridge.IM.ResolveIdentifier(identifier)
			if err != nil {
				ce.Reply("Failed to resolve identifier `%s`: %s", identifier, err)
				return
			}
			guids[i] = resolved
		}
	}
	resp, err := ce.Bridge.IM.CreateGroup(guids, initialMessage)
	if err != nil {
		ce.Reply("Failed to create group: %s", err)
		return
	}
	portal := ce.Bridge.GetPortalByGUID(resp.GUID)
	portal.roomCreateLock.Lock()
	alreadyExists := portal.MXID != ""
	if !alreadyExists && resp.ThreadID != "" {
		portal.ThreadID = resp.ThreadID
	}
	portal.roomCreateLock.Unlock()
	if alreadyExists {
		ce.Reply("Group portal room %s already exists.", roomLink(ce, portal.MXID))
		return
	}
	if err = portal.CreateMatrixRoom(nil, nil); err != nil {
		ce.Reply("Created iMessage group `%s`, but failed to create Matrix room: %s", resp.GUID, err)
		return
	}
	ce.Reply("Group portal room %s is ready.", roomLink(ce, portal.MXID))
}

func fnSync(ce *WrappedCommandEvent) {
	if !ce.Bridge.syncInProgress.CompareAndSwap(false, true) {
		ce.Reply("A sync is already in progress.")
		return
	}
	ce.Reply("Syncing contacts and portals…")
	go func() {
		defer ce.Bridge.syncInProgress.Store(false)
		ce.Bridge.joinedMembers.clear()
		contactStatus := "Contact list refreshed."
		if err := ce.Bridge.IM.RefreshContactList(); err != nil {
			contactStatus = fmt.Sprintf("Failed to refresh contact list: %s.", err)
		}
		ce.Bridge.syncBlueBubblesContactProfiles()
		attempted := 0
		for _, portal := range ce.Bridge.GetAllPortals() {
			if portal.MXID != "" {
				// An empty snapshot ignores cached memberships, so the
				// command repairs a room the user left unnoticed.
				portal.sync(false, joinedMembersSnapshot{})
				attempted++
			}
		}
		ce.Reply("%s Attempted sync for %d portal rooms.", contactStatus, attempted)
	}()
}

// since describes how long ago t was, or "" if t is unset.
func since(now, t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return now.Sub(t).Round(time.Second).String()
}

func formatHealthReport(h imessage.ConnectorHealth, now time.Time) string {
	overall := "Healthy"
	switch {
	case !h.WSConnected:
		overall = "Disconnected"
	case h.ServerInfoErr != "":
		overall = "Degraded (server info unreachable)"
	case h.PrivateAPI && h.HelperConnected != nil && !*h.HelperConnected:
		overall = "Degraded (Private API helper disconnected from Messages.app)"
	}
	lines := []string{fmt.Sprintf("**Bridge Health:** %s", overall)}
	if h.ServerVersion != "" {
		lines = append(lines, fmt.Sprintf("- **Server:** %s (macOS %s)", h.ServerVersion, h.OSVersion))
	}
	helper := "not reported"
	if h.HelperConnected != nil {
		helper = map[bool]string{true: "connected", false: "DISCONNECTED"}[*h.HelperConnected]
	}
	lines = append(lines, fmt.Sprintf("- **Private API:** %t (helper: %s)", h.PrivateAPI, helper))

	state, at := "connected", h.ConnectedSince
	if !h.WSConnected {
		state, at = "disconnected", h.DisconnectedSince
	}
	if d := since(now, at); d != "" {
		state += " for " + d
	}
	lines = append(lines, fmt.Sprintf("- **WebSocket:** %s, reconnects: %d", state, h.ReconnectCount))
	if h.LastDisconnectErr != "" {
		lines = append(lines, fmt.Sprintf("- **Last disconnect error:** `%s`", h.LastDisconnectErr))
	}
	if d := since(now, h.LastEventAt); d != "" {
		lines = append(lines, fmt.Sprintf("- **Last event:** %s ago", d))
	} else {
		lines = append(lines, "- **Last event:** none yet")
	}
	if d := since(now, h.LastCatchUpAt); d != "" {
		line := fmt.Sprintf("- **Last catch-up sync:** %s ago (%d chats, %d messages)", d, h.LastCatchUpChats, h.LastCatchUpMsgs)
		if h.LastCatchUpErr != "" {
			line += fmt.Sprintf(" — error: `%s`", h.LastCatchUpErr)
		}
		lines = append(lines, line)
	}
	if h.ServerInfoErr != "" {
		lines = append(lines, fmt.Sprintf("- **Server info error:** `%s`", h.ServerInfoErr))
	}
	return strings.Join(lines, "\n")
}

func fnHealth(ce *WrappedCommandEvent) {
	ce.Reply("%s", formatHealthReport(ce.Bridge.IM.Health(), time.Now()))
}

func requireGroupAdmin(ce *WrappedCommandEvent) bool {
	switch {
	case ce.Portal == nil || ce.Portal.IsPrivateChat():
		ce.Reply("This command must be run inside a bridged group chat room.")
	case !ce.Bridge.IM.Capabilities().PrivateAPI:
		ce.Reply("Group management requires the BlueBubbles Private API.")
	case ce.Portal.knownService() == "SMS":
		ce.Reply("SMS/MMS group chats cannot be modified.")
	case ce.Portal.knownService() != "iMessage":
		ce.Reply("This group's service is not yet confirmed as iMessage; wait for a message or run `sync` first.")
	default:
		return true
	}
	return false
}

func resolveParticipantLocalID(ce *WrappedCommandEvent, raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("empty participant identifier")
	}
	if imessage.IsResolvedChatGUID(trimmed) {
		return imessage.ParseIdentifier(trimmed).LocalID, nil
	}
	if resolved, err := ce.Bridge.IM.ResolveIdentifier(trimmed); err == nil {
		if localID := imessage.ParseIdentifier(resolved).LocalID; localID != "" {
			return localID, nil
		}
	}
	if !strings.Contains(trimmed, "@") {
		if digits := strings.Map(func(r rune) rune {
			if r >= '0' && r <= '9' {
				return r
			}
			return -1
		}, trimmed); digits != "" {
			return "+" + digits, nil
		}
	}
	return trimmed, nil
}

func fnGroupRename(ce *WrappedCommandEvent) {
	newName := strings.TrimSpace(ce.RawArgs)
	if !requireGroupAdmin(ce) {
		return
	} else if newName == "" {
		ce.Reply("**Usage:** `group-rename <new name>`")
		return
	}
	if err := ce.Bridge.IM.SetGroupName(ce.Portal.GUID, newName); err != nil {
		ce.Reply("Failed to rename group: %s", err)
		return
	}
	ce.Portal.UpdateName(newName, ce.Portal.MainIntent())
	ce.Portal.Update(nil)
	ce.Reply("Renamed group to **%s**.", newName)
}

// groupParticipant runs a group admin command that takes one participant.
func groupParticipant(ce *WrappedCommandEvent) (string, bool) {
	if !requireGroupAdmin(ce) {
		return "", false
	}
	localID, err := resolveParticipantLocalID(ce, ce.RawArgs)
	if err != nil {
		ce.Reply("**Usage:** `%s <phone number or email>`", ce.Command)
		return "", false
	}
	return localID, true
}

func fnGroupAdd(ce *WrappedCommandEvent) {
	localID, ok := groupParticipant(ce)
	if !ok {
		return
	}
	if err := ce.Bridge.IM.AddGroupParticipant(ce.Portal.GUID, localID); err != nil {
		ce.Reply("Failed to add `%s` to group: %s", localID, err)
		return
	}
	puppet := ce.Bridge.GetPuppetByLocalID(localID)
	puppet.Sync()
	if err := puppet.Intent.EnsureJoined(ce.Portal.MXID); err != nil {
		ce.Bridge.ZLog.Warn().Err(err).Stringer("puppet", puppet.MXID).Msg("Failed to join added participant puppet")
	}
	ce.Reply("Added `%s` to the group.", localID)
}

func fnGroupRemove(ce *WrappedCommandEvent) {
	localID, ok := groupParticipant(ce)
	if !ok {
		return
	}
	if err := ce.Bridge.IM.RemoveGroupParticipant(ce.Portal.GUID, localID); err != nil {
		ce.Reply("Failed to remove `%s` from group: %s", localID, err)
		return
	}
	_, err := ce.Portal.MainIntent().KickUser(ce.Portal.MXID, &mautrix.ReqKickUser{
		UserID: ce.Bridge.GetPuppetByLocalID(localID).MXID,
		Reason: "Removed from iMessage group",
	})
	if err != nil {
		ce.Reply("Removed `%s` from the iMessage group, but failed to kick them from this room: %s", localID, err)
		return
	}
	ce.Reply("Removed `%s` from the group.", localID)
}

func fnGroupLeave(ce *WrappedCommandEvent) {
	if !requireGroupAdmin(ce) {
		return
	}
	if err := ce.Bridge.IM.LeaveGroup(ce.Portal.GUID); err != nil {
		ce.Reply("Failed to leave group: %s", err)
		return
	}
	ce.Reply("Left the iMessage group.")
}
