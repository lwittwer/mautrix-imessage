// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2021 Tulir Asokan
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
	"reflect"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const bridgeInfoProto = "fi.mau.imessage"
const bridgeInfoHandle = "fi.mau.imessage.handle"
const bridgeInfoService = "fi.mau.imessage.service"

type CustomBridgeInfoSection struct {
	event.BridgeInfoSection

	GUID    string `json:"fi.mau.imessage.guid,omitempty"`
	Service string `json:"fi.mau.imessage.service,omitempty"`
	IsGroup bool   `json:"fi.mau.imessage.is_group,omitempty"`

	SendStatusStart int64  `json:"com.beeper.send_status_start,omitempty"`
	TimeoutSeconds  int    `json:"com.beeper.timeout_seconds,omitempty"`
	DeviceID        string `json:"com.beeper.device_id,omitempty"`
	ThreadID        string `json:"com.beeper.thread_id,omitempty"`
}

type CustomBridgeInfoContent struct {
	event.BridgeEventContent
	Channel CustomBridgeInfoSection `json:"channel"`

	// Beeper uses these to show the room as a DM. bridgev2 sets both to "dm"
	// for DM portals and leaves them unset for groups.
	BeeperRoomType   string `json:"com.beeper.room_type,omitempty"`
	BeeperRoomTypeV2 string `json:"com.beeper.room_type.v2,omitempty"`
}

// StateElementFunctionalMembers lists room members that are part of the
// bridge rather than the conversation, so clients can leave them out when
// deciding whether a room is a DM and when naming it.
var StateElementFunctionalMembers = event.Type{Type: "io.element.functional_members", Class: event.StateEventType}

type ElementFunctionalMembersContent struct {
	ServiceMembers []id.UserID `json:"service_members"`
}

func init() {
	event.TypeMap[event.StateBridge] = reflect.TypeOf(CustomBridgeInfoContent{})
	event.TypeMap[event.StateHalfShotBridge] = reflect.TypeOf(CustomBridgeInfoContent{})
	event.TypeMap[StateElementFunctionalMembers] = reflect.TypeOf(ElementFunctionalMembersContent{})
}
