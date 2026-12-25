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

package imessage

import (
	"fmt"
	"regexp"
	"strings"
	"time"
)

type ReadReceipt struct {
	SenderGUID string
	IsFromMe   bool
	ChatGUID   string
	ReadUpTo   string
	ReadAt     time.Time
}

type TypingNotification struct {
	ChatGUID string
	Typing   bool
}

type Contact struct {
	FirstName string   `json:"first_name,omitempty"`
	LastName  string   `json:"last_name,omitempty"`
	Nickname  string   `json:"nickname,omitempty"`
	Avatar    []byte   `json:"avatar,omitempty"`
	Phones    []string `json:"phones,omitempty"`
	Emails    []string `json:"emails,omitempty"`
	UserGUID  string   `json:"user_guid,omitempty"`

	PrimaryIdentifier string `json:"primary_identifier,omitempty"`
}

func (contact *Contact) HasName() bool {
	return contact != nil && (len(contact.FirstName) > 0 || len(contact.LastName) > 0 || len(contact.Nickname) > 0)
}

func (contact *Contact) Name() string {
	switch {
	case contact == nil:
		return ""
	case len(contact.FirstName) > 0 && len(contact.LastName) > 0:
		return fmt.Sprintf("%s %s", contact.FirstName, contact.LastName)
	case len(contact.FirstName) > 0:
		return contact.FirstName
	case len(contact.LastName) > 0:
		return contact.LastName
	case len(contact.Nickname) > 0:
		return contact.Nickname
	case len(contact.Emails) > 0:
		return contact.Emails[0]
	case len(contact.Phones) > 0:
		return contact.Phones[0]
	default:
		return ""
	}
}

type ChatIdentifier struct {
	ChatGUID string
	ThreadID string
}

type ChatInfo struct {
	Identifier
	DisplayName string
	Members     []string
	ThreadID    string
	Service     string
}

type Identifier struct {
	LocalID string
	Service string

	IsGroup bool
}

func ParseIdentifier(guid string) Identifier {
	if len(guid) == 0 {
		return Identifier{}
	}
	parts := strings.Split(guid, ";")
	if len(parts) < 3 {
		return Identifier{LocalID: guid}
	}
	return Identifier{
		Service: parts[0],
		IsGroup: parts[1] == "+",
		LocalID: parts[2],
	}
}

var smsFilterSuffix = regexp.MustCompile(`(?:\(sms[a-z_]*\))+$`)

// StripSMSFilterSuffix returns the sender's handle without the suffixes that
// Messages adds for its SMS filter categories, such as "(smsft)" or
// "(smsft_fi)". Each category is a chat of its own, but the sender is the same.
func StripSMSFilterSuffix(localID string) string {
	if !strings.HasSuffix(localID, ")") {
		return localID
	}
	return smsFilterSuffix.ReplaceAllString(localID, "")
}

// DMServices lists the service prefixes used to look up direct chats.
var DMServices = [...]string{"iMessage", "SMS", "RCS", "any"}

func IsResolvedChatGUID(s string) bool {
	for _, service := range DMServices {
		if strings.HasPrefix(s, service+";-;") {
			return true
		}
	}
	return false
}

func (id Identifier) String() string {
	if len(id.LocalID) == 0 {
		return ""
	}
	typeChar := '-'
	if id.IsGroup {
		typeChar = '+'
	}
	return fmt.Sprintf("%s;%c;%s", id.Service, typeChar, id.LocalID)
}

type SendResponse struct {
	GUID     string
	Service  string
	ChatGUID string
	Time     time.Time
}

type CreateGroupResponse struct {
	GUID     string
	ThreadID string
}

type ConnectorHealth struct {
	ServerVersion     string
	OSVersion         string
	ProxyService      string
	PrivateAPI        bool
	HelperConnected   *bool
	WSConnected       bool
	ConnectedSince    time.Time
	DisconnectedSince time.Time
	LastEventAt       time.Time
	ReconnectCount    int64
	LastDisconnectErr string
	LastCatchUpAt     time.Time
	LastCatchUpChats  int
	LastCatchUpMsgs   int
	LastCatchUpErr    string
	ServerInfoErr     string
}

type SendMessageStatus struct {
	GUID       string
	ChatGUID   string
	Status     string
	Service    string
	Message    string
	StatusCode string
}

// RichLinkAsset is a link preview's image.
type RichLinkAsset struct {
	MimeType string               `json:"mimeType,omitempty"`
	Source   *RichLinkAssetSource `json:"source,omitempty"`
	Size     *RichLinkAssetSize   `json:"size,omitempty"`
}

type RichLinkAssetSource struct {
	Data []byte `json:"data,omitempty"`
}

type RichLinkAssetSize struct {
	Width  float64 `json:"width"`
	Height float64 `json:"height"`
}

// RichLink is a link preview, holding only what the bridge sends to Matrix.
type RichLink struct {
	OriginalURL  string         `json:"originalURL,omitempty"`
	URL          string         `json:"URL,omitempty"`
	Title        string         `json:"title,omitempty"`
	Summary      string         `json:"summary,omitempty"`
	SelectedText string         `json:"selectedText,omitempty"`
	ItemType     string         `json:"itemType,omitempty"`
	Image        *RichLinkAsset `json:"image,omitempty"`
}
