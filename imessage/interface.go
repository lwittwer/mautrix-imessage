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
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/id"
)

var ErrContactNotFound = errors.New("no contacts found for address")

var ErrSendTimeout = errors.New("timed out waiting for remote server response; message may still be delivered")

// Event is a sealed union of everything the connector pushes to the bridge.
//
//sumtype:decl
type Event interface{ isEvent() }

// MessageEvent is a message the connector pushes live (including catch-up
// after a reconnect).
type MessageEvent struct{ Message Message }

func (MessageEvent) isEvent()        {}
func (*ReadReceipt) isEvent()        {}
func (*TypingNotification) isEvent() {}
func (*ChatInfo) isEvent()           {}
func (*SendMessageStatus) isEvent()  {}

// API is the BlueBubbles connector as seen by the bridge. It is an interface
// only so tests can substitute a fake.
type API interface {
	Start() error
	Stop()
	Events() <-chan Event
	Capabilities() Capabilities
	Health() ConnectorHealth

	// GetMessagesSinceDate, GetMessagesWithLimit and GetMessagesBefore return
	// history oldest first. Edited messages come back as Text with EditedAt set.
	GetMessagesSinceDate(chatID string, minDate time.Time) ([]Message, error)
	GetMessagesWithLimit(chatID string, limit int) ([]Message, error)
	// GetMessagesBefore returns the newest messages older than msg, up to limit.
	GetMessagesBefore(chatID string, msg *MessageHeader, limit int) ([]Message, error)
	GetChatsWithMessagesAfter(minDate time.Time) ([]ChatIdentifier, error)
	GetChatInfo(chatID string) (*ChatInfo, error)
	// GetGroupAvatar returns nil if the group has no avatar.
	GetGroupAvatar(chatID string) (*LocalFile, error)

	// GetContactInfo returns ErrContactNotFound for an unmatched handle.
	GetContactInfo(identifier string) (*Contact, error)
	GetContactList() ([]*Contact, error)
	SearchContactList(searchTerms string) ([]*Contact, error)
	RefreshContactList() error

	ResolveIdentifier(identifier string) (string, error)
	CreateGroup(guids []string, initialMessage string) (*CreateGroupResponse, error)

	SendMessage(chatID, text string, replyTo string, replyToPart int) (*SendResponse, error)
	SendFile(chatID, text, filename string, pathOnDisk string, replyTo string, replyToPart int, mimeType string, voiceMemo bool) (*SendResponse, error)
	SendTapback(chatID, targetGUID string, targetPart int, tapback TapbackType, remove bool) (*SendResponse, error)
	SendCustomEmojiTapback(chatID, targetGUID string, targetPart int, emoji string, remove bool) (*SendResponse, error)
	// UnsendMessage unsends one part of a message. wholeMessage reports
	// whether it is the last part left, so the message is gone afterwards.
	UnsendMessage(chatID, targetGUID string, targetPart int, wholeMessage bool) (*SendResponse, error)
	EditMessage(chatID, targetGUID string, newText string, targetPart int) (*SendResponse, error)
	SendReadReceipt(chatID, readUpTo string) error
	SendTypingNotification(chatID string, typing bool) error

	SetGroupName(chatID, name string) error
	AddGroupParticipant(chatID, address string) error
	RemoveGroupParticipant(chatID, address string) error
	SetGroupAvatar(chatID, filename string, data []byte) error
	RemoveGroupAvatar(chatID string) error
	LeaveGroup(chatID string) error
}

// Capabilities depend on the BlueBubbles server: everything beyond plain
// sending needs the Private API helper.
type Capabilities struct {
	// Known is false until the first server info probe completes.
	Known               bool
	PrivateAPI          bool
	CustomEmojiTapbacks bool
}

// Bridge is what the connector needs from the bridge.
type Bridge interface {
	GetZLog() *zerolog.Logger
	GetConnectorConfig() *PlatformConfig
	SendBridgeStatus(state BridgeStatus)
	GetMessagesSince(chatGUID string, since time.Time) []string
	GetKV(key string) string
	SetKV(key, value string)
	DeleteKV(key string)
	IsCaptionInMessage() bool
	IsPeriodicSyncEnabled() bool
	OnCapabilitiesChanged()
	OnContactsRefreshed()
}

type BridgeStatus struct {
	StateEvent string    `json:"state_event"`
	Timestamp  int64     `json:"timestamp"`
	TTL        int       `json:"ttl"`
	Source     string    `json:"source"`
	Error      string    `json:"error,omitempty"`
	Message    string    `json:"message,omitempty"`
	UserID     id.UserID `json:"user_id,omitempty"`
	RemoteID   string    `json:"remote_id,omitempty"`
	RemoteName string    `json:"remote_name,omitempty"`

	Info map[string]any `json:"info,omitempty"`
}

var AppleEpoch = time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)

type PlatformConfig struct {
	BlueBubblesURL                  string `yaml:"bluebubbles_url"`
	BlueBubblesPassword             string `yaml:"bluebubbles_password"`
	BlueBubblesCustomEmojiReactions bool   `yaml:"bluebubbles_custom_emoji_reactions"`
}

func (pc *PlatformConfig) Validate() error {
	u, err := url.Parse(strings.TrimSpace(pc.BlueBubblesURL))
	switch {
	case err != nil:
		return fmt.Errorf("invalid imessage.bluebubbles_url: %w", err)
	case u.Scheme != "http" && u.Scheme != "https":
		return fmt.Errorf("imessage.bluebubbles_url must use http:// or https:// (got %q)", pc.BlueBubblesURL)
	case u.Host == "":
		return errors.New("imessage.bluebubbles_url must include a host")
	}
	return nil
}

const (
	tempFilePermissions os.FileMode = 0640
	tempDirPermissions  os.FileMode = 0700
)

// SendFilePrepare writes data to a file called filename in a new temp dir,
// which the caller must remove. filename must be a plain name, not a path.
func SendFilePrepare(filename string, data []byte) (dir, filePath string, err error) {
	if filename == "" || filename == "." || filename == ".." || filename == string(filepath.Separator) || filepath.Base(filename) != filename {
		return "", "", fmt.Errorf("invalid file name %q", filename)
	}
	dir, err = TempDir("mautrix-imessage-upload")
	if err != nil {
		return "", "", fmt.Errorf("failed to create temp dir: %w", err)
	}
	filePath = filepath.Join(dir, filename)
	if err = os.WriteFile(filePath, data, tempFilePermissions); err != nil {
		return "", "", errors.Join(fmt.Errorf("failed to write data to temp file: %w", err), os.RemoveAll(dir))
	}
	return dir, filePath, nil
}

func TempDir(name string) (string, error) {
	path, err := os.MkdirTemp("", name)
	if err != nil {
		return "", err
	}
	return path, os.Chmod(path, tempDirPermissions)
}
