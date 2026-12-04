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
	log "maunium.net/go/maulogger/v2"

	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/ipc"
)

var (
	ErrNotLoggedIn = errors.New("you're not logged into iMessage")
	ErrSendTimeout = errors.New("timed out waiting for remote server response; message may still be delivered")
)

type ContactAPI interface {
	GetContactInfo(identifier string) (*Contact, error)
	GetContactList() ([]*Contact, error)
	SearchContactList(searchTerms string) ([]*Contact, error)
	RefreshContactList() error
}

type ChatInfoAPI interface {
	GetChatInfo(chatID, threadID string) (*ChatInfo, error)
	GetGroupAvatar(chatID string) (*Attachment, error)
}

type VenturaFeatures interface {
	UnsendMessage(chatID, targetGUID string, targetPart int) (*SendResponse, error)
	EditMessage(chatID, targetGUID string, newText string, targetPart int) (*SendResponse, error)
}

type CustomEmojiTapbackAPI interface {
	SendCustomEmojiTapback(chatID, targetGUID string, targetPart int, emoji string, remove bool) (*SendResponse, error)
}

type GroupCreationWithMessageAPI interface {
	CreateGroupWithMessage(guids []string, initialMessage string) (*CreateGroupResponse, error)
}

type GroupAdminAPI interface {
	SetGroupName(chatID, name string) error
	AddGroupParticipant(chatID, address string) error
	RemoveGroupParticipant(chatID, address string) error
	SetGroupAvatar(chatID, filename string, data []byte) error
	RemoveGroupAvatar(chatID string) error
	LeaveGroup(chatID string) error
}

type HealthAPI interface {
	GetHealth() *ConnectorHealth
}

// CapabilitiesReadyAPI is optionally implemented by connectors whose runtime
// capabilities depend on an initial server probe.
type CapabilitiesReadyAPI interface {
	CapabilitiesKnown() bool
}

// CapabilitiesListener is optionally implemented by the bridge to react when a
// connector's runtime capabilities become known or change (e.g. after reconnect
// or a server info refresh).
type CapabilitiesListener interface {
	OnCapabilitiesChanged()
}

// ContactsRefreshedListener is optionally implemented by the bridge to react
// after a connector refreshes its contact cache in the background (e.g. when
// bridge-level periodic sync is disabled).
type ContactsRefreshedListener interface {
	OnContactsRefreshed()
}

type KVStore interface {
	GetKV(key string) string
	SetKV(key, value string)
	DeleteKV(key string)
	DeleteKVPrefixOlderThan(prefix string, cutoff int64) (int64, error)
}

type CaptionConfig interface {
	IsCaptionInMessage() bool
}

type PeriodicSyncConfig interface {
	IsPeriodicSyncEnabled() bool
}

type MessageOperationBridgeResultAPI interface {
	SendMessageOperationBridgeResult(msg *Message, eventID id.EventID, success bool)
}

func ReportMessageBridgeResult(api API, msg *Message, eventID id.EventID, success bool) {
	if api == nil || msg == nil {
		return
	}
	if opAPI, ok := api.(MessageOperationBridgeResultAPI); ok {
		opAPI.SendMessageOperationBridgeResult(msg, eventID, success)
		return
	}
	api.SendMessageBridgeResult(msg.ChatGUID, msg.GUID, eventID, success)
}

type API interface {
	Start(readyCallback func()) error
	Stop()
	GetMessagesSinceDate(chatID string, minDate time.Time, backfillID string) ([]*Message, error)
	GetMessagesBetween(chatID string, minDate, maxDate time.Time) ([]*Message, error)
	GetMessagesBeforeWithLimit(chatID string, before time.Time, limit int) ([]*Message, error)
	GetMessagesWithLimit(chatID string, limit int, backfillID string) ([]*Message, error)
	GetChatsWithMessagesAfter(minDate time.Time) ([]ChatIdentifier, error)
	GetMessage(guid string) (*Message, error)
	MessageChan() <-chan *Message
	ReadReceiptChan() <-chan *ReadReceipt
	TypingNotificationChan() <-chan *TypingNotification
	ChatChan() <-chan *ChatInfo
	ContactChan() <-chan *Contact
	MessageStatusChan() <-chan *SendMessageStatus
	BackfillTaskChan() <-chan *BackfillTask
	ContactAPI
	ChatInfoAPI

	ResolveIdentifier(identifier string) (string, error)
	PrepareDM(guid string) error
	CreateGroup(guids []string) (*CreateGroupResponse, error)

	SendMessage(chatID, text string, replyTo string, replyToPart int, richLink *RichLink, metadata MessageMetadata) (*SendResponse, error)
	SendFile(chatID, text, filename string, pathOnDisk string, replyTo string, replyToPart int, mimeType string, voiceMemo bool, metadata MessageMetadata) (*SendResponse, error)
	SendFileCleanup(sendFileDir string)
	SendTapback(chatID, targetGUID string, targetPart int, tapback TapbackType, remove bool) (*SendResponse, error)
	SendReadReceipt(chatID, readUpTo string) error
	SendTypingNotification(chatID string, typing bool) error
	SendMessageBridgeResult(chatID, messageID string, eventID id.EventID, success bool)
	SendBackfillResult(chatID, backfillID string, success bool, idMap map[string][]id.EventID)
	SendChatBridgeResult(guid string, mxid id.RoomID)
	NotifyUpcomingMessage(eventID id.EventID)

	PreStartupSyncHook() (StartupSyncHookResponse, error)
	PostStartupSyncHook()

	Capabilities() ConnectorCapabilities
}

var TempFilePermissions os.FileMode = 0640
var TempDirPermissions os.FileMode = 0700

func SendFilePrepare(filename string, data []byte) (string, string, error) {
	dir, err := TempDir("mautrix-imessage-upload")
	if err != nil {
		return "", "", fmt.Errorf("failed to create temp dir: %w", err)
	}
	filePath := filepath.Join(dir, filename)
	err = os.WriteFile(filePath, data, TempFilePermissions)
	if err != nil {
		return "", "", fmt.Errorf("failed to write data to temp file: %w", err)
	}
	return dir, filePath, err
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

	Info map[string]interface{} `json:"info,omitempty"`
}

type Bridge interface {
	GetIPC() *ipc.Processor
	GetLog() log.Logger
	GetZLog() *zerolog.Logger
	GetConnectorConfig() *PlatformConfig
	PingServer() (start, serverTs, end time.Time)
	SendBridgeStatus(state BridgeStatus)
	ReIDPortal(oldGUID, newGUID string, mergeExisting bool) bool
	GetMessagesSince(chatGUID string, since time.Time) []string
	SetPushKey(req *PushKeyRequest)
}

var AppleEpoch = time.Date(2001, 1, 1, 0, 0, 0, 0, time.UTC)
var Implementations = make(map[string]func(Bridge) (API, error))

type PlatformConfig struct {
	Platform string `yaml:"platform"`

	IMRestPath     string   `yaml:"imessage_rest_path"`
	IMRestArgs     []string `yaml:"imessage_rest_args"`
	ContactsMode   string   `yaml:"contacts_mode"`
	HackySetLocale string   `yaml:"hacky_set_locale"`
	Environment    []string `yaml:"environment"`
	LogIPCPayloads bool     `yaml:"log_ipc_payloads"`
	UnixSocket     string   `yaml:"unix_socket"`

	PingInterval int64 `yaml:"ping_interval_seconds"`

	DeleteMediaAfterUpload bool `yaml:"delete_media_after_upload"`

	BlueBubblesURL                  string `yaml:"bluebubbles_url"`
	BlueBubblesPassword             string `yaml:"bluebubbles_password"`
	BlueBubblesCustomEmojiReactions bool   `yaml:"bluebubbles_custom_emoji_reactions"`
}

func (pc *PlatformConfig) Validate() error {
	if pc == nil {
		return errors.New("imessage config is nil")
	}
	switch pc.Platform {
	case "mac", "ios", "android", "mac-nosip":
		return nil
	case "bluebubbles":
		rawURL := strings.TrimSpace(pc.BlueBubblesURL)
		if rawURL == "" {
			return errors.New("imessage.bluebubbles_url is required for platform bluebubbles")
		}
		u, err := url.Parse(rawURL)
		if err != nil {
			return fmt.Errorf("invalid imessage.bluebubbles_url: %w", err)
		}
		switch u.Scheme {
		case "http", "https":
		default:
			return fmt.Errorf("imessage.bluebubbles_url must include an http:// or https:// scheme (got %q)", u.Scheme)
		}
		if u.Host == "" {
			return errors.New("imessage.bluebubbles_url must include a host")
		}
		return nil
	default:
		if _, ok := Implementations[pc.Platform]; ok {
			return nil
		}
		return fmt.Errorf("unsupported imessage.platform %q", pc.Platform)
	}
}

func (pc *PlatformConfig) BridgeName() string {
	switch pc.Platform {
	case "android":
		return "Android SMS Bridge"
	default:
		return "iMessage Bridge"
	}
}

func NewAPI(bridge Bridge) (API, error) {
	cfg := bridge.GetConnectorConfig()
	impl, ok := Implementations[cfg.Platform]
	if !ok {
		return nil, fmt.Errorf("no such platform \"%s\", available platforms: %+v", cfg.Platform, Implementations)
	}
	return impl(bridge)
}

func TempDir(name string) (string, error) {
	dir := os.TempDir()
	err := os.MkdirAll(dir, TempDirPermissions)
	if err != nil {
		return "", err
	}
	path, err := os.MkdirTemp(dir, name)
	if err != nil {
		return "", err
	}
	return path, os.Chmod(path, TempDirPermissions)
}
