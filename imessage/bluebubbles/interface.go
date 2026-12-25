package bluebubbles

import (
	"bytes"
	"encoding/json"
	"strconv"
)

// FlexString unmarshals either a JSON string or a JSON number as a string.
type FlexString string

func (fs *FlexString) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		*fs = ""
		return nil
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return err
		}
		*fs = FlexString(s)
		return nil
	}
	var num json.Number
	if err := json.Unmarshal(trimmed, &num); err == nil {
		*fs = FlexString(num.String())
		return nil
	}
	var i int64
	if err := json.Unmarshal(trimmed, &i); err != nil {
		return err
	}
	*fs = FlexString(strconv.FormatInt(i, 10))
	return nil
}

type SocketIOHandshake struct {
	SID          string `json:"sid"`
	PingInterval int64  `json:"pingInterval"`
	PingTimeout  int64  `json:"pingTimeout"`
}

type PageMetadata struct {
	Count  int64 `json:"count"`
	Total  int64 `json:"total"`
	Offset int64 `json:"offset"`
	Limit  int64 `json:"limit"`
}

type MessageQuerySort string

const (
	MessageQuerySortAsc  MessageQuerySort = "ASC"
	MessageQuerySortDesc MessageQuerySort = "DESC"
)

// MessageQueryRequest is the body of POST /api/v1/message/query.
type MessageQueryRequest struct {
	// ChatGUID is omitted when empty: setting it makes BlueBubbles 404 on
	// chats without participant rows (chat_handle_join).
	ChatGUID string              `json:"chatGuid,omitempty"`
	Limit    int                 `json:"limit"`
	Offset   int                 `json:"offset"`
	With     []MessageQueryWith  `json:"with"`
	Sort     MessageQuerySort    `json:"sort"`
	Before   *int64              `json:"before,omitempty"`
	After    *int64              `json:"after,omitempty"`
	Where    []MessageQueryWhere `json:"where,omitempty"`
	// ConvertAttachments is always false: converting (e.g. HEIC to JPEG)
	// every listed attachment can take BlueBubbles minutes, and the bridge
	// only needs the listing. Downloads still get converted files.
	ConvertAttachments bool `json:"convertAttachments"`
	// Max caps the total across pages (0: no cap). The bridge only.
	Max int `json:"-"`
}

// MessageQueryWith names related data for POST /api/v1/message/query. Its
// names differ from GET /api/v1/chat/:guid/message's (no "message." prefix).
// Leave out "chat.participants": the bridge doesn't use them, and loading
// them can make BlueBubbles 1.9.12 loop forever on group chats.
type MessageQueryWith string

const (
	MessageQueryWithChat        MessageQueryWith = "chat"
	MessageQueryWithAttachment  MessageQueryWith = "attachment"
	MessageQueryWithPayloadData MessageQueryWith = "payloadData"
	// MessageQueryWithAttributedBody carries Fitness reply breadcrumbs, and
	// which attachments a message shows.
	MessageQueryWithAttributedBody MessageQueryWith = "attributedBody"
)

// MessageQueryWhere is a SQL condition for POST /api/v1/message/query, with
// named parameters (":name") bound from Args. Conditions are ANDed.
type MessageQueryWhere struct {
	Statement string `json:"statement"`
	// Args is always sent: BlueBubbles requires it, even without parameters.
	Args map[string]any `json:"args"`
}

type ChatQuerySort string

const (
	QuerySortLastMessage ChatQuerySort = "lastmessage"
)

type ChatQueryRequest struct {
	Limit  int64           `json:"limit"`
	Offset int64           `json:"offset"`
	With   []ChatQueryWith `json:"with"`
	Sort   ChatQuerySort   `json:"sort"`
}

type ChatQueryWith string

const (
	ChatQueryWithSMS         ChatQueryWith = "sms"
	ChatQueryWithLastMessage ChatQueryWith = "lastMessage"
)

type Chat struct {
	GUID         string           `json:"guid"`
	GroupID      string           `json:"groupId,omitempty"`
	DisplayName  string           `json:"displayName"`
	Participants []Participant    `json:"participants"`
	LastMessage  *Message         `json:"lastMessage,omitempty"`
	Properties   []ChatProperties `json:"properties,omitempty"`
}

type ChatProperties struct {
	GroupPhotoGUID *string `json:"groupPhotoGuid,omitempty"`
}

type Participant struct {
	Address string `json:"address"`
}

type Contact struct {
	PhoneNumbers []PhoneNumber `json:"phoneNumbers,omitempty"`
	Emails       []Email       `json:"emails,omitempty"`
	FirstName    string        `json:"firstName,omitempty"`
	LastName     string        `json:"lastName,omitempty"`
	DisplayName  string        `json:"displayName,omitempty"`
	Nickname     string        `json:"nickname,omitempty"`
	Avatar       *string       `json:"avatar,omitempty"`
	SourceType   string        `json:"sourceType,omitempty"`
	// DEVNOTE this field is a string unless importing from a vCard
	ID any `json:"id,omitempty"`
}

type PhoneNumber struct {
	Address string `json:"address,omitempty"`
	ID      any    `json:"id,omitempty"`
}

type Email struct {
	Address string `json:"address,omitempty"`
	ID      any    `json:"id,omitempty"`
}

type TypingNotification struct {
	Display bool   `json:"display"`
	GUID    string `json:"guid"`
}

type Message struct {
	AssociatedMessageGUID  string       `json:"associatedMessageGuid,omitempty"`
	AssociatedMessageType  FlexString   `json:"associatedMessageType,omitempty"`
	AssociatedMessageEmoji string       `json:"associatedMessageEmoji,omitempty"`
	AttributedBody         AttrBodies   `json:"attributedBody,omitempty"`
	Attachments            []Attachment `json:"attachments,omitempty"`
	BalloonBundleID        any          `json:"balloonBundleId,omitempty"`
	Chats                  []Chat       `json:"chats,omitempty"`
	DateCreated            int64        `json:"dateCreated,omitempty"`
	DateDelivered          int64        `json:"dateDelivered,omitempty"`
	DateEdited             int64        `json:"dateEdited,omitempty"`
	DateRead               int64        `json:"dateRead,omitempty"`
	DateRetracted          int64        `json:"dateRetracted,omitempty"`
	Error                  int          `json:"error,omitempty"`
	GroupActionType        int          `json:"groupActionType,omitempty"`
	GroupTitle             string       `json:"groupTitle,omitempty"`
	GUID                   string       `json:"guid,omitempty"`
	Handle                 Handle       `json:"handle,omitempty"`
	IsAudioMessage         bool         `json:"isAudioMessage,omitempty"`
	IsFromMe               bool         `json:"isFromMe,omitempty"`
	ItemType               int          `json:"itemType,omitempty"`
	PayloadData            any          `json:"payloadData,omitempty"`
	ReplyToGUID            string       `json:"replyToGuid,omitempty"`
	Subject                string       `json:"subject,omitempty"`
	Text                   string       `json:"text,omitempty"`
	ThreadOriginatorGUID   string       `json:"threadOriginatorGuid,omitempty"`
	ThreadOriginatorPart   string       `json:"threadOriginatorPart,omitempty"`
}

type Attachment struct {
	GUID              string `json:"guid,omitempty"`
	UTI               string `json:"uti,omitempty"`
	MimeType          string `json:"mimeType,omitempty"`
	TransferName      string `json:"transferName,omitempty"`
	TotalBytes        int64  `json:"totalBytes"`
	TransferState     int    `json:"transferState,omitempty"`
	HideAttachment    bool   `json:"hideAttachment,omitempty"`
	Height            int64  `json:"height,omitempty"`
	Width             int64  `json:"width,omitempty"`
	totalBytesMissing bool
	// onlyIfOnMac fails the download at once if the file isn't on the Mac's
	// disk, instead of waiting for BlueBubbles to get it from iCloud.
	onlyIfOnMac bool
	// duplicate marks the redundant row of an RCS attachment, which isn't
	// bridged. See collapseRCSDuplicate.
	duplicate bool
	// alternate is another copy of the same file, to download if this one
	// fails.
	alternate *Attachment
}

// transferStateFinished is the TransferState of a file that is on the Mac.
const transferStateFinished = 5

func (a *Attachment) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	type alias Attachment
	aux := struct {
		*alias
		TotalBytes *int64 `json:"totalBytes"`
	}{
		alias: (*alias)(a),
	}
	if err := json.Unmarshal(trimmed, &aux); err != nil {
		return err
	}
	if aux.TotalBytes == nil {
		a.TotalBytes = 0
		a.totalBytesMissing = true
	} else {
		a.TotalBytes = *aux.TotalBytes
		a.totalBytesMissing = false
	}
	return nil
}

type Handle struct {
	Address string `json:"address,omitempty"`
	Service string `json:"service,omitempty"`
}

type SendTextRequest struct {
	ChatGUID            string `json:"chatGuid"`
	TempGUID            string `json:"tempGuid"`
	Method              string `json:"method"`
	Message             string `json:"message"`
	SelectedMessageGUID string `json:"selectedMessageGuid,omitempty"`
	PartIndex           int    `json:"partIndex,omitempty"`
	DDScan              bool   `json:"ddScan,omitempty"`
}

type UnsendMessage struct {
	PartIndex int `json:"partIndex"`
}

type EditMessage struct {
	EditedMessage                 string `json:"editedMessage"`
	BackwardsCompatibilityMessage string `json:"backwardsCompatibilityMessage"`
	PartIndex                     int    `json:"partIndex"`
}

type SendReactionRequest struct {
	ChatGUID            string `json:"chatGuid"`
	Reaction            string `json:"reaction"`
	SelectedMessageGUID string `json:"selectedMessageGuid"`
	PartIndex           int    `json:"partIndex"`
}

type MessageReadResponse struct {
	ChatGUID string `json:"chatGuid"`
	Read     bool   `json:"read"`
}

type ServerInfo struct {
	OSVersion       string `json:"os_version,omitempty"`
	ServerVersion   string `json:"server_version,omitempty"`
	PrivateAPI      bool   `json:"private_api"`
	HelperConnected *bool  `json:"helper_connected,omitempty"`
	ProxyService    string `json:"proxy_service,omitempty"`
}

type UpdateChatRequest struct {
	DisplayName string `json:"displayName"`
}

type ChatParticipantRequest struct {
	Address string `json:"address"`
}

type CreateChatRequest struct {
	Addresses []string `json:"addresses"`
	Service   string   `json:"service,omitempty"`
	Method    string   `json:"method,omitempty"`
	Message   string   `json:"message,omitempty"`
	TempGUID  string   `json:"tempGuid,omitempty"`
}
