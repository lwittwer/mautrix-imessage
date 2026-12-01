package bluebubbles

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"
	log "maunium.net/go/maulogger/v2"

	"go.mau.fi/mautrix-imessage/imessage"
	"go.mau.fi/mautrix-imessage/ipc"
)

type fakeBridge struct {
	cfg                 *imessage.PlatformConfig
	zlog                zerolog.Logger
	mu                  sync.Mutex
	statuses            []imessage.BridgeStatus
	messagesSince       map[string][]string
	kv                  map[string]string
	captionInMessage    bool
	periodicSyncEnabled bool
}

func newFakeBridge(url, password string) *fakeBridge {
	return &fakeBridge{
		cfg: &imessage.PlatformConfig{
			Platform:            "bluebubbles",
			BlueBubblesURL:      url,
			BlueBubblesPassword: password,
		},
		zlog: zerolog.Nop(),
	}
}

func (f *fakeBridge) GetIPC() *ipc.Processor                       { return nil }
func (f *fakeBridge) GetLog() log.Logger                           { return log.DefaultLogger }
func (f *fakeBridge) GetZLog() *zerolog.Logger                     { return &f.zlog }
func (f *fakeBridge) GetConnectorConfig() *imessage.PlatformConfig { return f.cfg }
func (f *fakeBridge) PingServer() (time.Time, time.Time, time.Time) {
	now := time.Now()
	return now, now, now
}
func (f *fakeBridge) SendBridgeStatus(state imessage.BridgeStatus) {
	f.mu.Lock()
	f.statuses = append(f.statuses, state)
	f.mu.Unlock()
}
func (f *fakeBridge) ReIDPortal(oldGUID, newGUID string, mergeExisting bool) bool { return false }
func (f *fakeBridge) GetMessagesSince(chatGUID string, since time.Time) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.messagesSince == nil {
		return nil
	}
	return append([]string(nil), f.messagesSince[chatGUID]...)
}
func (f *fakeBridge) SetPushKey(req *imessage.PushKeyRequest) {}
func (f *fakeBridge) GetKV(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kv == nil {
		return ""
	}
	return f.kv[key]
}
func (f *fakeBridge) SetKV(key, value string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.kv == nil {
		f.kv = make(map[string]string)
	}
	f.kv[key] = value
}
func (f *fakeBridge) DeleteKV(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.kv, key)
}
func (f *fakeBridge) DeleteKVPrefixOlderThan(prefix string, cutoff int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var deleted int64
	for k, v := range f.kv {
		if !strings.HasPrefix(k, prefix) {
			continue
		}
		ts, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			continue
		}
		if ts < cutoff {
			delete(f.kv, k)
			deleted++
		}
	}
	return deleted, nil
}
func (f *fakeBridge) IsCaptionInMessage() bool {
	return f.captionInMessage
}
func (f *fakeBridge) IsPeriodicSyncEnabled() bool {
	return f.periodicSyncEnabled
}

func (f *fakeBridge) getStatuses() []imessage.BridgeStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]imessage.BridgeStatus, len(f.statuses))
	copy(out, f.statuses)
	return out
}

func newTestConnector(t *testing.T, serverURL string) (*blueBubbles, *fakeBridge) {
	t.Helper()
	fb := newFakeBridge(serverURL, "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	return api.(*blueBubbles), fb
}

var upstreamAllowedReactions = map[string]bool{
	"love":       true,
	"like":       true,
	"dislike":    true,
	"laugh":      true,
	"emphasize":  true,
	"question":   true,
	"-love":      true,
	"-like":      true,
	"-dislike":   true,
	"-laugh":     true,
	"-emphasize": true,
	"-question":  true,
}

func TestContactConversionAndMatching(t *testing.T) {
	bb, _ := newTestConnector(t, "http://localhost:1234")

	// Nil avatar should NOT panic
	c, err := bb.convertBBContactToiMessageContact(&Contact{
		FirstName:   "Alice",
		LastName:    "Smith",
		DisplayName: "Alice Smith",
		Avatar:      nil,
		ID:          float64(42),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if c.UserGUID != "42" || len(c.Avatar) != 0 {
		t.Fatalf("unexpected contact: %+v", c)
	}

	// Valid base64 avatar
	rawImg := []byte("fake-png-bytes")
	encoded := base64.StdEncoding.EncodeToString(rawImg)
	c2, err := bb.convertBBContactToiMessageContact(&Contact{
		FirstName: "Bob",
		Avatar:    &encoded,
		ID:        "bob-1",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(c2.Avatar) != string(rawImg) {
		t.Fatalf("expected decoded avatar, got %q", string(c2.Avatar))
	}

	// Matching: case-insensitive email, phone suffix, db preference, and no false match on empty numeric
	bb.contacts = []Contact{
		{
			FirstName:    "API",
			LastName:     "User",
			SourceType:   "api",
			PhoneNumbers: []PhoneNumber{{Address: "(555) 123-4567"}},
			Emails:       []Email{{Address: "Alice@Example.com"}},
		},
		{
			FirstName:    "DB",
			LastName:     "User",
			SourceType:   "db",
			PhoneNumbers: []PhoneNumber{{Address: "+1 555-123-4567"}},
		},
		{
			FirstName:    "ShortCode",
			LastName:     "Target",
			SourceType:   "db",
			PhoneNumbers: []PhoneNumber{{Address: "+1 (555) 126-2966"}},
		},
	}

	matched := bb.matchHandleToContact("+15551234567")
	if matched == nil || matched.FirstName != "DB" {
		t.Fatalf("expected DB contact to win over API contact, got %+v", matched)
	}

	// Exact match on API contact "(555) 123-4567" beats suffix match on DB contact "+1 555-123-4567".
	matchedLocal := bb.matchHandleToContact("5551234567")
	if matchedLocal == nil || matchedLocal.FirstName != "API" {
		t.Fatalf("expected exact 10-digit API match to beat +1 DB suffix, got %+v", matchedLocal)
	}

	// Unambiguous 10-digit local number with no exact match still matches a single +1-prefixed contact.
	matchedUnambiguousSuffix := bb.matchHandleToContact("5551262966")
	if matchedUnambiguousSuffix == nil || matchedUnambiguousSuffix.FirstName != "ShortCode" {
		t.Fatalf("expected unambiguous 10-digit suffix to match +1 contact, got %+v", matchedUnambiguousSuffix)
	}

	// SMS short code (e.g. 262966) must NOT falsely match a contact whose number ends in 262966.
	if shortCodeMatch := bb.matchHandleToContact("262966"); shortCodeMatch != nil {
		t.Fatalf("expected short-code sender '262966' not to match any contact, got %+v", shortCodeMatch)
	}

	matchedEmail := bb.matchHandleToContact("alice@example.com")
	if matchedEmail == nil || matchedEmail.FirstName != "API" {
		t.Fatalf("expected case-insensitive email match, got %+v", matchedEmail)
	}

	// Non-numeric non-email address should not falsely match phones
	if bogus := bb.matchHandleToContact("not-a-phone"); bogus != nil {
		t.Fatalf("expected nil match for non-numeric non-email, got %+v", bogus)
	}

	// SearchContactList trims whitespace
	found, err := bb.SearchContactList("  alice@example.com  ")
	if err != nil || len(found) != 1 {
		t.Fatalf("expected 1 search result, got %d (err=%v)", len(found), err)
	}
}

func TestConvertBBMessageEdgeCases(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/attachment/att-ok":
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-ok", TransferName: "photo.jpg", MimeType: "image/jpeg"},
			})
		case "/api/v1/attachment/att-ok/download":
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("jpegdata"))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status":404,"message":"not found"}`))
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// 1. Empty Chats returns error instead of panicking
	if _, err := bb.convertBBMessageToiMessage(Message{GUID: "msg-no-chat"}); err == nil {
		t.Fatal("expected error when message has no chats")
	}

	// 2. Shadowed attachment error does not panic and does not leave nil in Attachments;
	//    ThreadOriginatorPart parses part index; ThreadID uses Chats[0].GroupID (not ThreadOriginatorGUID).
	msg, err := bb.convertBBMessageToiMessage(Message{
		GUID:                 "msg-1",
		DateCreated:          1700000000000,
		Text:                 "hello",
		Chats:                []Chat{{GUID: "iMessage;+;chat123", GroupID: "group-uuid-1"}},
		Handle:               Handle{Address: "+15551234567", Service: "iMessage"},
		ThreadOriginatorGUID: "reply-target-guid",
		ThreadOriginatorPart: "2:0:17",
		Attachments: []Attachment{
			{GUID: "att-missing"},
			{GUID: "att-ok"},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(msg.Attachments) != 2 {
		t.Fatalf("expected 2 attachments preserving source part indices, got %d (%+v)", len(msg.Attachments), msg.Attachments)
	}
	if msg.Attachments[0] == nil || msg.Attachments[0].GUID != "att-missing" || msg.Attachments[0].DownloadError == "" {
		t.Fatalf("expected failed placeholder at index 0, got %+v", msg.Attachments[0])
	}
	if _, err := msg.Attachments[0].Read(); err == nil {
		t.Fatal("expected Read() on failed attachment placeholder to return error")
	}
	if msg.Attachments[1] == nil || msg.Attachments[1].FileName != "photo.jpg" {
		t.Fatalf("expected surviving attachment preserved at index 1, got %+v", msg.Attachments[1])
	}
	defer os.Remove(msg.Attachments[1].PathOnDisk)

	if msg.ReplyToGUID != "reply-target-guid" || msg.ReplyToPart != 2 {
		t.Fatalf("expected reply part 2, got guid=%q part=%d", msg.ReplyToGUID, msg.ReplyToPart)
	}
	if msg.ThreadID != "group-uuid-1" {
		t.Fatalf("expected ThreadID to be chat GroupID 'group-uuid-1', got %q", msg.ThreadID)
	}

	// 3. Inbound custom emoji tapback add (2006) and remove (3006)
	var customMsg Message
	if err := json.Unmarshal([]byte(`{
		"guid": "tb-1",
		"dateCreated": 1700000001000,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"},
		"associatedMessageGuid": "p:0/msg-1",
		"associatedMessageType": 2006,
		"associatedMessageEmoji": "🔥"
	}`), &customMsg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	convertedTB, err := bb.convertBBMessageToiMessage(customMsg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if convertedTB.Tapback == nil || convertedTB.Tapback.Type != imessage.TapbackCustomEmoji || convertedTB.Tapback.Emoji() != "🔥" || convertedTB.Tapback.Remove {
		t.Fatalf("unexpected custom tapback: %+v", convertedTB.Tapback)
	}

	var customRemoveMsg Message
	if err := json.Unmarshal([]byte(`{
		"guid": "tb-2",
		"dateCreated": 1700000001500,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"},
		"associatedMessageGuid": "p:0/msg-1",
		"associatedMessageType": 3006,
		"associatedMessageEmoji": "🔥"
	}`), &customRemoveMsg); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	convertedRemove, err := bb.convertBBMessageToiMessage(customRemoveMsg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if convertedRemove.Tapback == nil || convertedRemove.Tapback.Type != imessage.TapbackCustomEmoji || !convertedRemove.Tapback.Remove || convertedRemove.Tapback.Emoji() != "🔥" {
		t.Fatalf("unexpected custom tapback removal: %+v", convertedRemove.Tapback)
	}

	// Non-tapback associatedMessageType (e.g. sticker 1000) should NOT set Tapback
	nonTB, err := bb.convertBBMessageToiMessage(Message{
		GUID:                  "sticker-1",
		DateCreated:           1700000002000,
		Chats:                 []Chat{{GUID: "iMessage;-;+15551234567"}},
		AssociatedMessageGUID: "p:0/msg-1",
		AssociatedMessageType: "1000",
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if nonTB.Tapback != nil {
		t.Fatalf("expected nil tapback for non-tapback associatedMessageType, got %+v", nonTB.Tapback)
	}
}

func TestSendFileCreateGroupAndTapbacksUpstreamContract(t *testing.T) {
	var (
		mu                  sync.Mutex
		gotFilename         string
		gotSubject          string
		gotHasSubject       bool
		textMessageCalls    int
		gotCreateGroupReq   CreateChatRequest
		gotReactionRequests []SendReactionRequest
		allowCustomEmoji    atomic.Bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/message/attachment":
			if err := r.ParseMultipartForm(10 << 20); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			_, fh, err := r.FormFile("attachment")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			gotFilename = fh.Filename
			_, gotHasSubject = r.MultipartForm.Value["subject"]
			gotSubject = r.FormValue("subject")
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(SendTextResponse{
				Status: 200,
				Data:   Message{GUID: "att-msg-1", DateCreated: 1700000000000},
			})
		case "/api/v1/message/text":
			mu.Lock()
			textMessageCalls++
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(SendTextResponse{
				Status: 200,
				Data:   Message{GUID: "txt-msg-1", DateCreated: 1700000000000},
			})
		case "/api/v1/chat/new":
			var req CreateChatRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			// Enforce upstream BlueBubbles Private API requirement: non-empty initial message.
			if req.Method == "private-api" && strings.TrimSpace(req.Message) == "" {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"status":400,"message":"A message is required when using the Private API"}`))
				return
			}
			mu.Lock()
			gotCreateGroupReq = req
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(CreateChatResponse{
				Status: 200,
				Data:   Chat{GUID: "iMessage;+;chat999", GroupID: "grp-999"},
			})
		case "/api/v1/message/react":
			var req SendReactionRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			// Enforce upstream BlueBubbles validator unless custom emoji server support is simulated.
			if !allowCustomEmoji.Load() && !upstreamAllowedReactions[req.Reaction] {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"status":400,"message":"Reaction must be one of the 6 valid tapbacks"}`))
				return
			}
			mu.Lock()
			gotReactionRequests = append(gotReactionRequests, req)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(SendReactionResponse{
				Status: 200,
				Data:   Message{GUID: "react-guid-1", DateCreated: 1700000000000},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	tmpFile := filepath.Join(t.TempDir(), "vacation.png")
	if err := os.WriteFile(tmpFile, []byte("png-bytes"), 0600); err != nil {
		t.Fatal(err)
	}

	// Without Private API and empty caption: should preserve real filename and NOT call SendMessage
	bb.usingPrivateAPI.Store(false)
	resp, err := bb.SendFile("iMessage;-;+15551234567", "", "vacation.png", tmpFile, "", 0, "image/png", false, nil)
	if err != nil {
		t.Fatalf("SendFile failed: %v", err)
	}
	if resp.ChatGUID != "iMessage;-;+15551234567" || resp.Service != "iMessage" {
		t.Fatalf("unexpected SendResponse: %+v", resp)
	}
	if gotFilename != "vacation.png" {
		t.Fatalf("expected filename vacation.png, got %q", gotFilename)
	}
	if gotHasSubject {
		t.Fatal("did not expect subject field without Private API")
	}
	if textMessageCalls != 0 {
		t.Fatalf("expected 0 extra SendMessage calls for empty caption, got %d", textMessageCalls)
	}

	// With Private API and caption: should send subject
	bb.usingPrivateAPI.Store(true)
	_, err = bb.SendFile("iMessage;-;+15551234567", "look at this", "vacation.png", tmpFile, "", 0, "image/png", false, nil)
	if err != nil {
		t.Fatalf("SendFile with private API failed: %v", err)
	}
	if !gotHasSubject || gotSubject != "look at this" {
		t.Fatalf("expected subject 'look at this', got has=%v val=%q", gotHasSubject, gotSubject)
	}

	// CreateGroup without initial message must return ErrUnsupported
	if _, err := bb.CreateGroup([]string{"iMessage;-;+15551111111", "iMessage;-;+15552222222"}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for CreateGroup without initial message, got %v", err)
	}

	// CreateGroupWithMessage requires Private API
	bb.usingPrivateAPI.Store(false)
	if _, err := bb.CreateGroupWithMessage([]string{"iMessage;-;+15551111111", "iMessage;-;+15552222222"}, "Hi all"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without private API, got %v", err)
	}

	// CreateGroupWithMessage rejects blank message before hitting server
	bb.usingPrivateAPI.Store(true)
	if _, err := bb.CreateGroupWithMessage([]string{"iMessage;-;+15551111111", "iMessage;-;+15552222222"}, "   "); err == nil {
		t.Fatal("expected error when initial message is empty")
	}

	// CreateGroupWithMessage with non-empty message passes upstream validator
	grp, err := bb.CreateGroupWithMessage([]string{"iMessage;-;+15551111111", "iMessage;-;alice@example.com"}, "Hello group!")
	if err != nil {
		t.Fatalf("CreateGroupWithMessage failed: %v", err)
	}
	if grp.GUID != "iMessage;+;chat999" || grp.ThreadID != "grp-999" {
		t.Fatalf("unexpected CreateGroupResponse: %+v", grp)
	}
	if len(gotCreateGroupReq.Addresses) != 2 || gotCreateGroupReq.Addresses[0] != "+15551111111" || gotCreateGroupReq.Addresses[1] != "alice@example.com" || gotCreateGroupReq.Service != "iMessage" || gotCreateGroupReq.Message != "Hello group!" {
		t.Fatalf("unexpected CreateChatRequest: %+v", gotCreateGroupReq)
	}

	// Outbound custom emoji tapbacks are gated off by default against upstream BlueBubbles
	if bb.Capabilities().SendCustomEmojiTapbacks {
		t.Fatal("expected SendCustomEmojiTapbacks capability to be false by default")
	}
	if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 0, "🔥", false); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported for outbound custom emoji by default, got %v", err)
	}

	// Classic tapbacks add and remove pass upstream validator
	if _, err := bb.SendTapback("iMessage;-;+15551234567", "msg-1", 0, imessage.TapbackLove, false); err != nil {
		t.Fatalf("SendTapback add failed: %v", err)
	}
	if _, err := bb.SendTapback("iMessage;-;+15551234567", "msg-1", 0, imessage.TapbackLove, true); err != nil {
		t.Fatalf("SendTapback remove failed: %v", err)
	}

	// When server explicitly supports custom emoji reactions, gated outbound path works for add & remove
	allowCustomEmoji.Store(true)
	bb.supportsCustomEmojiTapbacks.Store(true)
	if !bb.Capabilities().SendCustomEmojiTapbacks {
		t.Fatal("expected SendCustomEmojiTapbacks capability to be true when enabled")
	}
	if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 0, "🔥", false); err != nil {
		t.Fatalf("SendCustomEmojiTapback add failed: %v", err)
	}
	if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 0, "🔥", true); err != nil {
		t.Fatalf("SendCustomEmojiTapback remove failed: %v", err)
	}
	if len(gotReactionRequests) != 4 ||
		gotReactionRequests[0].Reaction != "love" ||
		gotReactionRequests[1].Reaction != "-love" ||
		gotReactionRequests[2].Reaction != "🔥" ||
		gotReactionRequests[3].Reaction != "-🔥" {
		t.Fatalf("unexpected reaction requests: %+v", gotReactionRequests)
	}
}

func TestHTTPStatusErrorsAndBasePathURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/bb/api/v1/") {
			http.Error(w, "bad prefix: "+r.URL.Path, http.StatusNotFound)
			return
		}
		if r.URL.Path == "/bb/api/v1/server/info" {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("internal server error"))
			return
		}
		_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL+"/bb")
	if err := bb.RefreshContactList(); err != nil {
		t.Fatalf("expected base path '/bb' to be preserved, got error: %v", err)
	}
	var info ServerInfoResponse
	if err := bb.apiGet("/api/v1/server/info", nil, &info); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected HTTP 500 error, got %v", err)
	}
}

func TestWebSocketHandshakeEventsAndReconnect(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var connCount atomic.Int32
	var gotPong atomic.Bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{Status: 200, Data: ServerInfo{PrivateAPI: true}})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/api/v1/chat/iMessage;-;+15551234567":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data: &Chat{
					GUID:        "iMessage;-;+15551234567",
					LastMessage: &Message{GUID: "last-msg-1"},
				},
			})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()

			n := connCount.Add(1)
			// Expect initial "40" from client
			_, msg, err := ws.ReadMessage()
			if err != nil || string(msg) != "40" {
				return
			}

			// Send Engine.IO handshake and Socket.IO namespace acceptance ("40")
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40{"sid":"ns-abc"}`))

			// Send ping and expect pong "3"
			_ = ws.WriteMessage(websocket.TextMessage, []byte("2"))
			_, pong, err := ws.ReadMessage()
			if err == nil && string(pong) == "3" {
				gotPong.Store(true)
			}

			if n == 1 {
				// Short/malformed 42 frames should not panic
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`42[]`))
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`42["new-message"]`))
				// Chat read status changed (read: false ignored, read: true produces IsFromMe: true)
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`42["chat-read-status-changed",{"chatGuid":"iMessage;-;+15551234567","read":false}]`))
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`42["chat-read-status-changed",{"chatGuid":"iMessage;-;+15551234567","read":true}]`))
				// Message send error -> status channel
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`42["message-send-error",{"guid":"err-msg-1","error":22,"chats":[{"guid":"iMessage;-;+15551234567"}]}]`))
				// Updated message edit dedup: first edit goes to messageChan, second with same dateEdited + dateDelivered goes to messageStatusChan
				baseMs := time.Now().Add(-time.Minute).UnixMilli()
				_ = ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`42["updated-message",{"guid":"ed-1","text":"edited","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}]`, baseMs, baseMs+5000)))
				_ = ws.WriteMessage(websocket.TextMessage, []byte(fmt.Sprintf(`42["updated-message",{"guid":"ed-1","text":"edited","dateCreated":%d,"dateEdited":%d,"dateDelivered":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}]`, baseMs, baseMs+5000, baseMs+6000)))

				// Give client a moment to process, then force disconnect to test reconnect
				time.Sleep(50 * time.Millisecond)
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`41`))
				return
			}

			// Second connection stays open until closed by Stop()
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, fb := newTestConnector(t, srv.URL)
	bb.reconnectBaseDelay = 20 * time.Millisecond
	bb.reconnectMaxDelay = 50 * time.Millisecond
	bb.contactRefreshInterval = time.Hour

	ready := make(chan struct{})
	if err := bb.Start(func() { close(ready) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer bb.Stop()

	<-ready

	// Verify read receipt from chat-read-status-changed
	select {
	case rr := <-bb.ReadReceiptChan():
		if !rr.IsFromMe || rr.ReadUpTo != "last-msg-1" || rr.ChatGUID != "iMessage;-;+15551234567" {
			t.Fatalf("unexpected read receipt: %+v", rr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for read receipt")
	}

	// Verify edit message received once
	select {
	case edited := <-bb.MessageChan():
		if edited.GUID != "ed-1" || !edited.IsEdited {
			t.Fatalf("unexpected edited message: %+v", edited)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for edited message")
	}

	// Verify send error + delivered status on ed-1
	gotFailed := false
	gotDelivered := false
	deadline := time.After(2 * time.Second)
	for !gotFailed || !gotDelivered {
		select {
		case st := <-bb.MessageStatusChan():
			if st.GUID == "err-msg-1" && st.Status == "failed" {
				gotFailed = true
			}
			if st.GUID == "ed-1" && st.Status == "delivered" {
				gotDelivered = true
			}
		case <-deadline:
			t.Fatalf("timed out waiting for message statuses (gotFailed=%v, gotDelivered=%v)", gotFailed, gotDelivered)
		}
	}

	// Verify reconnect happened after "41"
	reconnectDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(reconnectDeadline) {
		if connCount.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if connCount.Load() < 2 {
		t.Fatalf("expected websocket to reconnect, connCount=%d", connCount.Load())
	}
	if !gotPong.Load() {
		t.Fatal("expected websocket to respond to ping with pong")
	}

	// Verify bridge status transitions were reported
	statuses := fb.getStatuses()
	if len(statuses) < 3 {
		t.Fatalf("expected CONNECTED -> TRANSIENT_DISCONNECT -> CONNECTED statuses, got %+v", statuses)
	}
}

func TestWebSocketNamespaceRejectionAndTimeout(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	// Case 1: Server rejects namespace with "44{...}" -> Start fails and never reports CONNECTED
	rejectSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{Status: 200, Data: ServerInfo{PrivateAPI: true}})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_, _, _ = ws.ReadMessage()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`44{"message":"Invalid password"}`))
		}
	}))
	defer rejectSrv.Close()

	bbReject, fbReject := newTestConnector(t, rejectSrv.URL)
	bbReject.wsHandshakeTimeout = 500 * time.Millisecond
	if err := bbReject.Start(func() { t.Error("readyCallback should not be called when namespace is rejected") }); err == nil || !strings.Contains(err.Error(), "namespace rejected") {
		t.Fatalf("expected namespace rejected error, got %v", err)
	}
	for _, st := range fbReject.getStatuses() {
		if st.StateEvent == "CONNECTED" {
			t.Fatalf("should not have emitted CONNECTED on namespace rejection: %+v", fbReject.getStatuses())
		}
	}

	// Case 2: Server sends Engine.IO open & pings but never sends "40" -> times out and never reports CONNECTED
	silentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{Status: 200, Data: ServerInfo{PrivateAPI: true}})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_, _, _ = ws.ReadMessage()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			time.Sleep(400 * time.Millisecond)
		}
	}))
	defer silentSrv.Close()

	bbSilent, fbSilent := newTestConnector(t, silentSrv.URL)
	bbSilent.wsHandshakeTimeout = 100 * time.Millisecond
	if err := bbSilent.Start(func() { t.Error("readyCallback should not be called on handshake timeout") }); err == nil {
		t.Fatal("expected timeout error when server never sends namespace ack")
	}
	for _, st := range fbSilent.getStatuses() {
		if st.StateEvent == "CONNECTED" {
			t.Fatalf("should not have emitted CONNECTED on handshake timeout: %+v", fbSilent.getStatuses())
		}
	}
}

func TestReconnectPrivateAPIRaceAndTransientError(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var serverInfoCalls atomic.Int32
	var wsConns atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			call := serverInfoCalls.Add(1)
			if call == 2 {
				// Simulate transient server-info failure on first reconnect; Private API should stay true.
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("temporary failure"))
				return
			}
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{Status: 200, Data: ServerInfo{PrivateAPI: true}})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/api/v1/message/text":
			_ = json.NewEncoder(w).Encode(SendTextResponse{
				Status: 200,
				Data:   Message{GUID: "m-1", DateCreated: 1700000000000},
			})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_, _, _ = ws.ReadMessage()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40`))
			n := wsConns.Add(1)
			if n == 1 {
				// Trigger reconnect via "44" namespace error mid-session
				time.Sleep(20 * time.Millisecond)
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`44{"message":"session expired"}`))
				return
			}
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.reconnectBaseDelay = 15 * time.Millisecond
	bb.reconnectMaxDelay = 30 * time.Millisecond

	ready := make(chan struct{})
	if err := bb.Start(func() { close(ready) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer bb.Stop()
	<-ready

	// Concurrently read Capabilities and SendMessage while reconnect runs (verified under -race).
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 40; i++ {
			_ = bb.Capabilities()
			time.Sleep(2 * time.Millisecond)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 10; i++ {
			_, _ = bb.SendMessage("iMessage;-;+15551234567", "ping", "", 0, nil, nil)
			time.Sleep(5 * time.Millisecond)
		}
	}()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if wsConns.Load() >= 2 && serverInfoCalls.Load() >= 2 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	wg.Wait()

	if wsConns.Load() < 2 {
		t.Fatalf("expected reconnect after mid-session 44 error, got %d connections", wsConns.Load())
	}
	// Transient HTTP 500 on reconnect's server/info check must NOT clobber confirmed Private API = true.
	if !bb.Capabilities().SendTapbacks {
		t.Fatal("expected Private API capability to remain true after transient server/info error on reconnect")
	}
}

func TestDroppedEditNotSuppressedWhenBufferFull(t *testing.T) {
	bb, _ := newTestConnector(t, "http://localhost:1234")
	// Fill messageChan to capacity so the next enqueue drops.
	for i := 0; i < cap(bb.messageChan); i++ {
		bb.messageChan <- &imessage.Message{GUID: "filler"}
	}

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	editPayload := json.RawMessage(fmt.Sprintf(`{"guid":"ed-drop","text":"updated text","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}`, baseMs, baseMs+5000))

	// First attempt drops because messageChan is full; must NOT mark edit timestamp as processed.
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("handleMessageUpdated failed: %v", err)
	}

	// Drain the buffer.
	for i := 0; i < cap(bb.messageChan); i++ {
		<-bb.messageChan
	}

	// Repeat of the exact same edit update must now succeed and enqueue.
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("second handleMessageUpdated failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		if msg.GUID != "ed-drop" || msg.Text != "updated text" {
			t.Fatalf("unexpected enqueued edit: %+v", msg)
		}
	default:
		t.Fatal("expected repeated edit after buffer drain to be enqueued, but it was suppressed")
	}

	// A 3rd identical edit update after successful enqueue SHOULD now be deduplicated.
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("third handleMessageUpdated failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		t.Fatalf("expected duplicate edit after enqueue to be suppressed, got %+v", msg)
	default:
	}
}

func TestEditMessageSuppressesOwnEcho(t *testing.T) {
	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/message/msg-edit-1/edit" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(EditMessageResponse{
			Status: 200,
			Data: Message{
				GUID:        "msg-edit-1",
				DateCreated: baseMs,
				DateEdited:  baseMs + 10000,
				IsFromMe:    true,
				Text:        "fixed typo",
				Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
			},
		})
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)

	if _, err := bb.EditMessage("iMessage;-;+15551234567", "msg-edit-1", "fixed typo", 0); err != nil {
		t.Fatalf("EditMessage failed: %v", err)
	}

	// BlueBubbles echoes back an updated-message event with the same dateEdited: must NOT emit to messageChan.
	sameEcho := json.RawMessage(fmt.Sprintf(`{"guid":"msg-edit-1","isFromMe":true,"text":"fixed typo","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}`, baseMs, baseMs+10000))
	if err := bb.handleMessageUpdated(sameEcho); err != nil {
		t.Fatalf("handleMessageUpdated echo failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		t.Fatalf("expected own Matrix edit echo to be suppressed, got %+v", msg)
	default:
	}

	// A subsequent edit from another Apple device with a newer dateEdited SHOULD still be bridged.
	newerEdit := json.RawMessage(fmt.Sprintf(`{"guid":"msg-edit-1","isFromMe":true,"text":"edited again on phone","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}`, baseMs, baseMs+20000))
	if err := bb.handleMessageUpdated(newerEdit); err != nil {
		t.Fatalf("handleMessageUpdated newer edit failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		if msg.Text != "edited again on phone" || !msg.IsEdited {
			t.Fatalf("unexpected newer edit message: %+v", msg)
		}
	default:
		t.Fatal("expected newer edit from another device to reach messageChan")
	}
}

func TestEditMessageSuppressesEchoWithoutDateEditedAndBeforeHTTPResponse(t *testing.T) {
	var bb *blueBubbles
	var triggerEarlyEcho atomic.Bool
	baseMs := time.Now().Add(-time.Minute).UnixMilli()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/message/msg-early/edit":
			if triggerEarlyEcho.Load() {
				// Simulate WebSocket updated-message arriving BEFORE the HTTP response returns.
				earlyEcho := json.RawMessage(fmt.Sprintf(`{"guid":"msg-early","isFromMe":true,"text":"early edit","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}`, baseMs, baseMs+30000))
				if err := bb.handleMessageUpdated(earlyEcho); err != nil {
					t.Errorf("early handleMessageUpdated failed: %v", err)
				}
			}
			_ = json.NewEncoder(w).Encode(EditMessageResponse{
				Status: 200,
				Data: Message{
					GUID:        "msg-early",
					DateCreated: baseMs,
					DateEdited:  baseMs + 30000,
					IsFromMe:    true,
					Text:        "early edit",
					Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
				},
			})
		case "/api/v1/message/msg-no-ts/edit":
			// Simulate older server omitting dateEdited in HTTP response.
			_ = json.NewEncoder(w).Encode(EditMessageResponse{
				Status: 200,
				Data: Message{
					GUID:        "msg-no-ts",
					DateCreated: baseMs,
					DateEdited:  0,
					IsFromMe:    true,
					Text:        "old text",
					Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ = newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)
	triggerEarlyEcho.Store(true)

	// Case 1: Echo arrives before HTTP response completes.
	if _, err := bb.EditMessage("iMessage;-;+15551234567", "msg-early", "early edit", 0); err != nil {
		t.Fatalf("EditMessage early failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		t.Fatalf("expected early websocket echo before HTTP response to be suppressed, got %+v", msg)
	default:
	}

	// Case 2: HTTP response omits dateEdited, echo arrives after with non-zero dateEdited.
	if _, err := bb.EditMessage("iMessage;-;+15551234567", "msg-no-ts", "no ts edit", 0); err != nil {
		t.Fatalf("EditMessage no-ts failed: %v", err)
	}
	noTsEcho := json.RawMessage(fmt.Sprintf(`{"guid":"msg-no-ts","isFromMe":true,"text":"no ts edit","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"iMessage;-;+15551234567"}]}`, baseMs, baseMs+40000))
	if err := bb.handleMessageUpdated(noTsEcho); err != nil {
		t.Fatalf("handleMessageUpdated no-ts echo failed: %v", err)
	}
	select {
	case msg := <-bb.messageChan:
		t.Fatalf("expected echo after response omitting dateEdited to be suppressed, got %+v", msg)
	default:
	}
}

func TestCredentialSanitizationInErrors(t *testing.T) {
	// Start and immediately close a local server to guarantee connection-refused *url.Error.
	closedSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	secret := "s3cr3t+pw&123"
	escapedSecret := url.QueryEscape(secret)
	fb := newFakeBridge(closedURL, secret)
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)
	bb.usingPrivateAPI.Store(true)

	tmpFile := filepath.Join(t.TempDir(), "test.txt")
	if err := os.WriteFile(tmpFile, []byte("hello"), 0600); err != nil {
		t.Fatal(err)
	}

	assertNoSecret := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Fatalf("%s: expected error against closed server, got nil", name)
		}
		msg := err.Error()
		if strings.Contains(msg, secret) || strings.Contains(msg, escapedSecret) {
			t.Fatalf("%s: error leaked BlueBubbles password: %s", name, msg)
		}
	}

	assertNoSecret("RefreshContactList", bb.RefreshContactList())
	_, err = bb.SendMessage("iMessage;-;+15551234567", "hi", "", 0, nil, nil)
	assertNoSecret("SendMessage", err)
	_, err = bb.SendFile("iMessage;-;+15551234567", "", "test.txt", tmpFile, "", 0, "text/plain", false, nil)
	assertNoSecret("SendFile", err)
	_, err = bb.downloadAttachment("att-1")
	assertNoSecret("downloadAttachment", err)
	_, err = bb.connectToWebSocket()
	assertNoSecret("connectToWebSocket", err)
}

func TestResolveIdentifierFirstContact404AndErrorPropagation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/handle/+15551112222":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551112222", Service: "SMS"},
			})
		case "/api/v1/handle/+15559998888":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status":404,"message":"Handle does not exist!"}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"status":500,"message":"db locked"}`))
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Known handle -> returns server-reported service
	got, err := bb.ResolveIdentifier("+1 (555) 111-2222")
	if err != nil || got != "SMS;-;+15551112222" {
		t.Fatalf("expected SMS;-;+15551112222, got %q (err=%v)", got, err)
	}

	// Unknown first-contact handle (HTTP 404) -> falls back to iMessage
	gotNew, err := bb.ResolveIdentifier("+15559998888")
	if err != nil || gotNew != "iMessage;-;+15559998888" {
		t.Fatalf("expected 404 fallback iMessage;-;+15559998888, got %q (err=%v)", gotNew, err)
	}

	// Non-404 error (HTTP 500) -> propagated
	if _, err := bb.ResolveIdentifier("+15550000000"); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected HTTP 500 error to propagate, got %v", err)
	}
}

func TestSendTimeoutUsesSendClientAndPreservesUncertainty(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/message/text" {
			time.Sleep(80 * time.Millisecond)
			_ = json.NewEncoder(w).Encode(SendTextResponse{
				Status: 200,
				Data:   Message{GUID: "slow-msg-1", DateCreated: 1700000000000},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	secret := "timeout-secret-pw"
	fb := newFakeBridge(srv.URL, secret)
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	// SendMessage uses sendHTTPClient (300ms), NOT httpClient (30ms), so 80ms send succeeds.
	bb.httpClient = &http.Client{Timeout: 30 * time.Millisecond}
	bb.sendHTTPClient = &http.Client{Timeout: 300 * time.Millisecond}
	if resp, err := bb.SendMessage("iMessage;-;+15551234567", "slow send", "", 0, nil, nil); err != nil || resp.GUID != "slow-msg-1" {
		t.Fatalf("expected SendMessage to use sendHTTPClient timeout and succeed, got resp=%+v err=%v", resp, err)
	}

	// When sendHTTPClient itself times out, error wraps imessage.ErrSendTimeout and redacts password.
	bb.sendHTTPClient = &http.Client{Timeout: 30 * time.Millisecond}
	_, err = bb.SendMessage("iMessage;-;+15551234567", "too slow", "", 0, nil, nil)
	if !errors.Is(err, imessage.ErrSendTimeout) {
		t.Fatalf("expected ErrSendTimeout, got %v", err)
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("timeout error leaked password: %s", err.Error())
	}
}

func TestUpdatedMessageStatusDoesNotDownloadAttachments(t *testing.T) {
	var attachmentRequests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v1/attachment/") {
			attachmentRequests.Add(1)
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	deliveredWithAttachment := json.RawMessage(`{
		"guid": "msg-att-delivered",
		"isFromMe": true,
		"dateCreated": 1700000000000,
		"dateDelivered": 1700000005000,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"attachments": [{"guid": "att-1", "transferName": "pic.jpg", "mimeType": "image/jpeg"}]
	}`)
	if err := bb.handleMessageUpdated(deliveredWithAttachment); err != nil {
		t.Fatalf("handleMessageUpdated failed: %v", err)
	}
	if attachmentRequests.Load() != 0 {
		t.Fatalf("expected 0 attachment downloads for delivery status update, got %d", attachmentRequests.Load())
	}
	select {
	case st := <-bb.MessageStatusChan():
		if st.GUID != "msg-att-delivered" || st.Status != "delivered" {
			t.Fatalf("unexpected delivery status: %+v", st)
		}
	default:
		t.Fatal("expected delivered status event on MessageStatusChan")
	}
}

func TestHealthReportingAndHelperDisconnected(t *testing.T) {
	var mode atomic.Int32 // 0 = healthy, 1 = helper disconnected, 2 = server 500
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/server/info" {
			http.NotFound(w, r)
			return
		}
		switch mode.Load() {
		case 0:
			helperTrue := true
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data: ServerInfo{
					ServerVersion:   "1.9.7",
					OSVersion:       "15.3.1",
					ProxyService:    "Cloudflare",
					PrivateAPI:      true,
					HelperConnected: &helperTrue,
				},
			})
		case 1:
			helperFalse := false
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data: ServerInfo{
					ServerVersion:   "1.9.7",
					OSVersion:       "15.3.1",
					PrivateAPI:      true,
					HelperConnected: &helperFalse,
				},
			})
		default:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("server unreachable"))
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.wsConnected.Store(true)
	bb.connectedSince.Store(time.Now().Add(-5 * time.Minute).UnixNano())
	bb.lastEventAt.Store(time.Now().Add(-10 * time.Second).UnixNano())
	bb.reconnectCount.Store(2)

	h := bb.GetHealth()
	if h.ServerVersion != "1.9.7" || h.OSVersion != "15.3.1" || h.ProxyService != "Cloudflare" {
		t.Fatalf("unexpected server metadata: %+v", h)
	}
	if !h.PrivateAPI || h.HelperConnected == nil || !*h.HelperConnected {
		t.Fatalf("expected PrivateAPI=true and HelperConnected=true, got %+v", h)
	}
	if !h.WSConnected || h.ReconnectCount != 2 || h.LastEventAt.IsZero() || h.ServerInfoErr != "" {
		t.Fatalf("unexpected websocket/health state: %+v", h)
	}

	// Simulate Private API helper detached from Messages.app
	mode.Store(1)
	h2 := bb.GetHealth()
	if !h2.PrivateAPI || h2.HelperConnected == nil || *h2.HelperConnected {
		t.Fatalf("expected PrivateAPI=true and HelperConnected=false, got %+v", h2)
	}

	// Simulate transient server/info outage: ServerInfoErr populated, cached info preserved
	mode.Store(2)
	h3 := bb.GetHealth()
	if h3.ServerInfoErr == "" || h3.ServerVersion != "1.9.7" {
		t.Fatalf("expected ServerInfoErr with cached version preserved, got %+v", h3)
	}
}

func TestReconnectCatchUpSync(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	var connCount atomic.Int32
	var seenAttachmentDownloads atomic.Int32
	var missedAttachmentDownloads atomic.Int32

	nowMs := time.Now().UnixMilli()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			helperTrue := true
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data:   ServerInfo{PrivateAPI: true, HelperConnected: &helperTrue, ServerVersion: "1.9.7"},
			})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/api/v1/chat/query":
			_ = json.NewEncoder(w).Encode(ChatQueryResponse{
				Status: 200,
				Data: []Chat{
					{GUID: "iMessage;-;+15551111111", LastMessage: &Message{GUID: "msg-missed-2", DateCreated: nowMs}},
					{GUID: "any;-;+15552222222", LastMessage: &Message{GUID: "msg-newchat-1", DateCreated: nowMs}},
				},
				Metadata: PageMetadata{Total: 2, Limit: 1000, Offset: 0, Count: 2},
			})
		case "/api/v1/chat/iMessage;-;+15551111111/message":
			// Returned in DESC order (newest first), as BlueBubbles does.
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status: 200,
				Data: []Message{
					{
						GUID:        "msg-missed-2",
						DateCreated: nowMs - 1000,
						Text:        "missed while offline",
						Handle:      Handle{Address: "+15551111111", Service: "iMessage"},
						Attachments: []Attachment{{GUID: "att-missed", TransferName: "doc.txt", MimeType: "text/plain"}},
					},
					{
						GUID:        "msg-seen-edited",
						DateCreated: nowMs - 2000,
						DateEdited:  nowMs - 500,
						Text:        "edited while offline",
						Handle:      Handle{Address: "+15551111111", Service: "iMessage"},
					},
					{
						GUID:        "msg-already-seen",
						DateCreated: nowMs - 3000,
						Text:        "already bridged",
						Handle:      Handle{Address: "+15551111111", Service: "iMessage"},
						Attachments: []Attachment{{GUID: "att-seen", TransferName: "old.jpg", MimeType: "image/jpeg"}},
					},
				},
				Metadata: PageMetadata{Total: 3, Limit: 100, Offset: 0, Count: 3},
			})
		case "/api/v1/chat/any;-;+15552222222/message":
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status: 200,
				Data: []Message{
					{
						GUID:        "msg-newchat-1",
						DateCreated: nowMs - 500,
						Text:        "hello from rcs/any chat",
						Handle:      Handle{Address: "+15552222222", Service: "RCS"},
					},
				},
				Metadata: PageMetadata{Total: 1, Limit: 100, Offset: 0, Count: 1},
			})
		case "/api/v1/attachment/att-seen":
			seenAttachmentDownloads.Add(1)
			http.NotFound(w, r)
		case "/api/v1/attachment/att-missed":
			missedAttachmentDownloads.Add(1)
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-missed", TransferName: "doc.txt", MimeType: "text/plain"},
			})
		case "/api/v1/attachment/att-missed/download":
			_, _ = w.Write([]byte("missed-bytes"))
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_, _, _ = ws.ReadMessage()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40`))
			if connCount.Add(1) == 1 {
				time.Sleep(20 * time.Millisecond)
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`41`))
				return
			}
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, fb := newTestConnector(t, srv.URL)
	fb.messagesSince = map[string][]string{
		"iMessage;-;+15551111111": {"msg-already-seen", "msg-seen-edited"},
	}
	bb.reconnectBaseDelay = 15 * time.Millisecond
	bb.reconnectMaxDelay = 30 * time.Millisecond
	bb.catchUpOverlap = 5 * time.Minute

	ready := make(chan struct{})
	if err := bb.Start(func() { close(ready) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	defer bb.Stop()
	<-ready

	got := make(map[string]*imessage.Message)
	var order []string
	deadline := time.After(3 * time.Second)
	for len(got) < 3 {
		select {
		case msg := <-bb.MessageChan():
			got[msg.GUID] = msg
			order = append(order, msg.GUID)
			for _, att := range msg.Attachments {
				if att != nil && att.PathOnDisk != "" {
					defer os.Remove(att.PathOnDisk)
				}
			}
		case <-deadline:
			t.Fatalf("timed out waiting for catch-up messages, got=%v", order)
		}
	}

	if _, sawDup := got["msg-already-seen"]; sawDup {
		t.Fatal("already-seen message should have been skipped during catch-up")
	}
	if seenAttachmentDownloads.Load() != 0 {
		t.Fatalf("expected 0 attachment downloads for already-seen message, got %d", seenAttachmentDownloads.Load())
	}
	if missedAttachmentDownloads.Load() != 1 {
		t.Fatalf("expected 1 attachment download for missed message, got %d", missedAttachmentDownloads.Load())
	}

	missed := got["msg-missed-2"]
	if missed == nil || missed.ChatGUID != "iMessage;-;+15551111111" || len(missed.Attachments) != 1 || !missed.Attachments[0].IsTemp {
		t.Fatalf("unexpected missed message: %+v", missed)
	}
	edited := got["msg-seen-edited"]
	if edited == nil || !edited.IsEdited || edited.Text != "edited while offline" {
		t.Fatalf("expected missed edit to be replayed, got %+v", edited)
	}
	newChatMsg := got["msg-newchat-1"]
	if newChatMsg == nil || newChatMsg.ChatGUID != "any;-;+15552222222" || newChatMsg.Service != "RCS" {
		t.Fatalf("unexpected new-chat catch-up message: %+v", newChatMsg)
	}

	// Verify chronological order within the first chat (msg-seen-edited before msg-missed-2)
	if order[0] != "msg-seen-edited" || order[1] != "msg-missed-2" {
		t.Fatalf("expected chronological order [msg-seen-edited, msg-missed-2, ...], got %v", order)
	}

	// Wait briefly for health stats update
	waitDeadline := time.Now().Add(time.Second)
	for time.Now().Before(waitDeadline) {
		h := bb.GetHealth()
		if !h.LastCatchUpAt.IsZero() && h.LastCatchUpChats == 2 && h.LastCatchUpMsgs == 3 && h.LastCatchUpErr == "" {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("expected catch-up health telemetry to record 2 chats / 3 msgs, got %+v", bb.GetHealth())
}

func TestBackfillQueriesIncludeChatAndFallback(t *testing.T) {
	var withParam string
	var pageCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/chat/iMessage;-;+15551234567/message" {
			withParam = r.URL.Query().Get("with")
			call := pageCalls.Add(1)
			if call == 1 {
				// Intentionally omit `chats` on returned messages to verify chatID fallback,
				// and return Total > Count with Limit=0 to verify pagination loop guard.
				_ = json.NewEncoder(w).Encode(MessageQueryResponse{
					Status: 200,
					Data: []Message{
						{GUID: "m-2", DateCreated: 1700000002000, Text: "second", Handle: Handle{Address: "+15551234567", Service: "iMessage"}},
						{GUID: "m-1", DateCreated: 1700000001000, Text: "first", Handle: Handle{Address: "+15551234567", Service: "iMessage"}},
					},
					Metadata: PageMetadata{Total: 10, Limit: 0, Offset: 0, Count: 2},
				})
				return
			}
			t.Errorf("unexpected extra pagination call #%d when Limit=0", call)
			http.Error(w, "infinite pagination", http.StatusInternalServerError)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	msgs, err := bb.GetMessagesWithLimit("iMessage;-;+15551234567", 50, "bf-1")
	if err != nil {
		t.Fatalf("GetMessagesWithLimit failed: %v", err)
	}
	if !strings.Contains(","+withParam+",", ",chat,") {
		t.Fatalf("expected 'chat' in with query param, got %q", withParam)
	}
	if len(msgs) != 2 || msgs[0].GUID != "m-1" || msgs[1].GUID != "m-2" || msgs[0].ChatGUID != "iMessage;-;+15551234567" {
		t.Fatalf("unexpected backfilled messages: %+v", msgs)
	}

	// Verify pagination guard on GetMessagesSinceDate when server returns Limit=0
	pageCalls.Store(0)
	msgs2, err := bb.GetMessagesSinceDate("iMessage;-;+15551234567", time.UnixMilli(1700000000000), "bf-2")
	if err != nil || len(msgs2) != 2 {
		t.Fatalf("GetMessagesSinceDate failed: msgs=%d err=%v", len(msgs2), err)
	}
}

func TestSequoiaAnyChatResolution(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/handle/+15551112222":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551112222", Service: "iMessage"},
			})
		case "/api/v1/chat/any;-;+15551112222":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data:   &Chat{GUID: "any;-;+15551112222"},
			})
		case "/api/v1/handle/+15553334444":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15553334444", Service: "RCS"},
			})
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"status":404,"message":"not found"}`))
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Existing Sequoia any;-; chat is reused
	gotAny, err := bb.ResolveIdentifier("+15551112222")
	if err != nil || gotAny != "any;-;+15551112222" {
		t.Fatalf("expected any;-;+15551112222, got %q (err=%v)", gotAny, err)
	}

	// No any;-; chat -> falls back to handle's reported RCS service
	gotRCS, err := bb.ResolveIdentifier("+15553334444")
	if err != nil || gotRCS != "RCS;-;+15553334444" {
		t.Fatalf("expected RCS;-;+15553334444, got %q (err=%v)", gotRCS, err)
	}
}

func TestGroupAdminAPIAndRenameEchoSuppression(t *testing.T) {
	var (
		mu             sync.Mutex
		gotRename      UpdateChatRequest
		gotAdded       ChatParticipantRequest
		gotRemoved     ChatParticipantRequest
		gotIconName    string
		gotIconDeleted bool
		gotLeft        bool
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPut && r.URL.Path == "/api/v1/chat/iMessage;+;chat123":
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&gotRename)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/chat/iMessage;+;chat123/participant/add":
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&gotAdded)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/chat/iMessage;+;chat123/participant/remove":
			mu.Lock()
			_ = json.NewDecoder(r.Body).Decode(&gotRemoved)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/chat/iMessage;+;chat123/icon":
			_ = r.ParseMultipartForm(10 << 20)
			_, fh, err := r.FormFile("icon")
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			mu.Lock()
			gotIconName = fh.Filename
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		case r.Method == http.MethodDelete && r.URL.Path == "/api/v1/chat/iMessage;+;chat123/icon":
			mu.Lock()
			gotIconDeleted = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		case r.Method == http.MethodPost && r.URL.Path == "/api/v1/chat/iMessage;+;chat123/leave":
			mu.Lock()
			gotLeft = true
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(GenericResponse{Status: 200, Message: "ok"})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Without Private API -> ErrUnsupported
	bb.usingPrivateAPI.Store(false)
	if bb.Capabilities().GroupAdmin {
		t.Fatal("expected GroupAdmin capability to be false without Private API")
	}
	if err := bb.SetGroupName("iMessage;+;chat123", "New Name"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported without Private API, got %v", err)
	}

	bb.usingPrivateAPI.Store(true)
	if !bb.Capabilities().GroupAdmin {
		t.Fatal("expected GroupAdmin capability to be true with Private API")
	}

	// Rejects DMs and SMS groups
	if err := bb.SetGroupName("iMessage;-;+15551234567", "DM"); err == nil {
		t.Fatal("expected error renaming a DM")
	}
	if err := bb.SetGroupName("SMS;+;chat123", "SMS Group"); err == nil {
		t.Fatal("expected error renaming an SMS group")
	}

	// Rename + echo suppression
	if err := bb.SetGroupName("iMessage;+;chat123", "Weekend Trip"); err != nil {
		t.Fatalf("SetGroupName failed: %v", err)
	}
	if gotRename.DisplayName != "Weekend Trip" {
		t.Fatalf("unexpected rename payload: %+v", gotRename)
	}
	renameEcho := json.RawMessage(`{"guid":"rn-1","itemType":2,"groupTitle":"Weekend Trip","dateCreated":1700000000000,"chats":[{"guid":"iMessage;+;chat123"}]}`)
	if err := bb.handleNewMessage(renameEcho); err != nil {
		t.Fatalf("handleNewMessage rename echo failed: %v", err)
	}
	select {
	case msg := <-bb.MessageChan():
		t.Fatalf("expected Matrix-initiated group rename echo to be suppressed, got %+v", msg)
	default:
	}

	// Another rename from iMessage should still come through
	remoteRename := json.RawMessage(`{"guid":"rn-2","itemType":2,"groupTitle":"Beach Trip","dateCreated":1700000001000,"chats":[{"guid":"iMessage;+;chat123"}]}`)
	if err := bb.handleNewMessage(remoteRename); err != nil {
		t.Fatalf("handleNewMessage remote rename failed: %v", err)
	}
	select {
	case msg := <-bb.MessageChan():
		if msg.ItemType != imessage.ItemTypeName || msg.NewGroupName != "Beach Trip" {
			t.Fatalf("unexpected remote rename message: %+v", msg)
		}
	default:
		t.Fatal("expected remote group rename to reach MessageChan")
	}

	// Add / Remove participant (including address normalization)
	if err := bb.AddGroupParticipant("iMessage;+;chat123", "(555) 222-3333"); err != nil {
		t.Fatalf("AddGroupParticipant failed: %v", err)
	}
	if gotAdded.Address != "+5552223333" {
		t.Fatalf("unexpected added address: %+v", gotAdded)
	}
	if err := bb.RemoveGroupParticipant("iMessage;+;chat123", "iMessage;-;alice@example.com"); err != nil {
		t.Fatalf("RemoveGroupParticipant failed: %v", err)
	}
	if gotRemoved.Address != "alice@example.com" {
		t.Fatalf("unexpected removed address: %+v", gotRemoved)
	}

	// Set / Remove group avatar and LeaveGroup
	if err := bb.SetGroupAvatar("iMessage;+;chat123", "group.png", []byte("png-data")); err != nil {
		t.Fatalf("SetGroupAvatar failed: %v", err)
	}
	if gotIconName != "group.png" {
		t.Fatalf("expected group.png icon upload, got %q", gotIconName)
	}
	if err := bb.RemoveGroupAvatar("iMessage;+;chat123"); err != nil {
		t.Fatalf("RemoveGroupAvatar failed: %v", err)
	}
	if !gotIconDeleted {
		t.Fatal("expected group icon DELETE call")
	}
	if err := bb.LeaveGroup("iMessage;+;chat123"); err != nil {
		t.Fatalf("LeaveGroup failed: %v", err)
	}
	if !gotLeft {
		t.Fatal("expected group leave POST call")
	}
}

func TestReconnectCatchUpRecoversPreWindowRetraction(t *testing.T) {
	now := time.Now()
	since := now.Add(-1 * time.Minute)
	twoHoursAgoMs := now.Add(-2 * time.Hour).UnixMilli()
	tenMinsAgoMs := now.Add(-10 * time.Minute).UnixMilli()
	retractedDuringDisconnectMs := now.Add(-15 * time.Second).UnixMilli()

	var attachmentCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/chat/query":
			_ = json.NewEncoder(w).Encode(ChatQueryResponse{
				Status: 200,
				Data: []Chat{
					{
						// Quiet chat whose last message was created 2 hours ago, then retracted during disconnect.
						GUID: "iMessage;-;+15551000001",
						LastMessage: &Message{
							GUID:          "old-retracted-last",
							DateCreated:   twoHoursAgoMs,
							DateRetracted: retractedDuringDisconnectMs,
							Handle:        Handle{Address: "+15551000001", Service: "iMessage"},
							Attachments:   []Attachment{{GUID: "att-old", TransferName: "pic.jpg", MimeType: "image/jpeg"}},
						},
					},
					{
						// Chat with a message created 10m ago (pre-window, within 20m lookback) retracted during disconnect.
						GUID: "iMessage;-;+15551000002",
						LastMessage: &Message{
							GUID:        "recent-normal",
							DateCreated: tenMinsAgoMs + 5000,
							Text:        "still here",
							Handle:      Handle{Address: "+15551000002", Service: "iMessage"},
						},
					},
				},
				Metadata: PageMetadata{Total: 2, Limit: 1000, Offset: 0, Count: 2},
			})
		case "/api/v1/chat/iMessage;-;+15551000001/message":
			// Query uses 20m lookback, so the 2-hour-old message is not returned here;
			// catch-up must still discover it via chat.LastMessage.
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status:   200,
				Data:     []Message{},
				Metadata: PageMetadata{Total: 0, Limit: 100, Offset: 0, Count: 0},
			})
		case "/api/v1/chat/iMessage;-;+15551000002/message":
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status: 200,
				Data: []Message{
					{
						GUID:        "recent-normal",
						DateCreated: tenMinsAgoMs + 5000,
						Text:        "still here",
						Handle:      Handle{Address: "+15551000002", Service: "iMessage"},
					},
					{
						GUID:          "prewindow-retracted-earlier",
						DateCreated:   tenMinsAgoMs,
						DateRetracted: retractedDuringDisconnectMs,
						Handle:        Handle{Address: "+15551000002", Service: "iMessage"},
					},
				},
				Metadata: PageMetadata{Total: 2, Limit: 100, Offset: 0, Count: 2},
			})
		default:
			if strings.HasPrefix(r.URL.Path, "/api/v1/attachment/") {
				attachmentCalls.Add(1)
			}
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.runReconnectCatchUp(since)

	got := make(map[string]*imessage.Message)
	for {
		select {
		case msg := <-bb.MessageChan():
			got[msg.GUID] = msg
		default:
			goto done
		}
	}
done:
	if len(got) != 2 {
		t.Fatalf("expected exactly 2 pre-window retractions (and no untouched old messages), got %d: %+v", len(got), got)
	}
	if m1 := got["old-retracted-last"]; m1 == nil || !m1.IsRetracted || m1.ChatGUID != "iMessage;-;+15551000001" {
		t.Fatalf("expected 2h-old quiet-chat retraction to be recovered, got %+v", m1)
	}
	if m2 := got["prewindow-retracted-earlier"]; m2 == nil || !m2.IsRetracted || m2.ChatGUID != "iMessage;-;+15551000002" {
		t.Fatalf("expected 10m-old pre-window retraction to be recovered, got %+v", m2)
	}
	if attachmentCalls.Load() != 0 {
		t.Fatalf("expected 0 attachment downloads for retracted messages, got %d", attachmentCalls.Load())
	}
}

func TestCreateGroupPreservesSMSServiceThroughAnyChat(t *testing.T) {
	var (
		mu        sync.Mutex
		gotCreate []CreateChatRequest
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/handle/+15551111111":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551111111", Service: "SMS"},
			})
		case "/api/v1/chat/any;-;+15551111111":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data:   &Chat{GUID: "any;-;+15551111111"},
			})
		case "/api/v1/handle/+15552222222":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15552222222", Service: "iMessage"},
			})
		case "/api/v1/handle/+15553333333":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15553333333", Service: "SMS"},
			})
		case "/api/v1/chat/new":
			var req CreateChatRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			gotCreate = append(gotCreate, req)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(CreateChatResponse{
				Status: 200,
				Data:   Chat{GUID: "SMS;+;chat777", GroupID: "grp-777"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)

	// ResolveIdentifier returns any;-;+15551111111 for the SMS participant because the any chat exists.
	g1, err := bb.ResolveIdentifier("+15551111111")
	if err != nil || g1 != "any;-;+15551111111" {
		t.Fatalf("expected any;-;+15551111111, got %q (err=%v)", g1, err)
	}
	g2, err := bb.ResolveIdentifier("+15552222222")
	if err != nil || g2 != "iMessage;-;+15552222222" {
		t.Fatalf("expected iMessage;-;+15552222222, got %q (err=%v)", g2, err)
	}

	// CreateGroupWithMessage must still submit service="SMS" using the preserved resolved service.
	if _, err := bb.CreateGroupWithMessage([]string{g1, g2}, "Hello mixed group"); err != nil {
		t.Fatalf("CreateGroupWithMessage failed: %v", err)
	}
	if len(gotCreate) != 1 || gotCreate[0].Service != "SMS" {
		t.Fatalf("expected outbound CreateChatRequest.Service='SMS', got %+v", gotCreate)
	}

	// Also verify direct any;-; participant (without prior ResolveIdentifier) probes handle service.
	if _, err := bb.CreateGroupWithMessage([]string{"any;-;+15553333333", g2}, "Hello direct any"); err != nil {
		t.Fatalf("CreateGroupWithMessage direct any failed: %v", err)
	}
	if len(gotCreate) != 2 || gotCreate[1].Service != "SMS" {
		t.Fatalf("expected direct any;-; SMS participant to yield service='SMS', got %+v", gotCreate)
	}
}

func TestEditedMessagePersistsAcrossRestartAndPreservesReceipts(t *testing.T) {
	var attachmentCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/v1/attachment/") {
			attachmentCalls.Add(1)
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	// Shared bridge with persistent KV store (caption_in_message=false -> caption-only edits skip media download)
	fb := newFakeBridge(srv.URL, "secret-pw")
	api1, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb1 := api1.(*blueBubbles)

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	edit1TS := baseMs + 5000
	read1TS := baseMs + 10000
	edit2TS := baseMs + 20000
	delivered2TS := baseMs + 21000
	retractTS := baseMs + 30000

	initialEdit := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-persist-1",
		"isFromMe": true,
		"text": "edited once",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"attachments": [{"guid": "att-1", "transferName": "pic.jpg", "mimeType": "image/jpeg"}]
	}`, baseMs, edit1TS))
	if err := bb1.handleMessageUpdated(initialEdit); err != nil {
		t.Fatalf("bb1.handleMessageUpdated failed: %v", err)
	}
	select {
	case msg := <-bb1.MessageChan():
		if msg.GUID != "msg-persist-1" || !msg.IsEdited {
			t.Fatalf("unexpected initial edit: %+v", msg)
		}
	default:
		t.Fatal("expected initial edit on bb1.MessageChan")
	}
	// Caption-only edit (caption_in_message=false) should not download attachments
	if attachmentCalls.Load() != 0 {
		t.Fatalf("expected 0 attachment downloads on caption-only edit, got %d", attachmentCalls.Load())
	}

	// Simulate crash/restart BETWEEN enqueue and Matrix delivery (SendMessageBridgeResult never called on bb1):
	// edit MUST NOT be persisted yet and MUST remain retryable after restart.
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-persist-1"); gotKV != "" {
		t.Fatalf("expected edit timestamp not to be persisted before Matrix confirms delivery, got %q", gotKV)
	}
	api2, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb2 := api2.(*blueBubbles)
	if err := bb2.handleMessageUpdated(initialEdit); err != nil {
		t.Fatalf("bb2.handleMessageUpdated retry after crash failed: %v", err)
	}
	select {
	case retry := <-bb2.MessageChan():
		if retry.GUID != "msg-persist-1" || retry.Text != "edited once" {
			t.Fatalf("unexpected retried edit after crash: %+v", retry)
		}
	default:
		t.Fatal("expected unconfirmed edit to be retried after restart")
	}

	// Failed Matrix send must clear inflight state so a subsequent retry still works even without restart.
	bb2.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-persist-1", "", false)
	if err := bb2.handleMessageUpdated(initialEdit); err != nil {
		t.Fatalf("bb2.handleMessageUpdated retry after failure failed: %v", err)
	}
	select {
	case <-bb2.MessageChan():
	default:
		t.Fatal("expected failed edit to remain retryable")
	}

	// Once Matrix confirms delivery, the edit timestamp is persisted.
	bb2.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-persist-1", "$evt1", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-persist-1"); gotKV != strconv.FormatInt(edit1TS, 10) {
		t.Fatalf("expected persisted edit timestamp %d, got %q", edit1TS, gotKV)
	}

	// Simulate bridge restart AFTER Matrix delivery: brand new blueBubbles instance with empty in-memory map.
	api3, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb3 := api3.(*blueBubbles)

	// Same dateEdited arrives after restart with dateRead and an attachment:
	// must NOT re-emit duplicate edit, must NOT download attachments, and MUST emit read receipt.
	postRestartRead := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-persist-1",
		"isFromMe": true,
		"text": "edited once",
		"dateCreated": %d,
		"dateEdited": %d,
		"dateRead": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"attachments": [{"guid": "att-1", "transferName": "pic.jpg", "mimeType": "image/jpeg"}]
	}`, baseMs, edit1TS, read1TS))
	if err := bb3.handleMessageUpdated(postRestartRead); err != nil {
		t.Fatalf("bb3.handleMessageUpdated failed: %v", err)
	}
	select {
	case dup := <-bb3.MessageChan():
		t.Fatalf("expected persisted edit to suppress duplicate after restart, got %+v", dup)
	default:
	}
	if attachmentCalls.Load() != 0 {
		t.Fatalf("expected 0 attachment downloads on suppressed edit after restart, got %d", attachmentCalls.Load())
	}
	select {
	case rr := <-bb3.ReadReceiptChan():
		if rr.ReadUpTo != "msg-persist-1" {
			t.Fatalf("unexpected read receipt: %+v", rr)
		}
	default:
		t.Fatal("expected read receipt to still be forwarded after restart")
	}

	// A genuinely newer edit that ALSO carries dateDelivered must forward BOTH the edit AND delivered status.
	newerEditWithDelivered := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-persist-1",
		"isFromMe": true,
		"text": "edited twice",
		"dateCreated": %d,
		"dateEdited": %d,
		"dateDelivered": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}]
	}`, baseMs, edit2TS, delivered2TS))
	if err := bb3.handleMessageUpdated(newerEditWithDelivered); err != nil {
		t.Fatalf("bb3.handleMessageUpdated newer edit failed: %v", err)
	}
	select {
	case edited := <-bb3.MessageChan():
		if edited.Text != "edited twice" {
			t.Fatalf("unexpected newer edit: %+v", edited)
		}
	default:
		t.Fatal("expected newer edit to reach MessageChan")
	}
	select {
	case st := <-bb3.MessageStatusChan():
		if st.GUID != "msg-persist-1" || st.Status != "delivered" {
			t.Fatalf("unexpected delivery status: %+v", st)
		}
	default:
		t.Fatal("expected delivered status to also be forwarded alongside new edit")
	}
	bb3.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-persist-1", "$evt2", true)

	// Confirming a retraction cleans up the persisted bb_edit:<guid> KV row.
	retractUpdate := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-persist-1",
		"isFromMe": true,
		"dateCreated": %d,
		"dateEdited": %d,
		"dateRetracted": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}]
	}`, baseMs, edit2TS, retractTS))
	if err := bb3.handleMessageUpdated(retractUpdate); err != nil {
		t.Fatalf("bb3.handleMessageUpdated retract failed: %v", err)
	}
	<-bb3.MessageChan()
	bb3.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-persist-1", "$evt1", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-persist-1"); gotKV != "" {
		t.Fatalf("expected persisted edit KV row to be deleted on retraction, got %q", gotKV)
	}
}

func TestHealthAndAnyChatLookupDoNotBlockOnRequestLock(t *testing.T) {
	helperTrue := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data:   ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true, HelperConnected: &helperTrue},
			})
		case "/api/v1/chat/any;-;+15551112222":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data:   &Chat{GUID: "any;-;+15551112222"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Hold bbRequestLock to simulate an in-flight long media upload.
	bb.bbRequestLock.Lock()
	defer bb.bbRequestLock.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		h := bb.GetHealth()
		if h.ServerVersion != "1.9.7" || h.ServerInfoErr != "" {
			t.Errorf("unexpected health while request lock held: %+v", h)
		}
		if got := bb.lookupExistingAnyChat("+15551112222"); got != "any;-;+15551112222" {
			t.Errorf("unexpected lookupExistingAnyChat while request lock held: %q", got)
		}
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatal("GetHealth or lookupExistingAnyChat blocked on bbRequestLock")
	}
}

func TestQueryChatsPaginationGuardAndFullPreLookbackFetch(t *testing.T) {
	now := time.Now()
	since := now.Add(-1 * time.Minute)
	twoHoursAgoMs := now.Add(-2 * time.Hour).UnixMilli()
	editedNowMs := now.Add(-10 * time.Second).UnixMilli()

	var chatQueryCalls atomic.Int32
	var fullMsgFetched atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/chat/query":
			if chatQueryCalls.Add(1) > 1 {
				t.Error("queryChats should not paginate infinitely when Limit=0")
				http.Error(w, "loop", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(ChatQueryResponse{
				Status: 200,
				Data: []Chat{
					{
						GUID: "iMessage;-;+15554445555",
						// Deliberately omit Handle on LastMessage to confirm full message lookup runs.
						LastMessage: &Message{
							GUID:        "old-edited-last",
							DateCreated: twoHoursAgoMs,
							DateEdited:  editedNowMs,
							Text:        "partial",
						},
					},
				},
				Metadata: PageMetadata{Total: 50, Limit: 0, Offset: 0, Count: 1},
			})
		case "/api/v1/chat/iMessage;-;+15554445555/message":
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status:   200,
				Data:     []Message{},
				Metadata: PageMetadata{Total: 0, Limit: 100, Offset: 0, Count: 0},
			})
		case "/api/v1/message/old-edited-last":
			fullMsgFetched.Store(true)
			_ = json.NewEncoder(w).Encode(MessageResponse{
				Status: 200,
				Data: Message{
					GUID:        "old-edited-last",
					DateCreated: twoHoursAgoMs,
					DateEdited:  editedNowMs,
					Text:        "full edited text",
					Handle:      Handle{Address: "+15554445555", Service: "iMessage"},
					Chats:       []Chat{{GUID: "iMessage;-;+15554445555"}},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.runReconnectCatchUp(since)

	if !fullMsgFetched.Load() {
		t.Fatal("expected catch-up to fetch full message details for pre-lookback edited LastMessage")
	}
	select {
	case msg := <-bb.MessageChan():
		if msg.GUID != "old-edited-last" || msg.Text != "full edited text" || msg.Sender.LocalID != "+15554445555" {
			t.Fatalf("unexpected hydrated pre-lookback edited message: %+v", msg)
		}
	default:
		t.Fatal("expected hydrated pre-lookback edit on MessageChan")
	}
}

func TestAckingEditADoesNotPersistQueuedEditB(t *testing.T) {
	fb := newFakeBridge("http://localhost:1234", "secret-pw")
	api1, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb1 := api1.(*blueBubbles)

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	editATS := baseMs + 10000
	editBTS := baseMs + 20000
	editA := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-ab",
		"isFromMe": true,
		"text": "edit A",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}]
	}`, baseMs, editATS))
	editB := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-ab",
		"isFromMe": true,
		"text": "edit B",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}]
	}`, baseMs, editBTS))

	// Enqueue both edit A and edit B before either is acknowledged by Matrix.
	if err := bb1.handleMessageUpdated(editA); err != nil {
		t.Fatalf("handleMessageUpdated A failed: %v", err)
	}
	if err := bb1.handleMessageUpdated(editB); err != nil {
		t.Fatalf("handleMessageUpdated B failed: %v", err)
	}
	msgA := <-bb1.MessageChan()
	msgB := <-bb1.MessageChan()
	if msgA.Text != "edit A" || msgB.Text != "edit B" {
		t.Fatalf("unexpected queued edits: A=%+v B=%+v", msgA, msgB)
	}

	// Acknowledge ONLY edit A. Edit B is still unacknowledged when the bridge restarts.
	bb1.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-ab", "$evtA", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-ab"); gotKV != strconv.FormatInt(editATS, 10) {
		t.Fatalf("expected only edit A timestamp (%d) persisted, got %q", editATS, gotKV)
	}

	// Simulate restart: edit A must be suppressed, while edit B MUST remain retryable.
	api2, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb2 := api2.(*blueBubbles)

	if err := bb2.handleMessageUpdated(editA); err != nil {
		t.Fatalf("bb2 handleMessageUpdated A failed: %v", err)
	}
	select {
	case dup := <-bb2.MessageChan():
		t.Fatalf("expected already-acked edit A to be suppressed after restart, got %+v", dup)
	default:
	}

	if err := bb2.handleMessageUpdated(editB); err != nil {
		t.Fatalf("bb2 handleMessageUpdated B failed: %v", err)
	}
	select {
	case retried := <-bb2.MessageChan():
		if retried.Text != "edit B" {
			t.Fatalf("unexpected retried edit B: %+v", retried)
		}
	default:
		t.Fatal("expected unacknowledged edit B to remain retryable after restart")
	}
}

func TestCustomEmojiTapbacksConfigAndServerVersionHelper(t *testing.T) {
	var gotReactions []SendReactionRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data:   ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true},
			})
		case "/api/v1/message/react":
			var req SendReactionRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			gotReactions = append(gotReactions, req)
			_ = json.NewEncoder(w).Encode(SendReactionResponse{
				Status: 200,
				Data:   Message{GUID: "react-1", DateCreated: 1700000000000},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Default config: gated off even after applyServerInfo with Private API enabled.
	bbDefault, _ := newTestConnector(t, srv.URL)
	bbDefault.refreshPrivateAPI()
	if bbDefault.Capabilities().SendCustomEmojiTapbacks {
		t.Fatal("expected SendCustomEmojiTapbacks to stay false by default after applyServerInfo")
	}

	// Explicit config opt-in: enabled when Private API is true, disabled when Private API is false.
	fb := newFakeBridge(srv.URL, "secret-pw")
	fb.cfg.BlueBubblesCustomEmojiReactions = true
	apiOptIn, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bbOptIn := apiOptIn.(*blueBubbles)
	if bbOptIn.Capabilities().SendCustomEmojiTapbacks {
		t.Fatal("expected SendCustomEmojiTapbacks to require Private API even when opted in")
	}
	bbOptIn.refreshPrivateAPI()
	if !bbOptIn.Capabilities().SendCustomEmojiTapbacks {
		t.Fatal("expected SendCustomEmojiTapbacks to be true when opted in and Private API is active")
	}
	if _, err := bbOptIn.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 0, "🎉", false); err != nil {
		t.Fatalf("SendCustomEmojiTapback failed: %v", err)
	}
	if len(gotReactions) != 1 || gotReactions[0].Reaction != "🎉" {
		t.Fatalf("unexpected custom emoji reaction request: %+v", gotReactions)
	}

	// Verify SemVer 2.0.0 comparison helper behavior (including prerelease precedence)
	// for future server_version auto-detection.
	if serverVersionAtLeast("1.9.7", "") {
		t.Fatal("empty minVersion must always return false")
	}
	if serverVersionAtLeast("v1.10.0-beta.1", "1.10.0") {
		t.Fatal("expected prerelease v1.10.0-beta.1 < stable 1.10.0")
	}
	if !serverVersionAtLeast("1.10.0", "1.10.0-beta.1") {
		t.Fatal("expected stable 1.10.0 >= prerelease 1.10.0-beta.1")
	}
	if !serverVersionAtLeast("v1.10.0-beta.2", "1.10.0-beta.1") {
		t.Fatal("expected v1.10.0-beta.2 >= 1.10.0-beta.1")
	}
	if !serverVersionAtLeast("v1.10.0-beta.10", "1.10.0-beta.2") {
		t.Fatal("expected numeric prerelease identifier 10 > 2")
	}
	if !serverVersionAtLeast("v1.10.1-beta.1", "1.10.0") {
		t.Fatal("expected v1.10.1-beta.1 >= 1.10.0")
	}
	if !serverVersionAtLeast("2.0", "1.10.5") {
		t.Fatal("expected 2.0 >= 1.10.5")
	}
	if serverVersionAtLeast("1.9.9", "1.10.0") {
		t.Fatal("expected 1.9.9 < 1.10.0")
	}
	if serverVersionAtLeast("invalid", "1.0.0") {
		t.Fatal("expected invalid version to return false")
	}
}

func TestReconnectCatchUpEarlyStopBoundsChatPagination(t *testing.T) {
	now := time.Now()
	since := now.Add(-2 * time.Minute)
	editLookback := since.Add(-defaultEditRetractLookback)

	var pagesRequested []int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/chat/query" {
			http.NotFound(w, r)
			return
		}
		var req ChatQueryRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		pagesRequested = append(pagesRequested, req.Offset)

		switch req.Offset {
		case 0:
			// Page 1: active recent chat + quiet chat 1h ago (both within 24h scan window -> fetch page 2)
			_ = json.NewEncoder(w).Encode(ChatQueryResponse{
				Status: 200,
				Data: []Chat{
					{
						GUID:        "iMessage;-;+15550000001",
						LastMessage: &Message{GUID: "m-recent", DateCreated: now.Add(-30 * time.Second).UnixMilli()},
					},
					{
						GUID:        "iMessage;-;+15550000002",
						LastMessage: &Message{GUID: "m-quiet-untouched", DateCreated: now.Add(-1 * time.Hour).UnixMilli()},
					},
				},
				Metadata: PageMetadata{Total: 6, Limit: 2, Offset: 0, Count: 2},
			})
		case 2:
			// Page 2: quiet chat created 2h ago whose LastMessage was retracted during disconnect,
			// followed by an old chat created 48h ago (past 24h scan window -> early stop!).
			_ = json.NewEncoder(w).Encode(ChatQueryResponse{
				Status: 200,
				Data: []Chat{
					{
						GUID: "iMessage;-;+15550000003",
						LastMessage: &Message{
							GUID:          "m-2h-retracted",
							DateCreated:   now.Add(-2 * time.Hour).UnixMilli(),
							DateRetracted: now.Add(-10 * time.Second).UnixMilli(),
						},
					},
					{
						GUID:        "iMessage;-;+15550000004",
						LastMessage: &Message{GUID: "m-48h-old", DateCreated: now.Add(-48 * time.Hour).UnixMilli()},
					},
				},
				Metadata: PageMetadata{Total: 6, Limit: 2, Offset: 2, Count: 2},
			})
		default:
			t.Errorf("early stop failed: requested historical chat page at offset=%d", req.Offset)
			http.Error(w, "should have stopped paginating", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	active, err := bb.getChatsWithActivityAfter(since, editLookback)
	if err != nil {
		t.Fatalf("getChatsWithActivityAfter failed: %v", err)
	}
	if len(pagesRequested) != 2 || pagesRequested[0] != 0 || pagesRequested[1] != 2 {
		t.Fatalf("expected exactly 2 chat pages [0, 2], got %v", pagesRequested)
	}
	if len(active) != 2 {
		t.Fatalf("expected 2 active chats (recent + 2h-old retracted quiet chat), got %d: %+v", len(active), active)
	}
	if active[0].GUID != "iMessage;-;+15550000001" || active[1].GUID != "iMessage;-;+15550000003" {
		t.Fatalf("unexpected active chats: %+v", active)
	}
}

func TestEditKVCleanupPrunesExpiredEntries(t *testing.T) {
	fb := newFakeBridge("http://localhost:1234", "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatal(err)
	}
	bb := api.(*blueBubbles)
	bb.editKVTTL = 7 * 24 * time.Hour
	bb.editKVCleanupInterval = 20 * time.Millisecond

	now := time.Now()
	expiredTS := now.Add(-10 * 24 * time.Hour).UnixMilli()
	freshTS := now.Add(-2 * 24 * time.Hour).UnixMilli()

	bb.markEdited("msg-expired", expiredTS)
	bb.markEdited("msg-fresh", freshTS)
	fb.SetKV("unrelated_key", strconv.FormatInt(expiredTS, 10))

	// Run cleanup loop briefly and verify both initial cleanup and clean shutdown on Stop().
	done := make(chan struct{})
	go func() {
		defer close(done)
		bb.editKVCleanupLoop()
	}()

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fb.GetKV(kvEditedPrefix+"msg-expired") == "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	if got := fb.GetKV(kvEditedPrefix + "msg-expired"); got != "" {
		t.Fatalf("expected expired bb_edit KV entry to be pruned, got %q", got)
	}
	if got := fb.GetKV(kvEditedPrefix + "msg-fresh"); got != strconv.FormatInt(freshTS, 10) {
		t.Fatalf("expected fresh bb_edit KV entry to remain, got %q", got)
	}
	if got := fb.GetKV("unrelated_key"); got != strconv.FormatInt(expiredTS, 10) {
		t.Fatalf("expected unrelated KV entry to remain untouched, got %q", got)
	}

	bb.editedLock.Lock()
	_, expiredInMem := bb.lastEdited["msg-expired"]
	freshInMemTS := bb.lastEdited["msg-fresh"]
	bb.editedLock.Unlock()
	if expiredInMem {
		t.Fatal("expected expired entry to also be pruned from in-memory lastEdited")
	}
	if freshInMemTS != freshTS {
		t.Fatalf("expected fresh in-memory lastEdited entry %d, got %d", freshTS, freshInMemTS)
	}

	// Verify periodic tick prunes an entry added after loop startup.
	bb.markEdited("msg-expired-later", expiredTS)
	deadline = time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if fb.GetKV(kvEditedPrefix+"msg-expired-later") == "" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if got := fb.GetKV(kvEditedPrefix + "msg-expired-later"); got != "" {
		t.Fatalf("expected periodic tick to prune msg-expired-later, got %q", got)
	}

	bb.Stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("editKVCleanupLoop did not exit cleanly on Stop()")
	}

	// After msg-expired's bb_edit: row was pruned, a later updated-message (e.g. a
	// read receipt) carrying that expired dateEdited must NOT re-bridge a duplicate
	// edit, while still forwarding the read receipt.
	lateRead := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-expired",
		"isFromMe": true,
		"text": "old edited text",
		"dateCreated": %d,
		"dateEdited": %d,
		"dateRead": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}]
	}`, expiredTS-1000, expiredTS, now.UnixMilli()))
	if err := bb.handleMessageUpdated(lateRead); err != nil {
		t.Fatalf("handleMessageUpdated for pruned edit failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected pruned edit older than TTL not to re-bridge, got %+v", dup)
	default:
	}
	select {
	case rr := <-bb.ReadReceiptChan():
		if rr.ReadUpTo != "msg-expired" {
			t.Fatalf("unexpected read receipt for pruned edit: %+v", rr)
		}
	default:
		t.Fatal("expected read receipt on pruned edited message to still be forwarded")
	}
}

func TestReconnectCatchUpRecoversEditDuring31DayDisconnect(t *testing.T) {
	now := time.Now()
	since := now.Add(-31 * 24 * time.Hour)
	editLookback := since.Add(-defaultEditRetractLookback)
	createdMs := since.Add(-5 * time.Minute).UnixMilli()
	editedMs := since.Add(1 * time.Minute).UnixMilli()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/chat/iMessage;-;+15558889999/message" {
			_ = json.NewEncoder(w).Encode(MessageQueryResponse{
				Status: 200,
				Data: []Message{
					{
						GUID:        "msg-31d-edit",
						DateCreated: createdMs,
						DateEdited:  editedMs,
						Text:        "edited during 31-day outage",
						Handle:      Handle{Address: "+15558889999", Service: "iMessage"},
						Chats:       []Chat{{GUID: "iMessage;-;+15558889999"}},
					},
				},
				Metadata: PageMetadata{Total: 1, Limit: 100, Offset: 0, Count: 1},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	chat := Chat{
		GUID: "iMessage;-;+15558889999",
		LastMessage: &Message{
			GUID:        "msg-31d-edit",
			DateCreated: createdMs,
			DateEdited:  editedMs,
			Text:        "edited during 31-day outage",
		},
	}

	enqueued, err := bb.catchUpChat(chat, since, editLookback)
	if err != nil {
		t.Fatalf("catchUpChat failed: %v", err)
	}
	if enqueued != 1 {
		t.Fatalf("expected 1 edit recovered during 31-day disconnect catch-up, got %d", enqueued)
	}
	select {
	case msg := <-bb.MessageChan():
		if msg.GUID != "msg-31d-edit" || !msg.IsEdited || msg.Text != "edited during 31-day outage" {
			t.Fatalf("unexpected recovered edit: %+v", msg)
		}
	default:
		t.Fatal("expected recovered 31-day disconnect edit on MessageChan")
	}

	// Unsolicited updated-message for a different 31-day-old edit MUST still be blocked by editKVTTL.
	unsolicitedOld := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-31d-unsolicited",
		"isFromMe": true,
		"text": "stale unsolicited edit",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15558889999"}]
	}`, createdMs, editedMs))
	if err := bb.handleMessageUpdated(unsolicitedOld); err != nil {
		t.Fatalf("handleMessageUpdated failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected unsolicited 31-day-old edit to be rejected by TTL guard, got %+v", dup)
	default:
	}
}

func TestSendReadReceiptUnsupportedWithoutPrivateAPI(t *testing.T) {
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(false)

	err := bb.SendReadReceipt("iMessage;-;+15551234567", "msg-1")
	if !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected errors.ErrUnsupported when Private API is disabled, got %v", err)
	}

	bb.readReceiptMu.Lock()
	queued := len(bb.readReceiptOrder)
	bb.readReceiptMu.Unlock()
	if queued != 0 {
		t.Fatalf("expected 0 queued read receipts when Private API is disabled, got %d", queued)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests, got %d", hits.Load())
	}
}

func TestSendReadReceiptAsyncDoesNotBlockSendsOrMetadataLookups(t *testing.T) {
	readStarted := make(chan struct{})
	releaseRead := make(chan struct{})
	readFinished := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/chat/iMessage;-;+15551234567/read":
			close(readStarted)
			select {
			case <-releaseRead:
			case <-r.Context().Done():
				return
			}
			_ = json.NewEncoder(w).Encode(ReadReceiptResponse{Status: 200, Message: "ok"})
			close(readFinished)
		case "/api/v1/message/text":
			_ = json.NewEncoder(w).Encode(SendTextResponse{
				Status: 200,
				Data:   Message{GUID: "sent-during-stall", DateCreated: time.Now().UnixMilli(), Chats: []Chat{{GUID: "iMessage;-;+15551234567"}}},
			})
		case "/api/v1/chat/iMessage;-;+15551234567":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data: &Chat{
					GUID:        "iMessage;-;+15551234567",
					DisplayName: "Alice",
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)
	go bb.readReceiptLoop()
	defer bb.Stop()

	// SendReadReceipt must return immediately without blocking on HTTP.
	start := time.Now()
	if err := bb.SendReadReceipt("iMessage;-;+15551234567", "msg-1"); err != nil {
		t.Fatalf("SendReadReceipt failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("SendReadReceipt blocked caller for %v", elapsed)
	}

	select {
	case <-readStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async read receipt HTTP request to start")
	}

	// While the read receipt is stalled in flight, outbound sends and inbound metadata
	// lookups (both acquiring bbRequestLock) must succeed immediately.
	sendDone := make(chan error, 1)
	go func() {
		resp, err := bb.SendMessage("iMessage;-;+15551234567", "hello", "", 0, nil, nil)
		if err != nil {
			sendDone <- err
			return
		}
		if resp == nil || resp.GUID != "sent-during-stall" {
			sendDone <- fmt.Errorf("unexpected send response: %+v", resp)
			return
		}
		sendDone <- nil
	}()
	select {
	case err := <-sendDone:
		if err != nil {
			t.Fatalf("SendMessage failed while read receipt stalled: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("SendMessage was blocked by stalled read receipt")
	}

	lookupDone := make(chan error, 1)
	go func() {
		info, err := bb.GetChatInfo("iMessage;-;+15551234567", "")
		if err != nil {
			lookupDone <- err
			return
		}
		if info == nil || info.DisplayName != "Alice" {
			lookupDone <- fmt.Errorf("unexpected chat info: %+v", info)
			return
		}
		lookupDone <- nil
	}()
	select {
	case err := <-lookupDone:
		if err != nil {
			t.Fatalf("GetChatInfo failed while read receipt stalled: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("GetChatInfo was blocked by stalled read receipt")
	}

	close(releaseRead)
	select {
	case <-readFinished:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for read receipt to finish after release")
	}
}

func TestSendReadReceiptCoalescingAndDeadlineUpdate(t *testing.T) {
	chatAStarted := make(chan struct{})
	releaseChatA := make(chan struct{})

	var mu sync.Mutex
	var receivedPaths []string
	allDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/chat/iMessage;-;chat-a/read" {
			close(chatAStarted)
			<-releaseChatA
		}
		mu.Lock()
		receivedPaths = append(receivedPaths, r.URL.Path)
		count := len(receivedPaths)
		mu.Unlock()
		_ = json.NewEncoder(w).Encode(ReadReceiptResponse{Status: 200, Message: "ok"})
		if count == 3 {
			close(allDone)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)
	go bb.readReceiptLoop()
	defer bb.Stop()

	// Stall worker on chat-a so subsequent receipts accumulate in the queue.
	if err := bb.SendReadReceipt("iMessage;-;chat-a", "m0"); err != nil {
		t.Fatalf("SendReadReceipt(chat-a) failed: %v", err)
	}
	select {
	case <-chatAStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for chat-a read receipt")
	}

	if err := bb.SendReadReceipt("iMessage;-;chat-b", "m1"); err != nil {
		t.Fatalf("SendReadReceipt(chat-b #1) failed: %v", err)
	}
	bb.readReceiptMu.Lock()
	firstDeadline := bb.readReceiptPending["iMessage;-;chat-b"]
	bb.readReceiptMu.Unlock()

	time.Sleep(15 * time.Millisecond)

	// Enqueue multiple receipts for chat-b plus one for chat-c.
	for i := 2; i <= 5; i++ {
		if err := bb.SendReadReceipt("iMessage;-;chat-b", fmt.Sprintf("m%d", i)); err != nil {
			t.Fatalf("SendReadReceipt(chat-b #%d) failed: %v", i, err)
		}
	}
	if err := bb.SendReadReceipt("iMessage;-;chat-c", "mc1"); err != nil {
		t.Fatalf("SendReadReceipt(chat-c) failed: %v", err)
	}

	bb.readReceiptMu.Lock()
	orderCopy := append([]string(nil), bb.readReceiptOrder...)
	updatedDeadline := bb.readReceiptPending["iMessage;-;chat-b"]
	bb.readReceiptMu.Unlock()

	if len(orderCopy) != 2 || orderCopy[0] != "iMessage;-;chat-b" || orderCopy[1] != "iMessage;-;chat-c" {
		t.Fatalf("expected coalesced queue [chat-b, chat-c], got %v", orderCopy)
	}
	if !updatedDeadline.After(firstDeadline) {
		t.Fatalf("expected coalesced receipt deadline to update in place: first=%v updated=%v", firstDeadline, updatedDeadline)
	}

	close(releaseChatA)
	select {
	case <-allDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for coalesced read receipts to drain")
	}

	// Ensure no extra duplicate request arrives for chat-b.
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	got := append([]string(nil), receivedPaths...)
	mu.Unlock()
	want := []string{
		"/api/v1/chat/iMessage;-;chat-a/read",
		"/api/v1/chat/iMessage;-;chat-b/read",
		"/api/v1/chat/iMessage;-;chat-c/read",
	}
	if len(got) != len(want) {
		t.Fatalf("expected %d read receipt requests %v, got %d: %v", len(want), want, len(got), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("request[%d]: expected %s, got %s", i, want[i], got[i])
		}
	}
}

func TestSendReadReceiptQueueBoundedAndCoalescesAtCapacity(t *testing.T) {
	bb, _ := newTestConnector(t, "http://127.0.0.1:1")
	bb.usingPrivateAPI.Store(true)

	// Fill queue to exact capacity without starting the worker.
	for i := 0; i < readReceiptQueueSize; i++ {
		if err := bb.SendReadReceipt(fmt.Sprintf("iMessage;-;chat-%d", i), "m1"); err != nil {
			t.Fatalf("SendReadReceipt(%d) failed: %v", i, err)
		}
	}

	bb.readReceiptMu.Lock()
	origDeadline := bb.readReceiptPending["iMessage;-;chat-0"]
	bb.readReceiptMu.Unlock()

	time.Sleep(10 * time.Millisecond)

	// Re-enqueueing an existing chat at full capacity must coalesce in place and refresh deadline.
	if err := bb.SendReadReceipt("iMessage;-;chat-0", "m2"); err != nil {
		t.Fatalf("SendReadReceipt(existing at capacity) failed: %v", err)
	}
	// A brand new chat beyond capacity must be dropped cleanly.
	if err := bb.SendReadReceipt("iMessage;-;chat-overflow", "m3"); err != nil {
		t.Fatalf("SendReadReceipt(overflow) failed: %v", err)
	}

	bb.readReceiptMu.Lock()
	defer bb.readReceiptMu.Unlock()
	if len(bb.readReceiptOrder) != readReceiptQueueSize {
		t.Fatalf("expected queue size %d, got %d", readReceiptQueueSize, len(bb.readReceiptOrder))
	}
	if _, exists := bb.readReceiptPending["iMessage;-;chat-overflow"]; exists {
		t.Fatal("expected overflow chat to be dropped when queue is full")
	}
	if !bb.readReceiptPending["iMessage;-;chat-0"].After(origDeadline) {
		t.Fatal("expected existing chat deadline to refresh even when queue is full")
	}
}

func TestSendReadReceiptDeadlineAndExpiredDrop(t *testing.T) {
	var hits atomic.Int32
	fastDone := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/api/v1/chat/iMessage;-;slow/read" {
			select {
			case <-r.Context().Done():
				return
			case <-time.After(5 * time.Second):
				w.WriteHeader(http.StatusOK)
				return
			}
		}
		if r.URL.Path == "/api/v1/chat/iMessage;-;fast/read" {
			// Verify fast still gets its own per-request timeout after slow timed out.
			time.Sleep(30 * time.Millisecond)
		}
		_ = json.NewEncoder(w).Encode(ReadReceiptResponse{Status: 200, Message: "ok"})
		close(fastDone)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)
	bb.readReceiptTimeout = 80 * time.Millisecond
	bb.readReceiptMaxQueueAge = 500 * time.Millisecond

	// Expired queue deadline must be dropped before issuing any HTTP call.
	err := bb.sendReadReceiptNow(context.Background(), "iMessage;-;expired", time.Now().Add(-time.Second))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded for expired receipt, got %v", err)
	}
	if hits.Load() != 0 {
		t.Fatalf("expected 0 HTTP requests for pre-expired receipt, got %d", hits.Load())
	}

	// Queue BOTH slow and fast at t=0: slow stalls for its full 80ms send timeout,
	// yet fast must NOT expire behind slow and must still get its own 80ms send budget.
	go bb.readReceiptLoop()
	defer bb.Stop()

	start := time.Now()
	if err := bb.SendReadReceipt("iMessage;-;slow", "m1"); err != nil {
		t.Fatalf("SendReadReceipt(slow) failed: %v", err)
	}
	if err := bb.SendReadReceipt("iMessage;-;fast", "m2"); err != nil {
		t.Fatalf("SendReadReceipt(fast) failed: %v", err)
	}

	select {
	case <-fastDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fast receipt after slow receipt deadline")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("expected slow receipt deadline to expire quickly, took %v", elapsed)
	}
}

type countingReadCloser struct {
	r    io.Reader
	read atomic.Int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.read.Add(int64(n))
	return n, err
}

func (c *countingReadCloser) Close() error { return nil }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSendReadReceiptSanitizesErrorsChecksStatusAndBoundsBody(t *testing.T) {
	// 1) Non-2xx status with password in body AND oversized response body (> 16KB).
	const secret = "super-secret-bb-pw"
	bigBody := append([]byte("error leaked "+secret+" "), bytes.Repeat([]byte("A"), 64*1024)...)
	bodyCounter := &countingReadCloser{r: bytes.NewReader(bigBody)}

	bb, fb := newTestConnector(t, "http://bb.local:1234")
	fb.cfg.BlueBubblesPassword = secret
	bb.httpClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusInternalServerError,
				Status:     "500 Internal Server Error",
				Body:       bodyCounter,
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}

	err := bb.sendReadReceiptNow(context.Background(), "iMessage;-;+15551234567", time.Now().Add(time.Second))
	if err == nil {
		t.Fatal("expected error for HTTP 500 response")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("expected password to be redacted from HTTP status error, got: %s", err.Error())
	}
	if bodyCounter.read.Load() > maxReadReceiptResponseBytes {
		t.Fatalf("expected bounded body read <= %d bytes, read %d bytes", maxReadReceiptResponseBytes, bodyCounter.read.Load())
	}

	// 2) Transport error must redact password query parameter from URL.
	bb.httpClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return nil, errors.New("dial failed with " + secret)
		}),
	}
	err = bb.sendReadReceiptNow(context.Background(), "iMessage;-;+15551234567", time.Now().Add(time.Second))
	if err == nil {
		t.Fatal("expected transport error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("expected password to be redacted from transport error, got: %s", err.Error())
	}
	if !strings.Contains(err.Error(), "REDACTED") {
		t.Fatalf("expected REDACTED marker in sanitized error, got: %s", err.Error())
	}

	// 3) HTTP 200 with non-200 JSON status payload must return an error.
	bb.httpClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":500,"message":"helper failed"}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	if err := bb.sendReadReceiptNow(context.Background(), "iMessage;-;+15551234567", time.Now().Add(time.Second)); err == nil {
		t.Fatal("expected error for non-200 JSON status")
	}

	// 4) HTTP 200 with status 200 succeeds.
	bb.httpClient = &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(`{"status":200,"message":"Successfully marked chat as read!"}`)),
				Header:     make(http.Header),
				Request:    req,
			}, nil
		}),
	}
	if err := bb.sendReadReceiptNow(context.Background(), "iMessage;-;+15551234567", time.Now().Add(time.Second)); err != nil {
		t.Fatalf("expected nil error for 200 response, got %v", err)
	}
}

func TestSendReadReceiptWorkerLifecycleStartAndStop(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}
	firstReadDone := make(chan struct{})
	secondReadStarted := make(chan struct{})
	secondReadCancelled := make(chan struct{})
	restartedReadDone := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(ServerInfoResponse{
				Status: 200,
				Data:   ServerInfo{PrivateAPI: true, ServerVersion: "1.9.7"},
			})
		case "/api/v1/contact":
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`))
			_, _, _ = ws.ReadMessage() // "40"
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40{"sid":"ns"}`))
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		case "/api/v1/chat/iMessage;-;chat-1/read":
			_ = json.NewEncoder(w).Encode(ReadReceiptResponse{Status: 200, Message: "ok"})
			close(firstReadDone)
		case "/api/v1/chat/iMessage;-;chat-2/read":
			close(secondReadStarted)
			<-r.Context().Done()
			close(secondReadCancelled)
		case "/api/v1/chat/iMessage;-;chat-restarted/read":
			_ = json.NewEncoder(w).Encode(ReadReceiptResponse{Status: 200, Message: "ok"})
			close(restartedReadDone)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	ready := make(chan struct{})
	if err := bb.Start(func() { close(ready) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-ready

	if err := bb.SendReadReceipt("iMessage;-;chat-1", "m1"); err != nil {
		t.Fatalf("SendReadReceipt(chat-1) failed: %v", err)
	}
	select {
	case <-firstReadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for read receipt worker started by Start()")
	}

	if err := bb.SendReadReceipt("iMessage;-;chat-2", "m2"); err != nil {
		t.Fatalf("SendReadReceipt(chat-2) failed: %v", err)
	}
	select {
	case <-secondReadStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second read receipt to start")
	}

	// Queue one more receipt behind the in-flight one, then Stop().
	if err := bb.SendReadReceipt("iMessage;-;chat-3", "m3"); err != nil {
		t.Fatalf("SendReadReceipt(chat-3) failed: %v", err)
	}
	bb.Stop()

	select {
	case <-secondReadCancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected Stop() to cancel in-flight read receipt request")
	}

	bb.readReceiptMu.Lock()
	remaining := len(bb.readReceiptOrder)
	bb.readReceiptMu.Unlock()
	if remaining != 0 {
		t.Fatalf("expected Stop() to clear pending read receipts, got %d remaining", remaining)
	}

	// Restarting after Stop() must deliver new receipts cleanly without losing them to the old worker.
	ready2 := make(chan struct{})
	if err := bb.Start(func() { close(ready2) }); err != nil {
		t.Fatalf("second Start failed: %v", err)
	}
	defer bb.Stop()
	<-ready2

	if err := bb.SendReadReceipt("iMessage;-;chat-restarted", "m4"); err != nil {
		t.Fatalf("SendReadReceipt(chat-restarted) failed: %v", err)
	}
	select {
	case <-restartedReadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for read receipt after Stop()/Start() restart")
	}
}

func TestRejectEmptyChatGUID(t *testing.T) {
	bb, _ := newTestConnector(t, "http://localhost:1234")

	// 1) convertBBMessageToiMessageWithOptions rejects empty Chats and empty Chats[0].GUID.
	if _, err := bb.convertBBMessageToiMessageWithOptions(Message{
		GUID:  "msg-no-chats",
		Text:  "hi",
		Chats: nil,
	}, false); err == nil {
		t.Fatal("expected error when Chats is empty")
	}
	if _, err := bb.convertBBMessageToiMessageWithOptions(Message{
		GUID:  "msg-empty-chat-guid",
		Text:  "hi",
		Chats: []Chat{{GUID: ""}},
	}, false); err == nil {
		t.Fatal("expected error when Chats[0].GUID is empty")
	}

	// handleNewMessage and handleMessageUpdated propagate the rejection without enqueueing.
	emptyChatPayload := json.RawMessage(`{"guid":"msg-empty-guid","text":"hi","dateCreated":1700000000000,"chats":[{"guid":""}]}`)
	if err := bb.handleNewMessage(emptyChatPayload); err == nil {
		t.Fatal("expected handleNewMessage error when Chats[0].GUID is empty")
	}
	if err := bb.handleMessageUpdated(emptyChatPayload); err == nil {
		t.Fatal("expected handleMessageUpdated error when Chats[0].GUID is empty")
	}
	select {
	case m := <-bb.MessageChan():
		t.Fatalf("expected no message enqueued for empty chat GUID, got %+v", m)
	default:
	}

	// 2) handleMessageSendError ignores missing Chats and empty Chats[0].GUID.
	if err := bb.handleMessageSendError(json.RawMessage(`{"guid":"err-1","error":22,"chats":[]}`)); err != nil {
		t.Fatalf("expected nil error for empty Chats in handleMessageSendError, got %v", err)
	}
	if err := bb.handleMessageSendError(json.RawMessage(`{"guid":"err-2","error":22,"chats":[{"guid":""}]}`)); err != nil {
		t.Fatalf("expected nil error for empty Chats[0].GUID in handleMessageSendError, got %v", err)
	}
	select {
	case st := <-bb.MessageStatusChan():
		t.Fatalf("expected no status enqueued for empty chat GUID, got %+v", st)
	default:
	}
	// Sanity check: non-empty Chats[0].GUID still produces a failed status.
	if err := bb.handleMessageSendError(json.RawMessage(`{"guid":"err-3","error":22,"chats":[{"guid":"iMessage;-;+15551234567"}]}`)); err != nil {
		t.Fatalf("handleMessageSendError with valid chat GUID failed: %v", err)
	}
	select {
	case st := <-bb.MessageStatusChan():
		if st.GUID != "err-3" || st.ChatGUID != "iMessage;-;+15551234567" || st.Status != "failed" {
			t.Fatalf("unexpected send error status: %+v", st)
		}
	default:
		t.Fatal("expected send error status for valid chat GUID")
	}

	// 3) chatRoomUpdate rejects empty Chats and empty Chats[0].GUID.
	if err := bb.chatRoomUpdate(json.RawMessage(`{"chats":[]}`), "handleParticipantAdded"); err == nil {
		t.Fatal("expected error from chatRoomUpdate when Chats is empty")
	}
	if err := bb.chatRoomUpdate(json.RawMessage(`{"chats":[{"guid":""}]}`), "handleParticipantAdded"); err == nil {
		t.Fatal("expected error from chatRoomUpdate when Chats[0].GUID is empty")
	}
	select {
	case c := <-bb.ChatChan():
		t.Fatalf("expected no chat update enqueued for empty chat GUID, got %+v", c)
	default:
	}
}

func TestSendCustomEmojiTapbackValidation(t *testing.T) {
	var requests []SendReactionRequest
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/message/react" {
			var req SendReactionRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode react request: %v", err)
			}
			requests = append(requests, req)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(SendReactionResponse{
				Status: 200,
				Data: Message{
					GUID:        "react-guid",
					DateCreated: 1700000000000,
					Handle:      Handle{Service: "iMessage"},
				},
			})
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)
	bb.supportsCustomEmojiTapbacks.Store(true)

	// Invalid custom emojis must fail before sending any HTTP request.
	for _, bad := range []string{"", "love", "hello", "-🔥", "🔥 ", " 🔥", "🔥\n", "mxc://example.com/a", strings.Repeat("🔥", 65), string([]byte{0xff})} {
		if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 0, bad, false); err == nil {
			t.Fatalf("expected invalid custom emoji %q to be rejected", bad)
		}
	}
	if len(requests) != 0 {
		t.Fatalf("expected 0 HTTP requests for invalid custom emojis, got %d", len(requests))
	}

	// Valid Unicode sequences (add and remove) must be sent verbatim (with '-' prefix on remove).
	if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 2, "👩🏽‍💻", false); err != nil {
		t.Fatalf("SendCustomEmojiTapback add failed: %v", err)
	}
	if _, err := bb.SendCustomEmojiTapback("iMessage;-;+15551234567", "msg-1", 2, "👩🏽‍💻", true); err != nil {
		t.Fatalf("SendCustomEmojiTapback remove failed: %v", err)
	}
	if len(requests) != 2 || requests[0].Reaction != "👩🏽‍💻" || requests[1].Reaction != "-👩🏽‍💻" || requests[1].PartIndex != 2 {
		t.Fatalf("unexpected custom reaction requests: %+v", requests)
	}
}

func TestConvertBBDirectEmojiTapback(t *testing.T) {
	bb := &blueBubbles{log: zerolog.Nop()}

	cases := []struct {
		name       string
		assocType  string
		assocEmoji string
		wantType   imessage.TapbackType
		wantEmoji  string
		wantRemove bool
	}{
		{name: "direct add fire", assocType: "🔥", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🔥"},
		{name: "direct remove fire", assocType: "-🔥", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🔥", wantRemove: true},
		{name: "direct trimmed add fire", assocType: " 🔥 ", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🔥"},
		{name: "direct trimmed remove fire", assocType: " -🔥 ", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🔥", wantRemove: true},
		{name: "direct blue heart", assocType: "💙", wantType: imessage.TapbackCustomEmoji, wantEmoji: "💙"},
		{name: "direct remove rofl", assocType: "-🤣", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🤣", wantRemove: true},
		{name: "direct family zwj", assocType: "👨‍👩‍👧‍👦", wantType: imessage.TapbackCustomEmoji, wantEmoji: "👨‍👩‍👧‍👦"},
		{name: "direct remove technologist", assocType: "-👩🏽‍💻", wantType: imessage.TapbackCustomEmoji, wantEmoji: "👩🏽‍💻", wantRemove: true},
		{name: "direct flag", assocType: "🇺🇸", wantType: imessage.TapbackCustomEmoji, wantEmoji: "🇺🇸"},
		{name: "direct keycap", assocType: "1️⃣", wantType: imessage.TapbackCustomEmoji, wantEmoji: "1️⃣"},
		{name: "named emoji field", assocType: "emoji", assocEmoji: "👍🏽", wantType: imessage.TapbackCustomEmoji, wantEmoji: "👍🏽"},
		{name: "named remove emoji field", assocType: "-emoji", assocEmoji: "👩🏽‍💻", wantType: imessage.TapbackCustomEmoji, wantEmoji: "👩🏽‍💻", wantRemove: true},
		{name: "classic love", assocType: "love", wantType: imessage.TapbackLove, wantEmoji: "❤️"},
		{name: "classic loved", assocType: "loved", wantType: imessage.TapbackLove, wantEmoji: "❤️"},
		{name: "classic remove like", assocType: "-like", wantType: imessage.TapbackLike, wantEmoji: "👍️", wantRemove: true},
		{name: "classic remove emphasized", assocType: "-emphasized", wantType: imessage.TapbackEmphasis, wantEmoji: "‼️", wantRemove: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawJSON, err := json.Marshal(map[string]any{
				"guid":                   "tb-guid",
				"dateCreated":            1700000001000,
				"chats":                  []map[string]string{{"guid": "iMessage;-;+15551234567"}},
				"handle":                 map[string]string{"address": "+15551234567", "service": "iMessage"},
				"associatedMessageGuid":  "p:1/target-msg",
				"associatedMessageType":  tc.assocType,
				"associatedMessageEmoji": tc.assocEmoji,
			})
			if err != nil {
				t.Fatal(err)
			}
			var wire Message
			if err := json.Unmarshal(rawJSON, &wire); err != nil {
				t.Fatalf("unmarshal failed: %v", err)
			}
			msg, err := bb.convertBBMessageToiMessage(wire)
			if err != nil {
				t.Fatalf("convertBBMessageToiMessage failed: %v", err)
			}
			if msg.Tapback == nil {
				t.Fatalf("expected non-nil Tapback for %+v", tc)
			}
			if msg.Tapback.Type != tc.wantType || msg.Tapback.Emoji() != tc.wantEmoji || msg.Tapback.Remove != tc.wantRemove || msg.Tapback.TargetPart != 1 || msg.Tapback.TargetGUID != "target-msg" {
				t.Fatalf("unexpected tapback: got %+v (emoji=%q), want type=%d emoji=%q remove=%v", msg.Tapback, msg.Tapback.Emoji(), tc.wantType, tc.wantEmoji, tc.wantRemove)
			}
		})
	}

	// Unsupported or malformed associatedMessageType values must not produce a Tapback.
	for _, badType := range []string{"", "sticker", "not-like", "garbage", "1000", "--🔥", "- 🔥", "🔥 🔥", "-"} {
		tbType, customEmoji := bb.convertBBTapbackToImessageTapback(badType, "")
		if tbType != 0 || customEmoji != "" {
			t.Fatalf("convertBBTapbackToImessageTapback(%q, \"\") = (%d, %q), want (0, \"\")", badType, tbType, customEmoji)
		}
	}
}

type capabilityListenerBridge struct {
	*fakeBridge
	changed chan struct{}
}

func (b *capabilityListenerBridge) OnCapabilitiesChanged() {
	select {
	case b.changed <- struct{}{}:
	default:
	}
}

func TestApplyServerInfoNotifiesCapabilitiesListener(t *testing.T) {
	fb := newFakeBridge("http://127.0.0.1:1234", "secret")
	lb := &capabilityListenerBridge{
		fakeBridge: fb,
		changed:    make(chan struct{}, 4),
	}
	api, err := NewBlueBubblesConnector(lb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	if bb.CapabilitiesKnown() {
		t.Fatal("expected CapabilitiesKnown() to be false before first applyServerInfo")
	}

	// First server info fetch marks capabilities known and notifies listener.
	bb.applyServerInfo(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true})
	if !bb.CapabilitiesKnown() {
		t.Fatal("expected CapabilitiesKnown() to be true after applyServerInfo")
	}
	if !bb.Capabilities().SendReplies {
		t.Fatal("expected SendReplies to be true when PrivateAPI is enabled")
	}
	select {
	case <-lb.changed:
	case <-time.After(time.Second):
		t.Fatal("expected OnCapabilitiesChanged after initial applyServerInfo")
	}

	// Re-applying identical server info must NOT fire another notification.
	bb.applyServerInfo(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true})
	select {
	case <-lb.changed:
		t.Fatal("did not expect OnCapabilitiesChanged when capabilities are unchanged")
	case <-time.After(50 * time.Millisecond):
	}

	// Flipping PrivateAPI off must trigger notification and disable SendReplies/SendTapbacks.
	bb.applyServerInfo(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: false})
	if bb.Capabilities().SendReplies || bb.Capabilities().SendTapbacks {
		t.Fatalf("expected SendReplies/SendTapbacks false when PrivateAPI is false, got %+v", bb.Capabilities())
	}
	select {
	case <-lb.changed:
	case <-time.After(time.Second):
		t.Fatal("expected OnCapabilitiesChanged when PrivateAPI flipped to false")
	}

	// Flipping PrivateAPI back on must trigger notification again.
	bb.applyServerInfo(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true})
	select {
	case <-lb.changed:
	case <-time.After(time.Second):
		t.Fatal("expected OnCapabilitiesChanged when PrivateAPI flipped back to true")
	}
}

func TestRefreshContactListSerializedAndConcurrentReads(t *testing.T) {
	var inFlight atomic.Int32
	var maxInFlight atomic.Int32
	var reqNum atomic.Int32

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/contact" {
			http.NotFound(w, r)
			return
		}
		cur := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			prev := maxInFlight.Load()
			if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}

		n := reqNum.Add(1)
		if n == 1 {
			close(firstStarted)
			<-releaseFirst
			_ = json.NewEncoder(w).Encode(ContactResponse{
				Status: 200,
				Data: []Contact{{
					ID:           "c1",
					FirstName:    "Alice",
					LastName:     "V2",
					PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}},
				}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(ContactResponse{
			Status: 200,
			Data: []Contact{{
				ID:           "c1",
				FirstName:    "Alice",
				LastName:     "V3",
				PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}},
			}},
		})
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.contacts = []Contact{{
		ID:           "c1",
		FirstName:    "Alice",
		LastName:     "V1",
		PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}},
	}}

	errCh := make(chan error, 2)
	go func() {
		errCh <- bb.RefreshContactList()
	}()

	<-firstStarted

	// Launch a second concurrent refresh; it must wait on contactsRefreshLock.
	go func() {
		errCh <- bb.RefreshContactList()
	}()

	// Concurrent reads must still succeed while refresh HTTP request is in flight.
	info, err := bb.GetContactInfo("+15551234567")
	if err != nil {
		t.Fatalf("concurrent GetContactInfo failed: %v", err)
	}
	if info.FirstName != "Alice" || info.LastName != "V1" {
		t.Fatalf("expected cached V1 contact while refresh in flight, got %+v", info)
	}

	// Brief wait to verify the second refresh did not enter the server handler concurrently.
	time.Sleep(30 * time.Millisecond)
	if got := reqNum.Load(); got != 1 {
		t.Fatalf("expected second RefreshContactList to serialize behind first, got %d requests", got)
	}

	close(releaseFirst)

	for i := 0; i < 2; i++ {
		if err := <-errCh; err != nil {
			t.Fatalf("RefreshContactList call %d failed: %v", i+1, err)
		}
	}

	if max := maxInFlight.Load(); max != 1 {
		t.Fatalf("expected max 1 in-flight /api/v1/contact request, got %d", max)
	}
	if got := reqNum.Load(); got != 2 {
		t.Fatalf("expected 2 total /api/v1/contact requests, got %d", got)
	}

	info, err = bb.GetContactInfo("+15551234567")
	if err != nil {
		t.Fatalf("GetContactInfo after refreshes failed: %v", err)
	}
	if info.LastName != "V3" {
		t.Fatalf("expected final cached contact to be V3, got %+v", info)
	}
}

func TestRefreshContactListRetainsCacheOnEmptyAndError(t *testing.T) {
	var mode atomic.Int32 // 0=empty initial, 1=populated, 2=empty outage, 3=http 500

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/contact" {
			http.NotFound(w, r)
			return
		}
		switch mode.Load() {
		case 0, 2:
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case 1:
			_ = json.NewEncoder(w).Encode(ContactResponse{
				Status: 200,
				Data: []Contact{{
					ID:           "c1",
					FirstName:    "Alice",
					LastName:     "Cached",
					PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}},
				}},
			})
		case 3:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"status":500,"message":"internal error"}`))
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Empty response when cache is initially empty should succeed.
	mode.Store(0)
	if err := bb.RefreshContactList(); err != nil {
		t.Fatalf("expected initial empty contact list refresh to succeed, got %v", err)
	}

	// Populate cache.
	mode.Store(1)
	if err := bb.RefreshContactList(); err != nil {
		t.Fatalf("expected populated refresh to succeed, got %v", err)
	}
	bb.contactsLock.RLock()
	initialRefreshTime := bb.contactsLastRefresh
	bb.contactsLock.RUnlock()

	// Empty response when cache is populated must return error and retain cache.
	mode.Store(2)
	if err := bb.RefreshContactList(); err == nil {
		t.Fatal("expected error when BlueBubbles returns empty contact list with populated cache")
	}
	info, err := bb.GetContactInfo("+15551234567")
	if err != nil || info == nil || info.FirstName != "Alice" || info.LastName != "Cached" {
		t.Fatalf("expected cached contact to be retained after empty response, got info=%+v err=%v", info, err)
	}
	bb.contactsLock.RLock()
	afterEmptyRefreshTime := bb.contactsLastRefresh
	bb.contactsLock.RUnlock()
	if !afterEmptyRefreshTime.Equal(initialRefreshTime) {
		t.Fatalf("expected contactsLastRefresh to remain unchanged on empty response")
	}

	// HTTP 500 error must return error and retain cache.
	mode.Store(3)
	if err := bb.RefreshContactList(); err == nil {
		t.Fatal("expected error when BlueBubbles returns HTTP 500")
	}
	info, err = bb.GetContactInfo("+15551234567")
	if err != nil || info == nil || info.FirstName != "Alice" || info.LastName != "Cached" {
		t.Fatalf("expected cached contact to be retained after HTTP error, got info=%+v err=%v", info, err)
	}
}

func TestGetContactInfoTraceLogOmitsAvatarPayload(t *testing.T) {
	bb, _ := newTestConnector(t, "http://127.0.0.1:1")
	var logBuf bytes.Buffer
	bb.log = zerolog.New(&logBuf).Level(zerolog.TraceLevel)

	avatarPayload := base64.StdEncoding.EncodeToString([]byte("SENSITIVE_AVATAR_BYTES_BLOB"))
	bb.contacts = []Contact{{
		ID:           "c1",
		FirstName:    "Alice",
		Avatar:       &avatarPayload,
		PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}},
	}}

	contact, err := bb.GetContactInfo("+15551234567")
	if err != nil || contact == nil {
		t.Fatalf("expected matched contact, got contact=%+v err=%v", contact, err)
	}
	if _, err := bb.GetContactInfo("+15550000000"); err == nil {
		t.Fatal("expected error for unmatched identifier")
	}

	logged := logBuf.String()
	if strings.Contains(logged, avatarPayload) {
		t.Fatalf("expected trace logs to omit base64 avatar payload, got:\n%s", logged)
	}
	if !strings.Contains(logged, `"matched":true`) {
		t.Fatalf("expected trace logs to contain matched=true, got:\n%s", logged)
	}
	if !strings.Contains(logged, `"matched":false`) {
		t.Fatalf("expected trace logs to contain matched=false, got:\n%s", logged)
	}
}

func TestStartSkipsContactRefreshLoopWhenPeriodicSyncEnabled(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	runCase := func(t *testing.T, periodicSyncEnabled bool) int32 {
		t.Helper()
		var contactHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/v1/server/info":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"status": 200,
					"data":   map[string]any{"private_api": false, "server_version": "1.9.7"},
				})
			case "/api/v1/contact":
				contactHits.Add(1)
				_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
			case "/socket.io/":
				ws, err := upgrader.Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"s","pingInterval":25000,"pingTimeout":20000}`))
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
				_ = ws.WriteMessage(websocket.TextMessage, []byte(`40{"sid":"ns"}`))
				for {
					if _, _, err := ws.ReadMessage(); err != nil {
						return
					}
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		bb, bridge := newTestConnector(t, srv.URL)
		bridge.periodicSyncEnabled = periodicSyncEnabled
		bb.contactRefreshInterval = 15 * time.Millisecond

		ready := make(chan struct{})
		if err := bb.Start(func() { close(ready) }); err != nil {
			t.Fatalf("Start failed: %v", err)
		}
		<-ready
		time.Sleep(80 * time.Millisecond)
		bb.Stop()
		return contactHits.Load()
	}

	if hits := runCase(t, true); hits != 1 {
		t.Fatalf("expected only initial Start() contact fetch (1) when PeriodicSync is enabled, got %d", hits)
	}
	if hits := runCase(t, false); hits < 2 {
		t.Fatalf("expected connector contactRefreshLoop to run when PeriodicSync is disabled, got %d hits", hits)
	}
}

type contactsRefreshedListenerBridge struct {
	*fakeBridge
	refreshed atomic.Int32
	notify    chan struct{}
}

func (b *contactsRefreshedListenerBridge) OnContactsRefreshed() {
	b.refreshed.Add(1)
	select {
	case b.notify <- struct{}{}:
	default:
	}
}

func TestContactRefreshLoopNotifiesContactsRefreshedListener(t *testing.T) {
	upgrader := websocket.Upgrader{CheckOrigin: func(r *http.Request) bool { return true }}

	var failContacts atomic.Bool
	var contactHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/server/info":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status": 200,
				"data":   map[string]any{"private_api": false, "server_version": "1.9.7"},
			})
		case "/api/v1/contact":
			contactHits.Add(1)
			if failContacts.Load() {
				http.Error(w, "upstream error", http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(w).Encode(ContactResponse{Status: 200, Data: []Contact{}})
		case "/socket.io/":
			ws, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer ws.Close()
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`0{"sid":"s","pingInterval":25000,"pingTimeout":20000}`))
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
			_ = ws.WriteMessage(websocket.TextMessage, []byte(`40{"sid":"ns"}`))
			for {
				if _, _, err := ws.ReadMessage(); err != nil {
					return
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// 1. PeriodicSync enabled: Start() preloads contacts once, but never runs
	// contactRefreshLoop or triggers OnContactsRefreshed.
	lbEnabled := &contactsRefreshedListenerBridge{
		fakeBridge: newFakeBridge(srv.URL, "secret"),
		notify:     make(chan struct{}, 8),
	}
	lbEnabled.periodicSyncEnabled = true
	apiEnabled, err := NewBlueBubblesConnector(lbEnabled)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bbEnabled := apiEnabled.(*blueBubbles)
	bbEnabled.contactRefreshInterval = 15 * time.Millisecond

	readyEnabled := make(chan struct{})
	if err := bbEnabled.Start(func() { close(readyEnabled) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-readyEnabled
	time.Sleep(60 * time.Millisecond)
	bbEnabled.Stop()
	if got := lbEnabled.refreshed.Load(); got != 0 {
		t.Fatalf("expected 0 OnContactsRefreshed calls when PeriodicSync is enabled, got %d", got)
	}

	// 2. PeriodicSync disabled + failing contact refresh: listener is NOT called.
	failContacts.Store(true)
	contactHits.Store(0)
	lbFailing := &contactsRefreshedListenerBridge{
		fakeBridge: newFakeBridge(srv.URL, "secret"),
		notify:     make(chan struct{}, 8),
	}
	apiFailing, err := NewBlueBubblesConnector(lbFailing)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bbFailing := apiFailing.(*blueBubbles)
	bbFailing.contactRefreshInterval = 15 * time.Millisecond

	readyFailing := make(chan struct{})
	if err := bbFailing.Start(func() { close(readyFailing) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-readyFailing
	time.Sleep(60 * time.Millisecond)
	bbFailing.Stop()
	if hits := contactHits.Load(); hits < 2 {
		t.Fatalf("expected contactRefreshLoop to attempt refresh while failing, got %d hits", hits)
	}
	if got := lbFailing.refreshed.Load(); got != 0 {
		t.Fatalf("expected 0 OnContactsRefreshed calls when RefreshContactList fails, got %d", got)
	}

	// 3. PeriodicSync disabled + successful refresh: listener IS called after loop tick.
	failContacts.Store(false)
	lbSuccess := &contactsRefreshedListenerBridge{
		fakeBridge: newFakeBridge(srv.URL, "secret"),
		notify:     make(chan struct{}, 8),
	}
	apiSuccess, err := NewBlueBubblesConnector(lbSuccess)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bbSuccess := apiSuccess.(*blueBubbles)
	bbSuccess.contactRefreshInterval = 15 * time.Millisecond

	readySuccess := make(chan struct{})
	if err := bbSuccess.Start(func() { close(readySuccess) }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	<-readySuccess

	select {
	case <-lbSuccess.notify:
	case <-time.After(time.Second):
		bbSuccess.Stop()
		t.Fatal("timed out waiting for OnContactsRefreshed notification")
	}
	bbSuccess.Stop()
	if got := lbSuccess.refreshed.Load(); got < 1 {
		t.Fatalf("expected at least 1 OnContactsRefreshed call, got %d", got)
	}
}

func TestOriginalMessageAckDoesNotConsumeFailedEdit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	fb := newFakeBridge(srv.URL, "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	editTS := baseMs + 5000

	// 1. FIFO bridge results: enqueue original then edit, ack original true, ack edit false.
	orig1 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-edit-1",
		"isFromMe": false,
		"text": "original",
		"dateCreated": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs))
	edit1 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-edit-1",
		"isFromMe": false,
		"text": "edited",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))

	if err := bb.handleNewMessage(orig1); err != nil {
		t.Fatalf("handleNewMessage orig1 failed: %v", err)
	}
	if err := bb.handleMessageUpdated(edit1); err != nil {
		t.Fatalf("handleMessageUpdated edit1 failed: %v", err)
	}

	origMsg1 := <-bb.MessageChan()
	editMsg1 := <-bb.MessageChan()
	if origMsg1.BridgeOperationID == 0 || editMsg1.BridgeOperationID == 0 || origMsg1.BridgeOperationID == editMsg1.BridgeOperationID {
		t.Fatalf("expected distinct non-zero operation IDs, got orig=%d edit=%d", origMsg1.BridgeOperationID, editMsg1.BridgeOperationID)
	}

	// Ack original as successful: MUST NOT consume or persist the queued edit timestamp.
	bb.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-orig-edit-1", "$orig1", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-edit-1"); gotKV != "" {
		t.Fatalf("original message ack must not persist edit timestamp, got %q", gotKV)
	}

	// Ack edit as failed: edit must remain eligible for replay.
	bb.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-orig-edit-1", "", false)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-edit-1"); gotKV != "" {
		t.Fatalf("failed edit must not persist edit timestamp, got %q", gotKV)
	}

	if err := bb.handleMessageUpdated(edit1); err != nil {
		t.Fatalf("replay handleMessageUpdated edit1 failed: %v", err)
	}
	select {
	case replayed := <-bb.MessageChan():
		if replayed.GUID != "msg-orig-edit-1" || replayed.Text != "edited" || !replayed.IsEdited {
			t.Fatalf("unexpected replayed edit: %+v", replayed)
		}
	default:
		t.Fatal("expected failed edit to remain eligible for replay")
	}

	// Ack replayed edit as successful: timestamp persists and duplicate update is suppressed.
	bb.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-orig-edit-1", "$edit1", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-edit-1"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("expected persisted edit timestamp %d after successful replay, got %q", editTS, gotKV)
	}
	if err := bb.handleMessageUpdated(edit1); err != nil {
		t.Fatalf("duplicate handleMessageUpdated edit1 failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected duplicate edit after successful replay to be suppressed, got %+v", dup)
	default:
	}

	// 2. Operation-bound ack via imessage.ReportMessageBridgeResult handles out-of-order completion.
	orig2 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-edit-2",
		"isFromMe": false,
		"text": "original 2",
		"dateCreated": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs))
	edit2 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-edit-2",
		"isFromMe": false,
		"text": "edited 2",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))

	if err := bb.handleNewMessage(orig2); err != nil {
		t.Fatalf("handleNewMessage orig2 failed: %v", err)
	}
	if err := bb.handleMessageUpdated(edit2); err != nil {
		t.Fatalf("handleMessageUpdated edit2 failed: %v", err)
	}
	origMsg2 := <-bb.MessageChan()
	editMsg2 := <-bb.MessageChan()

	// Edit fails before original completes; edit is replayed, then original succeeds.
	imessage.ReportMessageBridgeResult(bb, editMsg2, "", false)
	if err := bb.handleMessageUpdated(edit2); err != nil {
		t.Fatalf("replay handleMessageUpdated edit2 failed: %v", err)
	}
	var replayedEdit2 *imessage.Message
	select {
	case replayedEdit2 = <-bb.MessageChan():
	default:
		t.Fatal("expected edit2 to be replayed after operation-specific failure")
	}
	// Original succeeds now: must complete ONLY origMsg2, not replayedEdit2.
	imessage.ReportMessageBridgeResult(bb, origMsg2, "$orig2", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-edit-2"); gotKV != "" {
		t.Fatalf("late original ack must not persist replayed edit2 timestamp, got %q", gotKV)
	}
	imessage.ReportMessageBridgeResult(bb, replayedEdit2, "$edit2", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-edit-2"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("expected persisted edit2 timestamp %d, got %q", editTS, gotKV)
	}
	if err := bb.handleMessageUpdated(edit2); err != nil {
		t.Fatalf("duplicate handleMessageUpdated edit2 failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected duplicate edit2 to be suppressed, got %+v", dup)
	default:
	}

	// 3. Original + retraction queued together: original ack must not consume retraction.
	bb.markEdited("msg-orig-retract-1", editTS)
	orig3 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-retract-1",
		"isFromMe": false,
		"text": "original 3",
		"dateCreated": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs))
	retract3 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-orig-retract-1",
		"isFromMe": false,
		"dateCreated": %d,
		"dateRetracted": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS+1000))
	if err := bb.handleNewMessage(orig3); err != nil {
		t.Fatalf("handleNewMessage orig3 failed: %v", err)
	}
	if err := bb.handleMessageUpdated(retract3); err != nil {
		t.Fatalf("handleMessageUpdated retract3 failed: %v", err)
	}
	origMsg3 := <-bb.MessageChan()
	retractMsg3 := <-bb.MessageChan()

	imessage.ReportMessageBridgeResult(bb, origMsg3, "$orig3", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-retract-1"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("original ack must not delete persisted edit KV for queued retraction, got %q", gotKV)
	}
	imessage.ReportMessageBridgeResult(bb, retractMsg3, "", false)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-orig-retract-1"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("failed retraction must not delete persisted edit KV, got %q", gotKV)
	}
}

func TestCreateGroupServiceSelectionForRCSAndCarrierCases(t *testing.T) {
	var (
		mu             sync.Mutex
		gotCreate      []CreateChatRequest
		probedAfterSMS atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/handle/+15551110002":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551110002", Service: "iMessage"},
			})
		case "/api/v1/handle/+15551110003":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551110003", Service: "RCS"},
			})
		case "/api/v1/chat/any;-;+15551110003":
			_ = json.NewEncoder(w).Encode(ChatResponse{
				Status: 200,
				Data:   &Chat{GUID: "any;-;+15551110003"},
			})
		case "/api/v1/handle/+15551110004":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551110004", Service: "RCS"},
			})
		case "/api/v1/handle/+15551110006":
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551110006", Service: "SMS"},
			})
		case "/api/v1/handle/+15551110007":
			probedAfterSMS.Add(1)
			_ = json.NewEncoder(w).Encode(ResolveIdentifierResponse{
				Status: 200,
				Data:   Handle{Address: "+15551110007", Service: "iMessage"},
			})
		case "/api/v1/chat/new":
			var req CreateChatRequest
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			gotCreate = append(gotCreate, req)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(CreateChatResponse{
				Status: 200,
				Data:   Chat{GUID: req.Service + ";+;chat-group-1", GroupID: "grp-1"},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)
	bb.usingPrivateAPI.Store(true)

	// 1. Explicit RCS;-;<addr> mixed with iMessage -> carrier service "SMS" (not "iMessage").
	if _, err := bb.CreateGroupWithMessage([]string{"RCS;-;+15551110001", "iMessage;-;+15551110002"}, "Hello explicit RCS"); err != nil {
		t.Fatalf("explicit RCS CreateGroupWithMessage failed: %v", err)
	}

	// 2a. any;-;<addr> resolved to RCS via ResolveIdentifier cache -> carrier service "SMS".
	cachedAnyRCS, err := bb.ResolveIdentifier("+15551110003")
	if err != nil || cachedAnyRCS != "any;-;+15551110003" {
		t.Fatalf("expected any;-;+15551110003, got %q (err=%v)", cachedAnyRCS, err)
	}
	if _, err := bb.CreateGroupWithMessage([]string{cachedAnyRCS, "iMessage;-;+15551110002"}, "Hello cached any RCS"); err != nil {
		t.Fatalf("cached any RCS CreateGroupWithMessage failed: %v", err)
	}

	// 2b. Direct any;-;<addr> probed via /api/v1/handle -> RCS -> carrier service "SMS".
	if _, err := bb.CreateGroupWithMessage([]string{"any;-;+15551110004", "iMessage;-;+15551110002"}, "Hello direct any RCS"); err != nil {
		t.Fatalf("direct any RCS CreateGroupWithMessage failed: %v", err)
	}

	// 3. iMessage-only group -> stays "iMessage".
	if _, err := bb.CreateGroupWithMessage([]string{"iMessage;-;+15551110002", "iMessage;-;alice@example.com"}, "Hello iMessage"); err != nil {
		t.Fatalf("iMessage-only CreateGroupWithMessage failed: %v", err)
	}

	// 4. Explicit SMS and any;-; resolved to SMS -> "SMS", and subsequent any;-; handles are not probed once SMS is chosen.
	if _, err := bb.CreateGroupWithMessage([]string{"SMS;-;+15551110005", "any;-;+15551110007"}, "Hello explicit SMS"); err != nil {
		t.Fatalf("explicit SMS CreateGroupWithMessage failed: %v", err)
	}
	if got := probedAfterSMS.Load(); got != 0 {
		t.Fatalf("expected handle probing to short-circuit once service=='SMS', got %d probe(s)", got)
	}
	if _, err := bb.CreateGroupWithMessage([]string{"any;-;+15551110006", "iMessage;-;+15551110002"}, "Hello any SMS"); err != nil {
		t.Fatalf("any SMS CreateGroupWithMessage failed: %v", err)
	}

	wantServices := []string{"SMS", "SMS", "SMS", "iMessage", "SMS", "SMS"}
	if len(gotCreate) != len(wantServices) {
		t.Fatalf("expected %d CreateChatRequest calls, got %d: %+v", len(wantServices), len(gotCreate), gotCreate)
	}
	for i, want := range wantServices {
		if gotCreate[i].Service != want {
			t.Fatalf("case %d (%q): expected service=%q, got %q (req=%+v)", i, gotCreate[i].Message, want, gotCreate[i].Service, gotCreate[i])
		}
	}
}

func TestInflightOpsBoundedByTTLAndCap(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	fb := newFakeBridge(srv.URL, "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)
	bb.inflightOpTTL = time.Minute
	bb.inflightOpCap = 3

	baseMs := time.Now().Add(-time.Minute).UnixMilli()
	editTS := baseMs + 5000

	// 1. Cap enforcement evicts oldest plain-message-only entries while preserving live edits.
	editPayload := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-live-edit",
		"isFromMe": false,
		"text": "edited",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("handleMessageUpdated failed: %v", err)
	}
	<-bb.MessageChan()

	for i := 0; i < 6; i++ {
		plain := json.RawMessage(fmt.Sprintf(`{
			"guid": "msg-orphan-%d",
			"isFromMe": false,
			"text": "plain",
			"dateCreated": %d,
			"chats": [{"guid": "iMessage;-;+15551234567"}],
			"handle": {"address": "+15551234567", "service": "iMessage"}
		}`, i, baseMs))
		if err := bb.handleNewMessage(plain); err != nil {
			t.Fatalf("handleNewMessage %d failed: %v", i, err)
		}
		<-bb.MessageChan()
	}

	bb.editedLock.Lock()
	gotLen := len(bb.inflightOps)
	_, hasEdit := bb.inflightOps["msg-live-edit"]
	bb.editedLock.Unlock()
	if gotLen > 3 {
		t.Fatalf("expected inflightOps to stay bounded at cap 3, got %d", gotLen)
	}
	if !hasEdit {
		t.Fatal("expected live edit entry to be preserved when evicting plain-message orphans")
	}

	// 2. Expired plain-message orphan is pruned before legacy FIFO SendMessageBridgeResult.
	bb.editedLock.Lock()
	bb.inflightOps["msg-ttl-fifo"] = []inflightMessageOp{
		{id: 999001, kind: inflightOpMessage, enqueuedAt: time.Now().Add(-2 * time.Minute)},
	}
	bb.editedLock.Unlock()

	editTTLPayload := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-ttl-fifo",
		"isFromMe": false,
		"text": "fresh edit",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))
	if err := bb.handleMessageUpdated(editTTLPayload); err != nil {
		t.Fatalf("handleMessageUpdated ttl failed: %v", err)
	}
	<-bb.MessageChan()

	bb.SendMessageBridgeResult("iMessage;-;+15551234567", "msg-ttl-fifo", "$evt-ttl", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-ttl-fifo"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("expected expired orphan to be pruned so fresh edit is acked, got KV=%q", gotKV)
	}

	// 3. Batch eviction at cap=20 evicts 10% (2 oldest plain entries) in one pass while keeping live edits.
	bb.editedLock.Lock()
	bb.inflightOps = make(map[string][]inflightMessageOp)
	bb.inflightOpCap = 20
	bb.editedLock.Unlock()

	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("handleMessageUpdated batch test failed: %v", err)
	}
	<-bb.MessageChan()
	for i := 0; i < 20; i++ {
		plain := json.RawMessage(fmt.Sprintf(`{
			"guid": "msg-batch-%d",
			"isFromMe": false,
			"text": "plain",
			"dateCreated": %d,
			"chats": [{"guid": "iMessage;-;+15551234567"}],
			"handle": {"address": "+15551234567", "service": "iMessage"}
		}`, i, baseMs))
		if err := bb.handleNewMessage(plain); err != nil {
			t.Fatalf("handleNewMessage batch %d failed: %v", i, err)
		}
		<-bb.MessageChan()
	}
	bb.editedLock.Lock()
	batchLen := len(bb.inflightOps)
	_, hasBatchEdit := bb.inflightOps["msg-live-edit"]
	_, hasOldest0 := bb.inflightOps["msg-batch-0"]
	_, hasOldest1 := bb.inflightOps["msg-batch-1"]
	bb.editedLock.Unlock()
	if batchLen != 19 {
		t.Fatalf("expected 10%% batch eviction (20 -> 18 + 1 new = 19), got %d", batchLen)
	}
	if !hasBatchEdit || hasOldest0 || hasOldest1 {
		t.Fatalf("expected live edit preserved and oldest 2 plain entries evicted: edit=%v b0=%v b1=%v", hasBatchEdit, hasOldest0, hasOldest1)
	}
}

func TestAgedEditOperationAckPersistsAndSuppressesReplay(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	fb := newFakeBridge(srv.URL, "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	baseMs := time.Now().Add(-20 * time.Minute).UnixMilli()
	editTS := baseMs + 5000

	// 1. Age a queued edit past the 10-minute default TTL, then report exact success with its BridgeOperationID.
	editPayload := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-aged-edit-1",
		"isFromMe": false,
		"text": "slowly bridged edit",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("handleMessageUpdated failed: %v", err)
	}
	editMsg := <-bb.MessageChan()
	if editMsg.BridgeOperationID == 0 || editMsg.BridgeEditTimestamp != editTS {
		t.Fatalf("expected operation metadata on queued edit, got opID=%d editTS=%d", editMsg.BridgeOperationID, editMsg.BridgeEditTimestamp)
	}

	// Age the tracking entry by 11 minutes (> defaultInflightOpTTL of 10m).
	bb.editedLock.Lock()
	bb.inflightOps["msg-aged-edit-1"][0].enqueuedAt = time.Now().Add(-11 * time.Minute)
	bb.editedLock.Unlock()

	imessage.ReportMessageBridgeResult(bb, editMsg, "$evt-aged-1", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-aged-edit-1"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("expected aged edit ack to persist timestamp %d, got %q", editTS, gotKV)
	}
	if err := bb.handleMessageUpdated(editPayload); err != nil {
		t.Fatalf("replay handleMessageUpdated failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected acknowledged aged edit to be suppressed on replay, got %+v", dup)
	default:
	}

	// 2. Even if the tracking entry was already evicted before ack, exact success still persists and suppresses replay.
	editPayload2 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-evicted-edit-2",
		"isFromMe": false,
		"text": "evicted tracking edit",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))
	if err := bb.handleMessageUpdated(editPayload2); err != nil {
		t.Fatalf("handleMessageUpdated 2 failed: %v", err)
	}
	editMsg2 := <-bb.MessageChan()
	bb.editedLock.Lock()
	delete(bb.inflightOps, "msg-evicted-edit-2")
	bb.editedLock.Unlock()

	imessage.ReportMessageBridgeResult(bb, editMsg2, "$evt-evicted-2", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-evicted-edit-2"); gotKV != strconv.FormatInt(editTS, 10) {
		t.Fatalf("expected evicted edit ack to persist timestamp %d, got %q", editTS, gotKV)
	}
	if err := bb.handleMessageUpdated(editPayload2); err != nil {
		t.Fatalf("replay handleMessageUpdated 2 failed: %v", err)
	}
	select {
	case dup := <-bb.MessageChan():
		t.Fatalf("expected acknowledged evicted edit to be suppressed on replay, got %+v", dup)
	default:
	}

	// 3. An expired plain original ack must NOT disturb a newer queued edit for the same GUID.
	origPayload3 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-aged-orig-3",
		"isFromMe": false,
		"text": "original",
		"dateCreated": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs))
	editPayload3 := json.RawMessage(fmt.Sprintf(`{
		"guid": "msg-aged-orig-3",
		"isFromMe": false,
		"text": "edited",
		"dateCreated": %d,
		"dateEdited": %d,
		"chats": [{"guid": "iMessage;-;+15551234567"}],
		"handle": {"address": "+15551234567", "service": "iMessage"}
	}`, baseMs, editTS))
	if err := bb.handleNewMessage(origPayload3); err != nil {
		t.Fatalf("handleNewMessage 3 failed: %v", err)
	}
	origMsg3 := <-bb.MessageChan()
	bb.editedLock.Lock()
	bb.inflightOps["msg-aged-orig-3"][0].enqueuedAt = time.Now().Add(-11 * time.Minute)
	bb.editedLock.Unlock()
	if err := bb.handleMessageUpdated(editPayload3); err != nil {
		t.Fatalf("handleMessageUpdated 3 failed: %v", err)
	}
	editMsg3 := <-bb.MessageChan()

	// Expired original acks true -> must NOT persist or pop editMsg3.
	imessage.ReportMessageBridgeResult(bb, origMsg3, "$orig3", true)
	if gotKV := fb.GetKV(kvEditedPrefix + "msg-aged-orig-3"); gotKV != "" {
		t.Fatalf("expired original ack must not persist newer edit timestamp, got %q", gotKV)
	}
	// editMsg3 fails -> must remain replayable.
	imessage.ReportMessageBridgeResult(bb, editMsg3, "", false)
	if err := bb.handleMessageUpdated(editPayload3); err != nil {
		t.Fatalf("replay handleMessageUpdated 3 failed: %v", err)
	}
	select {
	case <-bb.MessageChan():
	default:
		t.Fatal("expected failed editMsg3 to remain replayable after expired original ack")
	}
}

func TestMatchHandleToContactPrefersExactOverSuffixInBothOrders(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	suffixAvatar := "c3VmZml4" // base64("suffix")
	exactAvatar := "ZXhhY3Q="  // base64("exact")

	suffixDB := Contact{
		FirstName:    "Suffix",
		LastName:     "Match",
		SourceType:   "db",
		Avatar:       &suffixAvatar,
		PhoneNumbers: []PhoneNumber{{Address: "555-123-4567"}},
	}
	exactDB := Contact{
		FirstName:    "Exact",
		LastName:     "Match",
		SourceType:   "db",
		Avatar:       &exactAvatar,
		PhoneNumbers: []PhoneNumber{{Address: "+1 (555) 123-4567"}},
	}

	for _, tc := range []struct {
		name     string
		contacts []Contact
	}{
		{name: "db suffix before exact", contacts: []Contact{suffixDB, exactDB}},
		{name: "db exact before suffix", contacts: []Contact{exactDB, suffixDB}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bb.contactsLock.Lock()
			bb.contacts = tc.contacts
			bb.contactsLastRefresh = time.Now()
			bb.contactsLock.Unlock()

			matched := bb.matchHandleToContact("+15551234567")
			if matched == nil || matched.FirstName != "Exact" || matched.Avatar == nil || *matched.Avatar != exactAvatar {
				t.Fatalf("expected exact DB contact to win, got %+v", matched)
			}

			info, err := bb.GetContactInfo("+15551234567")
			if err != nil {
				t.Fatalf("GetContactInfo failed: %v", err)
			}
			if info.Name() != "Exact Match" || string(info.Avatar) != "exact" {
				t.Fatalf("expected reconciled contact info 'Exact Match' with 'exact' avatar, got name=%q avatar=%q", info.Name(), string(info.Avatar))
			}
		})
	}

	suffixAPI := Contact{
		FirstName:    "SuffixAPI",
		SourceType:   "api",
		PhoneNumbers: []PhoneNumber{{Address: "555-123-4567"}},
	}
	exactAPI := Contact{
		FirstName:    "ExactAPI",
		SourceType:   "api",
		PhoneNumbers: []PhoneNumber{{Address: "+1 555-123-4567"}},
	}
	for _, tc := range []struct {
		name     string
		contacts []Contact
	}{
		{name: "api suffix before exact", contacts: []Contact{suffixAPI, exactAPI}},
		{name: "api exact before suffix", contacts: []Contact{exactAPI, suffixAPI}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bb.contactsLock.Lock()
			bb.contacts = tc.contacts
			bb.contactsLock.Unlock()

			matched := bb.matchHandleToContact("+15551234567")
			if matched == nil || matched.FirstName != "ExactAPI" {
				t.Fatalf("expected exact API contact to win, got %+v", matched)
			}
		})
	}

	// Cross-source exact vs suffix: exact macOS ("api") match beats imported ("db") suffix in both orders.
	ukDBSuffix := Contact{
		FirstName:    "UK",
		LastName:     "Suffix",
		SourceType:   "db",
		Avatar:       &suffixAvatar,
		PhoneNumbers: []PhoneNumber{{Address: "+44 2125550100"}},
	}
	usAPIExact := Contact{
		FirstName:    "US",
		LastName:     "Exact",
		SourceType:   "api",
		Avatar:       &exactAvatar,
		PhoneNumbers: []PhoneNumber{{Address: "2125550100"}},
	}
	for _, tc := range []struct {
		name     string
		contacts []Contact
	}{
		{name: "db suffix before api exact", contacts: []Contact{ukDBSuffix, usAPIExact}},
		{name: "api exact before db suffix", contacts: []Contact{usAPIExact, ukDBSuffix}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bb.contactsLock.Lock()
			bb.contacts = tc.contacts
			bb.contactsLastRefresh = time.Now()
			bb.contactsLock.Unlock()

			matched := bb.matchHandleToContact("2125550100")
			if matched == nil || matched.FirstName != "US" || matched.Avatar == nil || *matched.Avatar != exactAvatar {
				t.Fatalf("expected exact API contact to beat DB suffix, got %+v", matched)
			}
		})
	}

	// Exact tie-breaker: "db" wins over "api" when both have the exact number, in both orders.
	usDBExact := Contact{
		FirstName:    "USDB",
		LastName:     "Exact",
		SourceType:   "db",
		PhoneNumbers: []PhoneNumber{{Address: "212-555-0100"}},
	}
	for _, tc := range []struct {
		name     string
		contacts []Contact
	}{
		{name: "api exact before db exact", contacts: []Contact{usAPIExact, usDBExact}},
		{name: "db exact before api exact", contacts: []Contact{usDBExact, usAPIExact}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bb.contactsLock.Lock()
			bb.contacts = tc.contacts
			bb.contactsLock.Unlock()

			matched := bb.matchHandleToContact("2125550100")
			if matched == nil || matched.FirstName != "USDB" {
				t.Fatalf("expected DB exact match to break tie over API exact, got %+v", matched)
			}
		})
	}

	// Ambiguous suffix matches with no exact match must remain unresolved (nil) in both orders.
	usDBSuffix := Contact{
		FirstName:    "US",
		LastName:     "Suffix",
		SourceType:   "db",
		PhoneNumbers: []PhoneNumber{{Address: "+1 2125550100"}},
	}
	usAPISuffix := Contact{
		FirstName:    "USAPI",
		LastName:     "Suffix",
		SourceType:   "api",
		PhoneNumbers: []PhoneNumber{{Address: "+1 2125550100"}},
	}
	ukAPISuffix := Contact{
		FirstName:    "UKAPI",
		LastName:     "Suffix",
		SourceType:   "api",
		PhoneNumbers: []PhoneNumber{{Address: "+44 2125550100"}},
	}
	for _, tc := range []struct {
		name     string
		contacts []Contact
	}{
		{name: "ambiguous db suffixes UK then US", contacts: []Contact{ukDBSuffix, usDBSuffix}},
		{name: "ambiguous db suffixes US then UK", contacts: []Contact{usDBSuffix, ukDBSuffix}},
		{name: "ambiguous api suffixes UK then US", contacts: []Contact{ukAPISuffix, usAPISuffix}},
		{name: "ambiguous api suffixes US then UK", contacts: []Contact{usAPISuffix, ukAPISuffix}},
		{name: "ambiguous cross-source suffixes DB then API", contacts: []Contact{ukDBSuffix, usAPISuffix}},
		{name: "ambiguous cross-source suffixes API then DB", contacts: []Contact{usAPISuffix, ukDBSuffix}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bb.contactsLock.Lock()
			bb.contacts = tc.contacts
			bb.contactsLock.Unlock()

			if matched := bb.matchHandleToContact("2125550100"); matched != nil {
				t.Fatalf("expected ambiguous suffix match to remain unresolved (nil), got %+v", matched)
			}
		})
	}
}

func TestEvictedEditAckAfterRetractionDoesNotRepersistEdit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.NotFound(w, r)
	}))
	defer srv.Close()

	fb := newFakeBridge(srv.URL, "secret-pw")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	const guid = "msg-evicted-edit-then-retract"
	editTS := time.Now().Add(-time.Minute).UnixMilli()

	// 1. Older edit is queued, then its tracking entry is evicted (TTL/cap) before a newer
	//    retraction for the same GUID is queued and completes successfully.
	editOpID := bb.registerInflightOp(guid, inflightOpEdit, editTS)
	bb.editedLock.Lock()
	delete(bb.inflightOps, guid)
	bb.editedLock.Unlock()
	retractOpID := bb.registerInflightOp(guid, inflightOpRetraction, 0)
	if retractOpID <= editOpID {
		t.Fatalf("expected retraction op ID %d to be newer than edit op ID %d", retractOpID, editOpID)
	}
	bb.SendMessageOperationBridgeResult(&imessage.Message{GUID: guid, IsRetracted: true, BridgeOperationID: retractOpID}, "", true)

	// 2. Late exact-operation ack for the evicted older edit arrives with success.
	bb.SendMessageOperationBridgeResult(&imessage.Message{GUID: guid, BridgeOperationID: editOpID, BridgeEditTimestamp: editTS}, "$edit", true)

	bb.editedLock.Lock()
	_, hasLastEdited := bb.lastEdited[guid]
	bb.editedLock.Unlock()
	if hasLastEdited {
		t.Fatal("expected late evicted edit ack not to re-populate lastEdited after a newer retraction")
	}
	if gotKV := fb.GetKV(kvEditedPrefix + guid); gotKV != "" {
		t.Fatalf("expected late evicted edit ack not to re-persist edit timestamp, got %q", gotKV)
	}

	// 3. An edit newer than the retraction is still honored.
	newerEditTS := editTS + 1000
	newerEditOpID := bb.registerInflightOp(guid, inflightOpEdit, newerEditTS)
	bb.SendMessageOperationBridgeResult(&imessage.Message{GUID: guid, BridgeOperationID: newerEditOpID, BridgeEditTimestamp: newerEditTS}, "$edit2", true)
	if gotKV := fb.GetKV(kvEditedPrefix + guid); gotKV != strconv.FormatInt(newerEditTS, 10) {
		t.Fatalf("expected newer edit after retraction to persist %d, got %q", newerEditTS, gotKV)
	}

	// 4. Tombstones are bounded by TTL and cap.
	bb.editedLock.Lock()
	bb.retractedOps[guid] = retractionTombstone{opID: retractOpID, completedAt: time.Now().Add(-2 * defaultRetractionTombstoneTTL)}
	superseded := bb.supersededByRetractionLocked(guid, editOpID, time.Now())
	_, stillTracked := bb.retractedOps[guid]
	bb.inflightOpCap = 2
	now := time.Now()
	for i := 0; i < 5; i++ {
		bb.recordRetractionTombstoneLocked(fmt.Sprintf("msg-tomb-%d", i), uint64(1000+i), now.Add(time.Duration(i)*time.Millisecond))
	}
	tombLen := len(bb.retractedOps)
	_, hasNewest := bb.retractedOps["msg-tomb-4"]
	bb.editedLock.Unlock()
	if superseded || stillTracked {
		t.Fatalf("expected expired tombstone to be ignored and dropped, superseded=%v tracked=%v", superseded, stillTracked)
	}
	if tombLen > 2 || !hasNewest {
		t.Fatalf("expected tombstones bounded at cap 2 keeping newest, got len=%d hasNewest=%v", tombLen, hasNewest)
	}
}
