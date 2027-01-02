package bluebubbles

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"go.mau.fi/mautrix-imessage/imessage"
)

const dm = "iMessage;-;+15551234567"

func TestWebSocketEventsAndReconnect(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("GET /api/v1/chat/"+dm, reply(&Chat{GUID: dm, LastMessage: &Message{GUID: "last-msg-1"}}))
	bb, fb, conn := f.started(t)

	conn.send("2")
	conn.expect(t, "3")
	base := time.Now().Add(-time.Minute).UnixMilli()
	conn.send(
		// Malformed frames are ignored.
		`42[]`, `42["new-message"]`,
		// Only read: true is a read receipt.
		`42["chat-read-status-changed",{"chatGuid":"`+dm+`","read":false}]`,
		`42["chat-read-status-changed",{"chatGuid":"`+dm+`","read":true}]`,
		`42["message-send-error",{"guid":"err-msg-1","error":22,"chats":[{"guid":"`+dm+`"}]}]`,
		// An edit, then the same edit with a delivery time is only a status.
		fmt.Sprintf(`42["updated-message",{"guid":"ed-1","text":"edited","dateCreated":%d,"dateEdited":%d,"chats":[{"guid":"%s"}]}]`, base, base+5000, dm),
		fmt.Sprintf(`42["updated-message",{"guid":"ed-1","text":"edited","dateCreated":%d,"dateEdited":%d,"dateDelivered":%d,"chats":[{"guid":"%s"}]}]`, base, base+5000, base+6000, dm),
	)
	if rr := mustRecvEvent[*imessage.ReadReceipt](t, bb); !rr.IsFromMe || rr.ReadUpTo != "last-msg-1" || rr.ChatGUID != dm {
		t.Fatalf("unexpected read receipt %+v", rr)
	}
	if edit := mustRecvMessage[*imessage.Edit](t, bb); edit.GUID != "ed-1" || edit.Body != "edited" {
		t.Fatalf("unexpected edit %+v", edit)
	}
	statuses := map[string]string{}
	for range 2 {
		st := mustRecvEvent[*imessage.SendMessageStatus](t, bb)
		statuses[st.GUID] = st.Status
	}
	if statuses["err-msg-1"] != "failed" || statuses["ed-1"] != "delivered" {
		t.Fatalf("unexpected statuses %v", statuses)
	}

	conn.send(`41`)
	f.reconnected(t)
	if states := fb.states(); !slices.Equal(states[:3], []string{"CONNECTED", "TRANSIENT_DISCONNECT", "CONNECTED"}) {
		t.Fatalf("unexpected bridge states %v", states)
	}
}

// A chat marked read is read up to its newest message, fetched as the chat's
// last message only: asking for participants too would make BlueBubbles join
// them, which is slow and hides chats without participant rows. A chat
// without messages (BlueBubbles 1.9.12 answers 500, others no lastMessage)
// or one BlueBubbles can't find gets no receipt.
func TestChatReadStatusLookup(t *testing.T) {
	t.Parallel()
	const (
		chat = "iMessage;+;chat-read"
		none = "iMessage;+;chat-empty"
		e500 = "iMessage;+;chat-empty-500"
		gone = "iMessage;+;chat-gone"
	)
	f := newFakeBB(t)
	f.on("GET /api/v1/chat/"+chat, reply(&Chat{GUID: chat, LastMessage: &Message{GUID: "newest"}}))
	f.on("GET /api/v1/chat/"+none, reply(&Chat{GUID: none}))
	f.on("GET /api/v1/chat/"+e500, fail(http.StatusInternalServerError, "Cannot read properties of null"))
	f.on("GET /api/v1/chat/"+gone, fail(http.StatusNotFound, "Chat does not exist!"))
	bb, _ := f.connector()

	for _, tc := range []struct{ chat, want string }{{chat, "newest"}, {none, ""}, {e500, ""}, {gone, ""}} {
		bb.handleChatReadStatusChanged(MessageReadResponse{ChatGUID: tc.chat, Read: true})
		rr, ok := recvEvent[*imessage.ReadReceipt](bb, nil)
		switch {
		case tc.want == "" && ok:
			t.Errorf("%s: expected no receipt, got %+v", tc.chat, rr)
		case tc.want != "" && (!ok || rr.ReadUpTo != tc.want || rr.ChatGUID != tc.chat || !rr.IsFromMe):
			t.Errorf("%s: expected a receipt up to %s, got %+v", tc.chat, tc.want, rr)
		}
	}

	gets := f.log("GET", "/api/v1/chat/")
	if len(gets) != 4 {
		t.Fatalf("expected one chat GET per event, got %d", len(gets))
	}
	for _, get := range gets {
		if with := get.Query.Get("with"); with != "lastMessage" {
			t.Errorf("%s: with %q, want lastMessage only", get.Path, with)
		}
	}
	if n := f.count("", "/api/v1/message/"); n != 0 {
		t.Errorf("expected no message requests, got %d", n)
	}
}

// Start fails without ever reporting CONNECTED if the server rejects the
// namespace or never acknowledges it.
func TestWebSocketHandshakeFailures(t *testing.T) {
	t.Parallel()
	cases := map[string]func(c *wsConn) bool{
		"rejected": func(c *wsConn) bool {
			c.send(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`, `44{"message":"Invalid password"}`)
			return false
		},
		"never acknowledged": func(c *wsConn) bool {
			c.send(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`)
			_, _, _ = c.ws.ReadMessage() //nolint:errcheck // waits for the client to give up
			return false
		},
	}
	for name, handshake := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			f.handshake = handshake
			bb, fb := f.connector()
			bb.wsHandshakeTimeout = 100 * time.Millisecond
			err := bb.Start()
			if err == nil || (name == "rejected" && !strings.Contains(err.Error(), "namespace rejected")) {
				t.Fatalf("Start = %v", err)
			}
			if slices.Contains(fb.states(), "CONNECTED") {
				t.Fatalf("reported CONNECTED: %v", fb.states())
			}
		})
	}
}

// A transient server info failure during a reconnect must not switch off a
// confirmed Private API, and capability reads and sends race the reconnect
// safely (run under -race).
func TestReconnectKeepsPrivateAPIOnTransientError(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	var infoCalls atomic.Int32
	f.on("GET /api/v1/server/info", func(*bbRequest) (int, any) {
		if infoCalls.Add(1) == 2 {
			return http.StatusInternalServerError, "temporary failure"
		}
		return http.StatusOK, ServerInfo{PrivateAPI: true}
	})
	f.on("POST /api/v1/message/text", reply(Message{GUID: "m-1", DateCreated: 1700000000000}))
	bb, _, conn := f.started(t)

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				_ = bb.Capabilities()
			}
		}
	})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				if _, err := bb.SendMessage(dm, "ping", "", 0); err != nil {
					t.Logf("send during reconnect: %v", err)
				}
			}
		}
	})
	conn.send(`44{"message":"session expired"}`)
	f.reconnected(t)
	close(stop)
	wg.Wait()
	if infoCalls.Load() < 2 || !bb.Capabilities().PrivateAPI {
		t.Fatalf("expected the Private API kept after %d server info calls", infoCalls.Load())
	}
}

func TestHealth(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	yes, no := true, false
	bb, _ := f.connector()
	bb.wsConnected.Store(true)
	bb.connectedSince.Store(time.Now().Add(-5 * time.Minute).UnixNano())
	bb.lastEventAt.Store(time.Now().Add(-10 * time.Second).UnixNano())
	bb.reconnectCount.Store(2)

	f.on("GET /api/v1/server/info", reply(ServerInfo{ServerVersion: "1.9.7", OSVersion: "15.3.1", ProxyService: "Cloudflare", PrivateAPI: true, HelperConnected: &yes}))
	h := bb.Health()
	if h.ServerVersion != "1.9.7" || h.OSVersion != "15.3.1" || h.ProxyService != "Cloudflare" || !h.PrivateAPI || h.HelperConnected == nil || !*h.HelperConnected {
		t.Fatalf("unexpected server state %+v", h)
	}
	if !h.WSConnected || h.ReconnectCount != 2 || h.LastEventAt.IsZero() || h.ServerInfoErr != "" {
		t.Fatalf("unexpected connection state %+v", h)
	}
	// The Private API helper detached from Messages.app.
	f.on("GET /api/v1/server/info", reply(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true, HelperConnected: &no}))
	if h = bb.Health(); !h.PrivateAPI || h.HelperConnected == nil || *h.HelperConnected {
		t.Fatalf("expected a disconnected helper, got %+v", h)
	}
	// An outage keeps the last known server info.
	f.on("GET /api/v1/server/info", fail(http.StatusInternalServerError, "unreachable"))
	if h = bb.Health(); h.ServerInfoErr == "" || h.ServerVersion != "1.9.7" {
		t.Fatalf("expected an error with the cached version, got %+v", h)
	}
}

// A BlueBubbles URL with a path prefix keeps it, and HTTP errors name the
// status.
func TestBasePathAndHTTPStatusErrors(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.prefix = "/bb"
	f.on("GET /api/v1/server/info", fail(http.StatusInternalServerError, "internal server error"))
	bb, _ := f.connector()
	if err := bb.RefreshContactList(); err != nil {
		t.Fatalf("expected the /bb prefix to be kept, got %v", err)
	}
	if _, err := bb.fetchServerInfo(); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("expected an HTTP 500 error, got %v", err)
	}
}

func TestErrorsDoNotLeakPassword(t *testing.T) {
	t.Parallel()
	const secret = "s3cr3t+pw&123"
	fb := newFakeBridge("http://127.0.0.1:1", secret)
	bb := New(fb).(*blueBubbles)
	bb.usingPrivateAPI.Store(true)
	_, sendErr := bb.SendMessage(dm, "hi", "", 0)
	_, fileErr := bb.SendFile(dm, "", "test.txt", []byte("hello"), "", 0, "text/plain", false)
	_, downloadErr := bb.downloadAttachment("att-1", nil)
	_, wsErr := bb.connectToWebSocket()
	for name, err := range map[string]error{"contacts": bb.RefreshContactList(), "send": sendErr, "file": fileErr, "download": downloadErr, "websocket": wsErr} {
		if err == nil || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), url.QueryEscape(secret)) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// A WebSocket dial error that quotes the URL doesn't leak the password.
func TestWebSocketDialErrorIsRedacted(t *testing.T) {
	// Not parallel: it swaps the package-global default dialer.
	orig := websocket.DefaultDialer
	t.Cleanup(func() { websocket.DefaultDialer = orig })
	dialer := *orig
	dialer.Proxy = func(req *http.Request) (*url.URL, error) { return nil, fmt.Errorf("no proxy for %s", req.URL) }
	websocket.DefaultDialer = &dialer
	bb, _ := newTestConnector(t)
	if _, err := bb.connectToWebSocket(); err == nil || strings.Contains(err.Error(), "secret-pw") {
		t.Fatalf("expected a redacted dial error, got %v", err)
	}
}

// Sends use their own, longer timeout, and a send that times out says the
// message may still arrive.
func TestSendTimeout(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	release := make(chan struct{})
	f.on("POST /api/v1/message/text", func(*bbRequest) (int, any) {
		<-release
		return http.StatusOK, Message{GUID: "slow-msg-1", DateCreated: 1700000000000}
	})
	bb, _ := f.connector()
	bb.sendHTTPClient = &http.Client{Timeout: 30 * time.Millisecond}
	_, err := bb.SendMessage(dm, "too slow", "", 0)
	close(release)
	if !errors.Is(err, imessage.ErrSendTimeout) || strings.Contains(err.Error(), "secret-pw") {
		t.Fatalf("expected a redacted ErrSendTimeout, got %v", err)
	}
	bb.httpClient = &http.Client{Timeout: time.Nanosecond}
	bb.sendHTTPClient = &http.Client{Timeout: 5 * time.Second}
	if resp, err := bb.SendMessage(dm, "fine", "", 0); err != nil || resp.GUID != "slow-msg-1" {
		t.Fatalf("expected the send client used, got %+v, %v", resp, err)
	}
}

// Health, any-chat, read-status and attachment lookups skip the request lock,
// so a long upload doesn't hold them up.
func TestProbesSkipRequestLock(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("GET /api/v1/server/info", reply(ServerInfo{ServerVersion: "1.9.7", PrivateAPI: true}))
	f.on("GET /api/v1/chat/any;-;+15551112222", reply(&Chat{GUID: "any;-;+15551112222"}))
	f.on("GET /api/v1/chat/"+dm, reply(&Chat{GUID: dm, LastMessage: &Message{GUID: "newest"}}))
	f.addAttachment(Attachment{GUID: "att-1", TransferName: "notes.txt"}, []byte("notes"))
	bb, _ := f.connector()
	bb.bbRequestLock.Lock()
	defer bb.bbRequestLock.Unlock()
	// Results go through a channel, not t.Errorf: a regressed call returns
	// only after the test has timed out and unlocked bbRequestLock.
	done := make(chan error, 1)
	go func() {
		var errs []error
		if h := bb.Health(); h.ServerVersion != "1.9.7" || h.ServerInfoErr != "" {
			errs = append(errs, fmt.Errorf("unexpected health %+v", h))
		}
		if got := bb.lookupExistingAnyChat("+15551112222"); got != "any;-;+15551112222" {
			errs = append(errs, fmt.Errorf("unexpected any chat %q", got))
		}
		bb.handleChatReadStatusChanged(MessageReadResponse{ChatGUID: dm, Read: true})
		if rr, ok := recvEvent[*imessage.ReadReceipt](bb, nil); !ok || rr.ReadUpTo != "newest" {
			errs = append(errs, fmt.Errorf("unexpected read receipt %+v (ok=%v)", rr, ok))
		}
		if file, err := bb.downloadAttachment("att-1", nil); err != nil {
			errs = append(errs, fmt.Errorf("download attachment: %w", err))
		} else {
			file.Remove()
		}
		done <- errors.Join(errs...)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for probes while the request lock is held")
	}
}
