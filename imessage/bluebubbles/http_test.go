package bluebubbles

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// serveBodies points every HTTP client at a fake server that answers each
// path with the given body (HTTP 200).
func serveBodies(bb *blueBubbles, bodies map[string]string) {
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Body:       io.NopCloser(strings.NewReader(bodies[req.URL.Path])),
			Header:     make(http.Header),
			Request:    req,
		}, nil
	})}
	bb.httpClient, bb.probeHTTPClient, bb.sendHTTPClient, bb.mediaHTTPClient = client, client, client, client
}

func TestEmptyResponseBodyIsAnError(t *testing.T) {
	bb, _ := newTestConnector(t)
	serveBodies(bb, map[string]string{})

	// An empty /server/info must not switch off a working Private API.
	bb.usingPrivateAPI.Store(true)
	if _, err := bb.fetchServerInfo(); err == nil {
		t.Fatal("expected an error for an empty server info body")
	}
	bb.refreshPrivateAPI()
	if !bb.usingPrivateAPI.Load() {
		t.Fatal("an empty server info body disabled the Private API")
	}

	// Catch-up and backfill must not mistake an empty body for no history.
	if _, err := bb.GetChatsWithMessagesAfter(time.Now().Add(-time.Hour)); err == nil {
		t.Fatal("expected an error for an empty chat query body")
	}
	if _, err := bb.GetMessagesSinceDate("iMessage;-;+15551234567", time.Now().Add(-time.Hour)); err == nil {
		t.Fatal("expected an error for an empty message query body")
	}
}

func TestReadReceiptResponseBodies(t *testing.T) {
	const chatID = "iMessage;-;+15551234567"
	tests := []struct {
		name    string
		body    string
		wantErr bool
	}{
		{"empty body", "", false},
		{"whitespace body", " \n", false},
		{"success", `{"status":200}`, false},
		{"null body", `null`, true},
		{"non-object body", `[]`, true},
		{"missing status", `{}`, true},
		{"failure status", `{"status":500,"message":"helper failed"}`, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			bb, _ := newTestConnector(t)
			serveBodies(bb, map[string]string{"/api/v1/chat/" + chatID + "/read": tc.body})
			err := bb.sendReadReceiptNow(context.Background(), chatID, time.Time{})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestEnvelopeErrorsAreRedacted(t *testing.T) {
	const secret = "super-secret-bb-pw"
	const chatID = "iMessage;-;+15551234567"
	bb, fb := newTestConnector(t)
	fb.cfg.BlueBubblesPassword = secret
	bb.usingPrivateAPI.Store(true)
	failure := `{"status":500,"message":"bad password ` + secret + `"}`
	serveBodies(bb, map[string]string{
		"/api/v1/chat/" + chatID + "/read":   failure,
		"/api/v1/chat/" + chatID + "/typing": failure,
	})

	errs := map[string]error{
		"read receipt": bb.sendReadReceiptNow(context.Background(), chatID, time.Time{}),
		"typing":       bb.SendTypingNotification(chatID, true),
	}
	for name, err := range errs {
		if err == nil {
			t.Fatalf("%s: expected an error", name)
		}
		if strings.Contains(err.Error(), secret) || !strings.Contains(err.Error(), "REDACTED") {
			t.Fatalf("%s: password not redacted: %v", name, err)
		}
	}
}

func TestEditMessageRejectsEmptyTargetGUID(t *testing.T) {
	bb, _ := newTestConnector(t)
	bb.usingPrivateAPI.Store(true)
	called := false
	bb.sendHTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		called = true
		return nil, http.ErrHandlerTimeout
	})}
	if _, err := bb.EditMessage("iMessage;-;+15551234567", "", "text", 0); err == nil {
		t.Fatal("expected an error for an empty target GUID")
	}
	if called {
		t.Fatal("EditMessage sent a request for an empty target GUID")
	}
	if bb.echoes.consume("edit:", "text") {
		t.Fatal("EditMessage registered an echo for an empty target GUID")
	}
}

// BlueBubbles closes idle keep-alive connections after ~5s, and a POST that
// reuses one as it closes fails with "connection reset by peer" (#35). Every
// client must share one pool whose idle connections expire before that.
func TestHTTPClientsExpireIdleConnsBeforeServerKeepAlive(t *testing.T) {
	bb, _ := newTestConnector(t)
	var shared *http.Transport
	for _, kind := range []httpClientKind{clientDefault, clientProbe, clientSend, clientMedia} {
		tr, ok := bb.client(kind).Transport.(*http.Transport)
		if !ok {
			t.Fatalf("client %d: Transport is %T, want *http.Transport", kind, bb.client(kind).Transport)
		}
		if tr == http.DefaultTransport {
			t.Fatalf("client %d uses http.DefaultTransport", kind)
		}
		if tr.IdleConnTimeout <= 0 || tr.IdleConnTimeout >= 5*time.Second {
			t.Errorf("client %d: IdleConnTimeout = %v, want > 0 and < 5s", kind, tr.IdleConnTimeout)
		}
		if shared == nil {
			shared = tr
		} else if tr != shared {
			t.Errorf("client %d has its own transport; want one shared pool", kind)
		}
	}
}

// An error that quotes the password URL-escaped is redacted too.
func TestEscapedPasswordIsRedacted(t *testing.T) {
	const secret = "s3cr3t+pw&123"
	bb, fb := newTestConnector(t)
	fb.cfg.BlueBubblesPassword = secret
	err := bb.sanitizeError(errors.New("GET /api/v1/ping?password=" + url.QueryEscape(secret)))
	if strings.Contains(err.Error(), url.QueryEscape(secret)) || !strings.Contains(err.Error(), "REDACTED") {
		t.Fatalf("escaped password not redacted: %v", err)
	}
}

// The password, guid and token query values are redacted from a URL error,
// even when they don't match the configured password.
func TestURLCredentialKeysAreRedacted(t *testing.T) {
	bb, _ := newTestConnector(t)
	err := bb.sanitizeError(&url.Error{Op: "Get", URL: "http://127.0.0.1:1/api?password=old-pw&guid=old-pw&token=tok", Err: errors.New("refused")})
	var urlErr *url.Error
	if !errors.As(err, &urlErr) {
		t.Fatalf("expected a *url.Error, got %T", err)
	}
	u, parseErr := url.Parse(urlErr.URL)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	for _, key := range []string{"password", "guid", "token"} {
		if got := u.Query().Get(key); got != "REDACTED" {
			t.Errorf("%s = %q, want REDACTED", key, got)
		}
	}
}

// BlueBubbles pages chats by row and sorts each page on its own, so an old
// chat with a new message can come after a newer chat's older one.
func TestChatsWithMessagesAfterNewestFirst(t *testing.T) {
	t.Parallel()
	const first, second, third = "iMessage;-;+15550000001", "iMessage;-;+15550000002", "iMessage;-;+15550000003"
	now := time.Now()
	active := func(guid string, ago time.Duration) Chat {
		return Chat{GUID: guid, LastMessage: &Message{GUID: "last-" + guid, DateCreated: now.Add(-ago).UnixMilli()}}
	}
	pages := [][]Chat{
		{active(second, 2*time.Minute), active(third, 3*time.Minute)},
		{active(first, time.Minute), {GUID: "iMessage;-;+15550000004"}},
	}
	f := newFakeBB(t)
	f.on("POST /api/v1/chat/query", func(req *bbRequest) (int, any) {
		var q ChatQueryRequest
		req.decode(t, &q)
		return http.StatusOK, page(pages[q.Offset/2], 2, 4, 2, int64(q.Offset))
	})
	bb, _ := f.connector()
	chats, err := bb.GetChatsWithMessagesAfter(now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, chat := range chats {
		got = append(got, chat.ChatGUID)
	}
	if want := []string{first, second, third}; !slices.Equal(got, want) {
		t.Fatalf("chats %v, want %v", got, want)
	}
}

// Startup sync waits for the chat list, so Stop and a lost connection must end
// the query with an error instead of leaving it hanging.
func TestChatListQueryInterrupted(t *testing.T) {
	t.Parallel()
	for name, interrupt := range map[string]func(bb *blueBubbles, dropConns func()){
		"stopped":         func(bb *blueBubbles, _ func()) { bb.Stop() },
		"connection lost": func(_ *blueBubbles, dropConns func()) { dropConns() },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			querying, release := make(chan struct{}), make(chan struct{})
			var once sync.Once
			server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
				if _, err := io.Copy(io.Discard, r.Body); err != nil {
					t.Errorf("reading the query: %v", err)
				}
				once.Do(func() { close(querying) })
				select {
				case <-release:
				case <-r.Context().Done():
				}
			}))
			t.Cleanup(server.Close)
			t.Cleanup(func() { close(release) })
			bb, bridge := newTestConnector(t)
			bridge.cfg.BlueBubblesURL = server.URL
			failed := make(chan error, 1)
			go func() {
				_, err := bb.GetChatsWithMessagesAfter(time.Now().Add(-time.Hour))
				failed <- err
			}()
			<-querying
			interrupt(bb, server.CloseClientConnections)
			select {
			case err := <-failed:
				if err == nil {
					t.Fatal("expected an error, not an empty chat list")
				}
			case <-time.After(5 * time.Second):
				t.Fatal("the query is still waiting")
			}
		})
	}
}
