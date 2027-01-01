package bluebubbles

import (
	"context"
	"encoding/json"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

// fakeBridge is the bridge side of the connector.
type fakeBridge struct {
	cfg                 *imessage.PlatformConfig
	zlog                zerolog.Logger
	mu                  sync.Mutex
	statuses            []imessage.BridgeStatus
	messagesSince       map[string][]string
	kv                  map[string]string
	captionInMessage    bool
	periodicSyncEnabled bool
	capabilityChanges   int
	contactRefreshes    int
	// notified receives "capabilities" and "contacts" for the listener calls.
	notified chan string
}

func newFakeBridge(url, password string) *fakeBridge {
	return &fakeBridge{cfg: &imessage.PlatformConfig{BlueBubblesURL: url, BlueBubblesPassword: password}, zlog: zerolog.Nop(), notified: make(chan string, 64)}
}

func (f *fakeBridge) GetZLog() *zerolog.Logger                     { return &f.zlog }
func (f *fakeBridge) GetConnectorConfig() *imessage.PlatformConfig { return f.cfg }
func (f *fakeBridge) IsCaptionInMessage() bool                     { return f.captionInMessage }
func (f *fakeBridge) IsPeriodicSyncEnabled() bool                  { return f.periodicSyncEnabled }

func (f *fakeBridge) SendBridgeStatus(state imessage.BridgeStatus) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.statuses = append(f.statuses, state)
}

func (f *fakeBridge) GetMessagesSince(chatGUID string, _ time.Time) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.messagesSince[chatGUID]...)
}

func (f *fakeBridge) GetKV(key string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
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

func (f *fakeBridge) OnCapabilitiesChanged() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.capabilityChanges++
	f.notify("capabilities")
}

func (f *fakeBridge) OnContactsRefreshed() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.contactRefreshes++
	f.notify("contacts")
}

func (f *fakeBridge) notify(what string) {
	select {
	case f.notified <- what:
	default:
	}
}

// waitNotified waits for the listener call named what.
func (f *fakeBridge) waitNotified(t *testing.T, what string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-f.notified:
			if got == what {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for the %s listener", what)
		}
	}
}

func (f *fakeBridge) counts() (capabilityChanges, contactRefreshes int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.capabilityChanges, f.contactRefreshes
}

func (f *fakeBridge) getStatuses() []imessage.BridgeStatus {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]imessage.BridgeStatus(nil), f.statuses...)
}

func (f *fakeBridge) states() []string {
	var out []string
	for _, st := range f.getStatuses() {
		out = append(out, string(st.StateEvent))
	}
	return out
}

// bbRequest is a request the fake BlueBubbles server received.
type bbRequest struct {
	// Ctx ends when the client gives up on the request.
	Ctx          context.Context
	Method, Path string
	Query        url.Values
	Body         []byte
	Form         *multipart.Form
}

// decode unmarshals the JSON body into v.
func (r *bbRequest) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Errorf("fake BlueBubbles: bad %s body %q: %v", r.Path, r.Body, err)
	}
}

// bbRaw is a response body written as is, without the JSON envelope.
type bbRaw string

// bbPage is response data with pagination metadata.
type bbPage struct {
	Data any
	Meta PageMetadata
}

// bbRoute answers a request with a status and the envelope's data.
type bbRoute func(req *bbRequest) (status int, data any)

func reply(data any) bbRoute {
	return func(*bbRequest) (int, any) { return http.StatusOK, data }
}

// chatNotFoundReply is the empty success BlueBubbles 1.9.12 builds for a
// message query whose chat its participant join hides. 1.9.12 never sends it
// (Koa answers 404 instead), but a release that does would send this.
func chatNotFoundReply(chat string) bbRoute {
	body := `{"status":200,"message":"No chat found with GUID: ` + chat + `","data":[]}`
	return func(*bbRequest) (int, any) { return http.StatusOK, bbRaw(body) }
}

func fail(status int, message string) bbRoute {
	return func(*bbRequest) (int, any) { return status, message }
}

// fakeBB is an in-memory BlueBubbles server. Routes are "METHOD /path"; a
// path ending in "*" matches by prefix. Unrouted requests get a 404.
type fakeBB struct {
	t        *testing.T
	srv      *httptest.Server
	prefix   string
	upgrader websocket.Upgrader

	mu          sync.Mutex
	routes      map[string]bbRoute
	requests    []bbRequest
	attachments map[string]bbFile
	// handshake runs on each websocket connection after the client's first
	// frame. It returns false to drop the connection.
	handshake func(c *wsConn) bool

	conns chan *wsConn
}

func newFakeBB(t *testing.T) *fakeBB {
	f := &fakeBB{
		t:           t,
		routes:      make(map[string]bbRoute),
		attachments: make(map[string]bbFile),
		conns:       make(chan *wsConn, 16),
		upgrader:    websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }},
		handshake: func(c *wsConn) bool {
			c.send(`0{"sid":"abc","pingInterval":25000,"pingTimeout":20000}`)
			c.send(`40{"sid":"ns-abc"}`)
			return true
		},
	}
	f.on("GET /api/v1/server/info", reply(ServerInfo{PrivateAPI: true}))
	f.on("GET /api/v1/contact", reply([]Contact{}))
	f.on("POST /api/v1/chat/query", reply([]Chat{}))
	f.on("POST /api/v1/message/query", f.serveMessageQuery)
	f.on("GET /api/v1/attachment/*", f.serveAttachment)
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

// onChatMessages answers message queries for chat with h.
func (f *fakeBB) onChatMessages(chat string, h bbRoute) {
	f.on("MESSAGES "+chat, h)
}

// onMessageLookup answers getMessage's message query for guid with h.
func (f *fakeBB) onMessageLookup(guid string, h bbRoute) {
	f.on("MESSAGE "+guid, h)
}

// onBreadcrumbLookup answers the lookup of the breadcrumb row pointing at
// reply guid with h.
func (f *fakeBB) onBreadcrumbLookup(guid string, h bbRoute) {
	f.on("CRUMB "+guid, h)
}

// serveMessageQuery dispatches POST /api/v1/message/query by its chatGuid to
// the route set with onChatMessages, a chatless lookup by message GUID to
// the route set with onMessageLookup, or a breadcrumb row lookup to the route
// set with onBreadcrumbLookup. Other queries find no messages.
func (f *fakeBB) serveMessageQuery(req *bbRequest) (int, any) {
	var query MessageQueryRequest
	req.decode(f.t, &query)
	key := "MESSAGES " + query.ChatGUID
	if query.ChatGUID == "" && len(query.Where) == 1 && query.Where[0].Statement == "message.guid = :guid" {
		guid, _ := query.Where[0].Args["guid"].(string)
		key = "MESSAGE " + guid
	}
	if query.ChatGUID == "" && len(query.Where) > 0 && query.Where[0].Statement == breadcrumbLookupStatement {
		guid, _ := query.Where[0].Args["guid"].(string)
		key = "CRUMB " + guid
	}
	f.mu.Lock()
	h, ok := f.routes[key]
	f.mu.Unlock()
	if !ok {
		return http.StatusOK, []Message{}
	}
	return h(req)
}

// connector returns a connector for this server, not yet started.
func (f *fakeBB) connector() (*blueBubbles, *fakeBridge) {
	fb := newFakeBridge(f.srv.URL+f.prefix, "secret-pw")
	bb := New(fb).(*blueBubbles)
	bb.reconnectBaseDelay = 10 * time.Millisecond
	bb.reconnectMaxDelay = 20 * time.Millisecond
	bb.contactRefreshInterval = time.Hour
	return bb, fb
}

// started returns a started connector and its first websocket connection.
func (f *fakeBB) started(t *testing.T) (*blueBubbles, *fakeBridge, *wsConn) {
	t.Helper()
	bb, fb := f.connector()
	if err := bb.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(bb.Stop)
	return bb, fb, f.nextConn(t)
}

func (f *fakeBB) on(route string, h bbRoute) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.routes[route] = h
}

func (f *fakeBB) route(method, path string) bbRoute {
	f.mu.Lock()
	defer f.mu.Unlock()
	if h, ok := f.routes[method+" "+path]; ok {
		return h
	}
	best := ""
	for key := range f.routes {
		pattern, ok := strings.CutSuffix(key, "*")
		if ok && strings.HasPrefix(method+" "+path, pattern) && len(pattern) > len(best) {
			best = pattern
		}
	}
	return f.routes[best+"*"]
}

// log returns the requests to paths starting with prefix, in order.
func (f *fakeBB) log(method, prefix string) []bbRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []bbRequest
	for _, req := range f.requests {
		if (method == "" || req.Method == method) && strings.HasPrefix(req.Path, prefix) {
			out = append(out, req)
		}
	}
	return out
}

func (f *fakeBB) count(method, prefix string) int { return len(f.log(method, prefix)) }

// bbFile is an attachment the fake serves.
type bbFile struct {
	meta Attachment
	data []byte
}

// addAttachment serves meta's info and data. The info defaults to a JPEG
// named after the GUID.
func (f *fakeBB) addAttachment(meta Attachment, data []byte) {
	if meta.TransferName == "" {
		meta.TransferName, meta.MimeType = meta.GUID+".jpg", "image/jpeg"
	}
	if meta.TotalBytes == 0 {
		meta.TotalBytes = int64(len(data))
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attachments[meta.GUID] = bbFile{meta, data}
}

func (f *fakeBB) serveAttachment(req *bbRequest) (int, any) {
	rest := strings.TrimPrefix(req.Path, "/api/v1/attachment/")
	guid, download := strings.CutSuffix(rest, "/download")
	f.mu.Lock()
	file, ok := f.attachments[guid]
	f.mu.Unlock()
	switch {
	case !ok:
		return http.StatusNotFound, "attachment not found"
	case download:
		return http.StatusOK, bbRaw(file.data)
	default:
		return http.StatusOK, file.meta
	}
}

func (f *fakeBB) serve(w http.ResponseWriter, r *http.Request) {
	// A base path, when set, is required: requests that drop it get a 404.
	path, ok := strings.CutPrefix(r.URL.Path, f.prefix)
	if !ok {
		http.NotFound(w, r)
		return
	}
	if path == "/socket.io/" {
		f.serveWS(w, r)
		return
	}
	req := bbRequest{Ctx: r.Context(), Method: r.Method, Path: path, Query: r.URL.Query()}
	if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
		if err := r.ParseMultipartForm(10 << 20); err != nil {
			f.t.Errorf("fake BlueBubbles: bad multipart body: %v", err)
		}
		req.Form = r.MultipartForm
	} else {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			f.t.Errorf("fake BlueBubbles: %v", err)
		}
		req.Body = body
	}
	f.mu.Lock()
	f.requests = append(f.requests, req)
	f.mu.Unlock()

	status, data := http.StatusNotFound, any("not found")
	if h := f.route(r.Method, path); h != nil {
		status, data = h(&req)
	}
	var body []byte
	switch d := data.(type) {
	case bbRaw:
		body = []byte(d)
	case bbPage:
		body = f.marshal(map[string]any{"status": status, "message": "Success", "data": d.Data, "metadata": d.Meta})
	default:
		if status >= 300 {
			body = f.marshal(map[string]any{"status": status, "message": data})
		} else {
			body = f.marshal(map[string]any{"status": status, "message": "Success", "data": data})
		}
	}
	w.WriteHeader(status)
	if _, err := w.Write(body); err != nil {
		f.t.Logf("fake BlueBubbles: writing response: %v", err)
	}
}

func (f *fakeBB) marshal(v any) []byte {
	raw, err := json.Marshal(v)
	if err != nil {
		f.t.Errorf("fake BlueBubbles: %v", err)
	}
	return raw
}

// wsConn is the server side of a connector's websocket.
type wsConn struct {
	t        *testing.T
	ws       *websocket.Conn
	mu       sync.Mutex
	received chan string
	closed   chan struct{}
}

func (f *fakeBB) serveWS(w http.ResponseWriter, r *http.Request) {
	ws, err := f.upgrader.Upgrade(w, r, nil)
	if err != nil {
		f.t.Errorf("fake BlueBubbles: websocket upgrade: %v", err)
		return
	}
	c := &wsConn{t: f.t, ws: ws, received: make(chan string, 64), closed: make(chan struct{})}
	defer close(c.closed)
	defer func() { _ = ws.Close() }()
	// The client must open the Socket.IO namespace before anything else, or
	// a real server never sends it events (master's
	// TestWebSocketHandshakeEventsAndReconnect checked this).
	_, first, err := ws.ReadMessage()
	if err != nil {
		return
	}
	if string(first) != "40" {
		f.t.Errorf("fake BlueBubbles: expected the namespace connect %q first, got %q", "40", first)
		return
	}
	f.mu.Lock()
	handshake := f.handshake
	f.mu.Unlock()
	if !handshake(c) {
		return
	}
	f.conns <- c
	for {
		_, msg, err := ws.ReadMessage()
		if err != nil {
			return
		}
		select {
		case c.received <- string(msg):
		default:
		}
	}
}

// nextConn waits for the next websocket connection to finish its handshake.
func (f *fakeBB) nextConn(t *testing.T) *wsConn {
	t.Helper()
	select {
	case c := <-f.conns:
		return c
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for a websocket connection")
		return nil
	}
}

// reconnected waits for the connector to reconnect and finish setting up:
// it answers pings only once the connection is back in use.
func (f *fakeBB) reconnected(t *testing.T) *wsConn {
	t.Helper()
	c := f.nextConn(t)
	c.send("2")
	c.expect(t, "3")
	return c
}

func (c *wsConn) send(frames ...string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, frame := range frames {
		if err := c.ws.WriteMessage(websocket.TextMessage, []byte(frame)); err != nil {
			c.t.Logf("fake BlueBubbles: websocket write: %v", err)
			return
		}
	}
}

// expect waits for the client to send frame.
func (c *wsConn) expect(t *testing.T, frame string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		select {
		case got := <-c.received:
			if got == frame {
				return
			}
		case <-deadline:
			t.Fatalf("timed out waiting for the client to send %q", frame)
		}
	}
}

// newTestConnector returns a connector for an address nothing listens on,
// for tests that don't reach the server.
func newTestConnector(t *testing.T) (*blueBubbles, *fakeBridge) {
	t.Helper()
	fb := newFakeBridge("http://127.0.0.1:1", "secret-pw")
	return New(fb).(*blueBubbles), fb
}
