package bluebubbles

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/gorilla/websocket"
	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

const (
	defaultHTTPTimeout            = 30 * time.Second
	defaultProbeHTTPTimeout       = 5 * time.Second
	defaultReadReceiptTimeout     = 15 * time.Second
	defaultReadReceiptMaxQueueAge = 60 * time.Second
	readReceiptQueueSize          = 32
	maxReadReceiptResponseBytes   = 16 * 1024
	defaultSendHTTPTimeout        = 2 * time.Minute
	defaultMediaHTTPTimeout       = 2 * time.Minute
	defaultWSReadTimeout          = 90 * time.Second
	defaultWSWriteTimeout         = 15 * time.Second
	defaultWSHandshakeTimeout     = 15 * time.Second
	defaultReconnectBaseDelay     = 1 * time.Second
	defaultReconnectMaxDelay      = 60 * time.Second
	defaultContactRefreshInterval = 1 * time.Hour
	defaultCatchUpExtraMargin     = 30 * time.Second
	defaultEditRetractLookback    = 20 * time.Minute
	defaultCatchUpChatScanWindow  = 24 * time.Hour
	defaultCatchUpRetryDelay      = 1 * time.Minute
)

// BlueBubbles Server (Node) closes idle keep-alive sockets after ~5s. Drop
// pooled connections sooner so a send never goes out on a socket the server
// is closing: net/http won't retry a POST that fails that way, and the bridge
// must not either, since the message may already have been delivered.
const httpIdleConnTimeout = 3 * time.Second

// newHTTPTransport returns the connection pool every BlueBubbles HTTP client
// shares: Go's default transport with idle connections expiring before the
// server's keep-alive does.
func newHTTPTransport() *http.Transport {
	transport := &http.Transport{Proxy: http.ProxyFromEnvironment}
	if def, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = def.Clone()
	}
	transport.IdleConnTimeout = httpIdleConnTimeout
	return transport
}

var _ imessage.API = (*blueBubbles)(nil)

type blueBubbles struct {
	bridge             imessage.Bridge
	log                zerolog.Logger
	ws                 *websocket.Conn
	wsMu               sync.Mutex
	wsWriteLock        sync.Mutex
	wsReadTimeout      atomic.Int64
	wsHandshakeTimeout time.Duration
	events             chan imessage.Event

	contactsRefreshLock    sync.Mutex
	contactsLock           sync.RWMutex
	contactsLastRefresh    time.Time
	contacts               []Contact
	contactRefreshInterval time.Duration

	echoes pendingEchoes

	httpClient      *http.Client
	probeHTTPClient *http.Client
	sendHTTPClient  *http.Client
	mediaHTTPClient *http.Client
	bbRequestLock   sync.Mutex

	readReceiptTimeout     time.Duration
	readReceiptMaxQueueAge time.Duration
	readReceiptMu          sync.Mutex
	readReceiptOrder       []string
	readReceiptPending     map[string]time.Time
	readReceiptNotify      chan struct{}

	services serviceCache

	// groupPhotos holds each chat's groupPhotoGuid ("" when it has none) from
	// GetChatInfo for the GetGroupAvatar call that follows it. groupPhotoSeq
	// increments on every invalidation so an in-flight GetChatInfo won't
	// repopulate a stale entry.
	groupPhotoLock sync.Mutex
	groupPhotos    map[string]groupPhoto
	groupPhotoSeq  uint64

	reconnectBaseDelay time.Duration
	reconnectMaxDelay  time.Duration

	ctxMu  sync.RWMutex
	ctx    context.Context
	cancel context.CancelFunc

	wsConnected    atomic.Bool
	connectedSince atomic.Int64
	disconnectedAt atomic.Int64
	lastEventAt    atomic.Int64
	reconnectCount atomic.Int64

	healthMu          sync.RWMutex
	serverInfo        ServerInfo
	hasServerInfo     bool
	lastDisconnectErr string
	lastCatchUpAt     time.Time
	lastCatchUpChats  int
	lastCatchUpMsgs   int
	lastCatchUpErr    string

	// catchUpMu is held while a catch-up runs.
	catchUpMu             sync.Mutex
	catchUpOverlap        time.Duration
	catchUpChatScanWindow time.Duration
	catchUpRetryDelay     time.Duration
	catchUpWake           chan struct{}
	// catchUpSince is where the next catch-up starts: the earliest time from
	// which messages may have been missed, or zero if there is nothing to do.
	catchUpSinceMu sync.Mutex
	catchUpSince   time.Time
	// replayingChat is the chat whose messages catch-up is replaying, if any.
	replayingChat atomic.Pointer[string]

	usingPrivateAPI atomic.Bool
}

func New(bridge imessage.Bridge) imessage.API {
	// Let the password come from the environment (for example a secret store) instead of the config file.
	if cfg := bridge.GetConnectorConfig(); cfg.BlueBubblesPassword == "" {
		cfg.BlueBubblesPassword = os.Getenv("BLUEBUBBLES_PASSWORD")
	}
	ctx, cancel := context.WithCancel(context.Background())
	transport := newHTTPTransport()
	bb := &blueBubbles{
		bridge: bridge,
		log:    bridge.GetZLog().With().Str("component", "bluebubbles").Logger(),

		wsHandshakeTimeout: defaultWSHandshakeTimeout,

		events: make(chan imessage.Event, 256),

		contactRefreshInterval: defaultContactRefreshInterval,

		httpClient:      &http.Client{Timeout: defaultHTTPTimeout, Transport: transport},
		probeHTTPClient: &http.Client{Timeout: defaultProbeHTTPTimeout, Transport: transport},
		sendHTTPClient:  &http.Client{Timeout: defaultSendHTTPTimeout, Transport: transport},
		mediaHTTPClient: &http.Client{Timeout: defaultMediaHTTPTimeout, Transport: transport},

		readReceiptTimeout:     defaultReadReceiptTimeout,
		readReceiptMaxQueueAge: defaultReadReceiptMaxQueueAge,
		readReceiptPending:     make(map[string]time.Time),
		readReceiptNotify:      make(chan struct{}, 1),

		reconnectBaseDelay:    defaultReconnectBaseDelay,
		reconnectMaxDelay:     defaultReconnectMaxDelay,
		catchUpChatScanWindow: defaultCatchUpChatScanWindow,
		catchUpRetryDelay:     defaultCatchUpRetryDelay,
		catchUpWake:           make(chan struct{}, 1),

		ctx:    ctx,
		cancel: cancel,
	}
	bb.wsReadTimeout.Store(int64(defaultWSReadTimeout))
	return bb
}

func (bb *blueBubbles) context() context.Context {
	bb.ctxMu.RLock()
	ctx := bb.ctx
	bb.ctxMu.RUnlock()
	if ctx != nil {
		return ctx
	}
	return context.Background()
}

// removeTempFile deletes a temp file the connector created, logging failures.
func (bb *blueBubbles) removeTempFile(path string) {
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		bb.log.Warn().Err(err).Str("path", path).Msg("Failed to remove temp file")
	}
}

// stopped reports whether the connector has been stopped.
func (bb *blueBubbles) stopped() bool {
	return bb.context().Err() != nil
}

func (bb *blueBubbles) sendBridgeState(stateEvent, errCode, message string) {
	if bb.bridge == nil {
		return
	}
	bb.bridge.SendBridgeStatus(imessage.BridgeStatus{
		StateEvent: stateEvent,
		Error:      errCode,
		Message:    message,
		RemoteID:   bb.bridge.GetConnectorConfig().BlueBubblesURL,
	})
}

func (bb *blueBubbles) refreshPrivateAPI() {
	info, err := bb.fetchServerInfo()
	if err != nil {
		bb.log.Warn().Err(err).Bool("keepingPrivateAPI", bb.usingPrivateAPI.Load()).Msg("Failed to refresh BlueBubbles server info; keeping previous Private API state")
		return
	}
	bb.applyServerInfo(info)
}

// customEmojiTapbacksConfigured reports whether outbound custom emoji tapbacks
// are on. They stay opt-in (imessage.bluebubbles_custom_emoji_reactions) until
// upstream BlueBubbles Server's /api/v1/message/react validator accepts custom
// emoji. Inbound custom emoji tapbacks are always bridged.
func (bb *blueBubbles) customEmojiTapbacksConfigured() bool {
	return bb.bridge.GetConnectorConfig().BlueBubblesCustomEmojiReactions
}

func (bb *blueBubbles) applyServerInfo(info ServerInfo) {
	bb.healthMu.Lock()
	hadServerInfo := bb.hasServerInfo
	prevCaps := bb.capabilities(hadServerInfo)
	bb.usingPrivateAPI.Store(info.PrivateAPI)
	bb.serverInfo = info
	bb.hasServerInfo = true
	newCaps := bb.capabilities(true)
	bb.healthMu.Unlock()

	if info.PrivateAPI && info.HelperConnected != nil && !*info.HelperConnected {
		bb.log.Warn().
			Str("serverVersion", info.ServerVersion).
			Str("osVersion", info.OSVersion).
			Msg("BlueBubbles reports Private API enabled, but helper_connected is false; Private API actions may fail until the helper reconnects to Messages.app")
	}
	if !hadServerInfo || newCaps != prevCaps {
		go bb.bridge.OnCapabilitiesChanged()
	}
}

func (bb *blueBubbles) Health() imessage.ConnectorHealth {
	health := imessage.ConnectorHealth{
		WSConnected:    bb.wsConnected.Load(),
		ReconnectCount: bb.reconnectCount.Load(),
	}
	if ts := bb.connectedSince.Load(); ts > 0 {
		health.ConnectedSince = time.Unix(0, ts)
	}
	if ts := bb.disconnectedAt.Load(); ts > 0 {
		health.DisconnectedSince = time.Unix(0, ts)
	}
	if ts := bb.lastEventAt.Load(); ts > 0 {
		health.LastEventAt = time.Unix(0, ts)
	}

	info, err := bb.fetchServerInfo()
	if err != nil {
		health.ServerInfoErr = err.Error()
	} else {
		bb.applyServerInfo(info)
	}

	bb.healthMu.RLock()
	if bb.hasServerInfo {
		health.ServerVersion = bb.serverInfo.ServerVersion
		health.OSVersion = bb.serverInfo.OSVersion
		health.ProxyService = bb.serverInfo.ProxyService
		health.PrivateAPI = bb.serverInfo.PrivateAPI
		if bb.serverInfo.HelperConnected != nil {
			v := *bb.serverInfo.HelperConnected
			health.HelperConnected = &v
		}
	} else {
		health.PrivateAPI = bb.usingPrivateAPI.Load()
	}
	health.LastDisconnectErr = bb.lastDisconnectErr
	health.LastCatchUpAt = bb.lastCatchUpAt
	health.LastCatchUpChats = bb.lastCatchUpChats
	health.LastCatchUpMsgs = bb.lastCatchUpMsgs
	health.LastCatchUpErr = bb.lastCatchUpErr
	bb.healthMu.RUnlock()

	return health
}

func (bb *blueBubbles) Start() error {
	bb.log.Trace().Msg("Start")

	bb.ctxMu.Lock()
	if bb.ctx == nil || bb.ctx.Err() != nil {
		bb.ctx, bb.cancel = context.WithCancel(context.Background())
	}
	bb.ctxMu.Unlock()

	// Preload some caches
	bb.refreshPrivateAPI()
	if err := bb.RefreshContactList(); err != nil {
		bb.log.Warn().Err(err).Msg("Failed to preload contact list from BlueBubbles")
	}

	ws, err := bb.connectToWebSocket()
	if err != nil {
		bb.markDisconnected("bb-connect-failed", err)
		return err
	}
	bb.markConnected(ws)
	bb.sendBridgeState("CONNECTED", "", "")

	go bb.wsLoop()
	go bb.catchUpLoop()
	// Skip the connector's own hourly contact refresh ticker when bridge-level
	// PeriodicSync is enabled, since PeriodicSync already calls
	// RefreshContactList() and reconciles contact profiles on the same cadence.
	if !bb.bridge.IsPeriodicSyncEnabled() {
		go bb.contactRefreshLoop()
	}
	go bb.readReceiptLoop()

	return nil
}

func (bb *blueBubbles) Stop() {
	bb.log.Trace().Msg("Stop")
	bb.ctxMu.RLock()
	cancel := bb.cancel
	bb.ctxMu.RUnlock()
	if cancel != nil {
		cancel()
	}
	bb.clearPendingReadReceipts()
	bb.stopListening()
	// All clients share one transport, so this closes every pooled socket.
	bb.httpClient.CloseIdleConnections()
}

func (bb *blueBubbles) Events() <-chan imessage.Event {
	return bb.events
}

func (bb *blueBubbles) fetchServerInfo() (ServerInfo, error) {
	res, err := call[ServerInfo](bb, apiRequest{method: http.MethodGet, path: "/api/v1/server/info", client: clientProbe, unlocked: true, quiet: true})
	return res.Data, err
}

func numericOnly(s string) string {
	var result strings.Builder
	for _, char := range s {
		if unicode.IsDigit(char) {
			result.WriteRune(char)
		}
	}
	return result.String()
}

func (bb *blueBubbles) Capabilities() imessage.Capabilities {
	bb.healthMu.RLock()
	known := bb.hasServerInfo
	bb.healthMu.RUnlock()
	return bb.capabilities(known)
}

func (bb *blueBubbles) capabilities(known bool) imessage.Capabilities {
	privateAPI := bb.usingPrivateAPI.Load()
	return imessage.Capabilities{
		Known:               known,
		PrivateAPI:          privateAPI,
		CustomEmojiTapbacks: privateAPI && bb.customEmojiTapbacksConfigured(),
	}
}
