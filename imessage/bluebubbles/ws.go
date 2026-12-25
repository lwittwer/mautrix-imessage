package bluebubbles

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"time"

	"github.com/gorilla/websocket"
)

func (bb *blueBubbles) setWS(ws *websocket.Conn) {
	bb.wsMu.Lock()
	bb.ws = ws
	bb.wsMu.Unlock()
}

func (bb *blueBubbles) getWS() *websocket.Conn {
	bb.wsMu.Lock()
	ws := bb.ws
	bb.wsMu.Unlock()
	return ws
}

func (bb *blueBubbles) writeWSMessage(messageType int, data []byte) error {
	ws := bb.getWS()
	if ws == nil {
		return errors.New("websocket is not connected")
	}
	bb.wsWriteLock.Lock()
	defer bb.wsWriteLock.Unlock()
	_ = ws.SetWriteDeadline(time.Now().Add(defaultWSWriteTimeout))
	return ws.WriteMessage(messageType, data)
}

func (bb *blueBubbles) applyHandshakePayload(payload []byte) {
	var hs SocketIOHandshake
	if err := json.Unmarshal(payload, &hs); err != nil {
		bb.log.Warn().Err(err).Msg("Failed to parse Socket.IO handshake")
		return
	}
	if hs.PingInterval > 0 || hs.PingTimeout > 0 {
		timeout := time.Duration(hs.PingInterval+hs.PingTimeout)*time.Millisecond + 15*time.Second
		if timeout > 0 {
			bb.wsReadTimeout.Store(int64(timeout))
		}
		bb.log.Debug().Int64("pingIntervalMs", hs.PingInterval).Int64("pingTimeoutMs", hs.PingTimeout).Msg("Connected to BlueBubbles Socket.IO")
	}
}

func (bb *blueBubbles) connectToWebSocket() (*websocket.Conn, error) {
	wsURL, err := bb.wsURL()
	if err != nil {
		return nil, err
	}
	handshakeTimeout := bb.wsHandshakeTimeout

	dialer := *websocket.DefaultDialer
	dialer.HandshakeTimeout = handshakeTimeout
	ws, resp, err := dialer.DialContext(bb.context(), wsURL, nil)
	if err != nil {
		if resp != nil && resp.Body != nil {
			_ = resp.Body.Close()
		}
		return nil, bb.sanitizeError(err)
	}

	deadline := time.Now().Add(handshakeTimeout)
	_ = ws.SetWriteDeadline(deadline)
	if err := ws.WriteMessage(websocket.TextMessage, []byte("40")); err != nil {
		_ = ws.Close()
		return nil, err
	}

	// Wait for the server's Socket.IO namespace acceptance ("40") within the handshake deadline.
	for {
		if err := bb.context().Err(); err != nil {
			_ = ws.Close()
			return nil, err
		}
		_ = ws.SetReadDeadline(deadline)
		_, payload, err := ws.ReadMessage()
		if err != nil {
			_ = ws.Close()
			return nil, fmt.Errorf("failed waiting for BlueBubbles Socket.IO namespace acknowledgment: %w", err)
		}

		connected, err := bb.handleControlFrame(payload, func(data []byte) error {
			_ = ws.SetWriteDeadline(deadline)
			return ws.WriteMessage(websocket.TextMessage, data)
		})
		if err != nil {
			_ = ws.Close()
			return nil, fmt.Errorf("BlueBubbles Socket.IO handshake failed: %w", err)
		}
		if connected {
			return ws, nil
		}
	}
}

// handleControlFrame handles the Engine.IO and Socket.IO control frames, using
// write to answer pings. It reports whether payload acknowledged the namespace
// connection ("40").
func (bb *blueBubbles) handleControlFrame(payload []byte, write func([]byte) error) (connected bool, err error) {
	switch {
	case bytes.HasPrefix(payload, []byte("0{")):
		// Engine.IO open: 0{"sid":"...","pingInterval":25000,"pingTimeout":20000}
		bb.applyHandshakePayload(payload[1:])
	case bytes.HasPrefix(payload, []byte("2")):
		// Engine.IO ping ("2" or "2probe") -> pong ("3" or "3probe")
		if err := write(append([]byte("3"), payload[1:]...)); err != nil {
			return false, fmt.Errorf("failed to write pong: %w", err)
		}
	case bytes.HasPrefix(payload, []byte("40")):
		bb.log.Debug().Msg("BlueBubbles Socket.IO namespace connected")
		return true, nil
	case bytes.HasPrefix(payload, []byte("44")):
		return false, fmt.Errorf("namespace rejected: %s", strings.TrimSpace(string(payload[2:])))
	case bytes.HasPrefix(payload, []byte("41")):
		return false, errors.New("BlueBubbles requested disconnect")
	}
	return false, nil
}

// markConnected records a new websocket connection and returns when the
// previous one was lost (UnixNano, or 0).
func (bb *blueBubbles) markConnected(ws *websocket.Conn) int64 {
	bb.setWS(ws)
	prevDisconnect := bb.disconnectedAt.Swap(0)
	bb.wsConnected.Store(true)
	bb.connectedSince.Store(time.Now().UnixNano())
	bb.healthMu.Lock()
	bb.lastDisconnectErr = ""
	bb.healthMu.Unlock()
	return prevDisconnect
}

// markDisconnected records losing (or failing to make) the websocket
// connection and tells the bridge.
func (bb *blueBubbles) markDisconnected(errCode string, err error) {
	bb.wsConnected.Store(false)
	bb.disconnectedAt.CompareAndSwap(0, time.Now().UnixNano())
	bb.healthMu.Lock()
	bb.lastDisconnectErr = err.Error()
	bb.healthMu.Unlock()
	bb.sendBridgeState("TRANSIENT_DISCONNECT", errCode, err.Error())
}

func (bb *blueBubbles) wsLoop() {
	for {
		err := bb.readWSFrame()
		if err == nil {
			continue
		}
		if bb.context().Err() != nil {
			bb.log.Debug().Msg("BlueBubbles WebSocket loop stopped")
			return
		}
		bb.log.Error().Err(err).Msg("Error reading from BlueBubbles WebSocket")
		bb.markDisconnected("bb-ws-disconnected", err)
		bb.stopListening()

		if !bb.reconnect() {
			return
		}
	}
}

func (bb *blueBubbles) readWSFrame() error {
	ws := bb.getWS()
	if ws == nil {
		return errors.New("websocket is not connected")
	}

	_ = ws.SetReadDeadline(time.Now().Add(time.Duration(bb.wsReadTimeout.Load())))

	_, payload, err := ws.ReadMessage()
	if err != nil {
		return err
	}

	if !bytes.HasPrefix(payload, []byte("42")) {
		_, err := bb.handleControlFrame(payload, func(data []byte) error {
			return bb.writeWSMessage(websocket.TextMessage, data)
		})
		return err
	}
	var frame []json.RawMessage
	if err := json.Unmarshal(payload[2:], &frame); err != nil || len(frame) < 2 {
		bb.log.Warn().Err(err).Bytes("payload", payload).Msg("Ignoring malformed BlueBubbles websocket event")
		return nil
	}
	var name string
	if err := json.Unmarshal(frame[0], &name); err != nil {
		bb.log.Warn().Err(err).Bytes("payload", payload).Msg("Ignoring BlueBubbles websocket event without a name")
		return nil
	}
	bb.lastEventAt.Store(time.Now().UnixNano())
	if err := bb.handleEvent(name, frame[1]); err != nil {
		bb.log.Warn().Err(err).Str("event", name).Msg("Failed to handle BlueBubbles websocket event")
	}
	return nil
}

func (bb *blueBubbles) reconnect() bool {
	delay := bb.reconnectBaseDelay
	attempt := 0
	for {
		attempt++
		// Apply ±20% jitter so reconnects don't synchronize
		jitterFactor := 0.8 + rand.Float64()*0.4
		sleepTime := time.Duration(float64(delay) * jitterFactor)
		bb.log.Info().Int("attempt", attempt).Dur("sleepTime", sleepTime).Msg("Sleeping before reconnecting to BlueBubbles WebSocket...")

		timer := time.NewTimer(sleepTime)
		select {
		case <-bb.context().Done():
			timer.Stop()
			return false
		case <-timer.C:
		}

		ws, err := bb.connectToWebSocket()
		if err != nil {
			bb.log.Error().Err(err).Int("attempt", attempt).Msg("Error reconnecting to BlueBubbles WebSocket")
			delay *= 2
			delay = min(delay, bb.reconnectMaxDelay)
			continue
		}

		now := time.Now()
		prevDisconnect := bb.markConnected(ws)
		bb.reconnectCount.Add(1)
		bb.refreshPrivateAPI()
		bb.sendBridgeState("CONNECTED", "", "")
		bb.log.Info().Int("attempt", attempt).Msg("Successfully reconnected to BlueBubbles WebSocket")

		catchUpSince := bb.computeCatchUpSince(prevDisconnect, now)
		go bb.runReconnectCatchUp(catchUpSince)
		return true
	}
}

func (bb *blueBubbles) stopListening() {
	bb.wsConnected.Store(false)
	bb.wsMu.Lock()
	ws := bb.ws
	bb.ws = nil
	bb.wsMu.Unlock()

	if ws != nil {
		bb.wsWriteLock.Lock()
		_ = ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
		if err := ws.WriteMessage(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")); err != nil {
			bb.log.Debug().Err(err).Msg("Failed to send WebSocket close frame")
		}
		bb.wsWriteLock.Unlock()
		_ = ws.Close()
	}
}

func (bb *blueBubbles) wsURL() (string, error) {
	u, err := bb.serverURL("http", "https", "ws", "wss")
	if err != nil {
		return "", err
	}
	switch u.Scheme {
	case "https":
		u.Scheme = "wss"
	case "http":
		u.Scheme = "ws"
	}
	u.Path = joinBasePath(u.Path, "socket.io/")
	q := u.Query()
	q.Set("guid", bb.bridge.GetConnectorConfig().BlueBubblesPassword)
	q.Set("EIO", "4")
	q.Set("transport", "websocket")
	u.RawQuery = q.Encode()
	return u.String(), nil
}
