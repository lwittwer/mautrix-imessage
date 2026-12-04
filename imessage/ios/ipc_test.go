package ios

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"
	"time"

	"github.com/rs/zerolog"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
	"go.mau.fi/mautrix-imessage/ipc"
)

type stubBridge struct {
	cfg            imessage.PlatformConfig
	proc           *ipc.Processor
	reIDCalls      [][2]string
	messagesSince  []string
	bridgeStatuses []imessage.BridgeStatus
	pushKeys       []*imessage.PushKeyRequest
	pingStart      time.Time
	pingServer     time.Time
	pingEnd        time.Time
}

func (s *stubBridge) GetIPC() *ipc.Processor                       { return s.proc }
func (s *stubBridge) GetLog() log.Logger                           { return log.DefaultLogger }
func (s *stubBridge) GetZLog() *zerolog.Logger                     { l := zerolog.Nop(); return &l }
func (s *stubBridge) GetConnectorConfig() *imessage.PlatformConfig { return &s.cfg }
func (s *stubBridge) PingServer() (time.Time, time.Time, time.Time) {
	return s.pingStart, s.pingServer, s.pingEnd
}
func (s *stubBridge) SendBridgeStatus(state imessage.BridgeStatus) {
	s.bridgeStatuses = append(s.bridgeStatuses, state)
}
func (s *stubBridge) ReIDPortal(oldGUID, newGUID string, _ bool) bool {
	s.reIDCalls = append(s.reIDCalls, [2]string{oldGUID, newGUID})
	return true
}
func (s *stubBridge) GetMessagesSince(_ string, _ time.Time) []string {
	return s.messagesSince
}
func (s *stubBridge) SetPushKey(req *imessage.PushKeyRequest) {
	s.pushKeys = append(s.pushKeys, req)
}

func newTestConnector(t *testing.T, platform string) (*iOSConnector, *stubBridge, *io.PipeWriter, *json.Decoder, func()) {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	br := &stubBridge{
		cfg:        imessage.PlatformConfig{Platform: platform},
		pingStart:  time.Unix(1700000000, 0),
		pingServer: time.Unix(1700000001, 0),
		pingEnd:    time.Unix(1700000002, 0),
	}
	proc := ipc.NewCustomProcessor(outW, inR, log.DefaultLogger, false)
	br.proc = proc

	api := NewPlainiOSConnector(log.DefaultLogger, br)
	api.SetIPC(proc)
	conn := api.(*iOSConnector)

	ready := false
	if err := conn.Start(func() { ready = true }); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !ready {
		t.Fatal("Start did not invoke readyCallback")
	}

	done := make(chan struct{})
	go func() {
		proc.Loop()
		close(done)
	}()

	cleanup := func() {
		_ = inW.Close()
		<-done
		_ = outW.Close()
		_ = outR.Close()
	}
	return conn, br, inW, json.NewDecoder(outR), cleanup
}

func TestIPCProtocolFramingAndPingResponseWireFormat(t *testing.T) {
	_, _, inW, outDec, cleanup := newTestConnector(t, "ios")
	defer cleanup()

	// Unknown command with an ID must return command="error" with code="unknown-command".
	if _, err := inW.Write([]byte(`{"command":"no_such_cmd","id":7,"data":{}}` + "\n")); err != nil {
		t.Fatal(err)
	}
	var errMsg ipc.Message
	if err := outDec.Decode(&errMsg); err != nil {
		t.Fatal(err)
	}
	if errMsg.Command != ipc.CommandError || errMsg.ID != 7 {
		t.Fatalf("unexpected error frame: %+v", errMsg)
	}
	var ipcErr ipc.Error
	if err := json.Unmarshal(errMsg.Data, &ipcErr); err != nil {
		t.Fatal(err)
	}
	if ipcErr.Code != "unknown-command" {
		t.Fatalf("expected unknown-command error code, got %q", ipcErr.Code)
	}

	// ping_server must respond with start_ts, server_ts, end_ts JSON keys.
	if _, err := inW.Write([]byte(`{"command":"ping_server","id":8}` + "\n")); err != nil {
		t.Fatal(err)
	}
	var pingMsg ipc.Message
	if err := outDec.Decode(&pingMsg); err != nil {
		t.Fatal(err)
	}
	if pingMsg.Command != ipc.CommandResponse || pingMsg.ID != 8 {
		t.Fatalf("unexpected ping response frame: %+v", pingMsg)
	}
	var fields map[string]float64
	if err := json.Unmarshal(pingMsg.Data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"start_ts", "server_ts", "end_ts"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("ping_server response missing %q: %v", key, fields)
		}
	}
}

func TestIPCIncomingMessagePostprocessing(t *testing.T) {
	conn, _, inW, _, cleanup := newTestConnector(t, "ios")
	defer cleanup()

	payload := map[string]any{
		"command": IncomingMessage,
		"data": map[string]any{
			"guid":                   "msg-1",
			"timestamp":              1700000100.5,
			"text":                   "hello",
			"chat_guid":              "iMessage;-;+15550001",
			"sender_guid":            "iMessage;-;+15550001",
			"is_from_me":             false,
			"thread_originator_guid": "root-1",
			"thread_originator_part": 1,
			"associated_message": map[string]any{
				"target_guid": "p:0/root-1",
				"type":        2001,
			},
			"attachments": []map[string]any{
				{"file_name": "a.jpg", "path_on_disk": "/tmp/a.jpg", "mime_type": "image/jpeg"},
			},
		},
	}
	raw, _ := json.Marshal(payload)
	if _, err := inW.Write(append(raw, '\n')); err != nil {
		t.Fatal(err)
	}

	select {
	case msg := <-conn.MessageChan():
		if msg.Service != "iMessage" {
			t.Fatalf("expected service fallback to iMessage, got %q", msg.Service)
		}
		if msg.Sender.LocalID != "+15550001" {
			t.Fatalf("expected parsed sender +15550001, got %+v", msg.Sender)
		}
		if msg.Tapback == nil || msg.Tapback.TargetGUID != "root-1" || msg.Tapback.Type != imessage.TapbackLike {
			t.Fatalf("expected parsed tapback, got %+v", msg.Tapback)
		}
		if len(msg.Attachments) != 1 || msg.Attachment == nil {
			t.Fatalf("expected attachments to be preserved, got %+v", msg.Attachments)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for incoming IPC message")
	}
}

func TestIPCAndroidGuardsAndTapbackRemoveOffset(t *testing.T) {
	// Verify iOS suppresses Android-only bridge results while Android emits them.
	for _, tc := range []struct {
		platform    string
		wantEmitted bool
	}{
		{"ios", false},
		{"android", true},
	} {
		t.Run(tc.platform, func(t *testing.T) {
			var out bytes.Buffer
			proc := ipc.NewCustomProcessor(&out, bytes.NewReader(nil), log.DefaultLogger, false)
			br := &stubBridge{cfg: imessage.PlatformConfig{Platform: tc.platform}, proc: proc}
			api := NewPlainiOSConnector(log.DefaultLogger, br)
			api.SetIPC(proc)
			conn := api.(*iOSConnector)

			conn.SendMessageBridgeResult("SMS;-;+1555", "m1", id.EventID("$e1"), true)
			conn.SendBackfillResult("SMS;-;+1555", "bf1", true, nil)
			conn.NotifyUpcomingMessage(id.EventID("$e2"))

			emitted := out.Len() > 0
			if emitted != tc.wantEmitted {
				t.Fatalf("platform=%s: emitted=%v, want %v (buf=%q)", tc.platform, emitted, tc.wantEmitted, out.String())
			}
		})
	}

	// Verify SendTapback adds TapbackRemoveOffset (1000) when remove=true.
	conn, _, inW, outDec, cleanup := newTestConnector(t, "ios")
	defer cleanup()

	errCh := make(chan error, 1)
	go func() {
		_, err := conn.SendTapback("iMessage;-;+1555", "target-1", 0, imessage.TapbackLike, true)
		errCh <- err
	}()

	var req ipc.Message
	if err := outDec.Decode(&req); err != nil {
		t.Fatal(err)
	}
	if req.Command != ReqSendTapback {
		t.Fatalf("expected command %q, got %q", ReqSendTapback, req.Command)
	}
	var body SendTapbackRequest
	if err := json.Unmarshal(req.Data, &body); err != nil {
		t.Fatal(err)
	}
	if body.Type != imessage.TapbackLike+imessage.TapbackRemoveOffset {
		t.Fatalf("expected remove tapback type %d, got %d", imessage.TapbackLike+imessage.TapbackRemoveOffset, body.Type)
	}

	respBytes, _ := json.Marshal(ipc.OutgoingMessage{
		Command: ipc.CommandResponse,
		ID:      req.ID,
		Data:    imessage.SendResponse{GUID: "tb-1", UnixTime: 1700000200},
	})
	if _, err := inW.Write(append(respBytes, '\n')); err != nil {
		t.Fatal(err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("SendTapback failed: %v", err)
	}
}
