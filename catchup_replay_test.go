package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage/bluebubbles"
)

// catchUpServer is a BlueBubbles server with one chat. It sends no live
// events, so everything in msgs reaches the bridge through catch-up.
type catchUpServer struct {
	mu    sync.Mutex
	chat  string
	msgs  []map[string]any // oldest first
	conns chan *websocket.Conn
}

func (s *catchUpServer) set(guid string, fields map[string]any) {
	s.mu.Lock()
	defer s.mu.Unlock()
	i := slices.IndexFunc(s.msgs, func(m map[string]any) bool { return m["guid"] == guid })
	if i < 0 {
		i = len(s.msgs)
		s.msgs = append(s.msgs, map[string]any{
			"guid": guid, "dateCreated": time.Now().UnixMilli(), "chats": []any{map[string]any{"guid": s.chat}},
			"handle": map[string]any{"address": peer, "service": "iMessage"},
		})
	}
	for k, v := range fields {
		s.msgs[i][k] = v
	}
}

func (s *catchUpServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/socket.io") {
		upgrader := websocket.Upgrader{}
		ws, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		_, _, err = ws.ReadMessage()
		for _, frame := range []string{`0{"sid":"a","pingInterval":25000,"pingTimeout":20000}`, `40{"sid":"b"}`} {
			if err == nil {
				err = ws.WriteMessage(websocket.TextMessage, []byte(frame))
			}
		}
		s.conns <- ws
		for err == nil {
			_, _, err = ws.ReadMessage()
		}
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	data := []any{}
	answer := map[string]any{"status": 200}
	switch r.URL.Path {
	case "/api/v1/server/info":
		answer["data"] = map[string]any{"private_api": true}
	case "/api/v1/chat/query":
		answer["data"] = []any{map[string]any{"guid": s.chat, "lastMessage": s.msgs[len(s.msgs)-1]}}
	case "/api/v1/message/query":
		for _, msg := range slices.Backward(s.msgs) {
			data = append(data, msg)
		}
		answer["data"] = data
		answer["metadata"] = map[string]any{"limit": 100, "total": len(data), "count": len(data)}
	default:
		answer["data"] = data
	}
	if err := json.NewEncoder(w).Encode(answer); err != nil {
		w.WriteHeader(http.StatusInternalServerError)
	}
}

// Replaying the same span again and again bridges each message and change
// once, whatever happened to the messages in it.
func TestRepeatedCatchUpBridgesNothingTwice(t *testing.T) {
	t.Parallel()
	const group = "iMessage;+;chat1"
	s := &catchUpServer{chat: group, conns: make(chan *websocket.Conn, 8)}
	srv := httptest.NewServer(s)
	t.Cleanup(srv.Close)
	br, _, hs := newTestBridge(t)
	seedPortal(t, br, group, room)
	loginDoublePuppet(t, br, hs, "dp")
	br.Config.IMessage.BlueBubblesURL = srv.URL
	br.Config.IMessage.BlueBubblesPassword = "x"
	br.IM = bluebubbles.New(br)
	if err := br.IM.Start(); err != nil {
		t.Fatal(err)
	}
	go br.IMHandler.Start()

	// catchUp reconnects and waits until the newest message, and so
	// everything before it, was handled.
	rounds := 0
	catchUp := func() {
		t.Helper()
		rounds++
		marker := fmt.Sprintf("marker-%d", rounds)
		s.set(marker, map[string]any{"text": marker})
		if err := (<-s.conns).Close(); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, func() bool { return br.DB.Message.GetByGUID(group, marker, 0) != nil }, marker)
	}
	tapback := func(target, kind string) map[string]any {
		return map[string]any{"associatedMessageGuid": "p:0/" + target, "associatedMessageType": kind, "text": "reacted"}
	}
	const one, two, three = "00000000-0000-0000-0000-000000000001", "00000000-0000-0000-0000-000000000002", "00000000-0000-0000-0000-000000000003"
	s.set(one, map[string]any{"text": "one"})
	s.set(two, map[string]any{"text": "two"})
	s.set(three, map[string]any{"text": "three"})
	s.set("own", map[string]any{"text": "own", "isFromMe": true})
	s.set("born-edited", map[string]any{"text": "born edited", "dateEdited": time.Now().UnixMilli()})
	s.set("born-unsent", map[string]any{"dateRetracted": time.Now().UnixMilli()})
	s.set("love-1", tapback(one, "love"))
	s.set("love-2", tapback(two, "love"))
	s.set("rename-a", map[string]any{"itemType": 2, "groupTitle": "A"})
	s.set("member", map[string]any{"itemType": 1, "groupActionType": 0, "isFromMe": true})
	catchUp()
	// These change what the first catch-up bridged.
	s.set(one, map[string]any{"text": "one edited", "dateEdited": time.Now().UnixMilli()})
	s.set(three, map[string]any{"dateRetracted": time.Now().UnixMilli()})
	s.set("like-1", tapback(one, "like"))
	s.set("unlove-2", tapback(two, "-love"))
	s.set("rename-b", map[string]any{"itemType": 2, "groupTitle": "B"})
	catchUp()

	events := func() (ids []id.EventID) {
		for _, evt := range hs.events(room) {
			ids = append(ids, evt.ID)
		}
		return ids
	}
	before := events()
	catchUp()
	catchUp()
	if after := events(); len(after) != len(before)+2 {
		for _, evt := range hs.events(room)[len(before):] {
			t.Logf("%s %s", evt.Type, evt.Content)
		}
		t.Errorf("two repeated catch-ups sent %d events, want only the 2 new messages", len(after)-len(before))
	}

	messages, edits := bridgedMessages(hs)
	if want := []string{"one", "two", "three", "own", "born edited", "marker-1", "marker-2", "marker-3", "marker-4"}; !slices.Equal(messages, want) {
		t.Errorf("messages %q, want %q", messages, want)
	}
	if want := []string{"one edited"}; !slices.Equal(edits, want) {
		t.Errorf("edits %q, want %q", edits, want)
	}
	// The unsent message, and the replaced and the removed tapback.
	if got := redactedEvents(hs); len(got) != 3 {
		t.Errorf("redactions %v, want 3", got)
	}
	if n := len(hs.events(room, "m.reaction")); n != 3 {
		t.Errorf("%d reactions, want 3", n)
	}
	if name := hs.state(room, "m.room.name", "")["name"]; name != "B" {
		t.Errorf("room name %q, want B", name)
	}
}
