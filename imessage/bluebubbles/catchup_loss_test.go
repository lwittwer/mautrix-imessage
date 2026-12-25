package bluebubbles

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

// missedAccount serves n chats that each missed one message at created, named
// "missed-<i>". before runs ahead of every message query and may answer it.
func missedAccount(f *fakeBB, n int, created time.Time, before func(chat int) (int, any)) {
	chats := make([]Chat, n)
	for i := range chats {
		chat := fmt.Sprintf("iMessage;-;+1555000000%d", i)
		msg := Message{
			GUID: fmt.Sprintf("missed-%d", i), DateCreated: created.UnixMilli(), Text: "missed",
			Handle: Handle{Address: chat[11:], Service: "iMessage"}, Chats: []Chat{{GUID: chat}},
		}
		chats[i] = Chat{GUID: chat, LastMessage: &msg}
		f.onChatMessages(chat, func(*bbRequest) (int, any) {
			if status, data := before(i); status != 0 {
				return status, data
			}
			return http.StatusOK, page([]Message{msg}, 1, 1, 100, 0)
		})
	}
	f.on("POST /api/v1/chat/query", reply(page(chats, int64(n), int64(n), 1000, 0)))
}

// startedAfterOutage returns a started connector whose next reconnect ends an
// outage that began at lost.
func startedAfterOutage(t *testing.T, f *fakeBB, lost time.Time) (*blueBubbles, *wsConn) {
	t.Helper()
	bb, _ := f.connector()
	bb.catchUpOverlap = time.Minute
	bb.catchUpRetryDelay = time.Millisecond
	return bb, startAfterOutage(t, f, bb, lost)
}

func startAfterOutage(t *testing.T, f *fakeBB, bb *blueBubbles, lost time.Time) *wsConn {
	t.Helper()
	if err := bb.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bb.Stop)
	bb.disconnectedAt.Store(lost.UnixNano())
	return f.nextConn(t)
}

// recvGUIDs waits for every new message in want, ignoring repeats, edits and
// other messages.
func recvGUIDs(t *testing.T, bb *blueBubbles, want ...string) {
	t.Helper()
	missing := map[string]bool{}
	for _, guid := range want {
		missing[guid] = true
	}
	deadline := time.After(5 * time.Second)
	for len(missing) > 0 {
		msg, ok := recvMessage(bb, deadline)
		if !ok {
			t.Fatalf("%d of %d messages never delivered: %v", len(missing), len(want), missing)
		}
		if _, isText := msg.(*imessage.Text); isText {
			delete(missing, msg.Header().GUID)
		}
	}
}

// If the connection drops again during a catch-up, the chats it hadn't reached
// are caught up after the next reconnect, though they missed their messages
// long before the second disconnect.
func TestCatchUpAfterSecondDisconnect(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	now := time.Now()
	var down, dropped atomic.Bool
	missedAccount(f, 4, now.Add(-time.Hour), func(chat int) (int, any) {
		if chat == 2 && dropped.CompareAndSwap(false, true) {
			// Fails the rest of this catch-up, which ends after the reconnect.
			down.Store(true)
			f.nextConn(t).send("41")
			f.reconnected(t)
		} else if chat == 0 {
			down.Store(false)
		}
		if down.Load() {
			return http.StatusBadGateway, "down"
		}
		return 0, nil
	})
	bb, conn := startedAfterOutage(t, f, now.Add(-2*time.Hour))
	conn.send("41")
	recvGUIDs(t, bb, "missed-0", "missed-1", "missed-2", "missed-3")
}

// A catch-up that fails while the connection stays up is retried without
// waiting for another disconnect, also when the chat list was what failed.
func TestCatchUpRetriesWhileConnected(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	now := time.Now()
	var failed atomic.Bool
	missedAccount(f, 2, now.Add(-time.Hour), func(chat int) (int, any) {
		if chat == 1 && failed.CompareAndSwap(false, true) {
			return http.StatusInternalServerError, "busy"
		}
		return 0, nil
	})
	list := f.route("POST", "/api/v1/chat/query")
	var lists atomic.Int32
	f.on("POST /api/v1/chat/query", func(req *bbRequest) (int, any) {
		if lists.Add(1) == 1 {
			return http.StatusInternalServerError, "busy"
		}
		return list(req)
	})
	bb, conn := startedAfterOutage(t, f, now.Add(-2*time.Hour))
	conn.send("41")
	recvGUIDs(t, bb, "missed-0", "missed-1")
	if n := bb.reconnectCount.Load(); n != 1 {
		t.Fatalf("expected one reconnect, got %d", n)
	}
}

// A chat that always fails is given up on after catchUpMaxTries, so the next
// catch-up starts from its own disconnect.
func TestCatchUpGivesUpOnFailingChat(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	now := time.Now()
	var tries atomic.Int32
	missedAccount(f, 2, now.Add(-time.Second), func(chat int) (int, any) {
		if chat == 0 {
			return 0, nil
		}
		tries.Add(1)
		return http.StatusInternalServerError, "corrupt chat"
	})
	bb, _ := f.connector()
	bb.catchUpOverlap = time.Minute
	bb.catchUpRetryDelay = time.Millisecond
	gaveUp := make(chan struct{})
	bb.log = zerolog.New(io.Discard).Hook(zerolog.HookFunc(func(_ *zerolog.Event, level zerolog.Level, msg string) {
		if level == zerolog.ErrorLevel && strings.HasPrefix(msg, "Giving up") {
			close(gaveUp)
		}
	}))
	conn := startAfterOutage(t, f, bb, now.Add(-2*time.Hour))
	conn.send("41")
	conn = f.nextConn(t)
	waitFor(t, gaveUp, "the last try")
	recvGUIDs(t, bb, "missed-0")
	if h := bb.Health(); h.LastCatchUpErr == "" {
		t.Error("expected the failure in the health report")
	}
	if n := tries.Load(); n != catchUpMaxTries {
		t.Fatalf("expected %d tries, got %d", catchUpMaxTries, n)
	}

	// Nothing is left to run: no request and, after many times the retry
	// delay, no retry.
	time.Sleep(100 * time.Millisecond)
	if n := f.count("POST", "/api/v1/chat/query"); n != catchUpMaxTries || !bb.takeMissedSince().IsZero() {
		t.Fatalf("expected the catch-ups to stop after %d, got %d", catchUpMaxTries, n)
	}

	before := f.count("POST", "/api/v1/message/query")
	queried := make(chan struct{}, 16)
	list := f.route("POST", "/api/v1/message/query")
	f.on("POST /api/v1/message/query", func(req *bbRequest) (int, any) {
		defer func() { queried <- struct{}{} }()
		return list(req)
	})
	conn.send("41")
	select {
	case <-queried:
	case <-time.After(5 * time.Second):
		t.Fatal("no catch-up after the second disconnect")
	}
	var query MessageQueryRequest
	next := f.log("POST", "/api/v1/message/query")[before]
	next.decode(t, &query)
	if after := time.UnixMilli(*query.After); after.Before(now.Add(-time.Hour)) {
		t.Fatalf("expected the catch-up to start at the second disconnect, started %s before", now.Sub(after))
	}
}

// Replaying a window again doesn't bring back tapbacks that were changed or
// removed in it: only each sender's last one counts. Messages that refer to
// another without being tapbacks are all kept.
func TestCatchUpSkipsReplacedTapbacks(t *testing.T) {
	t.Parallel()
	now := time.Now()
	from := Handle{Address: "+15551234567", Service: "iMessage"}
	tapback := func(i int, kind, target string, fromMe bool) Message {
		return Message{
			GUID: "tb-" + strconv.Itoa(i), DateCreated: now.UnixMilli() + int64(i), Handle: from, IsFromMe: fromMe, Text: "x",
			AssociatedMessageGUID: target, AssociatedMessageType: FlexString(kind),
		}
	}
	const target, other = "p:0/11111111-1111-1111-1111-111111111111", "p:0/22222222-2222-2222-2222-222222222222"
	msgs := []Message{
		tapback(1, "love", target, false), tapback(2, "sticker", target, false), tapback(3, "like", target, true),
		tapback(4, "-love", target, false), tapback(5, "love", other, false), tapback(6, "sticker", target, false),
	}
	slices.Reverse(msgs)
	f := newFakeBB(t)
	f.onChatMessages(dm, reply(page(msgs, 6, 6, 100, 0)))
	bb, _ := f.connector()
	if _, err := bb.catchUpChat(Chat{GUID: dm}, now.Add(-time.Minute), now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	var got []string
	for msg, ok := recvMessage(bb, nil); ok; msg, ok = recvMessage(bb, nil) {
		got = append(got, msg.Header().GUID)
		imessage.RemoveTempFiles(msg)
	}
	if want := []string{"tb-2", "tb-3", "tb-4", "tb-5", "tb-6"}; !slices.Equal(got, want) {
		t.Fatalf("replayed %v, want %v", got, want)
	}
}

// liveServer answers dm's message query with every message sent through live
// so far, as BlueBubbles does.
type liveServer struct {
	bb   *blueBubbles
	mu   sync.Mutex
	msgs []Message
}

func newLiveServer(t *testing.T, f *fakeBB) *liveServer {
	t.Helper()
	s := &liveServer{}
	f.onChatMessages(dm, func(req *bbRequest) (int, any) {
		var q MessageQueryRequest
		req.decode(t, &q)
		s.mu.Lock()
		defer s.mu.Unlock()
		newest := slices.Clone(s.msgs)
		slices.Reverse(newest)
		end := min(q.Offset+q.Limit, len(newest))
		return http.StatusOK, page(newest[q.Offset:end], int64(end-q.Offset), int64(len(newest)), int64(q.Limit), int64(q.Offset))
	})
	f.on("POST /api/v1/chat/query", func(*bbRequest) (int, any) {
		s.mu.Lock()
		defer s.mu.Unlock()
		if len(s.msgs) == 0 {
			return http.StatusOK, page([]Chat{}, 0, 0, 1000, 0)
		}
		return http.StatusOK, page([]Chat{{GUID: dm, LastMessage: &s.msgs[len(s.msgs)-1]}}, 1, 1, 1000, 0)
	})
	s.bb, _, _ = f.started(t)
	return s
}

func (s *liveServer) add(raw Message) Message {
	raw.Chats = []Chat{{GUID: dm}}
	raw.Handle = Handle{Address: "+15551234567", Service: "iMessage"}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.msgs = append(s.msgs, raw)
	return raw
}

// live adds raw and delivers its websocket event.
func (s *liveServer) live(t *testing.T, raw Message) {
	t.Helper()
	if err := s.bb.handleNewMessage(s.add(raw)); err != nil {
		t.Fatal(err)
	}
}

// Live messages that arrive while the event buffer is full are caught up once
// it has room, without a disconnect. Those with attachments don't leave temp
// files behind.
func TestDroppedLiveMessagesAreCaughtUp(t *testing.T) {
	// Not parallel: it sets TMPDIR to count temp files.
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "att"}, []byte("bytes"))
	s := newLiveServer(t, f)
	start := time.Now().UnixMilli()
	var want []string
	for i := range cap(s.bb.events) + 44 {
		raw := Message{GUID: fmt.Sprintf("live-%d", i), DateCreated: start + int64(i), Text: "live"}
		if i == cap(s.bb.events) {
			raw.Attachments = []Attachment{{GUID: "att"}}
			// Catch-up must start when it was sent, not when it was edited.
			raw.DateEdited = start + 1000
		}
		s.live(t, raw)
		want = append(want, raw.GUID)
	}
	if files, err := os.ReadDir(tmp); err != nil || len(files) != 0 {
		t.Fatalf("expected the dropped message's temp file removed, got %v, %v", files, err)
	}
	if n := f.count("POST", "/api/v1/chat/query"); n != 0 {
		t.Fatalf("expected no catch-up while the buffer is full, got %d", n)
	}
	recvGUIDs(t, s.bb, want...)
}

// Catch-up fills at most half of the event buffer, so live events, including
// receipts that no catch-up could replay, still fit.
func TestCatchUpLeavesRoomForLiveEvents(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	s := newLiveServer(t, f)
	now := time.Now()
	half := cap(s.bb.events) / 2
	for i := range cap(s.bb.events) + 44 {
		s.add(Message{GUID: fmt.Sprintf("missed-%d", i), DateCreated: now.UnixMilli() + int64(i), Text: "missed"})
	}
	done := make(chan error, 1)
	go func() { done <- s.bb.runReconnectCatchUp(now.Add(-time.Minute)) }()
	for deadline := time.Now().Add(5 * time.Second); len(s.bb.events) < half; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("catch-up didn't fill its half of the buffer")
		}
	}
	// A catch-up that ignored the limit would fill the buffer in this time.
	time.Sleep(100 * time.Millisecond)
	for i := range half {
		if !s.bb.emit(&imessage.ReadReceipt{ReadUpTo: strconv.Itoa(i)}) {
			t.Fatalf("live receipt %d of %d was dropped", i+1, half)
		}
	}
	// Stopping ends a catch-up that waits for room.
	s.bb.Stop()
	select {
	case err := <-done:
		if err == nil {
			t.Error("expected the interrupted catch-up to report an error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop didn't end the catch-up")
	}
}

// An edit that arrives after catch-up fetched its message but before that is
// queued reaches the portal first, which drops it. It is replayed afterwards.
func TestLiveEditDuringCatchUp(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	now := time.Now()
	from := Handle{Address: "+15551234567", Service: "iMessage"}
	original := Message{GUID: "msg", DateCreated: now.Add(-time.Second).UnixMilli(), Text: "before", Handle: from, Chats: []Chat{{GUID: dm}}}
	edited := original
	edited.DateEdited, edited.Text = now.UnixMilli(), "after"
	bb, fb, _ := f.started(t)
	var queries atomic.Int32
	f.on("POST /api/v1/chat/query", reply(page([]Chat{{GUID: dm, LastMessage: &original}}, 1, 1, 1000, 0)))
	f.onChatMessages(dm, func(*bbRequest) (int, any) {
		if queries.Add(1) > 1 {
			fb.mu.Lock()
			fb.messagesSince = map[string][]string{dm: {"msg"}}
			fb.mu.Unlock()
			return http.StatusOK, page([]Message{edited}, 1, 1, 100, 0)
		}
		if err := bb.handleMessageUpdated(edited); err != nil {
			t.Error(err)
		}
		return http.StatusOK, page([]Message{original}, 1, 1, 100, 0)
	})
	bb.requestCatchUp(now.Add(-time.Minute))
	mustRecvMessage[*imessage.Edit](t, bb)
	if text := mustRecvMessage[*imessage.Text](t, bb); text.Body != "before" {
		t.Fatalf("unexpected replay %+v", text)
	}
	if edit := mustRecvMessage[*imessage.Edit](t, bb); edit.Body != "after" {
		t.Fatalf("unexpected edit %+v", edit)
	}
}

// A dropped rename isn't replayed over a later one that got through.
func TestCatchUpSkipsReplacedRename(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	now := time.Now()
	f.onChatMessages(dm, reply(page([]Message{
		{GUID: "second", DateCreated: now.UnixMilli(), ItemType: itemTypeName, GroupTitle: "B"},
		{GUID: "first", DateCreated: now.UnixMilli() - 1, ItemType: itemTypeName, GroupTitle: "A"},
	}, 2, 2, 100, 0)))
	bb, fb := f.connector()
	fb.messagesSince = map[string][]string{dm: {"second"}}
	if n, err := bb.catchUpChat(Chat{GUID: dm}, now.Add(-time.Minute), now.Add(-time.Hour)); err != nil || n != 0 {
		t.Fatalf("expected nothing replayed, got %d, %v", n, err)
	}
}

// Live messages that keep overflowing the buffer can't make catch-ups run
// back to back, and they stop once the messages do. After a catch-up, only
// live events that fill the other half of the buffer start another.
func TestCatchUpsStopAfterOverload(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	s := newLiveServer(t, f)
	fb, ok := s.bb.bridge.(*fakeBridge)
	if !ok {
		t.Fatal("not a fake bridge")
	}
	const live = 2000
	delivered := make(chan struct{})
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		seen := make(map[string]bool)
		for {
			select {
			case evt := <-s.bb.events:
				msg, ok := evt.(imessage.MessageEvent)
				if !ok || seen[msg.Message.Header().GUID] {
					continue
				}
				guid := msg.Message.Header().GUID
				seen[guid] = true
				fb.mu.Lock()
				fb.messagesSince = map[string][]string{dm: append(fb.messagesSince[dm], guid)}
				fb.mu.Unlock()
				if len(seen) == live {
					close(delivered)
				}
				time.Sleep(200 * time.Microsecond)
			case <-stop:
				return
			}
		}
	}()
	start := time.Now().UnixMilli()
	for i := range live {
		s.live(t, Message{GUID: fmt.Sprintf("live-%d", i), DateCreated: start + int64(i), Text: "live"})
	}
	waitFor(t, delivered, "every live message")
	// Wait until no catch-up started for several polls.
	passes, quiet := 0, 0
	for deadline := time.Now().Add(10 * time.Second); quiet < 5; quiet++ {
		if time.Now().After(deadline) {
			t.Fatalf("catch-ups went on after the messages stopped, %d so far", passes)
		}
		time.Sleep(catchUpRoomPoll)
		if n := f.count("POST", "/api/v1/chat/query"); n != passes {
			passes, quiet = n, 0
		}
	}
	if limit := live/(cap(s.bb.events)/2) + 1; passes == 0 || passes > limit {
		t.Fatalf("expected 1 to %d catch-ups, got %d", limit, passes)
	}
	t.Logf("%d catch-ups for %d messages", passes, live)
}
