package bluebubbles

import (
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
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

// recvGUIDs waits for every message in want, ignoring repeats and others.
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
		delete(missing, msg.Header().GUID)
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
