package bluebubbles

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// readRoute answers read receipts for chat, after started is closed and
// release is closed or the request is cancelled.
func readRoute(started chan<- struct{}, release <-chan struct{}) bbRoute {
	return func(req *bbRequest) (int, any) {
		if started != nil {
			close(started)
		}
		if release != nil {
			select {
			case <-release:
			case <-req.Ctx.Done():
			}
		}
		return http.StatusOK, nil
	}
}

func readPath(chat string) string { return "/api/v1/chat/" + chat + "/read" }

func waitFor(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func TestReadReceiptsNeedPrivateAPI(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(false)
	if err := bb.SendReadReceipt(dm, "msg-1"); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("expected ErrUnsupported, got %v", err)
	}
	if len(bb.readReceiptOrder) != 0 || f.count("", "/api") != 0 {
		t.Fatal("expected nothing queued or sent")
	}
}

// Read receipts are sent in the background, so a stalled one doesn't hold
// up sends or lookups.
func TestStalledReadReceiptDoesNotBlock(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	started, release := make(chan struct{}), make(chan struct{})
	f.on("POST "+readPath(dm), readRoute(started, release))
	f.on("POST /api/v1/message/text", reply(Message{GUID: "sent-during-stall", DateCreated: time.Now().UnixMilli(), Chats: []Chat{{GUID: dm}}}))
	f.on("GET /api/v1/chat/"+dm, reply(&Chat{GUID: dm, DisplayName: "Alice"}))
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	// Long enough that a send queued behind the receipt on bbRequestLock
	// can only finish once the receipt times out.
	bb.readReceiptTimeout = time.Minute
	go bb.readReceiptLoop()
	t.Cleanup(bb.Stop)
	defer close(release)

	if err := bb.SendReadReceipt(dm, "msg-1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, started, "the read receipt request")
	// Receipts skip bbRequestLock (8d6bda9: a stalled receipt held up every
	// send), so both finish while the receipt is still in flight.
	// Results go through a channel, not t.Errorf: a regressed call returns
	// only after the test has failed and finished.
	done := make(chan error, 2)
	go func() {
		resp, err := bb.SendMessage(dm, "hello", "", 0)
		if err == nil && resp.GUID != "sent-during-stall" {
			err = fmt.Errorf("unexpected response %+v", resp)
		}
		done <- err
	}()
	go func() {
		info, err := bb.GetChatInfo(dm)
		if err == nil && info.DisplayName != "Alice" {
			err = fmt.Errorf("unexpected chat info %+v", info)
		}
		done <- err
	}()
	for range 2 {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("send or lookup while a receipt is stalled: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a send or lookup waited behind the stalled receipt")
		}
	}
}

// Receipts queued behind a stalled one coalesce per chat, keeping queue order
// and refreshing the deadline.
func TestReadReceiptsCoalesce(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	started, release := make(chan struct{}), make(chan struct{})
	f.on("POST "+readPath("iMessage;-;chat-a"), readRoute(started, release))
	chatCDone := make(chan struct{})
	f.on("POST "+readPath("iMessage;-;chat-b"), reply(nil))
	f.on("POST "+readPath("iMessage;-;chat-c"), readRoute(chatCDone, nil))
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	go bb.readReceiptLoop()
	t.Cleanup(bb.Stop)

	if err := bb.SendReadReceipt("iMessage;-;chat-a", "m0"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, started, "chat-a's receipt")
	sendAll := func(chat string, msgs ...string) {
		for _, msg := range msgs {
			if err := bb.SendReadReceipt(chat, msg); err != nil {
				t.Fatal(err)
			}
		}
	}
	sendAll("iMessage;-;chat-b", "m1")
	bb.readReceiptMu.Lock()
	stale := time.Now().Add(-time.Minute)
	bb.readReceiptPending["iMessage;-;chat-b"] = stale
	bb.readReceiptMu.Unlock()
	sendAll("iMessage;-;chat-b", "m2", "m3", "m4")
	sendAll("iMessage;-;chat-c", "mc1")
	bb.readReceiptMu.Lock()
	order, deadline := slices.Clone(bb.readReceiptOrder), bb.readReceiptPending["iMessage;-;chat-b"]
	bb.readReceiptMu.Unlock()
	if !slices.Equal(order, []string{"iMessage;-;chat-b", "iMessage;-;chat-c"}) || !deadline.After(stale) {
		t.Fatalf("queue %v with chat-b deadline %v", order, deadline)
	}

	close(release)
	waitFor(t, chatCDone, "the queued receipts")
	var paths []string
	for _, req := range f.log("POST", "/api/v1/chat/") {
		paths = append(paths, req.Path)
	}
	if want := []string{readPath("iMessage;-;chat-a"), readPath("iMessage;-;chat-b"), readPath("iMessage;-;chat-c")}; !slices.Equal(paths, want) {
		t.Fatalf("sent %v, want %v", paths, want)
	}
}

// Marking many chats read while the first receipt is still in flight queues
// every distinct chat, then sends them one at a time in order once it finishes.
func TestReadReceiptsForManyChats(t *testing.T) {
	t.Parallel()
	const chats = 200
	f := newFakeBB(t)
	started, release, lastDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	want := make([]string, chats)
	for i := range chats {
		want[i] = readPath(fmt.Sprintf("iMessage;-;chat-%d", i))
		f.on("POST "+want[i], reply(nil))
	}
	f.on("POST "+want[0], readRoute(started, release))
	f.on("POST "+want[chats-1], readRoute(lastDone, nil))
	go bb.readReceiptLoop()
	t.Cleanup(bb.Stop)

	for i := range chats {
		if err := bb.SendReadReceipt(fmt.Sprintf("iMessage;-;chat-%d", i), "m1"); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			waitFor(t, started, "the first receipt")
		}
	}
	bb.readReceiptMu.Lock()
	queued := len(bb.readReceiptOrder)
	bb.readReceiptMu.Unlock()
	close(release)
	if queued != chats-1 {
		t.Fatalf("queued %d receipts behind the first, want %d", queued, chats-1)
	}
	waitFor(t, lastDone, "the last receipt")
	bb.readReceiptMu.Lock()
	drained := bb.readReceiptOrder == nil
	bb.readReceiptMu.Unlock()
	if !drained {
		t.Fatal("the drained queue kept its backing array")
	}
	var sent []string
	for _, req := range f.log("POST", "/api/v1/chat/") {
		sent = append(sent, req.Path)
	}
	if !slices.Equal(sent, want) {
		t.Fatalf("sent %d receipts %v, want every chat once in order", len(sent), sent)
	}
}

// An expired receipt is dropped unsent, and a receipt stuck until its
// timeout doesn't eat the budget of the one behind it.
func TestReadReceiptDeadlines(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("POST "+readPath("iMessage;-;slow"), func(req *bbRequest) (int, any) {
		<-req.Ctx.Done() // until the client gives up
		return http.StatusOK, nil
	})
	fastDone := make(chan struct{})
	f.on("POST "+readPath("iMessage;-;fast"), readRoute(fastDone, nil))
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	bb.readReceiptTimeout = 200 * time.Millisecond
	bb.readReceiptMaxQueueAge = 5 * time.Second

	if err := bb.sendReadReceiptNow(context.Background(), "iMessage;-;expired", time.Now().Add(-time.Second)); !errors.Is(err, context.DeadlineExceeded) || f.count("", "/api") != 0 {
		t.Fatalf("expected the expired receipt dropped unsent, got %v", err)
	}
	go bb.readReceiptLoop()
	t.Cleanup(bb.Stop)
	if err := errors.Join(bb.SendReadReceipt("iMessage;-;slow", "m1"), bb.SendReadReceipt("iMessage;-;fast", "m2")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, fastDone, "the receipt behind the stuck one")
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

func TestReadReceiptResponses(t *testing.T) {
	t.Parallel()
	const secret = "super-secret-bb-pw"
	respond := func(status int, body io.ReadCloser, err error) *http.Client {
		return &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if err != nil {
				return nil, err
			}
			return &http.Response{StatusCode: status, Body: body, Header: make(http.Header), Request: req}, nil
		})}
	}
	big := &countingReadCloser{r: bytes.NewReader(append([]byte("error leaked "+secret+" "), bytes.Repeat([]byte("A"), 64*1024)...))}
	cases := []struct {
		name    string
		client  *http.Client
		wantErr bool
		check   func(t *testing.T, err error)
	}{{
		name: "error status with a large body", client: respond(http.StatusInternalServerError, big, nil), wantErr: true,
		check: func(t *testing.T, err error) {
			if big.read.Load() > maxReadReceiptResponseBytes {
				t.Errorf("read %d bytes of the body", big.read.Load())
			}
		},
	}, {
		name: "transport error", client: respond(0, nil, errors.New("dial failed with "+secret)), wantErr: true,
		check: func(t *testing.T, err error) {
			if !strings.Contains(err.Error(), "REDACTED") {
				t.Errorf("expected a REDACTED marker in %v", err)
			}
		},
	}}
	for _, tc := range cases {
		bb, fb := newTestConnector(t)
		fb.cfg.BlueBubblesPassword = secret
		bb.httpClient = tc.client
		err := bb.sendReadReceiptNow(context.Background(), dm, time.Now().Add(time.Second))
		if (err != nil) != tc.wantErr || (err != nil && strings.Contains(err.Error(), secret)) {
			t.Errorf("%s: got %v", tc.name, err)
			continue
		}
		if tc.check != nil {
			tc.check(t, err)
		}
	}
}

// Stop cancels the receipt in flight and drops the queue; a restart gets a
// fresh worker.
func TestReadReceiptWorkerLifecycle(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	firstDone, secondStarted, restartedDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	secondCancelled := make(chan struct{})
	f.on("POST "+readPath("iMessage;-;chat-1"), readRoute(firstDone, nil))
	f.on("POST "+readPath("iMessage;-;chat-2"), func(req *bbRequest) (int, any) {
		close(secondStarted)
		<-req.Ctx.Done() // only Stop ends it
		close(secondCancelled)
		return http.StatusOK, nil
	})
	f.on("POST "+readPath("iMessage;-;chat-restarted"), readRoute(restartedDone, nil))
	bb, _ := f.connector()
	// Long enough that only Stop can end the request within waitFor.
	bb.readReceiptTimeout = time.Minute
	if err := bb.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bb.Stop)

	if err := bb.SendReadReceipt("iMessage;-;chat-1", "m1"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, firstDone, "the first receipt")
	if err := bb.SendReadReceipt("iMessage;-;chat-2", "m2"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, secondStarted, "the second receipt")
	if err := bb.SendReadReceipt("iMessage;-;chat-3", "m3"); err != nil {
		t.Fatal(err)
	}
	bb.Stop()
	waitFor(t, secondCancelled, "Stop to cancel the receipt in flight")
	bb.readReceiptMu.Lock()
	remaining := len(bb.readReceiptOrder)
	bb.readReceiptMu.Unlock()
	if remaining != 0 || f.count("POST", readPath("iMessage;-;chat-3")) != 0 {
		t.Fatalf("expected the queue dropped, %d left", remaining)
	}

	if err := bb.Start(); err != nil {
		t.Fatal(err)
	}
	if err := bb.SendReadReceipt("iMessage;-;chat-restarted", "m4"); err != nil {
		t.Fatal(err)
	}
	waitFor(t, restartedDone, "a receipt after restarting")
}

// A read receipt response that doesn't decode doesn't leak the password, even
// when the error quotes it.
func TestReadReceiptDecodeErrorIsRedacted(t *testing.T) {
	t.Parallel()
	const secret = "31415.9265"
	bb, fb := newTestConnector(t)
	fb.cfg.BlueBubblesPassword = secret
	serveBodies(bb, map[string]string{"/api/v1/chat/" + dm + "/read": `{"status":` + secret + `}`})
	if err := bb.sendReadReceiptNow(context.Background(), dm, time.Time{}); err == nil || strings.Contains(err.Error(), secret) {
		t.Fatalf("expected a redacted decode error, got %v", err)
	}
}
