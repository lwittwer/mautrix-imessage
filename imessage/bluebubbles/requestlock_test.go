package bluebubbles

import (
	"errors"
	"net/http"
	"testing"
	"time"
)

// gated answers with h once release is closed, reporting each request on
// entered. It gives up when the client does.
func gated(entered chan<- struct{}, release <-chan struct{}, h bbRoute) bbRoute {
	return func(req *bbRequest) (int, any) {
		entered <- struct{}{}
		select {
		case <-release:
			return h(req)
		case <-req.Ctx.Done():
			return http.StatusServiceUnavailable, "client gone"
		}
	}
}

// inBackground runs fn and returns a channel with its result. A regressed
// call may return only after the test has failed, so it can't use t.
func inBackground(fn func() error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- fn() }()
	return done
}

func waitDone(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// lockSettle is how long a test waits before concluding that a request is
// queued. A request that is wrongly let through arrives well within it.
const lockSettle = 50 * time.Millisecond

const textPath = "/api/v1/message/text"

func sendText(bb *blueBubbles) error {
	_, err := bb.SendMessage(dm, "hello", "", 0)
	return err
}

// bbReads is every read that must not hold up a send, or wait for one.
var bbReads = []struct {
	name, route string
	// fallback is a route that must fail for the read to use route.
	fallback string
	read     func(bb *blueBubbles) error
}{
	{"attachment info", "GET /api/v1/attachment/att-1", "", func(bb *blueBubbles) error { return readAttachment(bb, "att-1") }},
	{"message query", "POST /api/v1/message/query", "", func(bb *blueBubbles) error { _, err := bb.GetMessagesWithLimit(dm, 1); return err }},
	{"chat message route", "GET /api/v1/chat/" + dm + "/message", "POST /api/v1/message/query", func(bb *blueBubbles) error { _, err := bb.GetMessagesWithLimit(dm, 1); return err }},
	{"message lookup", "POST /api/v1/message/query", "", func(bb *blueBubbles) error { _, err := bb.getMessage("msg-1"); return err }},
	{"message route", "GET /api/v1/message/msg-1", "POST /api/v1/message/query", func(bb *blueBubbles) error { _, err := bb.getMessage("msg-1"); return err }},
	{"breadcrumb lookup", "POST /api/v1/message/query", "", func(bb *blueBubbles) error { bb.breadcrumbTemplateFor("msg-1"); return nil }},
	{"chat query", "POST /api/v1/chat/query", "", func(bb *blueBubbles) error { _, err := bb.queryChats(0); return err }},
	{"last message", "GET /api/v1/chat/" + dm, "", func(bb *blueBubbles) error { _, err := bb.chatLastMessageGUID(dm); return err }},
	{"contacts", "GET /api/v1/contact", "", func(bb *blueBubbles) error { return bb.RefreshContactList() }},
	{"handle", "GET /api/v1/handle/+15551112222", "", func(bb *blueBubbles) error { _, err := bb.ResolveIdentifier("+15551112222"); return err }},
}

func readAttachment(bb *blueBubbles, guid string) error {
	file, err := bb.downloadAttachment(guid, nil)
	if err == nil {
		bb.removeTempFile(file.Path)
	}
	return err
}

func TestReadsAndSendsDoNotWaitForEachOther(t *testing.T) {
	t.Parallel()
	for _, tc := range bbReads {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			bb, _ := f.connector()
			t.Cleanup(bb.Stop) // unblocks everything if the test fails early
			if tc.fallback != "" {
				f.on(tc.fallback, fail(http.StatusNotFound, "not found"))
			}
			reading, sending := make(chan struct{}, 8), make(chan struct{}, 8)
			releaseRead, releaseSend := make(chan struct{}), make(chan struct{})
			f.on(tc.route, gated(reading, releaseRead, fail(http.StatusNotFound, "not found")))
			f.on("POST "+textPath, reply(Message{GUID: "sent-1"}))

			read := func() error {
				err := tc.read(bb)
				var notFound *HTTPStatusError
				if errors.As(err, &notFound) {
					return nil // the gated route's own answer
				}
				return err
			}
			readDone := inBackground(read)
			waitFor(t, reading, "the read to start")
			waitDone(t, inBackground(func() error { return sendText(bb) }), "a send during a stalled read")
			close(releaseRead)
			waitDone(t, readDone, "the read to finish")

			f.on("POST "+textPath, gated(sending, releaseSend, reply(Message{GUID: "sent-2"})))
			sendDone := inBackground(func() error { return sendText(bb) })
			waitFor(t, sending, "the send to start")
			waitDone(t, inBackground(read), "a read during a stalled send")
			close(releaseSend)
			waitDone(t, sendDone, "the send to finish")
		})
	}
}

// Sends, typing and group changes stay one at a time. So does getChat, whose
// result must not predate a group change that finishes before it is used.
func TestStalledSendBlocksLockedRequests(t *testing.T) {
	t.Parallel()
	const group = "iMessage;+;chat1"
	for _, tc := range []struct {
		name, method, path string
		request            func(bb *blueBubbles) error
	}{
		{"send", "POST", textPath, func(bb *blueBubbles) error {
			_, err := bb.SendMessage("iMessage;-;+15553334444", "other chat", "", 0)
			return err
		}},
		{"typing", "POST", "/api/v1/chat/" + dm + "/typing", func(bb *blueBubbles) error { return bb.SendTypingNotification(dm, true) }},
		{"rename", "PUT", "/api/v1/chat/" + group, func(bb *blueBubbles) error { return bb.SetGroupName(group, "new name") }},
		{"chat info", "GET", "/api/v1/chat/" + dm, func(bb *blueBubbles) error { _, err := bb.GetChatInfo(dm); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			bb, _ := f.connector()
			t.Cleanup(bb.Stop)
			bb.usingPrivateAPI.Store(true)
			sending, release := make(chan struct{}, 8), make(chan struct{})
			f.on(tc.method+" "+tc.path, reply(&Chat{GUID: dm}))
			f.on("POST "+textPath, gated(sending, release, reply(Message{GUID: "sent-1"})))

			sendDone := inBackground(func() error { return sendText(bb) })
			waitFor(t, sending, "the send to start")
			before := f.count(tc.method, tc.path)
			done := inBackground(func() error { return tc.request(bb) })
			time.Sleep(lockSettle)
			if got := f.count(tc.method, tc.path); got != before {
				t.Errorf("%s was sent while a send was in progress", tc.name)
			}
			close(release)
			waitDone(t, sendDone, "the stalled send")
			waitDone(t, done, "the request behind it")
		})
	}
}

// BlueBubbles converts an attachment when asked for its info, so those
// requests stay one at a time.
func TestAttachmentConversionsAreSerialized(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, _ := f.connector()
	t.Cleanup(bb.Stop)
	f.addAttachment(Attachment{GUID: "att-1"}, []byte("one"))
	f.addAttachment(Attachment{GUID: "att-2"}, []byte("two"))
	entered, release := make(chan struct{}, 8), make(chan struct{})
	f.on("GET /api/v1/attachment/att-1", gated(entered, release, f.serveAttachment))

	first := inBackground(func() error { return readAttachment(bb, "att-1") })
	waitFor(t, entered, "the first attachment info request")
	second := inBackground(func() error { return readAttachment(bb, "att-2") })
	time.Sleep(lockSettle)
	if n := f.count("GET", "/api/v1/attachment/att-2"); n != 0 {
		t.Error("a second attachment was requested during a conversion")
	}
	close(release)
	waitDone(t, first, "the first attachment")
	waitDone(t, second, "the second attachment")
	if n := f.count("GET", "/api/v1/attachment/att-2/download"); n != 1 {
		t.Errorf("the second attachment was downloaded %d times, want 1", n)
	}
}

// A read cut off by a dropped connection or by Stop leaves nothing locked.
func TestInterruptedReadReleasesLocks(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name      string
		interrupt func(f *fakeBB, bb *blueBubbles)
		stopped   bool
	}{
		{"connection dropped", func(f *fakeBB, _ *blueBubbles) { f.srv.CloseClientConnections() }, false},
		{"stopped", func(_ *fakeBB, bb *blueBubbles) { bb.Stop() }, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			bb, _ := f.connector()
			t.Cleanup(bb.Stop)
			f.addAttachment(Attachment{GUID: "att-2"}, []byte("two"))
			f.on("POST "+textPath, reply(Message{GUID: "sent-1"}))
			entered := make(chan struct{}, 8)
			f.on("GET /api/v1/attachment/att-1", gated(entered, nil, nil))

			first := inBackground(func() error { return readAttachment(bb, "att-1") })
			waitFor(t, entered, "the attachment info request")
			second := inBackground(func() error { return readAttachment(bb, "att-2") })
			tc.interrupt(f, bb)
			for _, r := range []struct {
				name    string
				done    <-chan error
				wantErr bool
			}{{"interrupted read", first, true}, {"read queued behind it", second, tc.stopped}} {
				select {
				case err := <-r.done:
					if (err != nil) != r.wantErr {
						t.Errorf("%s: %v, want error: %t", r.name, err, r.wantErr)
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("timed out waiting for the %s", r.name)
				}
			}
			if !tc.stopped {
				waitDone(t, inBackground(func() error { return sendText(bb) }), "a send after the interrupted read")
			}
		})
	}
}
