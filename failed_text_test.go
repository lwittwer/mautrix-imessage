package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

// sendsText matches the sends, batched or not, of a message containing body.
func sendsText(body string) func(hsRequest) bool {
	return func(req hsRequest) bool {
		return (req.Route == "send" || req.Route == "batch_send") && strings.Contains(string(req.Body), body)
	}
}

// live bridges msgs as live messages, which also join the iMessage history,
// and waits for any retry they start.
func (r *tapbackRoom) live(t *testing.T, msgs ...*imessage.Text) {
	t.Helper()
	r.br.background.Wait() // the sender's first name sync
	for _, msg := range msgs {
		r.im.mu.Lock()
		r.im.history = append(r.im.history, msg)
		r.im.mu.Unlock()
		if ok, _ := r.portal.enqueue(imessage.MessageEvent{Message: msg}, time.Second); !ok {
			t.Fatalf("failed to enqueue %s", msg.GUID)
		}
		// The loop could take the flush first while the message is queued.
		waitUntil(t, func() bool { return len(r.portal.Events) == 0 }, "the message to be handled")
		flushPortalLoop(t, r.portal)
		r.br.background.Wait()
	}
}

func (r *tapbackRoom) expectTexts(t *testing.T, want ...string) {
	t.Helper()
	if got := r.texts(); !slices.Equal(got, want) {
		t.Errorf("room has %q, want %q", got, want)
	}
}

// pendingTexts returns how many texts will still be retried.
func (r *tapbackRoom) pendingTexts() (n int) {
	for _, entry := range r.portal.getTapbackRetry() {
		if entry.retryableText() {
			n++
		}
	}
	return n
}

// Messages that Matrix didn't accept are bridged, once, after a later message
// in the chat gets through, which used to move the next catch-up past them.
func TestFailedTextsAreRetried(t *testing.T) {
	t.Parallel()
	for name, status := range map[string]int{"rejected": http.StatusForbidden, "homeserver failing": http.StatusInternalServerError} {
		for _, hungry := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, hungryserv %v", name, hungry), func(t *testing.T) {
				t.Parallel()
				setup := func(t *testing.T) *tapbackRoom {
					t.Helper()
					if !hungry {
						return newTapbackRoom(t)
					}
					r := newTapbackRoom(t, withHungryBatchSend)
					enableBatchSend(r.br)
					return r
				}
				replay := func(t *testing.T, r *tapbackRoom, want ...string) {
					t.Helper()
					r.portal.forwardBackfill()
					r.live(t, r.text("last", time.Minute))
					r.expectTexts(t, append(want, "last")...)
					if n := r.pendingTexts(); n != 0 {
						t.Errorf("%d texts still to be retried", n)
					}
				}
				t.Run("live messages", func(t *testing.T) {
					t.Parallel()
					r := setup(t)
					unfail := r.hs.fail(sendsText("lost"), status, "M_UNKNOWN")
					r.live(t, r.text("lost-1", time.Second), r.text("lost-2", 2*time.Second))
					r.expectTexts(t)
					unfail()
					r.live(t, r.text("later", 3*time.Second))
					r.expectTexts(t, "later", "lost-1", "lost-2")
					replay(t, r, "later", "lost-1", "lost-2")
				})
				t.Run("live message after a restart", func(t *testing.T) {
					t.Parallel()
					r := setup(t)
					unfail := r.hs.fail(sendsText("lost"), status, "M_UNKNOWN")
					r.live(t, r.text("lost", time.Second), r.text("later", 2*time.Second))
					r.expectTexts(t, "later")
					r.br = restartBridge(t, r.br, r.hs)
					r.portal = r.br.GetPortalByMXID(room)
					unfail()
					r.portal.forwardBackfill()
					r.expectTexts(t, "later", "lost")
					replay(t, r, "later", "lost")
				})
				t.Run("backfill", func(t *testing.T) {
					t.Parallel()
					r := setup(t)
					unfail := r.hs.fail(sendsText("lost-2"), status, "M_UNKNOWN")
					r.backfill(r.text("lost-1", time.Second), r.text("lost-2", 2*time.Second), r.text("lost-3", 3*time.Second))
					want := []string{"lost-1", "later", "lost-2", "lost-3"}
					if hungry { // a batch fails as a whole
						want = []string{"later", "lost-1", "lost-2", "lost-3"}
					}
					unfail()
					r.live(t, r.text("later", 4*time.Second))
					r.expectTexts(t, want...)
					replay(t, r, want...)
				})
			})
		}
	}
}

// A message Matrix never accepts holds up neither the messages after it nor
// the others to be retried, and is given up on.
func TestRejectedTextIsGivenUpOn(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.hs.fail(sendsText("rejected"), http.StatusForbidden, "M_FORBIDDEN")
	unfail := r.hs.fail(sendsText("lost"), http.StatusForbidden, "M_FORBIDDEN")
	r.live(t, r.text("rejected", time.Second), r.text("lost", 2*time.Second))
	unfail()
	want := []string{"text-0", "lost"}
	r.live(t, r.text("text-0", 10*time.Second))
	r.expectTexts(t, want...)
	for i := 1; i < 8; i++ {
		guid := fmt.Sprintf("text-%d", i)
		r.live(t, r.text(guid, time.Duration(10+i)*time.Second))
		want = append(want, guid)
	}
	r.portal.forwardBackfill()
	r.expectTexts(t, want...)
	if n := r.hs.count(sendsText("rejected")); n != maxTapbackRetryAttempts {
		t.Errorf("sent the rejected message %d times, want %d", n, maxTapbackRetryAttempts)
	}
	if markers := r.retryMarkers(t); len(markers) != 0 {
		t.Errorf("still have retry markers %q", markers)
	}

	// As the newest message it stays within reach of the catch-up.
	for i := range 3 {
		r.live(t, r.text("rejected-last", 30*time.Second))
		r.portal.forwardBackfill()
		if n := r.hs.count(sendsText("rejected-last")); i == 2 && n > maxTapbackRetryAttempts+1 {
			t.Errorf("sent the newest rejected message %d times", n)
		}
	}
}

// While the homeserver is failing, one failed retry is enough to stop.
func TestRetriesStopWhileHomeserverFails(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.hs.fail(sendsText("lost"), http.StatusInternalServerError, "M_UNKNOWN")
	r.live(t, r.text("lost-1", time.Second), r.text("lost-2", 2*time.Second), r.text("later", 3*time.Second))
	if first, second := r.hs.count(sendsText("lost-1")), r.hs.count(sendsText("lost-2")); first != 2 || second != 1 {
		t.Errorf("sent the failed messages %d and %d times, want 2 and 1", first, second)
	}
	if n := r.pendingTexts(); n != 2 {
		t.Errorf("%d texts to be retried, want 2", n)
	}
}

// A send that reached the room although its response was lost isn't repeated.
func TestLostResponseIsNotSentTwice(t *testing.T) {
	t.Parallel()
	t.Run("live", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		r.hs.loseResponse(sendsText("lost"))
		r.live(t, r.text("lost", time.Second), r.text("later", 2*time.Second))
		r.expectTexts(t, "lost", "later")
		if n := r.pendingTexts(); n != 0 || r.br.DB.Message.GetByGUID(r.portal.GUID, "lost", 0) == nil {
			t.Errorf("expected the message stored, %d pending", n)
		}
	})
	t.Run("single backfill", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		r.hs.loseResponse(sendsText("lost"))
		r.backfill(r.text("before", time.Second), r.text("lost", 2*time.Second), r.text("after", 3*time.Second))
		r.live(t, r.text("later", 4*time.Second))
		r.expectTexts(t, "before", "lost", "later", "after")
	})
	t.Run("batch", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t, withHungryBatchSend)
		enableBatchSend(r.br)
		r.hs.loseResponse(on("batch_send"))
		r.backfill(r.text("lost-1", time.Second), r.text("lost-2", 2*time.Second))
		r.live(t, r.text("later", 3*time.Second))
		r.expectTexts(t, "lost-1", "lost-2", "later")
	})
}

// Only the parts of a message that failed are sent again.
func TestFailedPartIsRetried(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t, withBridge(func(cfg *config.BridgeConfig) { cfg.CaptionInMessage = false }))
	photo := func() *imessage.Text {
		msg := r.text("caption", time.Second)
		msg.Attachments = []imessage.Attachment{&imessage.FailedDownload{FileName: "photo.jpg", Err: "gone"}}
		return msg
	}
	unfail := r.hs.fail(sendsText("caption"), http.StatusForbidden, "M_FORBIDDEN")
	r.live(t, photo())
	unfail()
	r.live(t, r.text("later", 2*time.Second))
	r.expectTexts(t, "failed to download attachment: gone", "later", "caption")
	if last := r.br.DB.Message.GetLastByGUID(r.portal.GUID, "caption"); last == nil || last.Part != 1 {
		t.Errorf("expected the caption stored as part 1, got %+v", last)
	}
}

// A message that is gone from iMessage by the time it's retried is dropped,
// and the retries of one bridged meanwhile end.
func TestFailedTextGoneFromHistory(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	unfail := r.hs.fail(on("send", event.EventMessage.Type), http.StatusForbidden, "M_FORBIDDEN")
	r.live(t, r.text("gone", time.Second), r.text("resent", 2*time.Second))
	unfail()
	r.im.setHistory()
	r.live(t, r.text("resent", 2*time.Second))
	r.expectTexts(t, "resent")
	if markers := r.retryMarkers(t); len(markers) != 0 {
		t.Errorf("still have retry markers %q", markers)
	}
	fetches := r.im.callCount("GetMessagesSinceDate")
	r.live(t, r.text("later", 3*time.Second))
	if n := r.im.callCount("GetMessagesSinceDate") - fetches; n != 0 {
		t.Errorf("%d history fetches with nothing to retry", n)
	}
}
