package bluebubbles

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

// stopOnDownload makes the download of attachment guid stop bb and then hang
// until the client gives up on it.
func (f *fakeBB) stopOnDownload(bb *blueBubbles, guid string) {
	f.addAttachment(Attachment{GUID: guid, TransferName: guid}, []byte(guid))
	f.on("GET /api/v1/attachment/"+guid+"/download", func(req *bbRequest) (int, any) {
		bb.Stop()
		<-req.Ctx.Done()
		return http.StatusInternalServerError, "stopped"
	})
}

// attachmentRequests returns the paths of the attachment requests, in order.
func (f *fakeBB) attachmentRequests() []string {
	var paths []string
	for _, req := range f.log(http.MethodGet, "/api/v1/attachment/") {
		paths = append(paths, req.Path)
	}
	return paths
}

// Stopping during a history download ends the whole batch: nothing more is
// requested and the files that were already downloaded are removed.
func TestStopDuringHistoryDownload(t *testing.T) {
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)
	f := newFakeBB(t)
	bb, _ := f.connector()
	message := func(guids ...string) Message {
		msg := Message{
			GUID: "msg-" + guids[0], DateCreated: time.Now().UnixMilli(), Chats: []Chat{{GUID: dm}},
			Handle: Handle{Address: "+15551234567", Service: "iMessage"},
		}
		for _, guid := range guids {
			att := Attachment{GUID: guid, TransferName: guid, TotalBytes: int64(len(guid))}
			f.addAttachment(att, []byte(guid))
			msg.Attachments = append(msg.Attachments, att)
		}
		return msg
	}
	f.onChatMessages(dm, reply([]Message{message("a1"), message("b1", "b2", "b3"), message("c1")}))
	f.stopOnDownload(bb, "b2")

	history, err := bb.GetMessagesWithLimit(dm, 50)
	if history != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("got %d messages and error %v, want only a cancelled context", len(history), err)
	}
	want := []string{
		"/api/v1/attachment/a1", "/api/v1/attachment/a1/download",
		"/api/v1/attachment/b1", "/api/v1/attachment/b1/download",
		"/api/v1/attachment/b2", "/api/v1/attachment/b2/download",
	}
	if got := f.attachmentRequests(); !slices.Equal(got, want) {
		t.Errorf("requested %q, want %q", got, want)
	}
	if left, err := os.ReadDir(tmpDir); err != nil || len(left) != 0 {
		t.Errorf("left temp files %v, %v", left, err)
	}
}

// Attachments that weren't downloaded because of a stop still show as failed,
// so a live message never loses them silently, but each isn't tried and logged.
func TestStopSkipsRemainingAttachments(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, _ := f.connector()
	var logs bytes.Buffer
	bb.log = zerolog.New(zerolog.SyncWriter(&logs)).Level(zerolog.WarnLevel)
	f.stopOnDownload(bb, "a")
	out := bb.convertAttachments([]Attachment{
		{GUID: "a", TransferName: "a", alternate: &Attachment{GUID: "a-copy"}},
		{GUID: "b", TransferName: "b"},
	}, true)
	for i, att := range out {
		if _, ok := att.(*imessage.FailedDownload); !ok {
			t.Errorf("attachment %d is %T, want a failed download", i, att)
		}
	}
	for _, guid := range []string{"a-copy", "b"} {
		if strings.Contains(logs.String(), `"`+guid+`"`) {
			t.Errorf("tried attachment %s after Stop:\n%s", guid, logs.String())
		}
	}
}
