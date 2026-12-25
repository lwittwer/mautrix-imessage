package bluebubbles

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// missingOnDisk is how BlueBubbles answers a download of a file that isn't on
// the Mac's disk and that it doesn't wait for, or stopped waiting for.
func missingOnDisk(*bbRequest) (int, any) {
	return http.StatusInternalServerError, bbRaw(`{"status":500,"message":"The server has encountered an error","error":{"type":"Server Error","message":"Attachment does not exist in disk!"}}`)
}

// downloadForce returns the force parameter of the only download of guid.
func downloadForce(t *testing.T, f *fakeBB, guid string) string {
	t.Helper()
	reqs := f.log(http.MethodGet, "/api/v1/attachment/"+guid+"/download")
	if len(reqs) != 1 {
		t.Fatalf("%s was downloaded %d times, want once", guid, len(reqs))
	}
	if reqs[0].Query.Has("original") || reqs[0].Query.Has("quality") {
		t.Errorf("%s: download asks to change the conversion: %v", guid, reqs[0].Query.Encode())
	}
	return reqs[0].Query.Get("force")
}

func messageWithFile(guid string, age time.Duration) Message {
	return Message{
		GUID:        "msg-" + guid,
		DateCreated: time.Now().Add(-age).UnixMilli(),
		Handle:      Handle{Address: "+15551234567", Service: "iMessage"},
		Chats:       []Chat{{GUID: dm}},
		Attachments: []Attachment{{GUID: guid, TransferName: "photo.heic", TotalBytes: 3}},
	}
}

// History doesn't wait for iCloud to deliver an old message's missing file,
// but still waits for files that may be arriving.
func TestHistoryDoesNotWaitForICloud(t *testing.T) {
	t.Parallel()
	for name, fetch := range map[string]func(bb *blueBubbles) ([]imessage.Message, error){
		"initial backfill": func(bb *blueBubbles) ([]imessage.Message, error) { return bb.GetMessagesWithLimit(dm, 50) },
		"catch-up backfill": func(bb *blueBubbles) ([]imessage.Message, error) {
			return bb.GetMessagesSinceDate(dm, time.Now().Add(-365*24*time.Hour))
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			// Newest first, as BlueBubbles sorts them.
			messages := []Message{
				messageWithFile("arriving", time.Minute),
				messageWithFile("arriving-late", 20*time.Hour),
				messageWithFile("present", 48*time.Hour),
				messageWithFile("missing", 48*time.Hour),
				messageWithFile("broken", 48*time.Hour),
			}
			for _, msg := range messages {
				f.addAttachment(msg.Attachments[0], []byte("abc"))
			}
			for _, guid := range []string{"missing", "arriving", "arriving-late"} {
				f.on("GET /api/v1/attachment/"+guid+"/download", missingOnDisk)
			}
			f.on("GET /api/v1/attachment/broken/download", fail(http.StatusInternalServerError, "disk error"))
			f.onChatMessages(dm, reply(messages))
			bb, _ := f.connector()

			history, err := fetch(bb)
			if err != nil || len(history) != len(messages) {
				t.Fatalf("got %d messages, %v", len(history), err)
			}
			atts := make(map[string]imessage.Attachment)
			for _, msg := range history {
				t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
				text := msg.(*imessage.Text)
				atts[strings.TrimPrefix(text.GUID, "msg-")] = text.Attachments[0]
			}
			for guid, want := range map[string]string{"arriving": "", "arriving-late": "", "present": "false", "missing": "false", "broken": "false"} {
				if got := downloadForce(t, f, guid); got != want {
					t.Errorf("%s was downloaded with force=%q, want %q", guid, got, want)
				}
			}
			localPath(t, atts["present"])
			for guid, saysICloud := range map[string]bool{"missing": true, "broken": false, "arriving": false} {
				failed, ok := atts[guid].(*imessage.FailedDownload)
				if !ok || strings.Contains(failed.Err, "iCloud") != saysICloud || strings.Contains(failed.Err, "HTTP 500") == saysICloud {
					t.Errorf("%s: unexpected failure %+v", guid, atts[guid])
				}
			}
		})
	}
}

// Outside history, a missing file is waited for however old its message is.
func TestLiveMessagesWaitForICloud(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, fb := f.connector()
	fb.captionInMessage = true // edits download their attachment
	live, caughtUp, edited := messageWithFile("live", 48*time.Hour), messageWithFile("caught-up", 48*time.Hour), messageWithFile("edited", 48*time.Hour)
	edited.DateEdited = time.Now().UnixMilli()
	for _, msg := range []Message{live, caughtUp, edited} {
		f.addAttachment(msg.Attachments[0], []byte("abc"))
	}

	if err := bb.emitMessage(live, asNew); err != nil {
		t.Fatal(err)
	}
	if err := bb.emitMessage(edited, asEdit); err != nil {
		t.Fatal(err)
	}
	f.onChatMessages(dm, reply([]Message{caughtUp}))
	since := time.Now().Add(-72 * time.Hour)
	if n, err := bb.catchUpChat(Chat{GUID: dm}, since, since); err != nil || n != 1 {
		t.Fatalf("caught up on %d messages, %v", n, err)
	}
	for _, guid := range []string{"live", "edited", "caught-up"} {
		msg := mustRecvMessage[imessage.Message](t, bb)
		t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
		if got := downloadForce(t, f, guid); got != "" {
			t.Errorf("%s was downloaded with force=%q, want BlueBubbles' default", guid, got)
		}
	}
}
