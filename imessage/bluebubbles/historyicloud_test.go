package bluebubbles

import (
	"net/http"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// History doesn't wait for iCloud to deliver an old message's missing file.
// Newer history, and live messages of any age, still wait for theirs.
func TestHistoryDoesNotWaitForICloud(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, _ := f.connector()
	message := func(guid string, age time.Duration) Message {
		att := Attachment{GUID: guid, TransferName: "photo.heic", TotalBytes: 3}
		f.addAttachment(att, []byte("abc"))
		return Message{
			GUID: "msg-" + guid, DateCreated: time.Now().Add(-age).UnixMilli(), Chats: []Chat{{GUID: dm}},
			Handle: Handle{Address: "+15551234567", Service: "iMessage"}, Attachments: []Attachment{att},
		}
	}
	f.onChatMessages(dm, reply([]Message{message("recent", 20*time.Hour), message("old", 48*time.Hour)}))
	history, err := bb.GetMessagesWithLimit(dm, 50)
	if err != nil || len(history) != 2 {
		t.Fatalf("got %d messages, %v", len(history), err)
	}
	if err := bb.emitMessage(message("live", 48*time.Hour), asNew); err != nil {
		t.Fatal(err)
	}
	for _, msg := range append(history, mustRecvMessage[imessage.Message](t, bb)) {
		t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
	}
	for guid, want := range map[string]string{"old": "false", "recent": "", "live": ""} {
		reqs := f.log(http.MethodGet, "/api/v1/attachment/"+guid+"/download")
		if len(reqs) != 1 || reqs[0].Query.Get("force") != want {
			t.Errorf("%s: want one download with force=%q, got %+v", guid, want, reqs)
		}
	}
}
