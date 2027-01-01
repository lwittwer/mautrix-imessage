package bluebubbles

import (
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// serveBefore answers a message query as BlueBubbles 1.9.12 does: newest
// first, up to limit, and with an inclusive "before".
func serveBefore(t *testing.T, before string, limit int, newestFirst []Message) (int, any) {
	t.Helper()
	cutoff, err := strconv.ParseInt(before, 10, 64)
	if err != nil {
		t.Errorf("bad before %q: %v", before, err)
	}
	messages := slices.DeleteFunc(slices.Clone(newestFirst), func(m Message) bool { return m.DateCreated > cutoff })
	total := int64(len(messages))
	messages = messages[:min(limit, len(messages))]
	return http.StatusOK, page(messages, int64(len(messages)), total, int64(limit), 0)
}

// The history before a live message is bounded by the server, so newer messages
// don't use up the limit. Messages from the same millisecond are dropped before
// their attachments are downloaded, and one from the millisecond before is kept.
func TestHistoryBeforeMessage(t *testing.T) {
	t.Parallel()
	const cutoff = int64(1700000005000)
	message := func(guid string, at int64) Message {
		return Message{
			GUID: guid, DateCreated: at, Text: guid, Chats: []Chat{{GUID: dm}},
			Handle:      Handle{Address: "+15551234567", Service: "iMessage"},
			Attachments: []Attachment{{GUID: "att-" + guid, TransferName: "photo.jpg", MimeType: "image/jpeg"}},
		}
	}
	for _, tc := range []struct {
		name     string
		messages []Message // newest first
		limit    int
		want     []string
	}{
		{"newer messages don't count", []Message{
			message("newer-2", cutoff+2000), message("newer-1", cutoff+1),
			message("just-before", cutoff-1), message("old-2", cutoff-1000), message("old-1", cutoff-2000),
		}, 2, []string{"old-2", "just-before"}},
		{"same millisecond", []Message{
			message("trigger", cutoff), message("tie", cutoff), message("just-before", cutoff-1),
		}, 10, []string{"just-before"}},
		{"nothing older", []Message{message("trigger", cutoff)}, 10, nil},
	} {
		for _, chatRoute := range []bool{false, true} {
			t.Run(tc.name+" chat route="+strconv.FormatBool(chatRoute), func(t *testing.T) {
				t.Parallel()
				f := newFakeBB(t)
				for _, msg := range tc.messages {
					f.addAttachment(msg.Attachments[0], []byte("abc"))
				}
				if chatRoute {
					f.onChatMessages(dm, fail(http.StatusNotFound, "Not Found"))
					f.on("GET /api/v1/chat/"+dm+"/message", func(req *bbRequest) (int, any) {
						limit, err := strconv.Atoi(req.Query.Get("limit"))
						if err != nil || limit != tc.limit || req.Query.Get("sort") != "DESC" {
							t.Errorf("unexpected query %v", req.Query)
							return http.StatusBadRequest, "bad query"
						}
						return serveBefore(t, req.Query.Get("before"), limit, tc.messages)
					})
				} else {
					f.onChatMessages(dm, func(req *bbRequest) (int, any) {
						var query MessageQueryRequest
						req.decode(t, &query)
						if query.Before == nil || query.Limit != tc.limit || query.Sort != MessageQuerySortDesc {
							t.Errorf("unexpected query %s", req.Body)
							return http.StatusBadRequest, "bad query"
						}
						return serveBefore(t, strconv.FormatInt(*query.Before, 10), query.Limit, tc.messages)
					})
				}
				bb, _ := f.connector()
				history, err := bb.GetMessagesBefore(dm, &imessage.MessageHeader{GUID: "trigger", Time: time.UnixMilli(cutoff)}, tc.limit)
				if err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, msg := range history {
					t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
					got = append(got, msg.Header().GUID)
				}
				if !slices.Equal(got, tc.want) {
					t.Errorf("got %q, want %q", got, tc.want)
				}
				for _, msg := range tc.messages {
					downloaded := f.count(http.MethodGet, "/api/v1/attachment/att-"+msg.GUID+"/download") > 0
					if want := slices.Contains(tc.want, msg.GUID); downloaded != want {
						t.Errorf("downloaded the attachment of %s: %v, want %v", msg.GUID, downloaded, want)
					}
				}
			})
		}
	}
}
