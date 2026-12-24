package bluebubbles

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

const (
	fitnessReply   = "You’re a beast! 👹"
	fitnessWorkout = breadcrumbReceiverPlaceholder + " completed a workout."
	fitnessSMS     = "SMS;-;+15551234567"
)

// fitnessReplyJSON is a Fitness reply as BlueBubbles serializes it: the text
// ends in U+FFFD, which attributedBody marks with the breadcrumb template
// (range [18,1] in UTF-16 code units).
func fitnessReplyJSON(t *testing.T, guid string, fromMe bool, chat, template string) string {
	t.Helper()
	body, tmpl := mustMarshal(t, fitnessReply+"\uFFFD"), mustMarshal(t, template)
	return fmt.Sprintf(`{"guid":%q,"text":%s,"isFromMe":%t,"dateCreated":1700000000000,`+
		`"handle":{"address":"+15551234567","service":"iMessage"},"chats":[{"guid":%q}],`+
		`"attributedBody":[{"string":%s,"runs":[`+
		`{"range":[0,18],"attributes":{"__kIMMessagePartAttributeName":0}},`+
		`{"range":[18,1],"attributes":{"__kIMBreadcrumbTextMarkerAttributeName":%s,"__kIMBreadcrumbTextOptionFlags":0,"__kIMMessagePartAttributeName":0}}]}]}`,
		guid, body, fromMe, chat, body, tmpl)
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func decodeMessage(t *testing.T, payload string) Message {
	t.Helper()
	var raw Message
	if err := json.Unmarshal([]byte(payload), &raw); err != nil {
		t.Fatalf("decode %s: %v", payload, err)
	}
	return raw
}

// breadcrumbRow is the standalone row Messages stores alongside a Fitness
// reply, linked here to the SMS chat although the reply went over iMessage.
func breadcrumbRow(guid, replyGUID, text string) Message {
	return Message{
		GUID: guid, DateCreated: 1700000000500, DateRead: 1700000000600, IsFromMe: true, Text: text,
		AssociatedMessageType: "3", AssociatedMessageGUID: replyGUID,
		Handle: Handle{Address: "+15551234567", Service: "SMS"},
		Chats:  []Chat{{GUID: fitnessSMS}, {GUID: dm}},
	}
}

// A Fitness reply becomes one event: the breadcrumb, then the reply without
// its marker.
func TestFitnessReplyBreadcrumb(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	bb.contacts = []Contact{{FirstName: "Brian", LastName: "Smith", DisplayName: "Brian Smith", PhoneNumbers: []PhoneNumber{{Address: "(555) 123-4567"}}}}
	for _, tc := range []struct {
		name     string
		fromMe   bool
		template string
		want     string
	}{
		{"outgoing", true, fitnessWorkout, "Brian completed a workout.\n" + fitnessReply},
		{"incoming", false, fitnessWorkout, "You completed a workout.\n" + fitnessReply},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := decodeMessage(t, fitnessReplyJSON(t, "reply-"+tc.name, tc.fromMe, dm, tc.template))
			msg := convert[*imessage.Text](t, bb, raw)
			if msg.Body != tc.want || msg.ChatGUID != dm {
				t.Fatalf("body %q in %s, want %q", msg.Body, msg.ChatGUID, tc.want)
			}
			// An edit of the reply keeps the breadcrumb.
			raw.DateEdited = time.Now().UnixMilli()
			edit, err := bb.convertMessage(raw, asEdit)
			if e, ok := edit.(*imessage.Edit); err != nil || !ok || e.Body != tc.want {
				t.Fatalf("edit %+v, %v", edit, err)
			}
		})
	}
}

// Without a contact name the breadcrumb names the address, and without an
// address (an outgoing reply in a group) a generic stand-in.
func TestFitnessReplyBreadcrumbNameFallback(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	raw := decodeMessage(t, fitnessReplyJSON(t, "reply-unknown", true, dm, fitnessWorkout))
	if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "+15551234567 completed a workout.\n"+fitnessReply {
		t.Fatalf("unknown contact: %q", msg.Body)
	}
	raw.Handle = Handle{}
	if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "+15551234567 completed a workout.\n"+fitnessReply {
		t.Fatalf("DM without handle: %q", msg.Body)
	}
	// A name containing "$(" isn't mistaken for an unknown placeholder.
	bb.contacts = []Contact{{FirstName: "$(Bob)", PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}}}}
	if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "$(Bob) completed a workout.\n"+fitnessReply {
		t.Fatalf("name with $(: %q", msg.Body)
	}
	raw.Chats = []Chat{{GUID: "iMessage;+;chat123"}}
	if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "Someone completed a workout.\n"+fitnessReply {
		t.Fatalf("group without handle: %q", msg.Body)
	}
}

// Missing or unexpected breadcrumb data never loses reply text, and U+FFFD
// outside the marked range is left alone.
func TestFitnessReplyBreadcrumbMissingData(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	marked := fitnessReply + "\uFFFD"
	withRun := func(text string, rng []int, template any) Message {
		return Message{
			GUID: "m", DateCreated: 1700000000000, Text: text, IsFromMe: false,
			Handle: Handle{Address: "+15551234567", Service: "iMessage"}, Chats: []Chat{{GUID: dm}},
			AttributedBody: AttrBodies{{String: text, Runs: []AttributedRun{{Range: rng, Attributes: map[string]any{breadcrumbMarkerAttribute: template}}}}},
		}
	}
	for _, tc := range []struct {
		name string
		raw  Message
		want string
	}{
		{"no attributedBody", Message{GUID: "m", Text: marked, Chats: []Chat{{GUID: dm}}}, marked},
		{"other U+FFFD kept", withRun("a\uFFFDb "+marked, []int{22, 1}, fitnessWorkout), "You completed a workout.\na\uFFFDb " + fitnessReply},
		{"range out of bounds", withRun(marked, []int{18, 5}, fitnessWorkout), "You completed a workout.\n" + marked},
		{"range over text", withRun(marked, []int{0, 3}, fitnessWorkout), "You completed a workout.\n" + marked},
		{"bad range shape", withRun(marked, []int{18}, fitnessWorkout), "You completed a workout.\n" + marked},
		{"overflowing range", withRun(marked, []int{1, math.MaxInt}, fitnessWorkout), "You completed a workout.\n" + marked},
		{"unknown placeholder", withRun(marked, []int{18, 1}, breadcrumbPlaceholderPrefix+"Other) did a thing."), fitnessReply},
		{"template not a string", withRun(marked, []int{18, 1}, 7), marked},
		{"not a breadcrumb", withRun(marked, []int{18, 1}, "plain"), marked},
		{"marker only", withRun("\uFFFD", []int{0, 1}, fitnessWorkout), "You completed a workout."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if msg := convert[*imessage.Text](t, bb, tc.raw); msg.Body != tc.want {
				t.Fatalf("body %q, want %q", msg.Body, tc.want)
			}
		})
	}
	// The body differs from the text (as after an edit): nothing is cut.
	raw := withRun(marked, []int{18, 1}, fitnessWorkout)
	raw.AttributedBody[0].String = "older" + marked
	if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "You completed a workout.\n"+marked {
		t.Fatalf("mismatched body: %q", msg.Body)
	}
	// An attributedBody of an unexpected shape doesn't fail the message.
	for _, body := range []string{`"opaque"`, `{"string":"x","runs":"bad"}`, `null`, `[1,2]`} {
		raw := decodeMessage(t, `{"guid":"m","text":"hi","chats":[{"guid":"`+dm+`"}],"attributedBody":`+body+`}`)
		if msg := convert[*imessage.Text](t, bb, raw); msg.Body != "hi" {
			t.Fatalf("attributedBody %s: body %q", body, msg.Body)
		}
	}
}

// The standalone breadcrumb row isn't bridged, live or from history, and
// reaches no portal (not even as a receipt). Other type 3 rows still are.
func TestFitnessBreadcrumbRowSuppressed(t *testing.T) {
	t.Parallel()
	row := breadcrumbRow("crumb-1", "reply-1", fitnessWorkout)

	t.Run("live", func(t *testing.T) {
		t.Parallel()
		bb, _ := newTestConnector(t)
		for _, evt := range []string{NewMessage, MessageUpdated} {
			if err := bb.handleEvent(evt, mustMarshal(t, row)); err != nil {
				t.Fatal(err)
			}
		}
		if evt, ok := recvEvent[imessage.Event](bb, nil); ok {
			t.Fatalf("expected nothing queued, got %#v", evt)
		}
		// The reply itself still arrives, in its own chat.
		if err := bb.handleEvent(NewMessage, json.RawMessage(fitnessReplyJSON(t, "reply-1", true, dm, fitnessWorkout))); err != nil {
			t.Fatal(err)
		}
		if msg := mustRecvMessage[*imessage.Text](t, bb); msg.ChatGUID != dm || !strings.HasSuffix(msg.Body, "completed a workout.\n"+fitnessReply) {
			t.Fatalf("reply %+v", msg)
		}
	})

	t.Run("history", func(t *testing.T) {
		t.Parallel()
		f := newFakeBB(t)
		rows := []Message{
			breadcrumbRow("crumb-rings", "reply-2", breadcrumbReceiverPlaceholder+" closed all three Activity rings."),
			breadcrumbRow("crumb-award", "reply-3", " "+breadcrumbReceiverPlaceholder+" earned an achievement."),
			row,
			{GUID: "sms-1", DateCreated: 1700000000000, Text: "plain SMS", Handle: Handle{Address: "+15551234567", Service: "SMS"}},
		}
		rows[0].AssociatedMessageType = "  3 "
		// Other languages can put the placeholder later.
		rows[1].Text = "¡" + breadcrumbReceiverPlaceholder + " obtuvo un logro!"
		// chat.db can hold the template only in attributedBody.
		rows[2].Text, rows[2].AttributedBody = "", AttrBodies{{String: fitnessWorkout}}
		f.onChatMessages(fitnessSMS, reply(page(rows, 4, 4, 100, 0)))
		bb, _ := f.connector()
		msgs, err := bb.GetMessagesWithLimit(fitnessSMS, 50)
		if err != nil || len(msgs) != 1 || msgs[0].Header().GUID != "sms-1" {
			t.Fatalf("history %+v, %v", msgs, err)
		}
	})

	t.Run("catch-up", func(t *testing.T) {
		t.Parallel()
		f := newFakeBB(t)
		now := time.Now()
		live := row
		live.DateCreated = now.UnixMilli()
		live.Chats = nil
		f.onChatMessages(fitnessSMS, reply(page([]Message{live}, 1, 1, 100, 0)))
		bb, _ := f.connector()
		n, err := bb.catchUpChat(Chat{GUID: fitnessSMS}, now.Add(-time.Minute), now.Add(-time.Hour))
		if err != nil || n != 0 {
			t.Fatalf("catch-up enqueued %d, %v", n, err)
		}
		if evt, ok := recvEvent[imessage.Event](bb, nil); ok {
			t.Fatalf("expected nothing queued, got %#v", evt)
		}
	})

	t.Run("other type 3 rows", func(t *testing.T) {
		t.Parallel()
		bb, _ := newTestConnector(t)
		for _, text := range []string{"Option selected", "", "Price: $(4.99)"} {
			business := breadcrumbRow("business", "target", text)
			business.Chats = []Chat{{GUID: dm}}
			if text == "" {
				business.Attachments = []Attachment{{GUID: "att-x", TransferName: "x.bin"}}
			}
			msg, err := bb.convertMessage(business, asNew)
			if text, ok := msg.(*imessage.Text); err != nil || !ok || text.Body != business.Text {
				t.Fatalf("type 3 %q: %+v, %v", business.Text, msg, err)
			}
			imessage.RemoveTempFiles(msg)
		}
		// A breadcrumb template with another associated type isn't dropped.
		other := breadcrumbRow("other", "target", fitnessWorkout)
		other.AssociatedMessageType = ""
		other.Chats = []Chat{{GUID: dm}}
		if msg := convert[*imessage.Text](t, bb, other); msg.Body != fitnessWorkout {
			t.Fatalf("untyped template %q", msg.Body)
		}
	})
}

// A breadcrumb row as a chat's last message doesn't make startup sync open
// chats that hold nothing else recent, nor set the chat's service, and a chat
// marked read is read up to the reply it points at.
func TestFitnessBreadcrumbAsLastMessage(t *testing.T) {
	t.Parallel()
	const (
		rcs     = "RCS;-;+15551234567"
		lite    = "iMessageLite;-;+15551234567"
		failing = "any;-;+15551234567"
	)
	now := time.Now()
	crumb := breadcrumbRow("crumb", "reply-guid", fitnessWorkout)
	crumb.DateCreated = now.UnixMilli()
	crumb.Chats = nil
	plain := Message{GUID: "plain", DateCreated: now.Add(-time.Hour).UnixMilli(), Text: "hi", Handle: Handle{Address: "+15551234567", Service: "RCS"}}

	t.Run("startup sync", func(t *testing.T) {
		t.Parallel()
		f := newFakeBB(t)
		lastIsCrumb := func(guid string) Chat { c := crumb; return Chat{GUID: guid, LastMessage: &c} }
		f.on("POST /api/v1/chat/query", reply(page([]Chat{
			lastIsCrumb(fitnessSMS), lastIsCrumb(lite), lastIsCrumb(rcs), lastIsCrumb(failing),
			{GUID: dm, LastMessage: &Message{GUID: "newest", DateCreated: crumb.DateCreated}},
		}, 5, 5, 1000, 0)))
		f.onChatMessages(fitnessSMS, reply(page([]Message{crumb}, 1, 1, breadcrumbScanLimit, 0)))
		f.onChatMessages(lite, reply(page([]Message{}, 0, 0, breadcrumbScanLimit, 0)))
		f.onChatMessages(rcs, reply(page([]Message{crumb, plain}, 2, 2, breadcrumbScanLimit, 0)))
		f.onChatMessages(failing, fail(http.StatusInternalServerError, "boom"))
		bb, _ := f.connector()
		minDate := now.Add(-24 * time.Hour)
		chats, err := bb.GetChatsWithMessagesAfter(minDate)
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, c := range chats {
			got = append(got, c.ChatGUID)
		}
		// A failed check keeps the chat, as before.
		if want := []string{rcs, failing, dm}; !slices.Equal(got, want) {
			t.Fatalf("chats %v, want %v", got, want)
		}
		reqs := f.log("POST", "/api/v1/message/query")
		if len(reqs) != 4 {
			t.Fatalf("expected one scan per breadcrumb chat, got %d", len(reqs))
		}
		var body MessageQueryRequest
		reqs[0].decode(t, &body)
		if body.Limit != breadcrumbScanLimit || body.After == nil || *body.After != minDate.UnixMilli() || len(body.With) != 0 {
			t.Fatalf("unexpected scan %+v", body)
		}
	})

	t.Run("startup sync pages", func(t *testing.T) {
		t.Parallel()
		const (
			hidden = "iMessage;-;+15550000001"
			only   = "iMessage;-;+15550000002"
			stuck  = "iMessage;-;+15550000003"
		)
		crumbs := func(n int) []Message {
			out := make([]Message, n)
			for i := range out {
				out[i] = crumb
				out[i].GUID = fmt.Sprintf("crumb-%d", i)
			}
			return out
		}
		// paged answers each query with its page of msgs, as BlueBubbles does.
		paged := func(msgs []Message) bbRoute {
			return func(req *bbRequest) (int, any) {
				var q MessageQueryRequest
				req.decode(t, &q)
				start := min(q.Offset, len(msgs))
				end := min(start+q.Limit, len(msgs))
				return http.StatusOK, page(msgs[start:end], int64(end-start), int64(len(msgs)), int64(q.Limit), int64(q.Offset))
			}
		}
		f := newFakeBB(t)
		lastIsCrumb := func(guid string) Chat { c := crumb; return Chat{GUID: guid, LastMessage: &c} }
		f.on("POST /api/v1/chat/query", reply(page([]Chat{lastIsCrumb(hidden), lastIsCrumb(only), lastIsCrumb(stuck)}, 3, 3, 1000, 0)))
		// A message besides breadcrumb rows on the second page still counts.
		f.onChatMessages(hidden, paged(append(crumbs(breadcrumbScanLimit), plain)))
		f.onChatMessages(only, paged(crumbs(breadcrumbScanLimit+5)))
		// A server ignoring the offset and limit keeps the chat after a
		// bounded scan.
		f.onChatMessages(stuck, reply(page(crumbs(maxQueryPage), maxQueryPage, 10*maxQueryPage, maxQueryPage, 0)))
		bb, _ := f.connector()
		chats, err := bb.GetChatsWithMessagesAfter(now.Add(-24 * time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, c := range chats {
			got = append(got, c.ChatGUID)
		}
		if want := []string{hidden, stuck}; !slices.Equal(got, want) {
			t.Fatalf("chats %v, want %v", got, want)
		}
		scans := map[string][]MessageQueryRequest{}
		for _, req := range f.log("POST", "/api/v1/message/query") {
			var q MessageQueryRequest
			req.decode(t, &q)
			scans[q.ChatGUID] = append(scans[q.ChatGUID], q)
		}
		for _, chat := range []string{hidden, only} {
			if q := scans[chat]; len(q) != 2 || q[0].Offset != 0 || q[0].Limit != breadcrumbScanLimit || q[1].Offset != breadcrumbScanLimit || q[1].Limit != maxQueryPage {
				t.Fatalf("%s: scans %+v", chat, q)
			}
		}
		if n := len(scans[stuck]); n != breadcrumbScanMaxPages {
			t.Fatalf("stuck chat scanned %d pages, want %d", n, breadcrumbScanMaxPages)
		}
	})

	t.Run("chat service", func(t *testing.T) {
		t.Parallel()
		bb, _ := newTestConnector(t)
		c := crumb
		if info := bb.convertBBChatToiMessageChat(Chat{GUID: dm, LastMessage: &c}); info.Service != "iMessage" {
			t.Fatalf("service %q, want the chat's own", info.Service)
		}
		if info := bb.convertBBChatToiMessageChat(Chat{GUID: dm, LastMessage: &plain}); info.Service != "RCS" {
			t.Fatalf("service %q, want the last message's", info.Service)
		}
	})

	t.Run("read status", func(t *testing.T) {
		t.Parallel()
		f := newFakeBB(t)
		prefixed := crumb
		prefixed.AssociatedMessageGUID = "p:0/reply-guid"
		orphan := crumb
		orphan.AssociatedMessageGUID = ""
		f.on("GET /api/v1/chat/"+dm, reply(&Chat{GUID: dm, LastMessage: &crumb}))
		f.on("GET /api/v1/chat/"+rcs, reply(&Chat{GUID: rcs, LastMessage: &prefixed}))
		f.on("GET /api/v1/chat/"+lite, reply(&Chat{GUID: lite, LastMessage: &orphan}))
		bb, _ := f.connector()
		for _, tc := range []struct{ chat, want string }{{dm, "reply-guid"}, {rcs, "reply-guid"}, {lite, "crumb"}} {
			bb.handleChatReadStatusChanged(MessageReadResponse{ChatGUID: tc.chat, Read: true})
			if rr, ok := recvEvent[*imessage.ReadReceipt](bb, nil); !ok || rr.ReadUpTo != tc.want {
				t.Fatalf("%s: receipt %+v, want up to %s", tc.chat, rr, tc.want)
			}
		}
	})
}

// In the older shape the whole text is the marker, which holds the reply,
// and the template is looked up on the standalone row. Without the row the
// reply still comes through, and newer-shape replies never look it up.
func TestFitnessReplyOlderShape(t *testing.T) {
	t.Parallel()
	const sock = "Knocked my 🧦 off!"
	older := func(guid string, fromMe bool, value any) Message {
		return Message{
			GUID: guid, DateCreated: 1700000000000, Text: "�", IsFromMe: fromMe,
			BalloonBundleID: "com.apple.messages.MSMessageExtensionBalloonPlugin:0000000000:com.apple.ActivityMessagesApp.MessagesExtension",
			Handle:          Handle{Address: "+15551234567", Service: "iMessage"}, Chats: []Chat{{GUID: dm}},
			AttributedBody: AttrBodies{{String: "�", Runs: []AttributedRun{{Range: []int{0, 1}, Attributes: map[string]any{
				breadcrumbMarkerAttribute: value, "__kIMBreadcrumbTextOptionFlags": 0,
			}}}}},
		}
	}
	f := newFakeBB(t)
	f.onBreadcrumbLookup("out", reply(page([]Message{breadcrumbRow("crumb-out", "out", fitnessWorkout)}, 1, 1, 5, 0)))
	f.onBreadcrumbLookup("in", reply(page([]Message{
		// Only a breadcrumb row counts.
		{GUID: "business", AssociatedMessageType: "3", AssociatedMessageGUID: "in", Text: "Option selected"},
		breadcrumbRow("crumb-in", "in", breadcrumbReceiverPlaceholder+" closed all three Activity rings."),
	}, 2, 2, 5, 0)))
	f.onBreadcrumbLookup("failing", fail(http.StatusInternalServerError, "boom"))
	bb, _ := f.connector()
	bb.contacts = []Contact{{FirstName: "Brian", PhoneNumbers: []PhoneNumber{{Address: "+15551234567"}}}}

	for _, tc := range []struct {
		name string
		raw  Message
		want string
	}{
		{"outgoing", older("out", true, sock), "Brian completed a workout.\n" + sock},
		{"incoming", older("in", false, sock), "You closed all three Activity rings.\n" + sock},
		{"no row", older("missing", true, sock), sock},
		{"lookup fails", older("failing", true, sock), sock},
		{"marker not a string", older("odd", true, 7), "�"},
	} {
		if msg := convert[*imessage.Text](t, bb, tc.raw); msg.Body != tc.want {
			t.Errorf("%s: body %q, want %q", tc.name, msg.Body, tc.want)
		}
	}
	lookups := f.log("POST", "/api/v1/message/query")
	if len(lookups) != 4 {
		t.Fatalf("expected a lookup per older-shape reply, got %d", len(lookups))
	}
	var q MessageQueryRequest
	lookups[0].decode(t, &q)
	if q.ChatGUID != "" || len(q.With) != 0 || len(q.Where) != 2 || q.Where[0].Statement != breadcrumbLookupStatement ||
		q.Where[0].Args["guid"] != "out" || q.Where[0].Args["partGuid"] != "p:0/out" || q.Where[0].Args["bpGuid"] != "bp:out" || q.Where[1].Statement != "message.associated_message_type = 3" {
		t.Fatalf("unexpected lookup %+v", q)
	}

	// The newer shape and a plain marker next to other text don't look up.
	convert[*imessage.Text](t, bb, decodeMessage(t, fitnessReplyJSON(t, "newer", true, dm, fitnessWorkout)))
	plain := older("plain", true, sock)
	plain.Text, plain.AttributedBody[0].String = "hi �", "hi �"
	plain.AttributedBody[0].Runs[0].Range = []int{3, 1}
	if msg := convert[*imessage.Text](t, bb, plain); msg.Body != "hi �" {
		t.Fatalf("plain marker beside text: %q", msg.Body)
	}
	if n := len(f.log("POST", "/api/v1/message/query")); n != 4 {
		t.Fatalf("expected no further lookups, got %d", n-4)
	}
}
