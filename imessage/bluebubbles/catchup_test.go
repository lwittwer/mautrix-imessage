package bluebubbles

import (
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// serveChat serves chat as the only active chat, with msgs (oldest first) as
// its history and the last of them as its last message.
func serveChat(f *fakeBB, chat string, msgs ...Message) {
	last := msgs[len(msgs)-1]
	f.on("POST /api/v1/chat/query", reply(bbPage{
		Data: []Chat{{GUID: chat, LastMessage: &last}},
		Meta: PageMetadata{Total: 1, Limit: 1000, Count: 1},
	}))
	f.onChatMessages(chat, reply(bbPage{
		Data: msgs,
		Meta: PageMetadata{Total: int64(len(msgs)), Limit: 100, Count: int64(len(msgs))},
	}))
}

// page returns data as one page of total.
func page(data any, count, total, limit, offset int64) bbPage {
	return bbPage{Data: data, Meta: PageMetadata{Total: total, Limit: limit, Offset: offset, Count: count}}
}

// After a reconnect, catch-up bridges what was missed in every active chat,
// in order, skipping what the bridge already has.
func TestReconnectCatchUp(t *testing.T) {
	t.Parallel()
	const (
		chat    = "iMessage;-;+15551111111"
		anyChat = "any;-;+15552222222"
	)
	now := time.Now().UnixMilli()
	from := Handle{Address: "+15551111111", Service: "iMessage"}
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "att-missed"}, []byte("missed-bytes"))
	f.addAttachment(Attachment{GUID: "att-seen"}, []byte("seen-bytes"))
	bb, fb := f.connector()
	fb.messagesSince = map[string][]string{chat: {"msg-already-seen", "msg-seen-edited"}}
	bb.catchUpOverlap = 5 * time.Minute
	if err := bb.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(bb.Stop)
	conn := f.nextConn(t)

	f.on("POST /api/v1/chat/query", reply(page([]Chat{
		{GUID: chat, LastMessage: &Message{GUID: "msg-missed", DateCreated: now}},
		{GUID: anyChat, LastMessage: &Message{GUID: "msg-newchat", DateCreated: now}},
	}, 2, 2, 1000, 0)))
	// Newest first, as BlueBubbles returns them.
	f.onChatMessages(chat, reply(page([]Message{
		{GUID: "msg-missed", DateCreated: now - 1000, Text: "missed while offline", Handle: from, Attachments: []Attachment{{GUID: "att-missed"}}},
		{GUID: "msg-seen-edited", DateCreated: now - 2000, DateEdited: now - 500, Text: "edited while offline", Handle: from},
		{GUID: "msg-already-seen", DateCreated: now - 3000, Text: "already bridged", Handle: from, Attachments: []Attachment{{GUID: "att-seen"}}},
	}, 3, 3, 100, 0)))
	f.onChatMessages(anyChat, reply(page([]Message{
		{GUID: "msg-newchat", DateCreated: now - 500, Text: "hello from an RCS chat", Handle: Handle{Address: "+15552222222", Service: "RCS"}},
	}, 1, 1, 100, 0)))
	conn.send("41")
	f.nextConn(t)

	var order []string
	got := map[string]imessage.Message{}
	for range 3 {
		msg, ok := recvMessage(bb, time.After(5*time.Second))
		if !ok {
			t.Fatalf("timed out waiting for catch-up, got %v", order)
		}
		t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
		order = append(order, msg.Header().GUID)
		got[msg.Header().GUID] = msg
	}
	// Wait for the catch-up to finish.
	bb.catchUpMu.Lock()
	bb.catchUpMu.Unlock() //nolint:staticcheck // an empty critical section waits for the catch-up

	if !slices.Equal(order[:2], []string{"msg-seen-edited", "msg-missed"}) {
		t.Fatalf("expected chronological order, got %v", order)
	}
	if missed, _ := got["msg-missed"].(*imessage.Text); missed == nil || missed.ChatGUID != chat || len(missed.Attachments) != 1 {
		t.Fatalf("unexpected missed message %+v", got["msg-missed"])
	} else {
		localPath(t, missed.Attachments[0])
	}
	if edit, _ := got["msg-seen-edited"].(*imessage.Edit); edit == nil || edit.Body != "edited while offline" {
		t.Fatalf("expected the missed edit, got %+v", got["msg-seen-edited"])
	}
	if text, _ := got["msg-newchat"].(*imessage.Text); text == nil || text.ChatGUID != anyChat || text.Service != "RCS" {
		t.Fatalf("unexpected message in the new chat %+v", got["msg-newchat"])
	}
	if n := f.count("", "/api/v1/attachment/att-seen"); n != 0 {
		t.Fatalf("expected no download for the bridged message, got %d", n)
	}
	if h := bb.Health(); h.LastCatchUpAt.IsZero() || h.LastCatchUpChats != 2 || h.LastCatchUpMsgs != 3 || h.LastCatchUpErr != "" {
		t.Fatalf("unexpected catch-up health %+v", h)
	}
}

// Retractions and edits of messages older than the catch-up window are
// found through each chat's last message, and hydrated when the summary is
// partial.
func TestCatchUpFindsOldEditsAndRetractions(t *testing.T) {
	t.Parallel()
	now := time.Now()
	since := now.Add(-time.Minute)
	twoHoursAgo := now.Add(-2 * time.Hour).UnixMilli()
	tenMinsAgo := now.Add(-10 * time.Minute).UnixMilli()
	retracted := now.Add(-15 * time.Second).UnixMilli()
	handle := func(addr string) Handle { return Handle{Address: addr, Service: "iMessage"} }

	f := newFakeBB(t)
	f.on("POST /api/v1/chat/query", reply(page([]Chat{
		// A quiet chat whose 2-hour-old last message was retracted.
		{GUID: "iMessage;-;+15551000001", LastMessage: &Message{GUID: "old-retracted-last", DateCreated: twoHoursAgo, DateRetracted: retracted, Handle: handle("+15551000001"), Attachments: []Attachment{{GUID: "att-old"}}}},
		{GUID: "iMessage;-;+15551000002", LastMessage: &Message{GUID: "recent-normal", DateCreated: tenMinsAgo + 5000, Text: "still here", Handle: handle("+15551000002")}},
		// A partial last message, edited recently. Limit 0 mustn't paginate forever.
		{GUID: "iMessage;-;+15554445555", LastMessage: &Message{GUID: "old-edited-last", DateCreated: twoHoursAgo, DateEdited: now.Add(-10 * time.Second).UnixMilli(), Text: "partial"}},
	}, 3, 50, 0, 0)))
	f.onChatMessages("iMessage;-;+15551000001", reply(page([]Message{}, 0, 0, 100, 0)))
	f.onChatMessages("iMessage;-;+15554445555", reply(page([]Message{}, 0, 0, 100, 0)))
	f.onChatMessages("iMessage;-;+15551000002", reply(page([]Message{
		{GUID: "recent-normal", DateCreated: tenMinsAgo + 5000, Text: "still here", Handle: handle("+15551000002")},
		// Before the window, but within the edit lookback.
		{GUID: "prewindow-retracted", DateCreated: tenMinsAgo, DateRetracted: retracted, Handle: handle("+15551000002")},
	}, 2, 2, 100, 0)))
	f.onMessageLookup("old-edited-last", reply(page([]Message{{
		GUID: "old-edited-last", DateCreated: twoHoursAgo, DateEdited: now.Add(-10 * time.Second).UnixMilli(),
		Text: "full edited text", Handle: handle("+15554445555"), Chats: []Chat{{GUID: "iMessage;-;+15554445555"}},
	}}, 1, 1, 1, 0)))
	bb, _ := f.connector()
	bb.runReconnectCatchUp(since)

	got := map[string]imessage.Message{}
	for msg, ok := recvMessage(bb, nil); ok; msg, ok = recvMessage(bb, nil) {
		got[msg.Header().GUID] = msg
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 messages, got %v", got)
	}
	for guid, chat := range map[string]string{"old-retracted-last": "iMessage;-;+15551000001", "prewindow-retracted": "iMessage;-;+15551000002"} {
		if unsend, _ := got[guid].(*imessage.Unsend); unsend == nil || unsend.ChatGUID != chat {
			t.Errorf("expected %s recovered as an unsend, got %+v", guid, got[guid])
		}
	}
	if edit, _ := got["old-edited-last"].(*imessage.Edit); edit == nil || edit.Body != "full edited text" || edit.Sender.LocalID != "+15554445555" {
		t.Errorf("expected the hydrated edit, got %+v", got["old-edited-last"])
	}
	if n := f.count("POST", "/api/v1/chat/query"); n != 1 {
		t.Errorf("expected one chat page with limit 0, got %d", n)
	}
	if n := f.count("", "/api/v1/attachment/"); n != 0 {
		t.Errorf("expected no downloads for retracted messages, got %d", n)
	}
	if n := f.count("GET", "/api/v1/message/old-edited-last"); n != 0 {
		t.Errorf("expected the edited last message found by query, got %d message GETs", n)
	}
}

// The catch-up lookup of a chat's partial last message queries it by GUID
// without a chatGuid (which 404s on chats without participant rows), without
// converting attachments and with the history projection. If the query
// fails or finds nothing (it inner-joins chats, so it misses a message whose
// chat link is gone), it falls back to GET /api/v1/message/:guid with that
// route's names.
// Either way edits, empty-edit unsends and rich links come through.
func TestCatchUpLastMessageLookup(t *testing.T) {
	t.Parallel()
	const chat = "iMessage;+;chat-quiet"
	now := time.Now()
	since := now.Add(-time.Minute)
	created, edited := now.Add(-2*time.Hour).UnixMilli(), now.Add(-10*time.Second).UnixMilli()
	from := Handle{Address: "+15551234567", Service: "iMessage"}
	richPayload := []any{map[string]any{
		"$top": map[string]any{"root": map[string]any{"UID": 1}},
		"$objects": []any{
			"$null",
			map[string]any{"NS.keys": []any{map[string]any{"UID": 2}}, "NS.objects": []any{map[string]any{"UID": 3}}},
			"richLinkMetadata",
			map[string]any{"URL": "https://example.com/post", "originalURL": "https://example.com/post", "title": "Example Post"},
		},
	}}
	cases := map[string]struct {
		full  Message
		check func(t *testing.T, msg imessage.Message)
	}{
		"edit": {
			full: Message{Text: "full edited text"},
			check: func(t *testing.T, msg imessage.Message) {
				if edit, _ := msg.(*imessage.Edit); edit == nil || edit.Body != "full edited text" || edit.Sender.LocalID != from.Address {
					t.Errorf("expected the full edit, got %+v", msg)
				}
			},
		},
		"empty edit unsend": {
			full: Message{},
			check: func(t *testing.T, msg imessage.Message) {
				if unsend, _ := msg.(*imessage.Unsend); unsend == nil || unsend.ChatGUID != chat {
					t.Errorf("expected an unsend, got %+v", msg)
				}
			},
		},
		"rich link": {
			full: Message{Text: "https://example.com/post", BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, richPayload)},
			check: func(t *testing.T, msg imessage.Message) {
				if edit, _ := msg.(*imessage.Edit); edit == nil || edit.RichLink == nil || edit.RichLink.Title != "Example Post" {
					t.Errorf("expected an edit with the rich link, got %+v", msg)
				}
			},
		},
	}
	for name, tc := range cases {
		for _, lookup := range []string{"found", "error", "empty"} {
			fallback := lookup != "found"
			t.Run(name+"/"+lookup, func(t *testing.T) {
				t.Parallel()
				guid := "last-" + strings.ReplaceAll(name, " ", "-")
				full := tc.full
				full.GUID, full.DateCreated, full.DateEdited, full.Handle = guid, created, edited, from
				full.Chats = []Chat{{GUID: chat}}
				f := newFakeBB(t)
				f.onChatMessages(chat, reply(page([]Message{}, 0, 0, 100, 0)))
				switch lookup {
				case "found":
					f.onMessageLookup(guid, reply(page([]Message{full}, 1, 1, 1, 0)))
				case "error":
					f.onMessageLookup(guid, fail(http.StatusBadRequest, "where clause rejected"))
				case "empty":
					f.onMessageLookup(guid, reply(page([]Message{}, 0, 0, 1, 0)))
				}
				if fallback {
					f.on("GET /api/v1/message/"+guid, reply(full))
				}
				bb, _ := f.connector()
				partial := &Message{GUID: guid, DateCreated: created, DateEdited: edited, Text: "partial"}
				if n, err := bb.catchUpChat(Chat{GUID: chat, LastMessage: partial}, since, since.Add(-defaultEditRetractLookback)); err != nil || n != 1 {
					t.Fatalf("catchUpChat: %d, %v", n, err)
				}
				msg, ok := recvMessage(bb, nil)
				if !ok {
					t.Fatal("expected the last message replayed")
				}
				tc.check(t, msg)

				var lookups []map[string]any
				for _, req := range f.log("POST", "/api/v1/message/query") {
					var body map[string]any
					req.decode(t, &body)
					if _, ok := body["chatGuid"]; !ok {
						lookups = append(lookups, body)
					}
				}
				if len(lookups) != 1 {
					t.Fatalf("expected one chatless message lookup, got %d", len(lookups))
				}
				body := lookups[0]
				wantWhere := []any{map[string]any{"statement": "message.guid = :guid", "args": map[string]any{"guid": guid}}}
				if !reflect.DeepEqual(body["where"], wantWhere) {
					t.Errorf("lookup where %#v", body["where"])
				}
				wantWith := []any{"chat", "attachment", "payloadData", "attributedBody"}
				if body["limit"] != float64(1) || body["convertAttachments"] != false || !reflect.DeepEqual(body["with"], wantWith) {
					t.Errorf("lookup limit %#v convertAttachments %#v with %#v", body["limit"], body["convertAttachments"], body["with"])
				}
				gets := f.log("GET", "/api/v1/message/")
				if !fallback {
					if len(gets) != 0 {
						t.Errorf("expected no message GETs, got %d", len(gets))
					}
				} else if len(gets) != 1 || gets[0].Query.Get("with") != "chats,attachment,payloadData,attributedBody" {
					t.Errorf("expected one fallback GET with chats,attachment,payloadData,attributedBody, got %+v", gets)
				}
			})
		}
	}
}

// Chat pagination stops at the first chat past the scan window.
func TestCatchUpStopsPaginatingAtOldChats(t *testing.T) {
	t.Parallel()
	now := time.Now()
	since := now.Add(-2 * time.Minute)
	last := func(guid string, age time.Duration) *Message {
		return &Message{GUID: guid, DateCreated: now.Add(-age).UnixMilli()}
	}
	f := newFakeBB(t)
	f.on("POST /api/v1/chat/query", func(req *bbRequest) (int, any) {
		var query ChatQueryRequest
		req.decode(t, &query)
		switch query.Offset {
		case 0:
			return http.StatusOK, page([]Chat{
				{GUID: "iMessage;-;+15550000001", LastMessage: last("m-recent", 30*time.Second)},
				{GUID: "iMessage;-;+15550000002", LastMessage: last("m-quiet", time.Hour)},
			}, 2, 6, 2, 0)
		case 2:
			retracted := last("m-2h-retracted", 2*time.Hour)
			retracted.DateRetracted = now.Add(-10 * time.Second).UnixMilli()
			return http.StatusOK, page([]Chat{
				{GUID: "iMessage;-;+15550000003", LastMessage: retracted},
				{GUID: "iMessage;-;+15550000004", LastMessage: last("m-48h-old", 48*time.Hour)},
			}, 2, 6, 2, 2)
		}
		return http.StatusInternalServerError, "should have stopped paginating"
	})
	bb, _ := f.connector()
	active, err := bb.getChatsWithActivityAfter(since, since.Add(-defaultEditRetractLookback))
	if err != nil {
		t.Fatal(err)
	}
	var guids []string
	for _, chat := range active {
		guids = append(guids, chat.GUID)
	}
	if n := f.count("POST", "/api/v1/chat/query"); n != 2 || !slices.Equal(guids, []string{"iMessage;-;+15550000001", "iMessage;-;+15550000003"}) {
		t.Fatalf("%d pages, active chats %v", n, guids)
	}
}

// An edit made during a month-long disconnect is caught up, but a live
// update for a month-old edit is only a status.
func TestCatchUpAfterLongDisconnect(t *testing.T) {
	t.Parallel()
	const chat = "iMessage;-;+15558889999"
	since := time.Now().Add(-31 * 24 * time.Hour)
	created, edited := since.Add(-5*time.Minute).UnixMilli(), since.Add(time.Minute).UnixMilli()
	f := newFakeBB(t)
	msg := Message{GUID: "msg-31d-edit", DateCreated: created, DateEdited: edited, Text: "edited during the outage", Handle: Handle{Address: "+15558889999", Service: "iMessage"}, Chats: []Chat{{GUID: chat}}}
	serveChat(f, chat, msg)
	bb, _ := f.connector()
	n, err := bb.catchUpChat(Chat{GUID: chat, LastMessage: &Message{GUID: msg.GUID, DateCreated: created, DateEdited: edited}}, since, since.Add(-defaultEditRetractLookback))
	if err != nil || n != 1 {
		t.Fatalf("catchUpChat: %d, %v", n, err)
	}
	if got := mustRecvMessage[*imessage.Edit](t, bb); got.GUID != msg.GUID || got.Body != msg.Text {
		t.Fatalf("unexpected edit %+v", got)
	}
	update(t, bb, Message{GUID: "msg-31d-unsolicited", IsFromMe: true, Text: "stale edit", DateCreated: created, DateEdited: edited, Chats: []Chat{{GUID: chat}}})
	noMessage(t, bb, "expected a month-old edit treated as a status")
}

// Backfill queries POST /api/v1/message/query without attachment conversion
// (which can take BlueBubbles minutes for photo-heavy history) and with the
// related data the bridge needs. It falls back to the queried chat when chat
// data is missing, returns oldest first, and doesn't paginate forever on
// limit 0.
func TestBackfillQueries(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	from := Handle{Address: "+15551234567", Service: "iMessage"}
	f.onChatMessages(dm, reply(page([]Message{
		{GUID: "m-2", DateCreated: 1700000002000, Text: "second", Handle: from},
		{GUID: "m-1", DateCreated: 1700000001000, Text: "first", Handle: from},
	}, 2, 10, 0, 0)))
	bb, _ := f.connector()
	msgs, err := bb.GetMessagesWithLimit(dm, 50)
	if err != nil || len(msgs) != 2 || msgs[0].Header().GUID != "m-1" || msgs[1].Header().GUID != "m-2" || msgs[0].Header().ChatGUID != dm {
		t.Fatalf("GetMessagesWithLimit: %+v, %v", msgs, err)
	}
	if msgs, err := bb.GetMessagesSinceDate(dm, time.UnixMilli(1700000000000)); err != nil || len(msgs) != 2 {
		t.Fatalf("GetMessagesSinceDate: %d, %v", len(msgs), err)
	}
	reqs := f.log("POST", "/api/v1/message/query")
	if len(reqs) != 2 || f.count("GET", "/api/v1/chat/") != 0 {
		t.Fatalf("expected one message query per call and no chat message GETs, got %d", len(reqs))
	}
	for i, req := range reqs {
		var body map[string]any
		req.decode(t, &body)
		if convert, ok := body["convertAttachments"]; !ok || convert != false {
			t.Errorf("query %d: convertAttachments = %v (set: %v), want false", i, convert, ok)
		}
		if body["chatGuid"] != dm || body["sort"] != "DESC" {
			t.Errorf("query %d: chatGuid %v sort %v", i, body["chatGuid"], body["sort"])
		}
		var with []string
		for _, w := range body["with"].([]any) {
			with = append(with, w.(string))
		}
		if !slices.Equal(with, []string{"chat", "attachment", "payloadData", "attributedBody"}) {
			t.Errorf("query %d: with %q, want chat, attachment, payloadData and attributedBody only", i, with)
		}
		if slices.ContainsFunc(with, func(w string) bool { return w == "chat.participants" || strings.HasPrefix(w, "message.") }) {
			t.Errorf("query %d: with %q has participants or GET-style names", i, with)
		}
	}
	var first, second map[string]any
	reqs[0].decode(t, &first)
	reqs[1].decode(t, &second)
	if first["limit"] != float64(50) || first["after"] != nil {
		t.Errorf("GetMessagesWithLimit query: limit %v after %v", first["limit"], first["after"])
	}
	if second["after"] != float64(1700000000000) {
		t.Errorf("GetMessagesSinceDate query: after %v", second["after"])
	}
}

// chatHistory is a chat with count messages, h-1 the oldest, that answers
// message queries by offset. Before each page after the first, arrivals more
// messages come in.
type chatHistory struct {
	count, arrivals int
	queries         []MessageQueryRequest
}

func (h *chatHistory) page(offset, limit int) (int, any) {
	if len(h.queries) > 0 {
		h.count += h.arrivals
	}
	h.queries = append(h.queries, MessageQueryRequest{Offset: offset, Limit: limit})
	var messages []Message
	for n := h.count - offset; n > 0 && len(messages) < limit; n-- {
		messages = append(messages, Message{GUID: fmt.Sprintf("h-%d", n), DateCreated: 1700000000000 + int64(n), Text: "hi", Handle: Handle{Address: "+15551234567", Service: "iMessage"}})
	}
	return http.StatusOK, page(messages, int64(len(messages)), int64(h.count), int64(limit), int64(offset))
}

// Initial backfill gets the chat's newest messages up to its limit, oldest
// first and each once, however many pages that takes. Limits that fit on one
// page take one request.
func TestInitialBackfillLimit(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                   string
		limit, count, arrivals int
		chatRoute              bool
		wantLimits             []int
		want                   int
	}{
		{name: "small", limit: 100, count: 3000, wantLimits: []int{100}, want: 100},
		{name: "one page", limit: 1000, count: 3000, wantLimits: []int{1000}, want: 1000},
		{name: "one page of a short chat", limit: 1000, count: 30, wantLimits: []int{1000}, want: 30},
		{name: "several pages", limit: 2500, count: 9000, wantLimits: []int{1000, 1000, 1000}, want: 2500},
		{name: "chat shorter than the limit", limit: 5000, count: 1200, wantLimits: []int{1000, 1000}, want: 1200},
		{name: "messages arriving between pages", limit: 3000, count: 9000, arrivals: 3, wantLimits: []int{1000, 1000, 1000, 1000}, want: 3000},
		{name: "chat route", limit: 2500, count: 9000, chatRoute: true, wantLimits: []int{1000, 1000, 1000}, want: 2500},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			h := &chatHistory{count: tc.count, arrivals: tc.arrivals}
			if tc.chatRoute {
				f.onChatMessages(dm, fail(http.StatusNotFound, "Not Found"))
				f.on("GET /api/v1/chat/"+dm+"/message", func(req *bbRequest) (int, any) {
					offset, offsetErr := strconv.Atoi(req.Query.Get("offset"))
					limit, limitErr := strconv.Atoi(req.Query.Get("limit"))
					if err := errors.Join(offsetErr, limitErr); err != nil {
						return http.StatusBadRequest, err.Error()
					}
					return h.page(offset, limit)
				})
			} else {
				f.onChatMessages(dm, func(req *bbRequest) (int, any) {
					var query MessageQueryRequest
					req.decode(t, &query)
					return h.page(query.Offset, query.Limit)
				})
			}
			bb, _ := f.connector()
			msgs, err := bb.GetMessagesWithLimit(dm, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			var limits []int
			for _, q := range h.queries {
				limits = append(limits, q.Limit)
			}
			if !slices.Equal(limits, tc.wantLimits) {
				t.Errorf("page limits %v, want %v", limits, tc.wantLimits)
			}
			if len(msgs) != tc.want {
				t.Fatalf("got %d messages, want %d", len(msgs), tc.want)
			}
			for i, msg := range msgs {
				if want := fmt.Sprintf("h-%d", tc.count-tc.want+1+i); msg.Header().GUID != want {
					t.Fatalf("message %d is %s, want %s", i, msg.Header().GUID, want)
				}
			}
		})
	}
}

// A page failing partway fails the whole initial backfill, and a server that
// ignores the offset doesn't keep it going forever.
func TestInitialBackfillBadPages(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	const broken, stuck = "iMessage;-;+15550000001", "iMessage;-;+15550000002"
	f.onChatMessages(broken, func(req *bbRequest) (int, any) {
		var query MessageQueryRequest
		req.decode(t, &query)
		if query.Offset > 0 {
			return http.StatusInternalServerError, "database is locked"
		}
		return (&chatHistory{count: 9000}).page(0, query.Limit)
	})
	f.onChatMessages(stuck, func(req *bbRequest) (int, any) {
		var query MessageQueryRequest
		req.decode(t, &query)
		return (&chatHistory{count: 9000}).page(0, query.Limit)
	})
	bb, _ := f.connector()
	if msgs, err := bb.GetMessagesWithLimit(broken, 2500); err == nil || len(msgs) != 0 {
		t.Errorf("a failed second page gave %d messages, %v", len(msgs), err)
	}
	if msgs, err := bb.GetMessagesWithLimit(stuck, 2500); err != nil || len(msgs) != maxQueryPage {
		t.Errorf("a server ignoring the offset gave %d messages, %v", len(msgs), err)
	}
}

// The message query route doesn't find chats without participant rows in
// chat.db: BlueBubbles 1.9.12 answers 404 (it builds an empty success saying
// so but never sends it, so both are handled). Backfill then retries with the chat's message route,
// using its "message."-prefixed names, so the history isn't lost.
func TestBackfillFallsBackToChatRoute(t *testing.T) {
	t.Parallel()
	const left = "iMessage;+;chat-left"
	for name, notFound := range map[string]bbRoute{
		"empty success": chatNotFoundReply(left),
		"404":           fail(http.StatusNotFound, "Not Found"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			f := newFakeBB(t)
			f.onChatMessages(left, notFound)
			f.on("GET /api/v1/chat/"+left+"/message", reply(page([]Message{
				{GUID: "m-kept", DateCreated: 1700000001000, Text: "still in chat.db", Handle: Handle{Address: "+15551234567", Service: "iMessage"}},
			}, 1, 1, 100, 0)))
			bb, _ := f.connector()
			msgs, err := bb.GetMessagesSinceDate(left, time.UnixMilli(1700000000000))
			if err != nil || len(msgs) != 1 || msgs[0].Header().GUID != "m-kept" {
				t.Fatalf("GetMessagesSinceDate: %+v, %v", msgs, err)
			}
			if n := f.count("POST", "/api/v1/message/query"); n != 1 {
				t.Fatalf("expected one message query before the fallback, got %d", n)
			}
			gets := f.log("GET", "/api/v1/chat/"+left+"/message")
			if len(gets) != 1 {
				t.Fatalf("expected one chat route request, got %d", len(gets))
			}
			q := gets[0].Query
			if with := strings.Split(q.Get("with"), ","); !slices.Equal(with, []string{"chat", "attachment", "message.payloadData", "message.attributedBody"}) {
				t.Errorf("chat route with %q, want chat, attachment, message.payloadData and message.attributedBody only", with)
			}
			if q.Get("after") != "1700000000000" || q.Get("sort") != "DESC" || q.Get("limit") != "100" {
				t.Errorf("chat route query %v", q)
			}
		})
	}
}

// An empty chat's query isn't mistaken for a hidden chat: no fallback.
func TestBackfillEmptyChatDoesNotFallBack(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.onChatMessages(dm, reply(page([]Message{}, 0, 0, 100, 0)))
	bb, _ := f.connector()
	if msgs, err := bb.GetMessagesSinceDate(dm, time.UnixMilli(1700000000000)); err != nil || len(msgs) != 0 {
		t.Fatalf("GetMessagesSinceDate: %+v, %v", msgs, err)
	}
	if n := f.count("GET", "/api/v1/chat/"); n != 0 {
		t.Fatalf("expected no chat route fallback for an empty chat, got %d", n)
	}
}
