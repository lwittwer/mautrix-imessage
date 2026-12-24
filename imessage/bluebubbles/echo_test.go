package bluebubbles

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// update delivers msg as an updated-message event, in dm unless it names a
// chat.
func update(t *testing.T, bb *blueBubbles, msg Message) {
	t.Helper()
	if err := deliverUpdate(bb, msg); err != nil {
		t.Fatal(err)
	}
}

func deliverUpdate(bb *blueBubbles, msg Message) error {
	if len(msg.Chats) == 0 {
		msg.Chats = []Chat{{GUID: dm}}
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if err := bb.handleEvent(MessageUpdated, raw); err != nil {
		return fmt.Errorf("updated-message %s: %w", msg.GUID, err)
	}
	return nil
}

// noMessage fails the test if a message is queued.
func noMessage(t *testing.T, bb *blueBubbles, why string) {
	t.Helper()
	if msg, ok := recvMessage(bb, nil); ok {
		t.Fatalf("%s: got %T %+v", why, msg, msg)
	}
}

// echoBeforeResponse makes route deliver echo over the websocket before it
// answers, as BlueBubbles sometimes does. It runs on the server's goroutine,
// so it reports failures with Errorf rather than stopping the test.
func echoBeforeResponse(t *testing.T, bb **blueBubbles, echo Message, data any) bbRoute {
	return func(*bbRequest) (int, any) {
		if err := deliverUpdate(*bb, echo); err != nil {
			t.Errorf("early echo: %v", err)
		}
		return http.StatusOK, data
	}
}

// Edits sent from Matrix aren't bridged back when BlueBubbles echoes them,
// however the echo arrives.
func TestOwnEditEchoes(t *testing.T) {
	t.Parallel()
	base := time.Now().Add(-time.Minute).UnixMilli()
	own := func(guid, text string, edited int64) Message {
		return Message{GUID: guid, IsFromMe: true, Text: text, DateCreated: base, DateEdited: edited, Chats: []Chat{{GUID: dm}}}
	}
	f := newFakeBB(t)
	var bb *blueBubbles
	f.on("POST /api/v1/message/msg-edit/edit", reply(own("msg-edit", "fixed typo", base+10000)))
	f.on("POST /api/v1/message/msg-early/edit", echoBeforeResponse(t, &bb, own("msg-early", "early edit", base+30000), own("msg-early", "early edit", base+30000)))
	// Older servers leave dateEdited out of the response.
	f.on("POST /api/v1/message/msg-no-ts/edit", reply(own("msg-no-ts", "old text", 0)))
	bb, _ = f.connector()
	bb.usingPrivateAPI.Store(true)

	for _, sent := range []struct{ guid, text string }{{"msg-edit", "fixed typo"}, {"msg-early", "early edit"}, {"msg-no-ts", "edited"}} {
		if _, err := bb.EditMessage(dm, sent.guid, sent.text, 0); err != nil {
			t.Fatalf("EditMessage %s: %v", sent.guid, err)
		}
	}
	update(t, bb, own("msg-edit", "fixed typo", base+10000))
	update(t, bb, own("msg-no-ts", "edited", base+40000))
	noMessage(t, bb, "expected own edit echoes suppressed")

	// A later edit from another Apple device is still bridged.
	update(t, bb, own("msg-edit", "edited again on phone", base+20000))
	if edit := mustRecvMessage[*imessage.Edit](t, bb); edit.Body != "edited again on phone" {
		t.Fatalf("unexpected edit %+v", edit)
	}
}

// Unsends sent from Matrix aren't bridged back, whether BlueBubbles echoes
// them as an empty edit or a retraction, before or after the HTTP response,
// live, repeated, or in catch-up after a restart.
func TestOwnUnsendEchoes(t *testing.T) {
	t.Parallel()
	now := time.Now()
	base := now.Add(-30 * time.Second).UnixMilli()
	own := func(guid string, edited, retracted int64) Message {
		return Message{GUID: guid, IsFromMe: true, DateCreated: base, DateEdited: edited, DateRetracted: retracted, Chats: []Chat{{GUID: dm}}}
	}
	withDelivered := func(m Message) Message { m.DateDelivered = base + 1000; return m }
	stale := own("msg-stale-resp", base+2000, 0)
	stale.Text = "previously edited text" // chat.db not updated yet

	f := newFakeBB(t)
	var bb *blueBubbles
	f.on("POST /api/v1/message/msg-resp/unsend", reply(own("msg-resp", base+5000, 0)))
	f.on("POST /api/v1/message/msg-early/unsend", echoBeforeResponse(t, &bb, withDelivered(own("msg-early", base+10000, 0)), own("msg-early", base+10000, 0)))
	f.on("POST /api/v1/message/msg-stale-resp/unsend", reply(stale))
	f.on("POST /api/v1/message/msg-retract-early/unsend", echoBeforeResponse(t, &bb, own("msg-retract-early", 0, base+20000), own("msg-retract-early", 0, base+20000)))
	f.on("POST /api/v1/message/msg-fail/unsend", fail(http.StatusInternalServerError, "unsend failed"))
	echoes := []Message{own("msg-resp", base+5000, 0), own("msg-early", base+10000, 0), own("msg-stale-resp", base+15000, 0)}
	serveChat(f, dm, echoes...)
	bb, fb := f.connector()
	bb.usingPrivateAPI.Store(true)

	for _, guid := range []string{"msg-resp", "msg-early", "msg-stale-resp", "msg-retract-early"} {
		if _, err := bb.UnsendMessage(dm, guid, 0, true); err != nil {
			t.Fatalf("UnsendMessage %s: %v", guid, err)
		}
	}
	update(t, bb, withDelivered(echoes[0]))
	update(t, bb, echoes[2])
	if evt, ok := recvEvent[imessage.Event](bb, nil); ok {
		t.Fatalf("expected own unsend echoes and their receipts suppressed, got %#v", evt)
	}
	for _, m := range echoes {
		if got := fb.GetKV(imessage.LastEditKey(m.GUID)); got != "" {
			t.Fatalf("%s: expected no edit recorded, got %q", m.GUID, got)
		}
	}
	// BlueBubbles repeats updated-message for delivery and read updates, after
	// the pending echo is used up.
	update(t, bb, withDelivered(echoes[0]))
	noMessage(t, bb, "expected a repeated echo suppressed")
	// Catch-up mustn't replay them either, before or after a restart: the
	// portal may be gone, and routing could recreate its room.
	for _, conn := range []*blueBubbles{bb, New(fb).(*blueBubbles)} {
		if err := conn.runReconnectCatchUp(now.Add(-time.Minute)); err != nil {
			t.Fatal(err)
		}
		noMessage(t, conn, "expected catch-up not to replay own unsends")
	}

	// A failed unsend forgets its pending echo, so a later unsend is bridged.
	if _, err := bb.UnsendMessage(dm, "msg-fail", 0, true); err == nil {
		t.Fatal("expected the failed unsend to return an error")
	}
	update(t, bb, own("msg-fail", base+20000, 0))
	if msg := mustRecvMessage[*imessage.Unsend](t, bb); msg.GUID != "msg-fail" {
		t.Fatalf("unexpected unsend %+v", msg)
	}
}

// Unsending one part of a message from Matrix (one photo of several) leaves
// the message, so a later unsend of all of it from iMessage is bridged.
func TestPartUnsendDoesNotSuppressLaterUnsend(t *testing.T) {
	t.Parallel()
	base := time.Now().Add(-time.Minute).UnixMilli()
	f := newFakeBB(t)
	f.on("POST /api/v1/message/msg-album/unsend", reply(Message{GUID: "msg-album", IsFromMe: true, Text: "caption", DateCreated: base, DateEdited: base + 1000, Chats: []Chat{{GUID: dm}}}))
	bb, _ := f.connector()
	bb.usingPrivateAPI.Store(true)
	if _, err := bb.UnsendMessage(dm, "msg-album", 1, false); err != nil {
		t.Fatal(err)
	}
	update(t, bb, Message{GUID: "msg-album", IsFromMe: true, DateCreated: base, DateRetracted: base + 60000})
	if msg := mustRecvMessage[*imessage.Unsend](t, bb); msg.GUID != "msg-album" {
		t.Fatalf("unexpected unsend %+v", msg)
	}
}

// An edit is only recorded once the portal bridges it: one dropped from a
// full queue, or lost in a crash, comes through again.
func TestEditRecordedOnlyOnceBridged(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	bb, fb := f.connector()
	base := time.Now().Add(-time.Minute).UnixMilli()
	edit := Message{GUID: "ed-1", Text: "updated text", DateCreated: base, DateEdited: base + 5000}

	for range cap(bb.events) {
		bb.events <- imessage.MessageEvent{Message: &imessage.Text{}}
	}
	update(t, bb, edit) // dropped
	for range cap(bb.events) {
		<-bb.events
	}
	update(t, bb, edit)
	if got := mustRecvMessage[*imessage.Edit](t, bb); got.GUID != "ed-1" || got.Body != "updated text" {
		t.Fatalf("expected the dropped edit to come through again, got %+v", got)
	}
	if got := fb.GetKV(imessage.LastEditKey("ed-1")); got != "" {
		t.Fatalf("expected no edit recorded by the connector, got %q", got)
	}
	restarted := New(fb).(*blueBubbles)
	update(t, restarted, edit)
	mustRecvMessage[*imessage.Edit](t, restarted)

	// Once the portal records it, repeats are skipped, even after a restart.
	fb.SetKV(imessage.LastEditKey("ed-1"), strconv.FormatInt(edit.DateEdited, 10))
	update(t, bb, edit)
	noMessage(t, bb, "expected a bridged edit skipped")
}

// Updates that carry a status alongside an old edit or attachments forward
// the status without downloading anything.
func TestUpdatedMessageStatuses(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "att-1"}, []byte("jpeg"))
	bb, fb := f.connector()
	base := time.Now().Add(-time.Minute).UnixMilli()
	atts := []Attachment{{GUID: "att-1", TransferName: "pic.jpg", MimeType: "image/jpeg"}}

	update(t, bb, Message{GUID: "msg-delivered", IsFromMe: true, DateCreated: base, DateDelivered: base + 5000, Attachments: atts})
	if st := mustRecvEvent[*imessage.SendMessageStatus](t, bb); st.GUID != "msg-delivered" || st.Status != "delivered" {
		t.Fatalf("unexpected status %+v", st)
	}

	// Caption-only edits (caption_in_message off) don't download media.
	edit := Message{GUID: "msg-edited", IsFromMe: true, Text: "edited once", DateCreated: base, DateEdited: base + 5000, Attachments: atts}
	update(t, bb, edit)
	mustRecvMessage[*imessage.Edit](t, bb)
	fb.SetKV(imessage.LastEditKey("msg-edited"), strconv.FormatInt(edit.DateEdited, 10))
	// After a restart, a bridged edit arriving with a read time is only a
	// read receipt.
	bb = New(fb).(*blueBubbles)
	edit.DateRead = base + 10000
	update(t, bb, edit)
	if rr := mustRecvEvent[*imessage.ReadReceipt](t, bb); rr.ReadUpTo != "msg-edited" {
		t.Fatalf("unexpected read receipt %+v", rr)
	}
	noMessage(t, bb, "expected the bridged edit skipped")
	if n := f.count("", "/api/v1/attachment/"); n != 0 {
		t.Fatalf("expected no attachment requests, got %d", n)
	}

	// A newer edit with a delivery time forwards both.
	update(t, bb, Message{GUID: "msg-edited", IsFromMe: true, Text: "edited twice", DateCreated: base, DateEdited: base + 20000, DateDelivered: base + 21000})
	if got := mustRecvMessage[*imessage.Edit](t, bb); got.Body != "edited twice" {
		t.Fatalf("unexpected edit %+v", got)
	}
	if st := mustRecvEvent[*imessage.SendMessageStatus](t, bb); st.GUID != "msg-edited" || st.Status != "delivered" {
		t.Fatalf("unexpected status %+v", st)
	}
	update(t, bb, Message{GUID: "msg-edited", IsFromMe: true, DateCreated: base, DateEdited: base + 20000, DateRetracted: base + 30000})
	mustRecvMessage[*imessage.Unsend](t, bb)
}

// An empty edit (how some macOS versions unsend) is only an Unsend, live and
// in catch-up, so the portal has one idempotent path for it.
func TestEmptyEditsAreUnsends(t *testing.T) {
	t.Parallel()
	const chat = "iMessage;-;+15551234568"
	now := time.Now()
	created := now.Add(-30 * time.Second).UnixMilli()
	msgs := []Message{
		{GUID: "remote-empty-1", DateCreated: created, DateEdited: created + 5000, Handle: Handle{Address: "+15551234568", Service: "iMessage"}, Chats: []Chat{{GUID: chat}}},
		{GUID: "remote-empty-2", DateCreated: created, DateEdited: created + 6000, Handle: Handle{Address: "+15551234568", Service: "iMessage"}, Chats: []Chat{{GUID: chat}}},
	}
	f := newFakeBB(t)
	serveChat(f, chat, msgs...)
	bb, _ := f.connector()

	for _, m := range msgs {
		update(t, bb, m)
	}
	for _, m := range msgs {
		if got := mustRecvMessage[*imessage.Unsend](t, bb); got.GUID != m.GUID {
			t.Fatalf("expected a live unsend of %s, got %+v", m.GUID, got)
		}
	}
	if evt, ok := recvEvent[imessage.Event](bb, nil); ok {
		t.Fatalf("expected no receipts for empty-edit unsends, got %#v", evt)
	}
	if err := bb.runReconnectCatchUp(now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	replayed := map[string]bool{}
	for range msgs {
		replayed[mustRecvMessage[*imessage.Unsend](t, bb).GUID] = true
	}
	if !replayed[msgs[0].GUID] || !replayed[msgs[1].GUID] {
		t.Fatalf("expected both replayed as unsends, got %v", replayed)
	}
}
