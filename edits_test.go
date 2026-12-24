package main

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

const peer = "+15557100001"

var peerID = imessage.Identifier{LocalID: peer, Service: "iMessage"}

func newDMRoom(t *testing.T) (*IMBridge, *fakeIM, *fakeHS, *Portal) {
	br, im, hs := newTestBridge(t)
	return br, im, hs, seedPortal(t, br, "iMessage;-;"+peer, room)
}

// seedParts stores a message bridged as the given Matrix events.
func seedParts(br *IMBridge, portal *Portal, guid string, mxids ...id.EventID) {
	for part, mxid := range mxids {
		seedMessage(br, portal, guid, part, mxid)
	}
}

// bridgedMessages returns the bodies of new messages and of edits in room.
func bridgedMessages(hs *fakeHS) (messages, edits []string) {
	for _, evt := range hs.events(room, "m.room.message") {
		content := evt.JSON()
		if rel, _ := content["m.relates_to"].(map[string]any); rel["rel_type"] == "m.replace" {
			edits = append(edits, content["m.new_content"].(map[string]any)["body"].(string))
		} else {
			messages = append(messages, content["body"].(string))
		}
	}
	return
}

func redactedEvents(hs *fakeHS) []string {
	var ids []string
	for _, req := range hs.log(on("redact"), succeeded) {
		ids = append(ids, req.Key)
	}
	return ids
}

func unsend(portal *Portal, guid string, fromMe bool) *imessage.Unsend {
	msg := &imessage.Unsend{MessageHeader: imessage.MessageHeader{GUID: guid, ChatGUID: portal.GUID, IsFromMe: fromMe, Time: time.Now()}}
	if !fromMe {
		msg.Sender = peerID
	}
	return msg
}

func edit(portal *Portal, guid, body string, editedAt int64) *imessage.Edit {
	return &imessage.Edit{
		MessageHeader:  imessage.MessageHeader{GUID: guid, ChatGUID: portal.GUID, Sender: peerID, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: body},
		EditedAt:       editedAt,
	}
}

// Editing the caption of a photo sent as two parts replaces only the caption.
func TestEditOfSplitCaptionTargetsCaption(t *testing.T) {
	t.Parallel()
	br, _, _, portal := newDMRoom(t)
	seedParts(br, portal, "multi", "$att", "$caption")
	msg := edit(portal, "multi", "edited caption", 1700000005000)
	msg.Attachments = []imessage.Attachment{&imessage.AttachmentStub{FileName: "photo.jpg"}}
	parts, err := portal.convertEditediMessage(msg, br.DB.Message.GetLastByGUID(portal.GUID, "multi"), nil)
	if err != nil || len(parts) != 1 {
		t.Fatalf("expected one edit, got %d (%v)", len(parts), err)
	}
	content := parts[0].Content
	if content.RelatesTo == nil || content.RelatesTo.Type != event.RelReplace || content.RelatesTo.EventID != "$caption" || content.NewContent.Body != "edited caption" {
		t.Fatalf("unexpected edit %+v", content)
	}
}

func TestUnsendOfMultipartMessageRetriesFailedParts(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	seedParts(br, portal, "photo-caption", "$photo", "$caption")
	hs.failOnce(func(r hsRequest) bool { return r.Route == "redact" && r.Key == "$caption" }, http.StatusInternalServerError, "M_UNKNOWN")
	retract := unsend(portal, "photo-caption", false)

	portal.HandleiMessage(retract)
	if br.DB.Message.GetByGUID(portal.GUID, "photo-caption", 0) != nil || br.DB.Message.GetByGUID(portal.GUID, "photo-caption", 1) == nil {
		t.Fatal("expected only the redacted part deleted")
	}
	portal.HandleiMessage(retract)
	portal.HandleiMessage(retract)
	remaining, err := br.DB.Message.GetAllByGUID(portal.GUID, "photo-caption")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 || !slices.Equal(redactedEvents(hs), []string{"$photo", "$caption"}) {
		t.Fatalf("expected each part redacted once, got %v with %d left", redactedEvents(hs), len(remaining))
	}
}

func TestUnsend(t *testing.T) {
	t.Parallel()
	t.Run("own message without double puppeting", func(t *testing.T) {
		br, _, hs, portal := newDMRoom(t)
		seedParts(br, portal, "from-matrix", "$matrix-sent")
		portal.HandleiMessage(unsend(portal, "from-matrix", true))
		redactions := hs.log(on("redact"), succeeded)
		if len(redactions) != 1 || redactions[0].Key != "$matrix-sent" || redactions[0].Actor != portal.MainIntent().UserID {
			t.Fatalf("expected a redaction by the portal's ghost, got %+v", redactions)
		}
		if br.DB.Message.GetByGUID(portal.GUID, "from-matrix", 0) != nil {
			t.Fatal("expected the mapping deleted")
		}
	})

	// Some macOS versions unsend by editing to empty content. Without a
	// mapping (already unsent from Matrix, or never bridged) that completes
	// the unsend instead of bridging a new message.
	t.Run("without a mapping", func(t *testing.T) {
		br, _, hs, portal := newDMRoom(t)
		row := br.DB.Message.New()
		row.PortalGUID, row.GUID, row.Timestamp = portal.GUID, "pending", time.Now().UnixMilli()
		row.Insert(nil)
		portal.HandleiMessage(unsend(portal, "unknown", true))
		portal.HandleiMessage(unsend(portal, "pending", true))
		portal.HandleiMessage(unsend(portal, "remote-unknown", false))
		if msgs, _ := bridgedMessages(hs); len(msgs) != 0 || hs.count(on("redact")) != 0 {
			t.Fatalf("expected nothing sent to Matrix, got %v", msgs)
		}
		if br.DB.Message.GetByGUID(portal.GUID, "pending", 0) != nil {
			t.Fatal("expected the placeholder without an event deleted")
		}
	})

	t.Run("failed redaction is retried", func(t *testing.T) {
		br, _, hs, portal := newDMRoom(t)
		seedParts(br, portal, "msg", "$msg")
		portal.setLastBridgedEdit("msg", 1700000000000)
		hs.failOnce(on("redact"), http.StatusInternalServerError, "M_UNKNOWN")
		portal.HandleiMessage(unsend(portal, "msg", true))
		if br.DB.Message.GetByGUID(portal.GUID, "msg", 0) == nil || portal.lastBridgedEdit("msg") == 0 {
			t.Fatal("expected the mapping and edit record kept after a failed redaction")
		}
		portal.HandleiMessage(unsend(portal, "msg", true))
		portal.HandleiMessage(unsend(portal, "msg", true))
		if len(redactedEvents(hs)) != 1 || br.DB.Message.GetByGUID(portal.GUID, "msg", 0) != nil || portal.lastBridgedEdit("msg") != 0 {
			t.Fatalf("expected one redaction clearing both records, got %v", redactedEvents(hs))
		}
	})
}

// Edits are bridged at most once per edit time, live, from catch-up, or
// after a restart.
func TestEditIsBridgedOncePerEditTime(t *testing.T) {
	t.Parallel()
	br, _, hs, portal := newDMRoom(t)
	seedParts(br, portal, "edited", "$orig")
	expectEdits := func(want ...string) {
		t.Helper()
		if msgs, edits := bridgedMessages(hs); len(msgs) != 0 || !slices.Equal(edits, want) {
			t.Fatalf("got messages %q and edits %q, want edits %q", msgs, edits, want)
		}
	}

	// A failed send records nothing, so the edit is retried.
	hs.failOnce(on("send", "m.room.message"), http.StatusInternalServerError, "M_UNKNOWN")
	portal.HandleiMessage(edit(portal, "edited", "v1", 1000))
	if got := portal.lastBridgedEdit("edited"); got != 0 {
		t.Fatalf("expected the failed edit not recorded, got %d", got)
	}
	portal.HandleiMessage(edit(portal, "edited", "v1", 1000))
	expectEdits("v1")

	portal.HandleiMessage(edit(portal, "edited", "v1", 1000))
	portal.HandleiMessage(edit(portal, "edited", "v0", 900))
	br = restartBridge(t, br, hs)
	portal = br.GetPortalByGUID(portal.GUID)
	portal.HandleiMessage(edit(portal, "edited", "v1", 1000))
	expectEdits("v1")
	portal.HandleiMessage(edit(portal, "edited", "v2", 2000))
	expectEdits("v1", "v2")

	// An edit of a message with no mapping isn't bridged as a new message.
	portal.HandleiMessage(edit(portal, "unknown", "late", 3000))
	expectEdits("v1", "v2")
}

func TestEditedMessages(t *testing.T) {
	t.Parallel()
	hdr := func(portal *Portal, guid string) imessage.MessageHeader {
		return imessage.MessageHeader{GUID: guid, ChatGUID: portal.GUID, Sender: peerID, Time: time.Now()}
	}

	// A message first bridged already edited records its edit time, so the
	// catch-up replay of the edit is dropped.
	t.Run("born edited", func(t *testing.T) {
		_, _, hs, portal := newDMRoom(t)
		h := hdr(portal, "born-edited")
		portal.HandleiMessage(&imessage.Text{MessageHeader: h, MessageContent: imessage.MessageContent{Body: "final"}, EditedAt: 5000})
		portal.HandleiMessage(&imessage.Edit{MessageHeader: h, MessageContent: imessage.MessageContent{Body: "final"}, EditedAt: 5000})
		if msgs, edits := bridgedMessages(hs); len(msgs) != 1 || len(edits) != 0 || portal.lastBridgedEdit(h.GUID) != 5000 {
			t.Fatalf("got messages %q and edits %q", msgs, edits)
		}
	})

	// Catch-up sends a message edited while disconnected as an edited
	// snapshot; if the live original got through first, it's an edit.
	t.Run("snapshot after original", func(t *testing.T) {
		_, _, hs, portal := newDMRoom(t)
		h := hdr(portal, "snapshot")
		portal.HandleiMessage(&imessage.Text{MessageHeader: h, MessageContent: imessage.MessageContent{Body: "original"}})
		snapshot := &imessage.Text{MessageHeader: h, MessageContent: imessage.MessageContent{Body: "edited"}, EditedAt: 6000}
		portal.HandleiMessage(snapshot)
		portal.HandleiMessage(snapshot)
		if msgs, edits := bridgedMessages(hs); len(msgs) != 1 || !slices.Equal(edits, []string{"edited"}) || portal.lastBridgedEdit(h.GUID) != 6000 {
			t.Fatalf("got messages %q and edits %q", msgs, edits)
		}
	})

	// An edit time is recorded only once the edit is fully on Matrix.
	t.Run("partly bridged", func(t *testing.T) {
		br, _, hs, portal := newDMRoom(t)
		failed := []imessage.Attachment{&imessage.FailedDownload{FileName: "photo.jpg", Err: "timeout"}}
		unfail := hs.fail(func(r hsRequest) bool { return r.Route == "send" && r.JSON()["body"] == "caption" }, http.StatusInternalServerError, "M_UNKNOWN")
		portal.HandleiMessage(&imessage.Text{MessageHeader: hdr(portal, "partial"), MessageContent: imessage.MessageContent{Body: "caption", Attachments: failed}, EditedAt: 7000})
		unfail()
		if msgs, _ := bridgedMessages(hs); len(msgs) != 1 || portal.lastBridgedEdit("partial") != 0 {
			t.Fatalf("expected only the notice sent and no edit recorded, got %q", msgs)
		}

		// With caption_in_message an edit re-sends the attachment; if that
		// fails to download, the edit is retried later.
		br.Config.Bridge.CaptionInMessage = true
		seedParts(br, portal, "combined", "$combined")
		portal.HandleiMessage(&imessage.Edit{MessageHeader: hdr(portal, "combined"), MessageContent: imessage.MessageContent{Body: "new caption", Attachments: failed}, EditedAt: 8000})
		if _, edits := bridgedMessages(hs); len(edits) != 0 || portal.lastBridgedEdit("combined") != 0 {
			t.Fatalf("expected no edit sent or recorded, got %q", edits)
		}

		// A caption stored separately after a failed download is edited
		// in place.
		seedParts(br, portal, "split", "$split-notice", "$split-caption")
		portal.HandleiMessage(&imessage.Edit{MessageHeader: hdr(portal, "split"), MessageContent: imessage.MessageContent{Body: "new caption",
			Attachments: []imessage.Attachment{&imessage.AttachmentStub{FileName: "photo.jpg"}}}, EditedAt: 9000})
		if _, edits := bridgedMessages(hs); !slices.Equal(edits, []string{"new caption"}) || portal.lastBridgedEdit("split") != 9000 {
			t.Fatalf("expected the caption edited, got %q", edits)
		}
	})
}

// Edits, unsends and tapbacks refer to a message, so routing them must not
// create a room for a chat that has none.
func TestRoutingDoesNotCreateRoomsForMessageReferences(t *testing.T) {
	t.Parallel()
	br, im, _ := newTestBridge(t)
	hdr := imessage.MessageHeader{GUID: "gone", ChatGUID: "iMessage;+;chat-gone", IsFromMe: true, Service: "iMessage", Time: time.Now()}
	for _, msg := range []imessage.Message{
		&imessage.Unsend{MessageHeader: hdr},
		&imessage.Edit{MessageHeader: hdr, MessageContent: imessage.MessageContent{Body: "late"}, EditedAt: 1},
		&imessage.Tapback{MessageHeader: hdr, Target: imessage.PartRef{GUID: "other"}, Type: imessage.TapbackLove},
	} {
		br.IMHandler.handleMessage(msg, false)
	}
	if n := im.callCount("GetChatInfo"); n != 0 {
		t.Fatalf("expected no room creation, got %d attempts", n)
	}
	br.IMHandler.handleMessage(&imessage.Text{MessageHeader: hdr, MessageContent: imessage.MessageContent{Body: "hi"}}, false)
	if im.callCount("GetChatInfo") == 0 {
		t.Fatal("expected a new message to try to create the room")
	}
}

// Only redacting a message's last part on Matrix unsends the whole message;
// the connector suppresses the echo only for that.
func TestMatrixRedactionUnsendsWholeMessageLast(t *testing.T) {
	t.Parallel()
	br, im, _, portal := newDMRoom(t)
	seedParts(br, portal, "album", "$photo", "$caption")
	for _, target := range []id.EventID{"$photo", "$caption"} {
		portal.HandleMatrixRedaction(matrixRedaction("$redact"+target, room, target))
	}
	var whole []bool
	for _, s := range sentOf[SentUnsend](im) {
		whole = append(whole, s.Whole)
	}
	if !slices.Equal(whole, []bool{false, true}) {
		t.Fatalf("expected a part unsend then a whole-message unsend, got %v", whole)
	}
}
