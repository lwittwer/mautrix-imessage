package main

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

const friend = "+15558881111"

var friendID = imessage.Identifier{LocalID: friend, Service: "iMessage"}

// tapbackRoom is a DM portal with a stored message to react to.
type tapbackRoom struct {
	br     *IMBridge
	im     *fakeIM
	hs     *fakeHS
	portal *Portal
	start  time.Time
}

func newTapbackRoom(t *testing.T, opts ...func(*config.Config)) *tapbackRoom {
	br, im, hs := newTestBridge(t, opts...)
	r := &tapbackRoom{br: br, im: im, hs: hs, start: time.Now().Add(-5 * time.Minute)}
	r.portal = seedPortal(t, br, "iMessage;-;"+friend, room)
	r.target("target-1")
	return r
}

func (r *tapbackRoom) target(guid string) {
	row := r.br.DB.Message.New()
	row.PortalGUID, row.GUID, row.MXID = r.portal.GUID, guid, id.EventID("$"+guid)
	row.SenderGUID, row.Timestamp = friendID.String(), r.start.UnixMilli()
	row.Insert(nil)
}

func (r *tapbackRoom) tapback(guid, target string, offset time.Duration, typ imessage.TapbackType, remove bool) *imessage.Tapback {
	return &imessage.Tapback{
		MessageHeader: imessage.MessageHeader{GUID: guid, ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(offset)},
		Target:        imessage.PartRef{GUID: target},
		Type:          typ,
		Remove:        remove,
	}
}

func (r *tapbackRoom) backfill(msgs ...imessage.Message) {
	r.im.setHistory(msgs...)
	r.portal.forwardBackfill()
}

// reactions returns the keys of the reactions sent to the room.
func (r *tapbackRoom) reactions() []string {
	var keys []string
	for _, evt := range r.hs.events(room, "m.reaction") {
		keys = append(keys, evt.JSON()["m.relates_to"].(map[string]any)["key"].(string))
	}
	return keys
}

func (r *tapbackRoom) reactionIDs() []id.EventID {
	var ids []id.EventID
	for _, evt := range r.hs.events(room, "m.reaction") {
		ids = append(ids, evt.ID)
	}
	return ids
}

// redactions returns the event IDs the bridge tried to redact, failed or not.
func (r *tapbackRoom) redactions() []string {
	var ids []string
	for _, req := range r.hs.log(on("redact")) {
		ids = append(ids, req.Key)
	}
	return ids
}

func (r *tapbackRoom) stored(target string) *database.Tapback {
	return r.br.DB.Tapback.GetByGUID(r.portal.GUID, target, 0, friendID.String())
}

func (r *tapbackRoom) key(target string) tapbackBatchKey {
	return tapbackBatchKey{targetGUID: target, senderGUID: friendID.String()}
}

var (
	love = imessage.TapbackLove.Emoji()
	like = imessage.TapbackLike.Emoji()
)

// A catch-up batch whose message is already bridged still bridges its new
// tapback, once.
func TestForwardBackfillReactionOnlyBatch(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	batch := []imessage.Message{
		&imessage.Text{MessageHeader: imessage.MessageHeader{GUID: "target-1", ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start}, MessageContent: imessage.MessageContent{Body: "already bridged"}},
		r.tapback("tapback-1", "target-1", 30*time.Second, imessage.TapbackLove, false),
	}
	r.backfill(batch...)
	r.backfill(batch...)
	evts := r.hs.events(room, "m.reaction")
	if len(evts) != 1 {
		t.Fatalf("expected one reaction, got %d", len(evts))
	}
	rel := evts[0].JSON()["m.relates_to"].(map[string]any)
	if rel["event_id"] != "$target-1" || rel["rel_type"] != "m.annotation" || rel["key"] != love {
		t.Fatalf("unexpected reaction %v", rel)
	}
	if tb := r.br.DB.Tapback.GetByTapbackGUID(r.portal.GUID, "tapback-1"); tb == nil || tb.MXID != evts[0].ID {
		t.Fatalf("expected the tapback stored, got %+v", tb)
	}
}

func TestForwardBackfillTapbackReplacement(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)

	// A replacement redacts the old reaction, once.
	r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
	loveID := r.reactionIDs()[0]
	likeBatch := r.tapback("like-1", "target-1", 20*time.Second, imessage.TapbackLike, false)
	r.backfill(likeBatch)
	r.backfill(likeBatch)
	if got := r.reactions(); !slices.Equal(got, []string{love, like}) || !slices.Equal(r.redactions(), []string{string(loveID)}) {
		t.Fatalf("got reactions %v and redactions %v", got, r.redactions())
	}
	if tb := r.stored("target-1"); tb == nil || tb.GUID != "like-1" || tb.MXID != r.reactionIDs()[1] {
		t.Fatalf("expected the stored tapback replaced, got %+v", tb)
	}

	// Within one batch only the last tapback is bridged.
	r.target("target-2")
	batch := []imessage.Message{
		r.tapback("love-2", "target-2", 40*time.Second, imessage.TapbackLove, false),
		r.tapback("like-2", "target-2", 50*time.Second, imessage.TapbackLike, false),
	}
	r.backfill(batch...)
	r.backfill(batch...)
	if got := r.reactions(); len(got) != 3 || got[2] != like || len(r.redactions()) != 1 {
		t.Fatalf("got reactions %v and redactions %v", got, r.redactions())
	}
	if tb := r.stored("target-2"); tb == nil || tb.GUID != "like-2" {
		t.Fatalf("expected the last tapback stored, got %+v", tb)
	}

	// A failed redaction is retried on replay without sending the new
	// reaction again.
	r.target("target-3")
	r.backfill(r.tapback("love-3", "target-3", 70*time.Second, imessage.TapbackLove, false))
	love3 := r.reactionIDs()[3]
	unfail := r.hs.fail(on("redact"), http.StatusForbidden, "M_FORBIDDEN")
	likeBatch = r.tapback("like-3", "target-3", 80*time.Second, imessage.TapbackLike, false)
	r.backfill(likeBatch)
	unfail()
	if len(r.reactions()) != 5 {
		t.Fatalf("expected the replacement sent, got %v", r.reactions())
	}
	r.backfill(likeBatch)
	r.backfill(likeBatch)
	redacted := r.hs.log(on("redact"), succeeded)
	if len(r.reactions()) != 5 || len(redacted) != 2 || redacted[1].Key != string(love3) {
		t.Fatalf("expected one retried redaction of %s, got reactions %v and redactions %+v", love3, r.reactions(), redacted)
	}
}

func TestForwardBackfillAddThenRemove(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	// Adding and removing in one batch bridges nothing.
	r.backfill(
		r.tapback("add-love", "target-1", 10*time.Second, imessage.TapbackLove, false),
		r.tapback("remove-love", "target-1", 20*time.Second, imessage.TapbackLove, true),
	)
	if len(r.reactions()) != 0 || r.stored("target-1") != nil {
		t.Fatalf("expected nothing bridged, got %v", r.reactions())
	}
	// A batch ending in a removal redacts the reaction stored before it.
	r.backfill(r.tapback("add-like", "target-1", 30*time.Second, imessage.TapbackLike, false))
	stored := r.stored("target-1")
	r.backfill(
		r.tapback("add-laugh", "target-1", 40*time.Second, imessage.TapbackLaugh, false),
		r.tapback("remove-laugh", "target-1", 50*time.Second, imessage.TapbackLaugh, true),
	)
	if !slices.Equal(r.reactions(), []string{like}) || !slices.Equal(r.redactions(), []string{string(stored.MXID)}) || r.stored("target-1") != nil {
		t.Fatalf("got reactions %v and redactions %v", r.reactions(), r.redactions())
	}
}

func TestPendingTapbackRedactions(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	intent := r.br.GetPuppetByLocalID(friend).Intent

	// M_NOT_FOUND counts as redacted.
	r.hs.failOnce(on("redact"), http.StatusNotFound, "M_NOT_FOUND")
	r.portal.redactReplacedTapbacks(r.key("t-gone"), intent, friend, "$gone")
	if pending := r.portal.getPendingTapbackRedactions(r.key("t-gone")); len(pending) != 0 {
		t.Fatalf("expected nothing pending, got %+v", pending)
	}

	// A permanent failure is dropped after the attempt cap.
	unfail := r.hs.fail(on("redact"), http.StatusForbidden, "M_FORBIDDEN")
	before := len(r.redactions())
	r.portal.redactReplacedTapbacks(r.key("t-forbidden"), intent, friend, "$forbidden")
	for range maxPendingTapbackRedactionAttempts + 1 {
		r.portal.redactReplacedTapbacks(r.key("t-forbidden"), intent, friend)
	}
	if n := len(r.redactions()) - before; n != maxPendingTapbackRedactionAttempts {
		t.Fatalf("expected %d attempts, got %d", maxPendingTapbackRedactionAttempts, n)
	}
	if pending := r.portal.getPendingTapbackRedactions(r.key("t-forbidden")); len(pending) != 0 {
		t.Fatalf("expected the entry dropped, got %+v", pending)
	}
	unfail()

	seedTapback := func(target, guid string, mxid id.EventID) {
		r.target(target)
		tb := r.br.DB.Tapback.New()
		tb.PortalGUID, tb.MessageGUID, tb.SenderGUID, tb.GUID, tb.Type, tb.MXID = r.portal.GUID, target, friendID.String(), guid, imessage.TapbackLike, mxid
		tb.Insert(nil)
	}
	since := func(n int) []string { return r.redactions()[n:] }

	// A live replacement redacts what's pending along with the old reaction.
	seedTapback("t-replace", "tb-1", "$like-1")
	r.portal.setPendingTapbackRedactions(r.key("t-replace"), []pendingTapbackRedaction{{EventID: "$stale-love", Attempts: 1}})
	before = len(r.redactions())
	r.portal.HandleiMessageTapback(r.tapback("tb-2", "t-replace", time.Minute, imessage.TapbackLaugh, false))
	if got := since(before); !slices.Equal(got, []string{"$stale-love", "$like-1"}) || len(r.portal.getPendingTapbackRedactions(r.key("t-replace"))) != 0 {
		t.Fatalf("got redactions %v", got)
	}

	// A live removal keeps failed redactions for the next event.
	seedTapback("t-remove", "tb-3", "$like-3")
	r.portal.setPendingTapbackRedactions(r.key("t-remove"), []pendingTapbackRedaction{{EventID: "$stale-love-3", Attempts: 1}})
	unfail = r.hs.fail(on("redact"), http.StatusForbidden, "M_FORBIDDEN")
	before = len(r.redactions())
	r.portal.HandleiMessageTapback(r.tapback("tb-4", "t-remove", time.Minute, imessage.TapbackLike, true))
	unfail()
	if got := since(before); !slices.Equal(got, []string{"$stale-love-3", "$like-3"}) || r.stored("t-remove") != nil {
		t.Fatalf("got redactions %v", got)
	}
	if pending := r.portal.getPendingTapbackRedactions(r.key("t-remove")); len(pending) != 2 {
		t.Fatalf("expected both redactions kept, got %+v", pending)
	}
	before = len(r.redactions())
	r.portal.HandleiMessageTapback(r.tapback("tb-5", "t-remove", time.Minute, imessage.TapbackLike, true))
	if got := since(before); !slices.Equal(got, []string{"$stale-love-3", "$like-3"}) || len(r.portal.getPendingTapbackRedactions(r.key("t-remove"))) != 0 {
		t.Fatalf("expected both retried and cleared, got %v", got)
	}
}

// The startup sweep retries pending redactions for portals that saw no new
// tapbacks, and prunes expired or orphaned entries.
func TestSweepPendingTapbackRedactions(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.hs.fail(func(req hsRequest) bool { return req.Route == "redact" && strings.Contains(req.Key, "forbidden") }, http.StatusForbidden, "M_FORBIDDEN")
	now := time.Now()
	hourAgo := now.Add(-time.Hour).UnixMilli()
	r.portal.setPendingTapbackRedactions(r.key("orphan"), []pendingTapbackRedaction{{EventID: "$orphan", Attempts: 1, FirstFailedAt: hourAgo}})
	r.portal.setPendingTapbackRedactions(r.key("expired"), []pendingTapbackRedaction{{EventID: "$expired", Attempts: 1, FirstFailedAt: now.Add(-pendingTapbackRedactionTTL - time.Hour).UnixMilli()}})
	r.portal.setPendingTapbackRedactions(r.key("forbidden"), []pendingTapbackRedaction{
		{EventID: "$forbidden-retry", Attempts: 1, FirstFailedAt: hourAgo},
		{EventID: "$forbidden-capped", Attempts: maxPendingTapbackRedactionAttempts - 1, FirstFailedAt: hourAgo},
	})
	// Entries from before attempts were tracked are a bare list of IDs.
	r.br.DB.KV.Set(r.portal.pendingTapbackRedactionKVKey(r.key("legacy")), `["$legacy-forbidden"]`)
	missingPortal := database.KVPendingTapbackRedactionPrefix + `["iMessage;-;+15550000000","t",0,"s"]`
	r.br.DB.KV.Set(missingPortal, `[{"event_id":"$missing","attempts":1,"first_failed_at":1}]`)

	r.br.sweepPendingTapbackRedactions(now)
	got := r.redactions()
	slices.Sort(got)
	if want := []string{"$forbidden-capped", "$forbidden-retry", "$legacy-forbidden", "$orphan"}; !slices.Equal(got, want) {
		t.Fatalf("redacted %v, want %v", got, want)
	}
	if len(r.portal.getPendingTapbackRedactions(r.key("orphan"))) != 0 || len(r.portal.getPendingTapbackRedactions(r.key("expired"))) != 0 || r.br.DB.KV.Get(missingPortal) != "" {
		t.Fatal("expected the redacted, expired and orphaned entries removed")
	}
	if left := r.portal.getPendingTapbackRedactions(r.key("forbidden")); len(left) != 1 || left[0].EventID != "$forbidden-retry" || left[0].Attempts != 2 {
		t.Fatalf("expected only the uncapped failure kept, got %+v", left)
	}
	if left := r.portal.getPendingTapbackRedactions(r.key("legacy")); len(left) != 1 || left[0].FirstFailedAt != now.UnixMilli() || left[0].Attempts != 1 {
		t.Fatalf("expected the legacy entry stamped, got %+v", left)
	}

	// Past the TTL everything is pruned without another attempt.
	before := len(r.redactions())
	r.br.sweepPendingTapbackRedactions(now.Add(pendingTapbackRedactionTTL + time.Minute))
	if len(r.portal.getPendingTapbackRedactions(r.key("legacy"))) != 0 || len(r.portal.getPendingTapbackRedactions(r.key("forbidden"))) != 0 || len(r.redactions()) != before {
		t.Fatal("expected expired entries pruned without attempts")
	}
}

// A reply to a message earlier in the same backfill batch waits for that
// message's event ID; metadata indexes are zero-based.
func TestConvertBackfillIndexesAndPendingReplies(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	sender := imessage.Identifier{LocalID: "+15551234567"}
	_, metas, indexes, _, err := portal.convertBackfill([]*imessage.Text{{
		MessageHeader:  imessage.MessageHeader{GUID: "first", ChatGUID: portal.GUID, Sender: sender, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "hello"},
	}, {
		MessageHeader:  imessage.MessageHeader{GUID: "second", ChatGUID: portal.GUID, Sender: sender, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "reply"},
		ReplyTo:        &imessage.PartRef{GUID: "first"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if metas[1].PendingReply == nil || *metas[1].PendingReply != (imessage.PartRef{GUID: "first"}) {
		t.Fatalf("expected a pending reply to the first message, got %+v", metas[1].PendingReply)
	}
	if indexes[messageIndex{"first", 0}] != 0 || indexes[messageIndex{"second", 0}] != 1 || len(indexes) != 2 {
		t.Fatalf("unexpected indexes %v", indexes)
	}
}

var withHungryBatchSend = func(cfg *config.Config) { cfg.Homeserver.Software = bridgeconfig.SoftwareHungry }

func enableBatchSend(br *IMBridge) {
	br.SpecVersions = mautrix.RespVersions{UnstableFeatures: map[string]bool{mautrix.BeeperFeatureBatchSending.UnstableFlag: true}}
}

// timelineCount returns how many events the room holds under evtID.
func (r *tapbackRoom) timelineCount(evtID id.EventID) int {
	n := 0
	for _, evt := range r.hs.events(room) {
		if evt.ID == evtID {
			n++
		}
	}
	return n
}

// On hungryserv, backfill goes through batch_send with deterministic event
// IDs. A response missing an event ID (too short, or null in its slot) saves
// nothing and redacts nothing, so replaying the batch bridges it cleanly.
// Before stage 6 such a response to a replacement reaction redacted the old
// reaction and then dropped (or stored without an ID) the new one.
func TestBatchSendBackfill(t *testing.T) {
	t.Parallel()
	for name, fault := range map[string]batchFault{"short": batchShort, "null ID": batchNullID} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t, withHungryBatchSend)
			enableBatchSend(r.br)

			text := &imessage.Text{
				MessageHeader:  imessage.MessageHeader{GUID: "text-1", ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(time.Second)},
				MessageContent: imessage.MessageContent{Body: "hello"},
			}
			textID := r.portal.deterministicEventID("text-1", 0)
			r.hs.faultNextBatch(fault)
			r.backfill(text)
			if row := r.br.DB.Message.GetByGUID(r.portal.GUID, "text-1", 0); row != nil {
				t.Fatalf("expected nothing saved from a faulty batch, got %+v", row)
			}
			r.backfill(text)
			if row := r.br.DB.Message.GetByGUID(r.portal.GUID, "text-1", 0); row == nil || row.MXID != textID {
				t.Fatalf("expected the replay saved under its deterministic ID, got %+v", row)
			}

			r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
			loveID := r.stored("target-1").MXID
			likeBatch := r.tapback("like-1", "target-1", 20*time.Second, imessage.TapbackLike, false)
			likeID := r.portal.deterministicEventID("like-1", 0)
			r.hs.faultNextBatch(fault)
			r.backfill(likeBatch)
			if tb := r.stored("target-1"); len(r.redactions()) != 0 || tb.GUID != "love-1" {
				t.Fatalf("expected a faulty batch to keep the old reaction, got redactions %v and %+v", r.redactions(), tb)
			}
			r.backfill(likeBatch)
			if tb := r.stored("target-1"); !slices.Equal(r.redactions(), []string{string(loveID)}) || tb.GUID != "like-1" || tb.MXID != likeID {
				t.Fatalf("expected the replay to replace the reaction, got redactions %v and %+v", r.redactions(), tb)
			}
			for _, evtID := range []id.EventID{textID, likeID} {
				if n := r.timelineCount(evtID); n != 1 {
					t.Fatalf("expected %s in the timeline once, got %d", evtID, n)
				}
			}
			batches := r.hs.log(on("batch_send"), succeeded)
			if len(batches) != 5 {
				t.Fatalf("expected every backfill batch sent, got %d", len(batches))
			}
			for _, req := range batches {
				if req.JSON()["forward"] != true {
					t.Fatalf("expected forward backfill, got %s", req.Body)
				}
			}
		})
	}
}

// Backfilled history is marked read for the user only when it counts as read:
// read on iMessage, or older than unread_hours_threshold (-1 keeps any chat
// unread).
func TestBatchSendBackfillReadState(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		threshold int
		isRead    bool
		wantMark  bool
	}{
		{"read on iMessage", -1, true, true},
		{"unread", -1, false, false},
		{"unread but past the threshold", 0, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t, withHungryBatchSend, withBridge(func(cfg *config.BridgeConfig) { cfg.Backfill.UnreadHoursThreshold = tc.threshold }))
			enableBatchSend(r.br)
			r.backfill(&imessage.Text{
				MessageHeader:  imessage.MessageHeader{GUID: "text-1", ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(time.Second), IsRead: tc.isRead},
				MessageContent: imessage.MessageContent{Body: "hello"},
			})
			batches := r.hs.log(on("batch_send"), succeeded)
			if len(batches) != 1 {
				t.Fatalf("expected one batch, got %d", len(batches))
			}
			mark, marked := batches[0].JSON()["mark_read_by"]
			if marked != tc.wantMark || (marked && mark != string(testUser)) {
				t.Fatalf("mark_read_by = %v (present %v), want present %v", mark, marked, tc.wantMark)
			}
		})
	}
}

// partTapback is r.tapback targeting part of target.
func (r *tapbackRoom) partTapback(guid, target string, part int, offset time.Duration, typ imessage.TapbackType, remove bool) *imessage.Tapback {
	tb := r.tapback(guid, target, offset, typ, remove)
	tb.Target.Part = part
	return tb
}

// Tapbacks on the caption bubble of a photo whose caption was merged into the
// photo's event (only part 0 stored) land on that event. Before, they were
// dropped as "Unknown tapback target".
func TestTapbackOnFoldedPart(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	r.portal.HandleiMessageTapback(r.partTapback("love-1", "target-1", 1, time.Second, imessage.TapbackLove, false))
	evts := r.hs.events(room, "m.reaction")
	if len(evts) != 1 || evts[0].JSON()["m.relates_to"].(map[string]any)["event_id"] != "$target-1" {
		t.Fatalf("expected one reaction to $target-1, got %d", len(evts))
	}
	if tb := r.stored("target-1"); tb == nil || tb.GUID != "love-1" || tb.MessagePart != 0 || tb.MXID != evts[0].ID {
		t.Fatalf("expected the tapback stored on part 0, got %+v", tb)
	}

	r.portal.HandleiMessageTapback(r.partTapback("love-2", "target-1", 1, 2*time.Second, imessage.TapbackLove, true))
	if !slices.Equal(r.redactions(), []string{string(evts[0].ID)}) || r.stored("target-1") != nil {
		t.Fatalf("expected the removal to redact and forget the tapback, got redactions %v and %+v", r.redactions(), r.stored("target-1"))
	}
}

// Tapbacks from one sender on both bubbles of a folded photo+caption collapse
// onto its one event in a backfill batch: the last one wins, without a
// duplicate reaction or a tapback primary key collision. That holds whether
// the target was stored before the batch or is in it.
func TestBackfillTapbacksCollapseOnFoldedPart(t *testing.T) {
	t.Parallel()
	for _, inBatch := range []bool{false, true} {
		t.Run(fmt.Sprintf("target in batch %v", inBatch), func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t, func(cfg *config.Config) { cfg.Bridge.CaptionInMessage = true })
			target := "target-1"
			var batch []imessage.Message
			if inBatch {
				target = "photo-1"
				batch = append(batch, &imessage.Text{
					MessageHeader: imessage.MessageHeader{GUID: target, ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(time.Second)},
					MessageContent: imessage.MessageContent{Body: "caption", Attachments: []imessage.Attachment{
						&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)}}},
				})
			}
			batch = append(batch,
				r.partTapback("love-1", target, 0, 10*time.Second, imessage.TapbackLove, false),
				r.partTapback("like-1", target, 1, 20*time.Second, imessage.TapbackLike, false))
			r.backfill(batch...)

			if got := r.reactions(); !slices.Equal(got, []string{like}) {
				t.Fatalf("expected only the last tapback bridged, got %v", got)
			}
			if tb := r.stored(target); tb == nil || tb.GUID != "like-1" || tb.MXID != r.reactionIDs()[0] {
				t.Fatalf("expected the last tapback stored on part 0, got %+v", tb)
			}
			if tb := r.br.DB.Tapback.GetByGUID(r.portal.GUID, target, 1, friendID.String()); tb != nil {
				t.Fatalf("expected nothing stored on part 1, got %+v", tb)
			}
		})
	}
}

// Adding on one bubble and removing on the other bubble of a folded
// photo+caption in the same backfill batch must not emit or store the removed
// reaction, whether the photo was already stored or arrives in the same batch.
func TestBackfillTapbackRemovalAcrossFoldedParts(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		inBatch    bool
		addPart    int
		removePart int
	}{
		{"in batch add 0 remove 1", true, 0, 1},
		{"in batch add 1 remove 0", true, 1, 0},
		{"stored add 0 remove 1", false, 0, 1},
		{"stored add 1 remove 0", false, 1, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t, func(cfg *config.Config) { cfg.Bridge.CaptionInMessage = true })
			target := "target-1"
			var batch []imessage.Message
			if tc.inBatch {
				target = "photo-1"
				batch = append(batch, &imessage.Text{
					MessageHeader: imessage.MessageHeader{GUID: target, ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(time.Second)},
					MessageContent: imessage.MessageContent{Body: "caption", Attachments: []imessage.Attachment{
						&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)}}},
				})
			}
			batch = append(batch,
				r.partTapback("love-add", target, tc.addPart, 10*time.Second, imessage.TapbackLove, false),
				r.partTapback("love-rem", target, tc.removePart, 20*time.Second, imessage.TapbackLove, true))
			r.backfill(batch...)

			if got := r.reactions(); len(got) != 0 {
				t.Fatalf("expected no reaction emitted, got %v", got)
			}
			if tb := r.stored(target); tb != nil {
				t.Fatalf("expected no tapback stored on part 0, got %+v", tb)
			}
			if tb := r.br.DB.Tapback.GetByGUID(r.portal.GUID, target, 1, friendID.String()); tb != nil {
				t.Fatalf("expected no tapback stored on part 1, got %+v", tb)
			}
		})
	}
}

// A replayed tapback on a folded part retries the redactions pending for the
// part it landed on.
func TestBackfillDuplicateTapbackRetriesResolvedPart(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	tb := r.partTapback("love-1", "target-1", 1, 10*time.Second, imessage.TapbackLove, false)
	r.backfill(tb)
	if r.stored("target-1") == nil {
		t.Fatal("expected the tapback stored on part 0")
	}
	r.portal.setPendingTapbackRedactions(r.key("target-1"), []pendingTapbackRedaction{{EventID: "$stale"}})
	r.backfill(tb)
	if !slices.Equal(r.redactions(), []string{"$stale"}) || len(r.portal.getPendingTapbackRedactions(r.key("target-1"))) != 0 {
		t.Fatalf("expected the pending redaction retried, got redactions %v", r.redactions())
	}
	if n := len(r.reactions()); n != 1 {
		t.Fatalf("expected the replay not to bridge again, got %d reactions", n)
	}
}

// A backfilled reply to the caption bubble of a photo earlier in the same
// batch replies to the event the caption went into: the photo's with
// caption_in_message, the caption's own without. On hungryserv that's a
// deterministic event ID in batch_send.
func TestBackfillReplyToPartInBatch(t *testing.T) {
	t.Parallel()
	for _, hungry := range []bool{false, true} {
		for _, caption := range []bool{true, false} {
			t.Run(fmt.Sprintf("hungry %v caption_in_message %v", hungry, caption), func(t *testing.T) {
				t.Parallel()
				r := newTapbackRoom(t, func(cfg *config.Config) {
					cfg.Bridge.CaptionInMessage = caption
					if hungry {
						withHungryBatchSend(cfg)
					}
				})
				if hungry {
					enableBatchSend(r.br)
				}
				reply := &imessage.Text{
					MessageHeader:  imessage.MessageHeader{GUID: "reply-1", ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(2 * time.Second)},
					MessageContent: imessage.MessageContent{Body: "nice"},
					ReplyTo:        &imessage.PartRef{GUID: "photo-1", Part: 1},
				}
				r.backfill(&imessage.Text{
					MessageHeader: imessage.MessageHeader{GUID: "photo-1", ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(time.Second)},
					MessageContent: imessage.MessageContent{Body: "caption", Attachments: []imessage.Attachment{
						&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png", Path: writeTemp(t, "photo.png", minimalPNG)}}},
				}, reply)

				wantPart := 1
				if caption {
					wantPart = 0
				}
				target := r.br.DB.Message.GetByGUID(r.portal.GUID, "photo-1", wantPart)
				if target == nil {
					t.Fatalf("expected photo-1 stored with part %d", wantPart)
				}
				if hungry && target.MXID != r.portal.deterministicEventID("photo-1", wantPart) {
					t.Fatalf("expected a deterministic ID for photo-1.%d, got %s", wantPart, target.MXID)
				}
				replyRow := r.br.DB.Message.GetByGUID(r.portal.GUID, "reply-1", 0)
				if replyRow == nil {
					t.Fatal("expected the reply stored")
				}
				var evt *hsEvent
				for _, e := range r.hs.events(room, "m.room.message") {
					if e.ID == replyRow.MXID {
						evt = e
					}
				}
				if evt == nil {
					t.Fatalf("expected the reply %s in the room", replyRow.MXID)
				}
				rel, _ := evt.JSON()["m.relates_to"].(map[string]any)
				inReplyTo, _ := rel["m.in_reply_to"].(map[string]any)
				if inReplyTo["event_id"] != string(target.MXID) {
					t.Fatalf("expected a reply to %s, got %v", target.MXID, rel)
				}
				if reply.ReplyTo.Part != 1 {
					t.Fatalf("expected the reply's target left alone, got part %d", reply.ReplyTo.Part)
				}
			})
		}
	}
}

// historyDuringSend is a connector whose sends stay in flight until the
// history is fetched or a short wait shows it won't be.
type historyDuringSend struct {
	*fakeIM
	sending, fetched chan struct{}
	onFetch          func()
}

func (h *historyDuringSend) SendMessage(chat, _, _ string, _ int) (*imessage.SendResponse, error) {
	close(h.sending)
	select {
	case <-h.fetched:
	case <-time.After(50 * time.Millisecond):
	}
	return &imessage.SendResponse{GUID: "own-1", ChatGUID: chat, Service: "iMessage", Time: time.Now()}, nil
}

func (h *historyDuringSend) GetMessagesWithLimit(string, int) ([]imessage.Message, error) {
	return h.GetMessagesSinceDate("", time.Time{})
}

func (h *historyDuringSend) GetMessagesSinceDate(string, time.Time) ([]imessage.Message, error) {
	h.onFetch()
	close(h.fetched)
	return nil, nil
}

// The history can list a message from Matrix before its send returns, so a
// sync's backfill waits until the GUID is stored and it can be recognized.
func TestSyncBackfillWaitsForSend(t *testing.T) {
	t.Parallel()
	br, im, _ := newTestBridge(t, withBridge(func(cfg *config.BridgeConfig) {
		cfg.Backfill.Enable, cfg.Backfill.InitialLimit = true, 10
	}))
	portal := seedPortal(t, br, "iMessage;-;"+friend, room)
	stored := false
	h := &historyDuringSend{fakeIM: im, sending: make(chan struct{}), fetched: make(chan struct{})}
	h.onFetch = func() { stored = br.DB.Message.GetByGUID(portal.GUID, "own-1", 0) != nil }
	br.IM = h
	portal.MatrixMessages <- matrixText("$own-1", room, "hello")
	select {
	case <-h.sending:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the send")
	}
	portal.Sync(true)
	select {
	case <-h.fetched:
	default:
		t.Fatal("the sync didn't backfill")
	}
	if !stored {
		t.Error("history was fetched before the message being sent was stored")
	}
}

func (r *tapbackRoom) text(guid string, offset time.Duration) *imessage.Text {
	return &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: guid, ChatGUID: r.portal.GUID, Sender: friendID, Time: r.start.Add(offset), IsRead: true},
		MessageContent: imessage.MessageContent{Body: guid},
	}
}

func reactionBatch(req hsRequest) bool {
	return on("batch_send")(req) && strings.Contains(string(req.Body), "m.reaction")
}

func (r *tapbackRoom) texts() []string {
	var bodies []string
	for _, evt := range r.hs.events(room, "m.room.message") {
		bodies = append(bodies, evt.JSON()["body"].(string))
	}
	return bodies
}

func (r *tapbackRoom) retryMarkers(t *testing.T) []string {
	t.Helper()
	rows, err := r.br.DB.KV.GetPrefix("backfill_tapback_retry:")
	if err != nil {
		t.Fatal(err)
	}
	var guids []string
	for key := range rows {
		guids = append(guids, strings.TrimPrefix(key, "backfill_tapback_retry:"))
	}
	return guids
}

// Tapbacks whose batch failed are fetched again by the next catch-up, even
// though newer messages moved its start time past them (issue #46).
func TestBackfillRecoversFailedTapbacks(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) *tapbackRoom {
		t.Helper()
		r := newTapbackRoom(t, withHungryBatchSend)
		enableBatchSend(r.br)
		return r
	}
	failReactions := func(r *tapbackRoom) (unfail func()) {
		return r.hs.fail(reactionBatch, http.StatusInternalServerError, "M_UNKNOWN")
	}
	expect := func(t *testing.T, r *tapbackRoom, texts, reactions, markers []string) {
		t.Helper()
		if got := r.texts(); !slices.Equal(got, texts) {
			t.Errorf("expected texts %q, got %q", texts, got)
		}
		if got := r.reactions(); !slices.Equal(got, reactions) {
			t.Errorf("expected reactions %q, got %q", reactions, got)
		}
		if got := r.retryMarkers(t); !slices.Equal(got, markers) {
			t.Errorf("expected retry markers for %q, got %q", markers, got)
		}
	}

	for name, offset := range map[string]time.Duration{"earlier": 10 * time.Second, "same time": 20 * time.Second} {
		t.Run("mixed batch, tapback "+name, func(t *testing.T) {
			t.Parallel()
			r := setup(t)
			history := []imessage.Message{r.tapback("love-1", "target-1", offset, imessage.TapbackLove, false), r.text("text-1", 20*time.Second)}
			unfail := failReactions(r)
			r.backfill(history...)
			expect(t, r, []string{"text-1"}, nil, []string{r.portal.GUID})
			unfail()
			r.backfill(history...)
			expect(t, r, []string{"text-1"}, []string{love}, nil)
			batches := r.hs.log(reactionBatch, succeeded)
			if len(batches) != 1 {
				t.Fatalf("expected one successful tapback batch, got %d", len(batches))
			}
			if _, marked := batches[0].JSON()["mark_read_by"]; marked {
				t.Error("expected a recovered tapback not to mark the room read")
			}
			r.backfill(history...)
			expect(t, r, []string{"text-1"}, []string{love}, nil)
		})
	}
	t.Run("catch-up waits for live removal before checkpointing", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		r.target("target-2")
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		other := r.tapback("like-2", "target-2", 20*time.Second, imessage.TapbackLike, false)
		remove := r.tapback("remove", "target-1", 40*time.Second, imessage.TapbackLove, true)
		r.backfill(add)
		original := r.reactionIDs()[0]
		if _, err := r.br.DB.Exec("DROP TRIGGER block_tapback"); err != nil {
			t.Fatal(err)
		}

		entered, release := r.hs.gate(on("redact"))
		defer release()
		if ok, _ := r.portal.enqueue(imessage.MessageEvent{Message: remove}, time.Second); !ok {
			t.Fatal("failed to enqueue live removal")
		}
		waitClosed(t, entered, "live redaction")
		r.im.setHistory(add, other, r.text("later", 30*time.Second), remove)
		restore := failReactions(r)
		done := make(chan struct{})
		go func() {
			defer close(done)
			r.portal.lockBackfill()
			defer r.portal.unlockBackfill()
			r.portal.forwardBackfill()
		}()

		// Let a nonblocking catch-up checkpoint its failure before the live
		// handler writes its stale snapshot. A blocking pause needs us to
		// release the redaction before catch-up can run.
		waitUntil(t, func() bool {
			if !r.portal.backfillLock.TryLock() {
				return true
			}
			r.portal.backfillLock.Unlock()
			select {
			case <-done:
				return true
			default:
				return false
			}
		}, "catch-up to take the backfill lock")
		select {
		case <-done:
			t.Error("catch-up completed during the live redaction")
		case <-time.After(100 * time.Millisecond):
		}
		release()
		waitClosed(t, done, "catch-up after live removal")
		flushPortalLoop(t, r.portal)
		restore()
		if entry := r.portal.getTapbackRetry()[other.GUID]; entry == nil || entry.Attempts != 1 {
			t.Errorf("expected the failed Like to remain pending, got %+v", entry)
		}
		r.portal.forwardBackfill()
		r.portal.forwardBackfill()
		expect(t, r, []string{"later"}, []string{love, like}, nil)
		if got := r.redactions(); !slices.Equal(got, []string{string(original)}) || r.stored("target-1") != nil {
			t.Errorf("expected the Love to remain removed, got redactions %q", got)
		}
		if row := r.stored("target-2"); row == nil || row.GUID != other.GUID || r.hs.count(reactionBatch) != 3 {
			t.Errorf("expected the Like recovered exactly once, got row %+v and %d reaction batches", row, r.hs.count(reactionBatch))
		}
	})
	t.Run("pending outgoing reaction survives double puppet outage", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		u := loginDoublePuppet(t, r.br, r.hs, "dp-token")
		add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		add.IsFromMe = true
		history := []imessage.Message{add, r.text("text-1", 20*time.Second)}
		checkPending := func() {
			t.Helper()
			expect(t, r, []string{"text-1"}, nil, []string{r.portal.GUID})
			entry := r.portal.getTapbackRetry()[add.GUID]
			if entry == nil || entry.Attempts != 1 || entry.Time != add.Time.UnixMilli() || r.hs.count(reactionBatch) != 1 {
				t.Errorf("expected one failed send and its original retry marker, got %d sends and %+v", r.hs.count(reactionBatch), entry)
			}
		}
		restoreSends := failReactions(r)
		r.backfill(history...)
		restoreSends()
		checkPending()

		restoreLogin := r.hs.fail(on("whoami"), http.StatusServiceUnavailable, "M_UNKNOWN")
		u.initDoublePuppet()
		restoreLogin()
		if u.getDoublePuppetIntent() != nil {
			t.Fatal("expected double puppet to be unavailable")
		}
		for range 2 {
			r.backfill(history...)
			checkPending()
		}

		loginDoublePuppet(t, r.br, r.hs, "dp-token")
		r.backfill(history...)
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, []string{love}, nil)
		if n := r.hs.count(reactionBatch); n != 2 {
			t.Errorf("expected one failed send and one successful retry, got %d sends", n)
		}
	})
	t.Run("reaction-only batch, then a live message", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		unfail := failReactions(r)
		r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		unfail()
		seedMessage(r.br, r.portal, "live", 0, "$live")
		r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		expect(t, r, nil, []string{love}, nil)
	})
	t.Run("failed text batch", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		history := []imessage.Message{r.text("text-1", 10*time.Second), r.tapback("love-1", "text-1", 20*time.Second, imessage.TapbackLove, false)}
		r.hs.failOnce(on("batch_send"), http.StatusInternalServerError, "M_UNKNOWN")
		r.backfill(history...)
		expect(t, r, nil, nil, []string{r.portal.GUID})
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, []string{love}, nil)
	})
	t.Run("texts not saved", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		history := []imessage.Message{r.text("text-1", 10*time.Second), r.tapback("love-1", "text-1", 20*time.Second, imessage.TapbackLove, false)}
		// A deferred foreign key violation makes the commit itself fail.
		for _, stmt := range []string{
			"CREATE TABLE no_parent (id INTEGER PRIMARY KEY)",
			"CREATE TABLE no_commit (id INTEGER REFERENCES no_parent(id) DEFERRABLE INITIALLY DEFERRED)",
			"CREATE TRIGGER block_commit AFTER INSERT ON message BEGIN INSERT INTO no_commit VALUES (1); END",
		} {
			if _, err := r.br.DB.Exec(stmt); err != nil {
				t.Fatal(err)
			}
		}
		r.backfill(history...)
		if got := r.retryMarkers(t); !slices.Equal(got, []string{r.portal.GUID}) || r.hs.count(reactionBatch) != 0 {
			t.Fatalf("expected the tapbacks kept for a retry, got markers %q", got)
		}
		if _, err := r.br.DB.Exec("DROP TRIGGER block_commit"); err != nil {
			t.Fatal(err)
		}
		r.backfill(history...)
		if got := r.reactions(); !slices.Equal(got, []string{love}) || len(r.retryMarkers(t)) != 0 {
			t.Fatalf("expected the tapback recovered, got %q", got)
		}
	})
	t.Run("tapback not saved", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		tapback := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		r.backfill(tapback)
		if got := r.retryMarkers(t); !slices.Equal(got, []string{r.portal.GUID}) {
			t.Fatalf("expected the tapback kept for a retry, got markers %q", got)
		}
		if _, err := r.br.DB.Exec("DROP TRIGGER block_tapback"); err != nil {
			t.Fatal(err)
		}
		r.backfill(tapback)
		if r.stored("target-1") == nil || len(r.retryMarkers(t)) != 0 || r.hs.count(reactionBatch) != 1 {
			t.Fatal("expected the tapback saved and the marker cleared")
		}
	})
	t.Run("removal after failed insert", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		r.backfill(add)
		ids := r.reactionIDs()
		if len(ids) != 1 || r.stored("target-1") != nil {
			t.Fatal("expected one sent but unsaved reaction")
		}
		r.hs.fail(on("send", "m.reaction"), http.StatusBadRequest, "M_DUPLICATE_ANNOTATION")
		r.backfill(add) // the second insert still fails
		if _, err := r.br.DB.Exec("DROP TRIGGER block_tapback"); err != nil {
			t.Fatal(err)
		}
		r.backfill(add)
		if row := r.stored("target-1"); row == nil || row.MXID != ids[0] || len(r.retryMarkers(t)) != 0 {
			t.Errorf("expected original event %s saved and marker cleared, got %+v", ids[0], row)
		}
		if n := r.hs.count(on("send", "m.reaction")); n != 1 {
			t.Errorf("expected one send, got %d", n)
		}
		r.backfill(add, r.tapback("remove", "target-1", 15*time.Second, imessage.TapbackLove, true))
		if got := r.redactions(); !slices.Equal(got, []string{string(ids[0])}) {
			t.Errorf("expected redaction of %s, got %q", ids[0], got)
		}
	})
	for _, scenario := range []string{"success", "send failure", "redaction failure", "backfill during outage"} {
		t.Run("replace unsaved reaction/"+scenario, func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t)
			if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
				t.Fatal(err)
			}
			add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
			replace := r.tapback("like-1", "target-1", 20*time.Second, imessage.TapbackLike, false)
			remove := r.tapback("remove", "target-1", 30*time.Second, imessage.TapbackLike, true)
			r.backfill(add)
			original := r.reactionIDs()[0]
			if scenario == "backfill during outage" {
				r.backfill(add, replace)
			}
			if _, err := r.br.DB.Exec("DROP TRIGGER block_tapback"); err != nil {
				t.Fatal(err)
			}
			if scenario == "send failure" {
				r.hs.failOnce(on("send", "m.reaction"), http.StatusForbidden, "M_FORBIDDEN")
				r.portal.HandleiMessageTapback(replace)
				if len(r.redactions()) != 0 || r.portal.getTapbackRetry()[add.GUID] == nil {
					t.Fatal("failed replacement discarded its predecessor")
				}
				r.backfill(add)
				if row := r.stored("target-1"); row == nil || row.MXID != original {
					t.Fatal("failed replacement left the original unrecoverable")
				}
				return
			}
			if scenario == "redaction failure" {
				r.hs.failOnce(on("redact"), http.StatusForbidden, "M_FORBIDDEN")
			}
			if scenario != "backfill during outage" {
				r.portal.HandleiMessageTapback(replace)
			}
			if got := r.redactions(); !slices.Equal(got, []string{string(original)}) || r.portal.getTapbackRetry()[add.GUID] != nil {
				t.Fatalf("expected original %s retired on replacement, got redactions %q", original, got)
			}
			r.backfill(add, replace)
			ids := r.reactionIDs()
			if row := r.stored("target-1"); len(ids) != 2 || row == nil || row.MXID != ids[1] || len(r.retryMarkers(t)) != 0 {
				t.Fatalf("expected only the replacement stored, got events %q and row %+v", ids, row)
			}
			if got := r.hs.log(on("redact"), succeeded); len(got) != 1 || got[0].Key != string(original) {
				t.Fatalf("expected original redacted by catch-up, got %+v", got)
			}
			r.portal.HandleiMessageTapback(remove)
			for range 2 {
				r.backfill(add, replace, remove)
			}
			if got := r.hs.log(on("redact"), succeeded); len(got) != 2 || got[1].Key != string(ids[1]) || r.stored("target-1") != nil || len(r.reactionIDs()) != 2 {
				t.Fatalf("expected both reactions removed once, got %+v", got)
			}
		})
	}
	for _, live := range []bool{false, true} {
		t.Run(fmt.Sprintf("removal before insert recovers live=%t", live), func(t *testing.T) {
			t.Parallel()
			r := newTapbackRoom(t)
			if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
				t.Fatal(err)
			}
			add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
			remove := r.tapback("remove", "target-1", 20*time.Second, imessage.TapbackLove, true)
			history := []imessage.Message{add, remove, r.text("later", 30*time.Second)}
			r.backfill(add)
			ids := r.reactionIDs()
			if len(ids) != 1 || r.stored("target-1") != nil {
				t.Fatal("expected one sent but unsaved reaction")
			}
			if live {
				r.portal.HandleiMessageTapback(remove)
				seedMessage(r.br, r.portal, "later", 0, "$later")
			} else {
				r.backfill(history...)
			}
			if len(r.retryMarkers(t)) != 0 {
				t.Error("removal left a pending write")
			}
			if _, err := r.br.DB.Exec("DROP TRIGGER block_tapback"); err != nil {
				t.Fatal(err)
			}
			for range 2 {
				r.backfill(history...)
			}
			if got := r.redactions(); !slices.Equal(got, []string{string(ids[0])}) || r.stored("target-1") != nil || len(r.reactionIDs()) != 1 || len(r.retryMarkers(t)) != 0 {
				t.Fatalf("expected %s removed once and no stored reaction, got redactions %q, row %+v", ids[0], got, r.stored("target-1"))
			}
		})
	}
	t.Run("failed redaction before insert recovers", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		original := r.reactionIDs()[0]
		remove := r.tapback("remove", "target-1", 20*time.Second, imessage.TapbackLove, true)
		r.hs.failOnce(on("redact"), http.StatusForbidden, "M_FORBIDDEN")
		r.portal.HandleiMessageTapback(remove)
		key := r.key("target-1")
		if pending := r.portal.getPendingTapbackRedactions(key); len(pending) != 1 || pending[0].EventID != original || len(r.retryMarkers(t)) != 0 {
			t.Fatalf("expected just the redaction of %s pending, got %+v", original, pending)
		}
		r.portal.HandleiMessageTapback(remove)
		if got := r.hs.log(on("redact"), succeeded); len(got) != 1 || got[0].Key != string(original) || len(r.portal.getPendingTapbackRedactions(key)) != 0 {
			t.Fatalf("expected successful retry of %s, got %+v", original, got)
		}
	})
	t.Run("removal on first retry of failed update", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_update BEFORE UPDATE ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		r.backfill(r.tapback("like-1", "target-1", 20*time.Second, imessage.TapbackLike, false), r.text("later", 25*time.Second))
		ids := r.reactionIDs()
		if len(ids) != 2 || r.stored("target-1").MXID != ids[0] {
			t.Fatal("expected the replacement sent but not saved")
		}
		if _, err := r.br.DB.Exec("DROP TRIGGER block_update"); err != nil {
			t.Fatal(err)
		}
		r.backfill(r.tapback("remove", "target-1", 30*time.Second, imessage.TapbackLike, true))
		if got := r.redactions(); !slices.Equal(got, []string{string(ids[0]), string(ids[1])}) || len(r.retryMarkers(t)) != 0 || r.stored("target-1") != nil {
			t.Errorf("expected both reactions redacted once and state cleared, got %q", got)
		}
	})
	t.Run("reaction only attempt cap", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		failReactions(r)
		add := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		for range 11 {
			r.backfill(add)
		}
		if n := r.hs.count(reactionBatch); n != maxTapbackRetryAttempts {
			t.Errorf("expected five sends, got %d", n)
		}
		if _, ok := r.portal.getTapbackRetry().since(); ok {
			t.Error("exhausted tapback widened the fetch window")
		}
		r.backfill(add, r.text("later", 20*time.Second))
		r.portal.forwardBackfill()
		if n := r.hs.count(reactionBatch); n != maxTapbackRetryAttempts || len(r.retryMarkers(t)) != 0 {
			t.Errorf("expected marker retired without another send, got %d sends", n)
		}
	})
	t.Run("gives up after the attempt cap", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		history := []imessage.Message{r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false), r.text("text-1", 20*time.Second)}
		failReactions(r)
		r.backfill(history...)
		r.im.mu.Lock()
		r.im.historyErr = fmt.Errorf("simulated failure")
		r.im.mu.Unlock()
		for range 10 { // failed fetches don't count
			r.portal.forwardBackfill()
		}
		r.im.mu.Lock()
		r.im.historyErr = nil
		r.im.mu.Unlock()
		for range 10 {
			r.portal.forwardBackfill()
		}
		if n := r.hs.count(reactionBatch); n != 5 {
			t.Errorf("expected 5 attempts, got %d", n)
		}
		expect(t, r, []string{"text-1"}, nil, nil)
	})
	t.Run("doesn't bring back redacted messages", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		history := []imessage.Message{
			r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false),
			r.text("redacted", 15*time.Second), r.text("text-1", 20*time.Second),
		}
		unfail := failReactions(r)
		r.backfill(history...)
		unfail()
		r.br.DB.Message.GetByGUID(r.portal.GUID, "redacted", 0).Delete()
		r.backfill(history...)
		expect(t, r, []string{"redacted", "text-1"}, []string{love}, nil)
	})
	t.Run("a rejected tapback doesn't hold up others", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		r.target("target-2")
		r.target("target-3")
		rejected := func(req hsRequest) bool { return reactionBatch(req) && strings.Contains(string(req.Body), "$target-1") }
		r.hs.fail(rejected, http.StatusBadRequest, "M_UNKNOWN")
		history := []imessage.Message{
			r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false),
			r.tapback("like-2", "target-2", 11*time.Second, imessage.TapbackLike, false),
			r.text("text-1", 20*time.Second),
		}
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, nil, []string{r.portal.GUID})
		history = append(history, r.tapback("love-3", "target-3", 30*time.Second, imessage.TapbackLove, false), r.text("text-2", 40*time.Second))
		r.backfill(history...)
		expect(t, r, []string{"text-1", "text-2"}, []string{like, love}, []string{r.portal.GUID})
		for range 5 {
			r.backfill(history...)
		}
		if n := r.hs.count(rejected); n != 5 {
			t.Errorf("expected 5 attempts, got %d", n)
		}
		expect(t, r, []string{"text-1", "text-2"}, []string{like, love}, nil)
	})
	t.Run("without batch send", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		r.target("target-2")
		r.target("target-3")
		r.hs.failOnce(func(req hsRequest) bool {
			return on("send", "m.reaction")(req) && strings.Contains(string(req.Body), "$target-2")
		}, http.StatusInternalServerError, "M_UNKNOWN")
		history := []imessage.Message{
			r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false),
			r.tapback("like-2", "target-2", 11*time.Second, imessage.TapbackLike, false),
			r.tapback("love-3", "target-3", 12*time.Second, imessage.TapbackLove, false),
			r.text("text-1", 20*time.Second),
		}
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, []string{love, love}, []string{r.portal.GUID})
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, []string{love, love, like}, nil)
	})
	t.Run("already sent", func(t *testing.T) {
		t.Parallel()
		r := newTapbackRoom(t)
		r.hs.fail(on("send", "m.reaction"), http.StatusBadRequest, "M_DUPLICATE_ANNOTATION")
		r.backfill(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		expect(t, r, nil, nil, nil)
	})
	t.Run("doesn't bring back redacted reactions", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		r.target("target-2")
		unfail := failReactions(r)
		failed := r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false)
		r.backfill(failed)
		unfail()
		// Bridged live since, then redacted from Matrix, which deletes its row.
		redacted := r.tapback("like-2", "target-2", 15*time.Second, imessage.TapbackLike, false)
		seedMessage(r.br, r.portal, "live", 0, "$live")
		r.backfill(failed, redacted)
		expect(t, r, nil, []string{love}, nil)
	})
	t.Run("portal deleted meanwhile", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		entered, release := r.hs.gate(reactionBatch)
		r.im.setHistory(r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false))
		failReactions(r)
		done := make(chan struct{})
		go func() { defer close(done); r.portal.forwardBackfill() }()
		waitClosed(t, entered, "the tapback batch")
		r.portal.Delete()
		if _, err := r.br.DB.Exec("CREATE TRIGGER block_tapback BEFORE INSERT ON tapback BEGIN SELECT RAISE(ABORT, 'simulated failure'); END"); err != nil {
			t.Fatal(err)
		}
		release()
		waitClosed(t, done, "the backfill")
		if got := r.retryMarkers(t); len(got) != 0 {
			t.Fatalf("expected no marker for a deleted portal, got %q", got)
		}
	})
	t.Run("follows a re-ID and goes with the portal", func(t *testing.T) {
		t.Parallel()
		r := setup(t)
		history := []imessage.Message{r.tapback("love-1", "target-1", 10*time.Second, imessage.TapbackLove, false), r.text("text-1", 20*time.Second)}
		unfail := failReactions(r)
		r.backfill(history...)
		r.br.background.Wait() // the ghost's first sync renames the room
		if !r.portal.reID("any;-;" + friend) {
			t.Fatal("expected the re-ID to succeed")
		}
		expect(t, r, []string{"text-1"}, nil, []string{"any;-;" + friend})
		unfail()
		r.backfill(history...)
		expect(t, r, []string{"text-1"}, []string{love}, nil)
		failReactions(r)
		r.backfill(r.tapback("like-1", "target-1", 30*time.Second, imessage.TapbackLike, false))
		if len(r.retryMarkers(t)) != 1 {
			t.Fatal("expected a retry marker")
		}
		r.portal.Delete()
		if got := r.retryMarkers(t); len(got) != 0 {
			t.Fatalf("expected the marker deleted with the portal, got %q", got)
		}
	})
}

// A message whose first part was redacted is still known by its other parts.
func TestForwardBackfillSkipsPartlyRedactedMessage(t *testing.T) {
	t.Parallel()
	r := newTapbackRoom(t)
	row := r.br.DB.Message.New()
	row.PortalGUID, row.GUID, row.Part, row.MXID, row.SenderGUID, row.Timestamp = r.portal.GUID, "album", 1, "$album-1", friendID.String(), r.start.UnixMilli()
	row.Insert(nil)
	r.backfill(r.text("album", time.Second))
	if got := r.texts(); len(got) != 0 {
		t.Fatalf("expected the message not to be bridged again, got %q", got)
	}
}
