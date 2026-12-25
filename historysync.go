// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2022 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package main

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

var (
	PortalCreationDummyEvent = event.Type{Type: "fi.mau.dummy.portal_created", Class: event.MessageEventType}
)

// Existing-room catch-up must wait for the current event to finish before
// reading retry state. A live removal or replacement can still be saving it.
func (portal *Portal) lockBackfill() {
	portal.pauseLoop(true)
}

func (portal *Portal) unlockBackfill() {
	portal.resumeLoop()
}

// recordStartupResumePoints notes the newest stored message of every portal
// for its startup backfill. Call it before anything can store new messages: a
// live one stored before StartupSync reaches its portal would otherwise look
// like the point to resume from, and what was missed before it would be lost.
func (br *IMBridge) recordStartupResumePoints() {
	if !br.Config.Bridge.Backfill.Enable {
		return
	}
	for _, portal := range br.GetAllPortals() {
		resumeFrom := portal.lastStoredTime()
		portal.startupResume = &resumeFrom
	}
}

// lastStoredTime returns the time of the newest stored message, or the zero
// time if there is none.
func (portal *Portal) lastStoredTime() time.Time {
	if last := portal.bridge.DB.Message.GetLastInChat(portal.GUID); last != nil {
		return last.Time()
	}
	return time.Time{}
}

// forwardBackfill bridges the messages after the portal's resume point. Call
// it with the loop paused: until a live message it is bridging is stored, the
// backfill can't tell that it's already in the room.
func (portal *Portal) forwardBackfill() {
	defer func() {
		if err := recover(); err != nil {
			portal.log.Errorfln("Panic while backfilling: %v\n%s", err, string(debug.Stack()))
		}
	}()

	portal.retryFailedTexts()

	var messages []imessage.Message
	var err error
	retry := portal.getTapbackRetry()
	var start time.Time // without retries, set for catch-up
	var resumeFrom time.Time
	if portal.startupResume != nil {
		// Only the first backfill after startup uses it.
		resumeFrom = *portal.startupResume
		portal.startupResume = nil
	} else {
		resumeFrom = portal.lastStoredTime()
	}
	if resumeFrom.IsZero() && portal.BackfillStartTS == 0 {
		if portal.bridge.Config.Bridge.Backfill.InitialLimit <= 0 {
			portal.log.Debugfln("Not backfilling: initial limit is 0")
			return
		}
		portal.log.Debugfln("Fetching up to %d messages for initial backfill", portal.bridge.Config.Bridge.Backfill.InitialLimit)
		messages, err = portal.bridge.IM.GetMessagesWithLimit(portal.GUID, portal.bridge.Config.Bridge.Backfill.InitialLimit)
	} else if !resumeFrom.IsZero() {
		start = resumeFrom.Add(1 * time.Millisecond)
		since := start
		if earliest, ok := retry.since(); ok && earliest.Before(start) {
			since = earliest
			portal.log.Debugfln("Going back to %s to retry tapbacks that weren't bridged", since.String())
		}
		portal.log.Debugfln("Fetching messages since %s for catchup backfill", resumeFrom.String())
		messages, err = portal.bridge.IM.GetMessagesSinceDate(portal.GUID, since)
		if since.Before(start) {
			messages = dropTextsBefore(messages, start)
		}
	} else if portal.BackfillStartTS != 0 {
		startTime := time.UnixMilli(portal.BackfillStartTS)
		portal.log.Debugfln("Fetching messages since %s for catchup backfill after portal recovery", startTime.String())
		messages, err = portal.bridge.IM.GetMessagesSinceDate(portal.GUID, startTime)
	}
	if err != nil {
		portal.log.Errorln("Failed to fetch messages for backfilling:", err)
		return
	}
	// Restore confirmed sends before selection applies any later removals.
	portal.retryTapbackSaves(retry)
	texts, tapbacks := portal.selectBackfill(messages, retry)
	// Before the normal start, only the tapbacks that failed are wanted. Any
	// other that isn't stored was redacted.
	tapbacks = slices.DeleteFunc(tapbacks, func(tapback *imessage.Tapback) bool {
		entry := retry[tapback.GUID]
		if entry == nil {
			return tapback.Time.Before(start)
		}
		return entry.Attempts >= maxTapbackRetryAttempts || entry.Pending != nil
	})
	if len(texts) == 0 && len(tapbacks) == 0 {
		portal.log.Debugln("Nothing to backfill")
		if len(retry) > 0 {
			portal.saveTapbackRetry(retry.retained(start))
		}
		return
	}
	portal.sendBackfill(texts, tapbacks, retry, start, portal.endsWithBridgedUnread(messages, texts))
}

// endsWithBridgedUnread reports whether the newest text of a fetched batch is
// unread and not in texts because it's already in the room. The backfill lands
// after it there, so marking the backfill read would mark it read too.
func (portal *Portal) endsWithBridgedUnread(messages []imessage.Message, texts []*imessage.Text) bool {
	for _, msg := range slices.Backward(messages) {
		if newest, ok := msg.(*imessage.Text); ok {
			return !slices.Contains(texts, newest) && !portal.isReadInBackfill(&newest.MessageHeader)
		}
	}
	return false
}

// isReadInBackfill reports whether a backfill ending in msg is marked read.
func (portal *Portal) isReadInBackfill(msg *imessage.MessageHeader) bool {
	unreadThreshold := time.Duration(portal.bridge.Config.Bridge.Backfill.UnreadHoursThreshold) * time.Hour
	return msg.IsRead || msg.IsFromMe || (unreadThreshold >= 0 && time.Since(msg.Time) > unreadThreshold)
}

// dropTextsBefore removes the texts that a fetch widened to retry tapbacks
// got from before the normal start. One that isn't stored was redacted, or its
// batch failed before newer messages arrived; those can't be told apart.
func dropTextsBefore(messages []imessage.Message, start time.Time) []imessage.Message {
	return slices.DeleteFunc(messages, func(msg imessage.Message) bool {
		text, ok := msg.(*imessage.Text)
		if !ok || !text.Time.Before(start) {
			return false
		}
		imessage.RemoveTempFiles(text)
		return true
	})
}

// rememberFailedText adds a text that Matrix didn't accept to the retry list.
// parts are the parts that failed.
func (retry tapbackRetry) rememberFailedText(msg *imessage.MessageHeader, parts []int) *tapbackRetryEntry {
	entry := retry[msg.GUID]
	if entry == nil {
		entry = &tapbackRetryEntry{Time: msg.Time.UnixMilli(), Text: true}
		retry[msg.GUID] = entry
	}
	entry.Attempts++
	entry.Parts = parts
	return entry
}

// noteLiveText updates the retry list after sending a live text, whose parts
// in failed weren't accepted. Once one gets through, the homeserver works
// again, so it's time to retry the texts that failed before it.
func (portal *Portal) noteLiveText(msg *imessage.MessageHeader, failed []int) {
	retry := portal.getTapbackRetry()
	if len(failed) > 0 {
		if retry == nil {
			retry = make(tapbackRetry)
		}
		retry.rememberFailedText(msg, failed)
		portal.saveTapbackRetry(retry)
		return
	}
	if retry[msg.GUID] != nil {
		delete(retry, msg.GUID)
		portal.saveTapbackRetry(retry)
	}
	if _, ok := retry.textsSince(); ok {
		portal.bridge.goBackground(func() {
			portal.lockBackfill()
			defer portal.unlockBackfill()
			if !portal.stopped.Load() {
				portal.retryFailedTexts()
			}
		})
	}
}

// textsSince returns the time of the earliest text to retry.
func (retry tapbackRetry) textsSince() (earliest time.Time, ok bool) {
	for _, entry := range retry {
		if at := time.UnixMilli(entry.Time); entry.retryableText() && (!ok || at.Before(earliest)) {
			earliest, ok = at, true
		}
	}
	return earliest, ok
}

func (entry *tapbackRetryEntry) retryableText() bool {
	return entry != nil && entry.Text && entry.Attempts < maxTapbackRetryAttempts
}

// retryFailedTexts sends the texts in the retry list again, each on its own so
// that one Matrix always rejects can't hold up the others. Call it with the
// loop paused. They don't mark the room read: newer messages may be unread.
func (portal *Portal) retryFailedTexts() {
	retry := portal.getTapbackRetry()
	since, ok := retry.textsSince()
	if !ok {
		return
	}
	messages, err := portal.bridge.IM.GetMessagesSinceDate(portal.GUID, since)
	if err != nil {
		portal.log.Errorln("Failed to fetch messages that weren't bridged:", err)
		return
	}
	found := make(map[string]bool)
	homeserverDown := false
	for _, message := range messages {
		msg, ok := message.(*imessage.Text)
		if ok && retry[msg.GUID].retryableText() {
			found[msg.GUID] = true
			if !homeserverDown {
				homeserverDown = !portal.retryFailedText(msg, retry)
			}
		}
		imessage.RemoveTempFiles(message)
	}
	if homeserverDown {
		return
	}
	for guid, entry := range retry {
		if entry.retryableText() && !found[guid] {
			portal.log.Warnfln("Message %s wasn't bridged and is no longer in the iMessage history", guid)
			delete(retry, guid)
		}
	}
	portal.saveTapbackRetry(retry)
}

// retryFailedText sends the parts of msg that failed, and saves the result to
// the retry list. It returns false if the others should wait too, because the
// homeserver failed rather than rejecting msg, or the bridge is stopping.
func (portal *Portal) retryFailedText(msg *imessage.Text, retry tapbackRetry) bool {
	if portal.bridge.stopping() { // which also cancels attachment downloads
		return false
	}
	entry := retry[msg.GUID]
	failed, err := entry.Parts, errors.New("double puppeting is not initialized")
	intent := portal.getIntentForMessage(&msg.MessageHeader)
	if intent != nil {
		parts := portal.convertiMessage(msg, intent)
		failed, err = portal.sendParts(parts, intent, portal.newDBMessage(&msg.MessageHeader), entry)
	}
	if err == nil {
		delete(retry, msg.GUID)
		if msg.EditedAt > 0 {
			portal.setLastBridgedEdit(msg.GUID, msg.EditedAt)
		}
		portal.log.Infofln("Bridged message %s, which failed before", msg.GUID)
	} else if retry.rememberFailedText(&msg.MessageHeader, failed); !entry.retryableText() {
		portal.log.Errorfln("Giving up on message %s after %d attempts: %v", msg.GUID, entry.Attempts, err)
	}
	portal.saveTapbackRetry(retry)
	return err == nil || intent == nil || rejectedByMatrix(err)
}

// rejectedByMatrix reports whether the homeserver refused a request, as
// opposed to being unreachable or failing.
func rejectedByMatrix(err error) bool {
	var httpErr mautrix.HTTPError
	return errors.As(err, &httpErr) && httpErr.Response != nil &&
		httpErr.Response.StatusCode/100 == 4 && httpErr.Response.StatusCode != http.StatusTooManyRequests
}

// maxTapbackRetryAttempts is how many times sending or saving a tapback or
// text in the retry list may fail before it's given up on.
const maxTapbackRetryAttempts = 5

// tapbackRetry has the backfilled tapbacks that aren't confirmed bridged yet,
// by GUID. Catch-up normally starts after the last stored message, which can be
// newer than they are, so it goes back to the earliest of them (#46). It also
// has the texts Matrix didn't accept, which retryFailedTexts sends.
type tapbackRetry map[string]*tapbackRetryEntry

type tapbackRetryEntry struct {
	Time     int64             `json:"time"`     // Unix ms
	Attempts int               `json:"attempts"` // failed attempts to send or save it
	Pending  *database.Tapback `json:"pending,omitempty"`
	Previous id.EventID        `json:"previous,omitempty"`
	Text     bool              `json:"text,omitempty"`  // a text, not a tapback
	Parts    []int             `json:"parts,omitempty"` // of a text, the parts to send, or all if empty
}

// A confirmed send only needs a local write. A partial batch may already
// have saved this row, or a newer live reaction may have taken its place.
func (portal *Portal) retryTapbackSaves(retry tapbackRetry) {
	for guid, entry := range retry {
		row := entry.Pending
		if row == nil || entry.Attempts >= maxTapbackRetryAttempts {
			continue
		}
		row.PortalGUID = portal.GUID // the portal may have been re-IDed
		existing := portal.bridge.DB.Tapback.GetByGUID(portal.GUID, row.MessageGUID, row.MessagePart, row.SenderGUID)
		var err error
		if existing == nil && entry.Previous == "" {
			err = row.InsertExec(portal.bridge.DB)
		} else if existing != nil && existing.MXID == entry.Previous {
			err = row.UpdateExec(portal.bridge.DB)
		} else if existing == nil || existing.MXID != row.MXID {
			// Superseded since the failed write. Suppress replay of the old GUID.
			entry.Attempts = maxTapbackRetryAttempts
		}
		if err != nil {
			entry.Attempts++
			portal.log.Warnfln("Failed to save tapback %s on attempt %d: %v", guid, entry.Attempts, err)
		} else {
			entry.Pending = nil
		}
	}
}

// Keep local writes and suppress exhausted GUIDs until the normal cursor
// passes them. Neither needs an earlier history fetch.
func (retry tapbackRetry) retained(start time.Time) tapbackRetry {
	kept := make(tapbackRetry)
	for guid, entry := range retry {
		if entry.Attempts >= maxTapbackRetryAttempts {
			if !time.UnixMilli(entry.Time).Before(start) {
				kept[guid] = entry
			}
		} else if entry.Pending != nil || entry.Text {
			kept[guid] = entry
		}
	}
	return kept
}

// since returns the time of the earliest tapback needing another send.
func (retry tapbackRetry) since() (earliest time.Time, ok bool) {
	for _, entry := range retry {
		if entry.Attempts >= maxTapbackRetryAttempts || entry.Pending != nil || entry.Text {
			continue
		}
		if at := time.UnixMilli(entry.Time); !ok || at.Before(earliest) {
			earliest, ok = at, true
		}
	}
	return earliest, ok
}

func (portal *Portal) getTapbackRetry() tapbackRetry {
	raw := portal.bridge.DB.KV.Get(database.KVBackfillTapbackRetryPrefix + portal.GUID)
	if raw == "" {
		return nil
	}
	var retry tapbackRetry
	if err := json.Unmarshal([]byte(raw), &retry); err != nil {
		portal.log.Warnfln("Ignoring malformed tapback retry marker %q: %v", raw, err)
		return nil
	}
	return retry
}

// setTapbackRetry stores the tapbacks to retry, or deletes the row if there
// are none. The caller holds br.portalsLock.
func (portal *Portal) setTapbackRetry(retry tapbackRetry) {
	key := database.KVBackfillTapbackRetryPrefix + portal.GUID
	if len(retry) == 0 {
		portal.bridge.DB.KV.Delete(key)
		return
	}
	encoded, err := json.Marshal(retry)
	if err != nil {
		portal.log.Errorln("Failed to encode tapback retry marker:", err)
		return
	}
	portal.bridge.DB.KV.Set(key, string(encoded))
}

// saveTapbackRetry is setTapbackRetry for a backfill. It does nothing if the
// portal was deleted meanwhile, which already removed the row.
func (portal *Portal) saveTapbackRetry(retry tapbackRetry) {
	portal.bridge.portalsLock.Lock()
	defer portal.bridge.portalsLock.Unlock()
	if !portal.stopped.Load() {
		portal.setTapbackRetry(retry)
	}
}

func tapbackKey(tb *imessage.Tapback) tapbackBatchKey {
	return tapbackBatchKey{
		targetGUID: tb.Target.GUID,
		targetPart: tb.Target.Part,
		senderGUID: tb.Sender.String(),
	}
}

// selectBackfill picks the texts and tapbacks of a forward backfill batch
// that aren't bridged yet. Other kinds of messages aren't backfilled.
func (portal *Portal) selectBackfill(messages []imessage.Message, retry tapbackRetry) (texts []*imessage.Text, tapbacks []*imessage.Tapback) {
	// Select the final tapback event (including removals) per (target, sender)
	// before filtering by stored GUID so replaying a batch containing ❤️ then 👍
	// does not drop 👍 and resurrect the superseded ❤️, and a batch containing
	// [add ❤️, remove ❤️] does not resurrect the removed ❤️.
	// Targets in this batch aren't stored yet, so their removals are deferred
	// to convertTapbacks, which dedups again once their parts are known.
	batchTextGUIDs := make(map[string]bool)
	lastTapbackIdxByKey := make(map[tapbackBatchKey]int)
	tapbackKeys := make(map[int]tapbackBatchKey)
	tapbackTargetStored := make(map[int]bool)
	for i, msg := range messages {
		if text, ok := msg.(*imessage.Text); ok {
			batchTextGUIDs[text.GUID] = true
		} else if tb, ok := msg.(*imessage.Tapback); ok {
			key := tapbackKey(tb)
			// Part zero cannot fold onto an earlier part. Only removals
			// need to know whether that target is already stored.
			if tb.Remove || key.targetPart > 0 {
				if target := portal.getTargetMessage(tb.Target); target != nil {
					key.targetPart = target.Part
					if tb.Remove {
						tapbackTargetStored[i] = true
					}
				}
			}
			tapbackKeys[i] = key
			lastTapbackIdxByKey[key] = i
		}
	}
	for i, msg := range messages {
		switch msg := msg.(type) {
		case *imessage.Tapback:
			switch {
			case lastTapbackIdxByKey[tapbackKeys[i]] != i:
				portal.log.Debugfln("Skipping superseded tapback %s in forward backfill batch", msg.GUID)
			case msg.Remove:
				if !tapbackTargetStored[i] && batchTextGUIDs[msg.Target.GUID] {
					// Target is in this batch and not stored yet, so its parts
					// may fold together in sendBackfill; defer until convertTapbacks.
					tapbacks = append(tapbacks, msg)
					continue
				}
				// The final state for this (target, sender) is "no reaction".
				// sendBackfill never emits removals, so apply it directly: this
				// redacts any reaction stored before the batch (and retries
				// pending redactions) without emitting the superseded add.
				portal.handleiMessageTapback(msg, retry)
			default:
				if stored := portal.bridge.DB.Tapback.GetByTapbackGUID(portal.GUID, msg.GUID); stored != nil {
					portal.retryPendingTapbackRedactions(msg, tapbackBatchKey{
						targetGUID: stored.MessageGUID,
						targetPart: stored.MessagePart,
						senderGUID: stored.SenderGUID,
					}, nil)
					portal.log.Debugfln("Skipping duplicate tapback %s in forward backfill batch", msg.GUID)
					continue
				}
				tapbacks = append(tapbacks, msg)
			}
		case *imessage.Text:
			if entry := retry[msg.GUID]; entry != nil && entry.Text {
				portal.log.Debugfln("Skipping message %s in forward backfill batch: it's in the retry list", msg.GUID)
				imessage.RemoveTempFiles(msg)
				continue
			}
			// Any part counts: the first one may have been redacted.
			if portal.bridge.DB.Message.GetLastByGUID(portal.GUID, msg.GUID) != nil ||
				(msg.ChatGUID != portal.GUID && portal.bridge.DB.Message.GetLastByGUID(msg.ChatGUID, msg.GUID) != nil) {
				portal.log.Debugfln("Skipping duplicate message %s in forward backfill batch", msg.GUID)
				imessage.RemoveTempFiles(msg)
				continue
			}
			texts = append(texts, msg)
		case *imessage.Edit, *imessage.Unsend, *imessage.Rename, *imessage.MemberChange, *imessage.AvatarChange:
			portal.log.Debugln("Skipping", msg.Header().GUID, "in backfill (not a message)")
			imessage.RemoveTempFiles(msg)
		}
	}
	return texts, tapbacks
}

func (portal *Portal) deterministicEventID(messageID string, partIndex int) id.EventID {
	data := fmt.Sprintf("%s/imessage/%s/%d", portal.MXID, messageID, partIndex)
	sum := sha256.Sum256([]byte(data))
	return id.EventID(fmt.Sprintf("$%s:imessage.apple.com", base64.RawURLEncoding.EncodeToString(sum[:])))
}

type messageWithIndex struct {
	*imessage.MessageHeader
	// Tapback is set for tapbacks.
	Tapback *imessage.Tapback
	// EditedAt is the edit time of an edited text.
	EditedAt int64
	// PendingReply is a reply target that wasn't in the room when converting,
	// which may be earlier in the same batch.
	PendingReply    *imessage.PartRef
	Intent          *appservice.IntentAPI
	TapbackTarget   *database.Message
	ExistingTapback *database.Tapback
	Index           int
}

type messageIndex struct {
	GUID  string
	Index int
}

func (portal *Portal) convertBackfill(messages []*imessage.Text) ([]*event.Event, []messageWithIndex, map[messageIndex]int, bool, error) {
	events := make([]*event.Event, 0, len(messages))
	metas := make([]messageWithIndex, 0, len(messages))
	metaIndexes := make(map[messageIndex]int, len(messages))
	batchLastPart := make(map[string]int, len(messages))
	var isRead bool
	for _, msg := range messages {
		// Stop also cancels attachment downloads, so what's left may be
		// incomplete. The next start bridges the whole batch.
		if portal.bridge.stopping() {
			return nil, nil, nil, false, errors.New("bridge is stopping")
		}
		intent := portal.getIntentForMessage(&msg.MessageHeader)
		if intent == nil {
			continue
		}
		replyTo := msg.ReplyTo
		if replyTo != nil {
			// A target earlier in this batch isn't stored yet, so resolve
			// its part against the events it was converted into.
			if resolved, ok := resolveBatchPart(metaIndexes, batchLastPart, *replyTo); ok {
				replyTo = &resolved
			}
		}
		converted := portal.convertiMessageReplyingTo(msg, replyTo, intent)
		for index, conv := range converted {
			var pendingReply *imessage.PartRef
			if replyTo != nil && conv.Content.RelatesTo == nil {
				pendingReply = replyTo
			}
			evt := &event.Event{
				Sender:    intent.UserID,
				Type:      conv.Type,
				Timestamp: msg.Time.UnixMilli(),
				Content: event.Content{
					Parsed: conv.Content,
					Raw:    conv.Extra,
				},
			}
			var err error
			evt.Type, err = portal.encrypt(intent, &evt.Content, evt.Type)
			if err != nil {
				return nil, nil, nil, false, err
			}
			intent.AddDoublePuppetValue(&evt.Content)
			if portal.bridge.Config.Homeserver.Software == bridgeconfig.SoftwareHungry {
				evt.ID = portal.deterministicEventID(msg.GUID, index)
			}

			events = append(events, evt)
			metas = append(metas, messageWithIndex{
				MessageHeader: &msg.MessageHeader,
				EditedAt:      msg.EditedAt,
				PendingReply:  pendingReply,
				Intent:        intent,
				Index:         index,
			})
			metaIndexes[messageIndex{msg.GUID, index}] = len(metas) - 1
		}
		if len(converted) > 0 {
			batchLastPart[msg.GUID] = len(converted) - 1
		}
		isRead = portal.isReadInBackfill(&msg.MessageHeader)
	}
	return events, metas, metaIndexes, isRead, nil
}

// resolveBatchPart resolves ref against the parts of the batch indexed so far,
// like getTargetMessage does against the database: an exact part wins, and a
// missing higher part falls back to the message's last converted part. ok is
// false if ref's message isn't in the batch.
func resolveBatchPart(metaIndexes map[messageIndex]int, lastPart map[string]int, ref imessage.PartRef) (imessage.PartRef, bool) {
	if _, ok := metaIndexes[messageIndex{ref.GUID, ref.Part}]; ok {
		return ref, true
	}
	if last, ok := lastPart[ref.GUID]; ok && last < ref.Part {
		return imessage.PartRef{GUID: ref.GUID, Part: last}, true
	}
	return ref, false
}

type tapbackBatchKey struct {
	targetGUID string
	targetPart int
	senderGUID string
}

const (
	maxPendingTapbackRedactionAttempts = 5
	// pendingTapbackRedactionTTL bounds how long a failed tapback redaction is
	// kept in kv_store waiting for a retry.
	pendingTapbackRedactionTTL = 7 * 24 * time.Hour
	// pendingTapbackRedactionSweepInterval is how often orphaned pending
	// tapback redactions (whose sender never reacts to the target again) are
	// retried or expired.
	pendingTapbackRedactionSweepInterval = time.Hour
)

type pendingTapbackRedaction struct {
	EventID  id.EventID `json:"event_id"`
	Attempts int        `json:"attempts"`
	// FirstFailedAt is the unix millisecond timestamp when the redaction was
	// first queued. Zero for legacy entries, which the sweep stamps.
	FirstFailedAt int64 `json:"first_failed_at,omitempty"`
}

func (portal *Portal) pendingTapbackRedactionKVKey(key tapbackBatchKey) string {
	return database.KVPendingTapbackRedactionPrefix + string(mustMarshalJSON([]any{portal.GUID, key.targetGUID, key.targetPart, key.senderGUID}))
}

func (portal *Portal) getPendingTapbackRedactions(key tapbackBatchKey) []pendingTapbackRedaction {
	if portal.bridge == nil || portal.bridge.DB == nil || portal.bridge.DB.KV == nil {
		return nil
	}
	raw := portal.bridge.DB.KV.Get(portal.pendingTapbackRedactionKVKey(key))
	if raw == "" {
		return nil
	}
	var entries []pendingTapbackRedaction
	if err := json.Unmarshal([]byte(raw), &entries); err == nil {
		return entries
	}
	// Backwards-compatible fallback if an older raw []id.EventID value exists.
	var legacyIDs []id.EventID
	if err := json.Unmarshal([]byte(raw), &legacyIDs); err != nil {
		return nil
	}
	entries = make([]pendingTapbackRedaction, 0, len(legacyIDs))
	for _, evtID := range legacyIDs {
		if evtID != "" {
			entries = append(entries, pendingTapbackRedaction{EventID: evtID})
		}
	}
	return entries
}

func (portal *Portal) setPendingTapbackRedactions(key tapbackBatchKey, entries []pendingTapbackRedaction) {
	if portal.bridge == nil || portal.bridge.DB == nil || portal.bridge.DB.KV == nil {
		return
	}
	kvKey := portal.pendingTapbackRedactionKVKey(key)
	if len(entries) == 0 {
		portal.bridge.DB.KV.Delete(kvKey)
		return
	}
	encoded, err := json.Marshal(entries)
	if err != nil {
		return
	}
	portal.bridge.DB.KV.Set(kvKey, string(encoded))
}

func (entry *tapbackRetryEntry) pendingFor(key tapbackBatchKey, at time.Time) bool {
	row := entry.Pending
	return row != nil && entry.Time <= at.UnixMilli() && row.MessageGUID == key.targetGUID &&
		row.MessagePart == key.targetPart && row.SenderGUID == key.senderGUID
}

// A confirmed reaction awaiting a DB write supersedes the stored row.
func (retry tapbackRetry) isDuplicate(key tapbackBatchKey, msg *imessage.Tapback, stored *database.Tapback) bool {
	for _, entry := range retry {
		if entry.pendingFor(key, msg.Time) {
			stored = entry.Pending
			break
		}
	}
	return stored != nil && stored.Type == msg.Type && stored.Emoji == msg.CustomEmoji
}

// retireTapback runs on removal or after Matrix confirms a replacement.
// It returns whether the caller must persist a cancelled pending write.
func (portal *Portal) retireTapback(key tapbackBatchKey, intent *appservice.IntentAPI, msg *imessage.Tapback, stored *database.Tapback, retry tapbackRetry) bool {
	var ids []id.EventID
	for guid, entry := range retry {
		if !entry.pendingFor(key, msg.Time) {
			continue
		}
		ids = append(ids, entry.Pending.MXID)
		// A failed update already redacted its predecessor or queued a retry.
		if stored != nil && stored.MXID == entry.Previous {
			stored = nil
		}
		delete(retry, guid)
	}
	cancelled := len(ids) > 0
	if stored != nil {
		ids = append(ids, stored.MXID)
	}
	portal.redactReplacedTapbacks(key, intent, msg.SenderText(), ids...)
	return cancelled
}

func (portal *Portal) redactReplacedTapbacks(key tapbackBatchKey, intent *appservice.IntentAPI, senderText string, extraIDs ...id.EventID) {
	pending := portal.getPendingTapbackRedactions(key)
	seen := make(map[id.EventID]struct{}, len(pending)+len(extraIDs))
	targets := make([]pendingTapbackRedaction, 0, len(pending)+len(extraIDs))
	for _, entry := range pending {
		if entry.EventID == "" {
			continue
		}
		if _, ok := seen[entry.EventID]; !ok {
			seen[entry.EventID] = struct{}{}
			targets = append(targets, entry)
		}
	}
	for _, evtID := range extraIDs {
		if evtID == "" {
			continue
		}
		if _, ok := seen[evtID]; !ok {
			seen[evtID] = struct{}{}
			targets = append(targets, pendingTapbackRedaction{EventID: evtID})
		}
	}
	if len(targets) == 0 {
		return
	}
	nowMs := time.Now().UnixMilli()
	for i := range targets {
		if targets[i].FirstFailedAt == 0 {
			targets[i].FirstFailedAt = nowMs
		}
	}
	if intent == nil {
		portal.setPendingTapbackRedactions(key, targets)
		return
	}
	var stillPending []pendingTapbackRedaction
	for _, entry := range targets {
		redactErr := portal.bridge.user.retryAsDoublePuppet(intent, "redacting replaced tapback", func(newIntent *appservice.IntentAPI) error {
			intent = newIntent
			_, err := intent.RedactEvent(portal.MXID, entry.EventID)
			return err
		})
		if redactErr != nil {
			if errors.Is(redactErr, mautrix.MNotFound) {
				portal.log.Debugfln("Replaced tapback %s from %s already missing on homeserver; clearing pending redaction", entry.EventID, senderText)
				continue
			}
			entry.Attempts++
			if entry.Attempts >= maxPendingTapbackRedactionAttempts {
				portal.log.Warnfln("Giving up redacting replaced tapback %s from %s after %d attempts: %v", entry.EventID, senderText, entry.Attempts, redactErr)
				continue
			}
			portal.log.Warnfln("Failed to redact replaced tapback %s from %s (attempt %d/%d): %v", entry.EventID, senderText, entry.Attempts, maxPendingTapbackRedactionAttempts, redactErr)
			stillPending = append(stillPending, entry)
		}
	}
	portal.setPendingTapbackRedactions(key, stillPending)
}

// retryPendingTapbackRedactions retries redactions pending for key, the
// resolved target and sender of msg.
func (portal *Portal) retryPendingTapbackRedactions(msg *imessage.Tapback, key tapbackBatchKey, intent *appservice.IntentAPI) {
	if msg.Remove {
		return
	}
	if len(portal.getPendingTapbackRedactions(key)) == 0 {
		return
	}
	if intent == nil {
		intent = portal.getIntentForMessage(&msg.MessageHeader)
	}
	portal.redactReplacedTapbacks(key, intent, msg.SenderText())
}

func (portal *Portal) convertTapbacks(messages []*imessage.Tapback, previous, retry tapbackRetry) ([]*event.Event, []messageWithIndex, bool) {
	events := make([]*event.Event, 0, len(messages))
	metas := make([]messageWithIndex, 0, len(messages))
	var isRead bool

	// selectBackfill kept the final tapback per (target, sender) for stored
	// targets and deferred removals for in-batch targets. Those targets are
	// stored now, so tapbacks to parts that folded into one event can share a
	// resolved target: keep only the last operation (including removals) per
	// resolved target and sender.
	targets := make([]*database.Message, len(messages))
	lastIdxByKey := make(map[tapbackBatchKey]int, len(messages))
	for i, msg := range messages {
		targets[i] = portal.getTargetMessage(msg.Target)
		if targets[i] != nil {
			lastIdxByKey[tapbackBatchKey{targets[i].GUID, targets[i].Part, msg.Sender.String()}] = i
		}
	}
	for i, msg := range messages {
		dbMessage := targets[i]
		if dbMessage != nil {
			key := tapbackBatchKey{dbMessage.GUID, dbMessage.Part, msg.Sender.String()}
			if lastIdxByKey[key] != i {
				portal.log.Debugfln("Skipping tapback %s in backfill batch: superseded on resolved target %s.%d", msg.GUID, key.targetGUID, key.targetPart)
				continue
			}
		}
		intent := portal.getIntentForMessage(&msg.MessageHeader)
		if intent == nil {
			// No send was attempted. Keep existing retries through a temporary
			// double-puppet outage without queuing new messages while logged out.
			if entry := previous[msg.GUID]; entry != nil {
				retry[msg.GUID] = entry
			}
			continue
		}
		if dbMessage == nil {
			//TODO BUG: This occurs when trying to find the target reaction for a rich link, related to #183
			portal.log.Errorfln("Failed to get target message for tabpack, %+v", msg)
			continue
		}
		if msg.Remove {
			// Final operation for this resolved (target, sender) is a removal;
			// don't emit a reaction event.
			portal.handleiMessageTapback(msg, retry)
			continue
		}
		key := tapbackBatchKey{dbMessage.GUID, dbMessage.Part, msg.Sender.String()}

		existing := portal.bridge.DB.Tapback.GetByGUID(portal.GUID, dbMessage.GUID, dbMessage.Part, key.senderGUID)
		if retry.isDuplicate(key, msg, existing) {
			portal.retryPendingTapbackRedactions(msg, key, intent)
			portal.log.Debugfln("Ignoring duplicate backfill tapback from %s to %s: type is same", msg.SenderText(), dbMessage.GUID)
			continue
		}

		evt := &event.Event{
			Sender:    intent.UserID,
			Type:      event.EventReaction,
			Timestamp: msg.Time.UnixMilli(),
			Content: event.Content{
				Parsed: &event.ReactionEventContent{
					RelatesTo: event.RelatesTo{
						Type:    event.RelAnnotation,
						EventID: dbMessage.MXID,
						Key:     msg.Emoji(),
					},
				},
			},
		}

		intent.AddDoublePuppetValue(&evt.Content)
		if portal.bridge.Config.Homeserver.Software == bridgeconfig.SoftwareHungry {
			evt.ID = portal.deterministicEventID(msg.GUID, 0)
		}

		events = append(events, evt)
		metas = append(metas, messageWithIndex{
			MessageHeader:   &msg.MessageHeader,
			Tapback:         msg,
			Intent:          intent,
			TapbackTarget:   dbMessage,
			ExistingTapback: existing,
			Index:           0,
		})

		isRead = portal.isReadInBackfill(&msg.MessageHeader)
	}
	return events, metas, isRead
}

// sendBackfill bridges a batch. retry has the tapbacks that failed before.
// keepUnread leaves the room's read marker alone even if the batch ends in a
// read message.
func (portal *Portal) sendBackfill(texts []*imessage.Text, tapbacks []*imessage.Tapback, retry tapbackRetry, start time.Time, keepUnread bool) {
	defer func() {
		for _, msg := range texts {
			imessage.RemoveTempFiles(msg)
		}
	}()

	// Saving the texts moves the next catch-up's start time past the tapbacks.
	remaining := retry.retained(start)
	armed := make(tapbackRetry, len(tapbacks)+len(remaining))
	maps.Copy(armed, remaining)
	for _, tb := range tapbacks {
		armed[tb.GUID] = retry.entryFor(tb)
	}
	if len(armed) > 0 || len(retry) > 0 {
		portal.saveTapbackRetry(armed)
	}
	// Once a newer message is stored, catch-up starts after it. The first
	// backfill of a room is history, so it isn't worth sending one by one.
	rememberFailed := func(metas []messageWithIndex) {
		if !start.IsZero() && !portal.bridge.stopping() {
			portal.rememberFailedBackfill(armed, metas)
		}
	}

	events, metas, metaIndexes, isRead, err := portal.convertBackfill(texts)
	if err != nil {
		portal.log.Errorfln("Failed to convert messages for backfill: %v", err)
		return
	}
	portal.log.Debugfln("Converted %d messages into %d message events to backfill", len(texts), len(events))
	if len(events) > 0 {
		eventIDs, sendErr := portal.sendBackfillToMatrixServer(isRead && !keepUnread, events, metas, metaIndexes)
		// Single sends stop at the first failure, so keep those before it.
		if len(eventIDs) > 0 {
			if err = portal.addBackfillToDB(metas[:len(eventIDs)], eventIDs); err != nil {
				// The tapbacks may target these texts, so leave them for the retry.
				portal.log.Errorln("Failed to save backfilled messages:", err)
				rememberFailed(metas)
				return
			}
		}
		if sendErr != nil {
			rememberFailed(metas[len(eventIDs):])
			return
		}
	}

	// Resolve reactions only after their target texts have been saved.
	if len(tapbacks) > 0 {
		portal.sendTapbackBatches(tapbacks, retry, remaining, start, keepUnread)
		portal.saveTapbackRetry(remaining)
	}
	portal.log.Infofln("Finished backfill of %d messages and %d tapbacks", len(texts), len(tapbacks))
}

// rememberFailedBackfill adds the texts of the unsent metas to retry.
func (portal *Portal) rememberFailedBackfill(retry tapbackRetry, metas []messageWithIndex) {
	for len(metas) > 0 {
		var parts []int
		header := metas[0].MessageHeader
		for len(metas) > 0 && metas[0].GUID == header.GUID {
			parts = append(parts, metas[0].Index)
			metas = metas[1:]
		}
		retry.rememberFailedText(header, parts)
	}
	portal.saveTapbackRetry(retry)
}

func (retry tapbackRetry) entryFor(tb *imessage.Tapback) *tapbackRetryEntry {
	if entry := retry[tb.GUID]; entry != nil {
		return entry
	}
	return &tapbackRetryEntry{Time: tb.Time.UnixMilli()}
}

// Keep the prior retry set separate so only new reactions are batched together.
func (portal *Portal) sendTapbackBatches(tapbacks []*imessage.Tapback, retry, remaining tapbackRetry, start time.Time, keepUnread bool) {
	events, metas, isRead := portal.convertTapbacks(tapbacks, retry, remaining)
	canBatch := portal.bridge.SpecVersions.Supports(mautrix.BeeperFeatureBatchSending)
	for len(metas) > 0 {
		// Send retries alone so a rejected reaction cannot block the others.
		n := 1
		if canBatch && retry[metas[0].GUID] == nil {
			for n < len(metas) && retry[metas[n].GUID] == nil {
				n++
			}
		}
		// Only the final batch of new reactions can mark the room read.
		markRead := isRead && !keepUnread && n == len(metas) && retry[metas[n-1].GUID] == nil
		batch := metas[:n]
		eventIDs, err := portal.sendTapbackBatch(events[:n], batch, markRead, remaining)
		events, metas = events[n:], metas[n:]
		if err == nil {
			continue
		}
		for i, meta := range batch {
			entry := retry.entryFor(meta.Tapback)
			if eventIDs != nil {
				entry.Pending = portal.backfillTapbackRow(meta, eventIDs[i])
				if meta.ExistingTapback != nil {
					entry.Previous = meta.ExistingTapback.MXID
				}
			}
			entry.Attempts++
			if entry.Attempts < maxTapbackRetryAttempts || !meta.Time.Before(start) {
				remaining[meta.GUID] = entry
			}
			if entry.Attempts < maxTapbackRetryAttempts {
				portal.log.Warnfln("Will retry tapback %s in the next catch-up: %v", meta.GUID, err)
			} else {
				portal.log.Errorfln("Giving up on tapback %s after %d attempts: %v", meta.GUID, entry.Attempts, err)
			}
		}
	}
}

// sendTapbackBatch returns confirmed event IDs even if saving them fails.
func (portal *Portal) sendTapbackBatch(events []*event.Event, metas []messageWithIndex, markRead bool, remaining tapbackRetry) ([]id.EventID, error) {
	eventIDs, err := portal.sendBackfillToMatrixServer(markRead, events, metas, nil)
	if len(metas) == 1 && errors.Is(err, mautrix.RespError{ErrCode: "M_DUPLICATE_ANNOTATION"}) {
		// A lost response leaves us without an event ID to save.
		portal.log.Warnfln("Tapback %s is already in the room", metas[0].GUID)
		return nil, nil
	} else if err != nil {
		return nil, err
	}
	// Redact replaced reactions only once the new ones are confirmed sent.
	for _, meta := range metas {
		if meta.TapbackTarget == nil {
			continue
		}
		key := tapbackBatchKey{
			targetGUID: meta.TapbackTarget.GUID,
			targetPart: meta.TapbackTarget.Part,
			senderGUID: meta.Sender.String(),
		}
		portal.retireTapback(key, meta.Intent, meta.Tapback, meta.ExistingTapback, remaining)
	}
	return eventIDs, portal.addBackfillToDB(metas, eventIDs)
}

// addBackfillToDB saves a sent batch. It returns an error if the transaction
// failed or a tapback couldn't be saved; the rest of the batch is still saved
// in that case.
func (portal *Portal) addBackfillToDB(metas []messageWithIndex, eventIDs []id.EventID) error {
	txn, err := portal.bridge.DB.Begin()
	if err != nil {
		return fmt.Errorf("failed to start transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()
	portal.log.Debugfln("Inserting %d event IDs to database to finish backfill", len(eventIDs))
	saveErr := portal.finishBackfill(txn, eventIDs, metas)
	portal.Update(txn)
	if err = txn.Commit(); err != nil {
		return errors.Join(saveErr, fmt.Errorf("failed to commit transaction: %w", err))
	}
	committed = true
	for _, meta := range metas {
		if meta.EditedAt > 0 {
			portal.setLastBridgedEdit(meta.GUID, meta.EditedAt)
		}
	}
	return saveErr
}

// sendBackfillToMatrixServer sends a backfill batch and returns one event ID
// per event, or an error if the homeserver didn't confirm every event, with
// the event IDs of those before it if they were sent one by one. Nothing else
// may be redacted or stored.
func (portal *Portal) sendBackfillToMatrixServer(isRead bool, events []*event.Event, metas []messageWithIndex,
	metaIndexes map[messageIndex]int) (eventIDs []id.EventID, err error) {
	if portal.bridge.SpecVersions.Supports(mautrix.BeeperFeatureBatchSending) {
		req := &mautrix.ReqBeeperBatchSend{Events: events, Forward: true}
		if isRead {
			req.MarkReadBy = portal.bridge.user.MXID
		}
		resp, err := portal.MainIntent().BeeperBatchSend(portal.MXID, req)
		if err != nil {
			portal.log.Errorln("Failed to batch send history:", err)
			return nil, err
		}
		if len(resp.EventIDs) != len(events) {
			err = fmt.Errorf("homeserver returned %d event IDs for %d backfilled events", len(resp.EventIDs), len(events))
		} else if i := slices.Index(resp.EventIDs, ""); i >= 0 {
			err = fmt.Errorf("homeserver returned no event ID for backfilled event #%d", i)
		}
		if err != nil {
			portal.log.Errorln("Not saving batch:", err)
			return nil, err
		}
		eventIDs = resp.EventIDs
	} else {
		eventIDs = make([]id.EventID, len(events))
		for i, evt := range events {
			meta := metas[i]
			// Fill reply metadata for messages we just sent
			if meta.PendingReply != nil {
				replyIndex, ok := metaIndexes[messageIndex{meta.PendingReply.GUID, meta.PendingReply.Part}]
				if ok && replyIndex >= 0 && replyIndex < len(eventIDs) && len(eventIDs[replyIndex]) > 0 {
					evt.Content.AsMessage().RelatesTo = (&event.RelatesTo{}).SetReplyTo(eventIDs[replyIndex])
				}
			}
			var resp *mautrix.RespSendEvent
			err := portal.bridge.user.retryAsDoublePuppet(meta.Intent, "sending backfill event", func(intent *appservice.IntentAPI) (err error) {
				resp, err = portal.sendEvent(intent, evt.Type, &evt.Content, evt.Timestamp, portal.partTxnID(meta.GUID, meta.Index))
				return
			})
			if err != nil {
				portal.log.Errorfln("Failed to send event #%d in history: %v", i, err)
				return eventIDs[:i], err
			}
			if resp.EventID == "" {
				return eventIDs[:i], fmt.Errorf("homeserver returned no event ID for backfilled event #%d", i)
			}
			eventIDs[i] = resp.EventID
		}
		if dpIntent := portal.bridge.user.getDoublePuppetIntent(); isRead && dpIntent != nil {
			lastReadEvent := eventIDs[len(eventIDs)-1]
			err := portal.markRead(dpIntent, lastReadEvent, time.Time{})
			if err != nil {
				portal.log.Warnfln("Failed to mark %s as read with double puppet: %v", lastReadEvent, err)
			}
		}
	}
	return eventIDs, nil
}

func (portal *Portal) backfillTapbackRow(info messageWithIndex, eventID id.EventID) *database.Tapback {
	return &database.Tapback{
		PortalGUID:  portal.GUID,
		SenderGUID:  info.Sender.String(),
		HandleGUID:  info.ChatGUID,
		MessageGUID: info.TapbackTarget.GUID,
		MessagePart: info.TapbackTarget.Part,
		GUID:        info.GUID,
		Type:        info.Tapback.Type,
		Emoji:       info.Tapback.CustomEmoji,
		MXID:        eventID,
	}
}

func (portal *Portal) finishBackfill(txn dbutil.Transaction, eventIDs []id.EventID, metas []messageWithIndex) error {
	var errs []error
	for i, info := range metas {
		if info.Tapback != nil {
			row := portal.backfillTapbackRow(info, eventIDs[i])
			var err error
			if info.ExistingTapback != nil {
				err = row.UpdateExec(txn)
			} else {
				err = row.InsertExec(txn)
			}
			if err != nil {
				errs = append(errs, err)
			}
		} else {
			dbMessage := portal.bridge.DB.Message.New()
			dbMessage.PortalGUID = portal.GUID
			dbMessage.SenderGUID = info.Sender.String()
			dbMessage.GUID = info.GUID
			dbMessage.Part = info.Index
			dbMessage.Timestamp = info.Time.UnixMilli()
			dbMessage.MXID = eventIDs[i]
			dbMessage.Insert(txn)
		}
	}
	return errors.Join(errs...)
}

func decodePendingTapbackRedactions(raw string) ([]pendingTapbackRedaction, bool) {
	var entries []pendingTapbackRedaction
	if err := json.Unmarshal([]byte(raw), &entries); err == nil {
		return entries, true
	}
	var legacyIDs []id.EventID
	if err := json.Unmarshal([]byte(raw), &legacyIDs); err != nil {
		return nil, false
	}
	entries = make([]pendingTapbackRedaction, 0, len(legacyIDs))
	for _, evtID := range legacyIDs {
		if evtID != "" {
			entries = append(entries, pendingTapbackRedaction{EventID: evtID})
		}
	}
	return entries, true
}

// sweepPendingTapbackRedactions retries or expires orphaned
// pending_tapback_redaction:* entries. Normally these are only retried when
// the same sender reacts to the same target again; if that never happens the
// entry would otherwise stay in kv_store forever. Each sweep retries every
// entry once with the portal's main intent (counting toward
// maxPendingTapbackRedactionAttempts) and drops entries older than
// pendingTapbackRedactionTTL, entries for portals that no longer exist, and
// undecodable rows. Writes are compare-and-swap so a concurrent live update of
// the same key wins.
func (br *IMBridge) sweepPendingTapbackRedactions(now time.Time) {
	if br == nil || br.DB == nil || br.DB.KV == nil {
		return
	}
	rows, err := br.DB.KV.GetPrefix(database.KVPendingTapbackRedactionPrefix)
	if err != nil {
		br.ZLog.Warn().Err(err).Msg("Failed to list pending tapback redactions")
		return
	}
	nowMs := now.UnixMilli()
	cutoffMs := now.Add(-pendingTapbackRedactionTTL).UnixMilli()
	for kvKey, raw := range rows {
		var keyParts []any
		var portalGUID string
		if err := json.Unmarshal([]byte(strings.TrimPrefix(kvKey, database.KVPendingTapbackRedactionPrefix)), &keyParts); err == nil && len(keyParts) == 4 {
			portalGUID, _ = keyParts[0].(string)
		}
		entries, ok := decodePendingTapbackRedactions(raw)
		var portal *Portal
		if ok && portalGUID != "" {
			portal = br.GetPortalByGUIDIfExists(portalGUID)
		}
		var remaining []pendingTapbackRedaction
		if portal != nil && portal.MXID != "" {
			intent := portal.MainIntent()
			for _, entry := range entries {
				if entry.EventID == "" {
					continue
				}
				if entry.FirstFailedAt == 0 {
					entry.FirstFailedAt = nowMs
				} else if entry.FirstFailedAt < cutoffMs {
					portal.log.Warnfln("Expiring pending tapback redaction %s after %s", entry.EventID, pendingTapbackRedactionTTL)
					continue
				}
				if _, redactErr := intent.RedactEvent(portal.MXID, entry.EventID); redactErr == nil || errors.Is(redactErr, mautrix.MNotFound) {
					portal.log.Debugfln("Cleared orphaned pending tapback redaction %s", entry.EventID)
					continue
				} else {
					entry.Attempts++
					if entry.Attempts >= maxPendingTapbackRedactionAttempts {
						portal.log.Warnfln("Giving up redacting orphaned tapback %s after %d attempts: %v", entry.EventID, entry.Attempts, redactErr)
						continue
					}
				}
				remaining = append(remaining, entry)
			}
		} else {
			br.ZLog.Debug().Str("key", kvKey).Msg("Dropping pending tapback redaction for missing portal or undecodable entry")
		}
		newValue := ""
		if len(remaining) > 0 {
			encoded, err := json.Marshal(remaining)
			if err != nil {
				continue
			}
			newValue = string(encoded)
		}
		if newValue == raw {
			continue
		}
		if _, err := br.DB.KV.CompareAndSwap(kvKey, raw, newValue); err != nil {
			br.ZLog.Warn().Err(err).Str("key", kvKey).Msg("Failed to update pending tapback redaction")
		}
	}
}

func (br *IMBridge) pendingTapbackRedactionSweepLoop() {
	ticker := time.NewTicker(pendingTapbackRedactionSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-br.stop:
			return
		case now := <-ticker.C:
			br.sweepPendingTapbackRedactions(now)
		}
	}
}
