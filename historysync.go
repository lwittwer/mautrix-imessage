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

func (portal *Portal) lockBackfill() {
	portal.pauseLoop(false)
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

	var messages []imessage.Message
	var err error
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
		portal.log.Debugfln("Fetching messages since %s for catchup backfill", resumeFrom.String())
		messages, err = portal.bridge.IM.GetMessagesSinceDate(portal.GUID, resumeFrom.Add(1*time.Millisecond))
	} else if portal.BackfillStartTS != 0 {
		startTime := time.UnixMilli(portal.BackfillStartTS)
		portal.log.Debugfln("Fetching messages since %s for catchup backfill after portal recovery", startTime.String())
		messages, err = portal.bridge.IM.GetMessagesSinceDate(portal.GUID, startTime)
	}
	if err != nil {
		portal.log.Errorln("Failed to fetch messages for backfilling:", err)
		return
	}
	texts, tapbacks := portal.selectBackfill(messages)
	if len(texts) == 0 && len(tapbacks) == 0 {
		portal.log.Debugln("Nothing to backfill")
		return
	}
	portal.sendBackfill(texts, tapbacks, portal.endsWithBridgedUnread(messages, texts))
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

// resolvedTapbackKey is tapbackKey with the target part the tapback lands on
// when its target is stored (see getTargetMessage), so tapbacks to parts that
// were folded into one event share a key.
func (portal *Portal) resolvedTapbackKey(tb *imessage.Tapback) (tapbackBatchKey, bool) {
	key := tapbackKey(tb)
	if target := portal.getTargetMessage(tb.Target); target != nil {
		key.targetPart = target.Part
		return key, true
	}
	return key, false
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
func (portal *Portal) selectBackfill(messages []imessage.Message) (texts []*imessage.Text, tapbacks []*imessage.Tapback) {
	// Select the final tapback event (including removals) per (target, sender)
	// before filtering by stored GUID so replaying a batch containing ❤️ then 👍
	// does not drop 👍 and resurrect the superseded ❤️, and a batch containing
	// [add ❤️, remove ❤️] does not resurrect the removed ❤️.
	// Targets in this batch aren't stored yet, so their removals are deferred
	// to convertTapbacks, which dedups again once their parts are known.
	batchTextGUIDs := make(map[string]bool)
	lastTapbackIdxByKey := make(map[tapbackBatchKey]int, len(messages))
	tapbackKeys := make(map[int]tapbackBatchKey)
	tapbackTargetStored := make(map[int]bool)
	for i, msg := range messages {
		if text, ok := msg.(*imessage.Text); ok {
			batchTextGUIDs[text.GUID] = true
		} else if tb, ok := msg.(*imessage.Tapback); ok {
			key, stored := portal.resolvedTapbackKey(tb)
			tapbackKeys[i] = key
			tapbackTargetStored[i] = stored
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
				portal.HandleiMessageTapback(msg)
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
			if portal.bridge.DB.Message.GetByGUID(msg.ChatGUID, msg.GUID, 0) != nil ||
				portal.bridge.DB.Message.GetByGUID(portal.GUID, msg.GUID, 0) != nil {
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

func (portal *Portal) convertTapbacks(messages []*imessage.Tapback) ([]*event.Event, []messageWithIndex, map[messageIndex]int, bool, error) {
	events := make([]*event.Event, 0, len(messages))
	metas := make([]messageWithIndex, 0, len(messages))
	metaIndexes := make(map[messageIndex]int, len(messages))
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
			portal.HandleiMessageTapback(msg)
			continue
		}
		key := tapbackBatchKey{dbMessage.GUID, dbMessage.Part, msg.Sender.String()}

		existing := portal.bridge.DB.Tapback.GetByGUID(portal.GUID, dbMessage.GUID, dbMessage.Part, key.senderGUID)
		if existing != nil && existing.Type == msg.Type && existing.Emoji == msg.CustomEmoji {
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
		metaIndexes[messageIndex{msg.GUID, 0}] = len(metas) - 1

		isRead = portal.isReadInBackfill(&msg.MessageHeader)
	}
	return events, metas, metaIndexes, isRead, nil
}

// sendBackfill sends and stores a backfill batch. keepUnread leaves the room's
// read marker alone even if the batch ends in a read message.
func (portal *Portal) sendBackfill(texts []*imessage.Text, tapbacks []*imessage.Tapback, keepUnread bool) {
	defer func() {
		for _, msg := range texts {
			imessage.RemoveTempFiles(msg)
		}
	}()

	events, metas, metaIndexes, isRead, err := portal.convertBackfill(texts)
	if err != nil {
		portal.log.Errorfln("Failed to convert messages for backfill: %v", err)
		return
	}
	portal.log.Debugfln("Converted %d messages into %d message events to backfill", len(texts), len(events))
	if len(events) > 0 {
		eventIDs, sendErr := portal.sendBackfillToMatrixServer(isRead && !keepUnread, events, metas, metaIndexes)
		if sendErr != nil {
			return
		}
		portal.addBackfillToDB(metas, eventIDs)
	}

	//We have to process tapbacks after all other messages because we need texts in the DB in order to target them
	events, metas, metaIndexes, isRead, err = portal.convertTapbacks(tapbacks)
	if err != nil {
		portal.log.Errorfln("Failed to convert tapbacks for backfill: %v", err)
		return
	}
	portal.log.Debugfln("Converted %d tapbacks into %d events to backfill", len(tapbacks), len(events))
	if len(events) > 0 {
		// Redact replaced reactions only once the new ones are confirmed sent.
		eventIDs, sendErr := portal.sendBackfillToMatrixServer(isRead && !keepUnread, events, metas, metaIndexes)
		if sendErr != nil {
			return
		}
		for _, meta := range metas {
			if meta.TapbackTarget == nil {
				continue
			}
			key := tapbackBatchKey{
				targetGUID: meta.TapbackTarget.GUID,
				targetPart: meta.TapbackTarget.Part,
				senderGUID: meta.Sender.String(),
			}
			var prevMXID id.EventID
			if meta.ExistingTapback != nil {
				prevMXID = meta.ExistingTapback.MXID
			}
			portal.redactReplacedTapbacks(key, meta.Intent, meta.SenderText(), prevMXID)
		}
		portal.addBackfillToDB(metas, eventIDs)
	}

	portal.log.Infofln("Finished backfill of %d messages and %d tapbacks", len(texts), len(tapbacks))
}

func (portal *Portal) addBackfillToDB(metas []messageWithIndex, eventIDs []id.EventID) {
	txn, err := portal.bridge.DB.Begin()
	if err != nil {
		portal.log.Errorln("Failed to start transaction to save batch messages:", err)
		return
	}
	committed := false
	defer func() {
		if !committed {
			_ = txn.Rollback()
		}
	}()
	portal.log.Debugfln("Inserting %d event IDs to database to finish backfill", len(eventIDs))
	portal.finishBackfill(txn, eventIDs, metas)
	portal.Update(txn)
	if err = txn.Commit(); err != nil {
		portal.log.Errorln("Failed to commit transaction to save batch messages:", err)
		return
	}
	committed = true
	for _, meta := range metas {
		if meta.EditedAt > 0 {
			portal.setLastBridgedEdit(meta.GUID, meta.EditedAt)
		}
	}
}

// sendBackfillToMatrixServer sends a backfill batch and returns one event ID
// per event, or an error if the homeserver didn't confirm every event. Nothing
// may be redacted or stored before it returns successfully.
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
				resp, err = intent.SendMassagedMessageEvent(portal.MXID, evt.Type, &evt.Content, evt.Timestamp)
				return
			})
			if err != nil {
				portal.log.Errorfln("Failed to send event #%d in history: %v", i, err)
				return nil, err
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

func (portal *Portal) finishBackfill(txn dbutil.Transaction, eventIDs []id.EventID, metas []messageWithIndex) {
	for i, info := range metas {
		if info.Tapback != nil {
			if info.ExistingTapback != nil {
				existing := info.ExistingTapback
				existing.GUID = info.GUID
				existing.Type = info.Tapback.Type
				existing.Emoji = info.Tapback.CustomEmoji
				existing.MXID = eventIDs[i]
				existing.UpdateExec(txn)
			} else {
				dbTapback := portal.bridge.DB.Tapback.New()
				dbTapback.PortalGUID = portal.GUID
				dbTapback.SenderGUID = info.Sender.String()
				dbTapback.HandleGUID = info.ChatGUID
				dbTapback.MessageGUID = info.TapbackTarget.GUID
				dbTapback.MessagePart = info.TapbackTarget.Part
				dbTapback.GUID = info.GUID
				dbTapback.Type = info.Tapback.Type
				dbTapback.Emoji = info.Tapback.CustomEmoji
				dbTapback.MXID = eventIDs[i]
				dbTapback.Insert(txn)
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
