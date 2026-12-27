package bluebubbles

import (
	"slices"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

func (bb *blueBubbles) computeCatchUpSince(disconnectedAtNano int64, now time.Time) time.Time {
	overlap := bb.catchUpOverlap
	if overlap <= 0 {
		overlap = time.Duration(bb.wsReadTimeout.Load()) + defaultCatchUpExtraMargin
	}
	base := now
	if disconnectedAtNano > 0 {
		base = time.Unix(0, disconnectedAtNano)
	}
	return base.Add(-overlap)
}

func (bb *blueBubbles) getChatsWithActivityAfter(since, editLookback time.Time) ([]Chat, error) {
	// Stop paginating once LastMessage.DateCreated falls past the scan window
	// (generously wider than Apple's edit/unsend windows and editLookback) so
	// reconnect catch-up avoids scanning full historical chat archives while
	// still discovering quiet chats whose pre-window LastMessage was recently
	// edited or retracted.
	stopBefore := since.Add(-bb.catchUpChatScanWindow)
	// Defensive guard in case catchUpChatScanWindow is configured shorter than editLookback.
	if editLookback.Before(stopBefore) {
		stopBefore = editLookback
	}
	chats, err := bb.queryChats(stopBefore.UnixMilli())
	if err != nil {
		return nil, err
	}
	sinceMs := since.UnixMilli()
	lookbackMs := editLookback.UnixMilli()
	active := make([]Chat, 0)
	for _, chat := range chats {
		if chat.LastMessage == nil {
			continue
		}
		lm := chat.LastMessage
		if lm.DateCreated >= lookbackMs || lm.DateEdited >= sinceMs || lm.DateRetracted >= sinceMs {
			active = append(active, chat)
		}
	}
	return active, nil
}

// catchUpWindow returns where a catch-up for a disconnect at since starts. One
// that fails, such as when the connection drops again, leaves its start for the
// next one. If one chat keeps failing, that start is given up after a day, for
// the last failed catch-up's own since if that failed within the day. The
// caller holds catchUpMu.
func (bb *blueBubbles) catchUpWindow(since, now time.Time) time.Time {
	dayAgo := now.Add(-24 * time.Hour)
	if !bb.unfinishedSince.IsZero() && bb.unfinishedAt.Before(dayAgo) {
		if !bb.prevFailedSince.IsZero() && !bb.prevFailedAt.Before(dayAgo) {
			bb.unfinishedSince, bb.unfinishedAt = bb.prevFailedSince, bb.prevFailedAt
		} else {
			bb.unfinishedSince = time.Time{}
		}
		bb.prevFailedSince = time.Time{}
	}

	switch {
	case bb.unfinishedSince.IsZero():
		bb.unfinishedSince, bb.unfinishedAt = since, now
	case bb.unfinishedSince.Before(since):
		bb.prevFailedSince, bb.prevFailedAt = since, now
		since = bb.unfinishedSince
	default:
		bb.unfinishedSince = since
	}
	return since
}

func (bb *blueBubbles) runReconnectCatchUp(since time.Time) {
	bb.catchUpMu.Lock()
	defer bb.catchUpMu.Unlock()

	if bb.context().Err() != nil {
		return
	}

	since = bb.catchUpWindow(since, time.Now())
	startReconnect := bb.reconnectCount.Load()
	editLookback := since.Add(-defaultEditRetractLookback)
	bb.log.Info().Time("since", since).Time("editLookback", editLookback).Msg("Starting reconnect catch-up sync")
	chats, err := bb.getChatsWithActivityAfter(since, editLookback)
	if err != nil {
		bb.log.Warn().Err(err).Time("since", since).Msg("Reconnect catch-up sync failed to query active chats")
		bb.healthMu.Lock()
		bb.lastCatchUpAt = time.Now()
		bb.lastCatchUpChats = 0
		bb.lastCatchUpMsgs = 0
		bb.lastCatchUpErr = err.Error()
		bb.healthMu.Unlock()
		return
	}

	attempted, totalEnqueued := 0, 0
	var firstErr error
	for _, chat := range chats {
		if bb.context().Err() != nil {
			return
		}
		attempted++
		enqueued, chatErr := bb.catchUpChat(chat, since, editLookback)
		if chatErr != nil {
			bb.log.Warn().Err(chatErr).Str("chatGUID", chat.GUID).Msg("Reconnect catch-up sync failed for chat")
			if firstErr == nil {
				firstErr = chatErr
			}
			// Once the websocket has dropped or reconnected, timing out on the
			// other chats only holds catchUpMu and bbRequestLock, and the next
			// catch-up starts from unfinishedSince anyway. While connected, one
			// failing chat mustn't starve the rest.
			if bb.disconnectedAt.Load() != 0 || bb.reconnectCount.Load() != startReconnect {
				break
			}
			continue
		}
		totalEnqueued += enqueued
	}

	if firstErr == nil {
		bb.unfinishedSince, bb.prevFailedSince = time.Time{}, time.Time{}
	}

	bb.healthMu.Lock()
	bb.lastCatchUpAt = time.Now()
	bb.lastCatchUpChats = attempted
	bb.lastCatchUpMsgs = totalEnqueued
	if firstErr != nil {
		bb.lastCatchUpErr = firstErr.Error()
	} else {
		bb.lastCatchUpErr = ""
	}
	bb.healthMu.Unlock()

	bb.log.Info().Int("chats", attempted).Int("messages", totalEnqueued).Time("since", since).Msg("Finished reconnect catch-up sync")
}

func (bb *blueBubbles) catchUpChat(chat Chat, since, editLookback time.Time) (int, error) {
	chatID := chat.GUID
	sinceMs := since.UnixMilli()
	after := editLookback.UnixMilli()
	rawMessages, err := bb.queryChatMessages(MessageQueryRequest{
		ChatGUID: chatID,
		Limit:    100,
		With:     historyQueryWith(),
		After:    &after,
		Sort:     MessageQuerySortDesc,
	}, true)
	if err != nil {
		return 0, err
	}
	candidates := bb.catchUpCandidates(chat, rawMessages, sinceMs)
	if len(candidates) == 0 {
		return 0, nil
	}

	// Already-bridged messages from before/during the overlap window are only
	// replayed for edits and unsends.
	seenGUIDs := make(map[string]struct{})
	for _, guid := range bb.bridge.GetMessagesSince(chatID, editLookback.Add(-5*time.Minute)) {
		seenGUIDs[guid] = struct{}{}
	}

	enqueued := 0
	for _, raw := range candidates {
		if err := bb.context().Err(); err != nil {
			return enqueued, err
		}
		_, seen := seenGUIDs[raw.GUID]
		mode, replay := bb.catchUpMode(raw, sinceMs, seen)
		if !replay {
			continue
		}
		// After the skip, so lookback messages that aren't replayed aren't
		// logged on every reconnect.
		raw = bb.preferQueriedChat(raw, chat)
		msg, convErr := bb.convertMessage(raw, mode)
		if convErr != nil {
			bb.log.Debug().Err(convErr).Str("guid", raw.GUID).Str("chatGUID", chatID).Msg("Not replaying catch-up message")
			continue
		}
		select {
		case bb.events <- imessage.MessageEvent{Message: msg}:
			enqueued++
		case <-bb.context().Done():
			imessage.RemoveTempFiles(msg)
			return enqueued, bb.context().Err()
		}
	}
	return enqueued, nil
}

// catchUpCandidates orders rawMessages (newest first) oldest first, so replies
// and tapbacks follow their targets. It prepends the chat's last message if
// that predates the query but was edited or retracted during the disconnect.
// catchUpChat picks each candidate's chat with preferQueriedChat.
func (bb *blueBubbles) catchUpCandidates(chat Chat, rawMessages []Message, sinceMs int64) []Message {
	candidates := make([]Message, 0, len(rawMessages)+1)
	seen := make(map[string]struct{}, len(rawMessages)+1)
	lm := chat.LastMessage
	if lm != nil && lm.GUID != "" && (lm.DateRetracted >= sinceMs || lm.DateEdited >= sinceMs) &&
		!slices.ContainsFunc(rawMessages, func(r Message) bool { return r.GUID == lm.GUID }) {
		last := *lm
		if full, err := bb.getMessage(lm.GUID); err == nil && full.GUID != "" {
			last = *full
		}
		candidates = append(candidates, last)
		seen[last.GUID] = struct{}{}
	}
	for i := len(rawMessages) - 1; i >= 0; i-- {
		raw := rawMessages[i]
		if _, dup := seen[raw.GUID]; dup {
			continue
		}
		seen[raw.GUID] = struct{}{}
		candidates = append(candidates, raw)
	}
	return candidates
}

// catchUpMode decides whether catch-up replays raw, and if so how. Unsends
// and edits during the disconnect window are replayed even for messages
// created before it; the portal ignores ones it already applied. Other
// messages are replayed if they were created in the window and not bridged.
func (bb *blueBubbles) catchUpMode(raw Message, sinceMs int64, seen bool) (convertMode, bool) {
	switch {
	case isUnsend(raw):
		if bb.isOwnUnsend(raw) {
			return asEdit, false
		}
		return asEdit, max(raw.DateRetracted, raw.DateEdited) >= sinceMs
	case raw.DateEdited == 0:
		return asNew, raw.DateCreated >= sinceMs && !seen
	case bb.echoes.consume("edit:"+raw.GUID, raw.Text):
		bb.noteOwnEdit(raw.GUID, raw.DateEdited)
		return asEdit, false
	case raw.DateCreated >= sinceMs && !seen:
		// Created and edited while disconnected: bridge the edited content.
		return asNew, true
	}
	return asEdit, raw.DateEdited >= sinceMs && raw.DateEdited > bb.lastBridgedEdit(raw.GUID)
}
