package bluebubbles

import (
	"context"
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

// catchUpMaxTries is how many catch-ups in a row may fail while the connection
// stays up before the messages they missed are given up on. Without a limit, a
// chat BlueBubbles can never list would make every later catch-up start from
// the first failure.
const catchUpMaxTries = 5

// catchUpRoomPoll is how often catch-up checks whether the buffer has room.
const catchUpRoomPoll = 50 * time.Millisecond

// noteMissedSince makes the next catch-up start no later than since.
func (bb *blueBubbles) noteMissedSince(since time.Time) {
	bb.catchUpSinceMu.Lock()
	defer bb.catchUpSinceMu.Unlock()
	if bb.catchUpSince.IsZero() || since.Before(bb.catchUpSince) {
		bb.catchUpSince = since
	}
}

// takeMissedSince returns where to start a catch-up, or zero if none is
// needed. Anything missed from now on is for the next one.
func (bb *blueBubbles) takeMissedSince() time.Time {
	bb.catchUpSinceMu.Lock()
	defer bb.catchUpSinceMu.Unlock()
	since := bb.catchUpSince
	bb.catchUpSince = time.Time{}
	return since
}

// waitForRoom waits until at most half of the event buffer is used. Catch-up
// leaves the other half to live events, which are dropped if they don't fit.
func (bb *blueBubbles) waitForRoom(ctx context.Context) error {
	for len(bb.events) >= cap(bb.events)/2 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(catchUpRoomPoll):
		}
	}
	return ctx.Err()
}

// requestCatchUp asks catchUpLoop to replay what was missed since since.
func (bb *blueBubbles) requestCatchUp(since time.Time) {
	bb.noteMissedSince(since)
	select {
	case bb.catchUpWake <- struct{}{}:
	default:
	}
}

// catchUpLoop runs the requested catch-ups one at a time. The start of one that
// didn't reach every chat is kept for the next, so a connection that drops
// again during a catch-up doesn't lose the chats it hadn't reached.
func (bb *blueBubbles) catchUpLoop() {
	ctx := bb.context()
	var retry <-chan time.Time
	tries := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-bb.catchUpWake:
		case <-retry:
		}
		// After dropped events, first let the bridge handle the queued ones.
		if bb.waitForRoom(ctx) != nil {
			return
		}
		since := bb.takeMissedSince()
		if since.IsZero() {
			continue
		}
		retry = nil
		connection := bb.reconnectCount.Load()
		err := bb.runReconnectCatchUp(since)
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			tries = 0
		case !bb.wsConnected.Load() || bb.reconnectCount.Load() != connection:
			// The connection dropped again, so the failure says nothing about
			// the chats. Reconnecting starts the next catch-up.
			bb.noteMissedSince(since)
		case tries+1 >= catchUpMaxTries:
			bb.log.Error().Err(err).Time("since", since).Int("tries", tries+1).Msg("Giving up on reconnect catch-up sync, some messages may be missing")
			tries = 0
		default:
			bb.noteMissedSince(since)
			delay := bb.catchUpRetryDelay << tries
			tries++
			bb.log.Info().Time("since", since).Dur("delay", delay).Int("tries", tries).Msg("Will retry reconnect catch-up sync")
			retry = time.After(delay)
		}
	}
}

// runReconnectCatchUp replays what was missed since since. It returns an error
// if that may be incomplete.
func (bb *blueBubbles) runReconnectCatchUp(since time.Time) error {
	bb.catchUpMu.Lock()
	defer bb.catchUpMu.Unlock()

	ctx := bb.context()
	if err := ctx.Err(); err != nil {
		return err
	}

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
		return err
	}

	totalEnqueued := 0
	var firstErr error
	for _, chat := range chats {
		if err := ctx.Err(); err != nil {
			return err
		}
		enqueued, chatErr := bb.catchUpChat(chat, since, editLookback)
		if chatErr != nil {
			bb.log.Warn().Err(chatErr).Str("chatGUID", chat.GUID).Msg("Reconnect catch-up sync failed for chat")
			if firstErr == nil {
				firstErr = chatErr
			}
			continue
		}
		totalEnqueued += enqueued
	}

	bb.healthMu.Lock()
	bb.lastCatchUpAt = time.Now()
	bb.lastCatchUpChats = len(chats)
	bb.lastCatchUpMsgs = totalEnqueued
	if firstErr != nil {
		bb.lastCatchUpErr = firstErr.Error()
	} else {
		bb.lastCatchUpErr = ""
	}
	bb.healthMu.Unlock()

	bb.log.Info().Int("chats", len(chats)).Int("messages", totalEnqueued).Time("since", since).Msg("Finished reconnect catch-up sync")
	return firstErr
}

func (bb *blueBubbles) catchUpChat(chat Chat, since, editLookback time.Time) (int, error) {
	ctx := bb.context()
	chatID := chat.GUID
	sinceMs := since.UnixMilli()
	after := editLookback.UnixMilli()
	bb.replayingChat.Store(&chatID)
	defer bb.replayingChat.Store(nil)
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

	// Only the last of the changes that replace each other counts. Replaying an
	// earlier one would put back a tapback, or a group name or photo, that its
	// already bridged successor replaced.
	last := make(map[changeSlot]string)
	for _, raw := range candidates {
		if slot, ok := bb.changeSlot(raw); ok {
			last[slot] = raw.GUID
		}
	}

	enqueued := 0
	for _, raw := range candidates {
		if slot, ok := bb.changeSlot(raw); ok && last[slot] != raw.GUID {
			continue
		}
		if err := bb.waitForRoom(ctx); err != nil {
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
		case <-ctx.Done():
			imessage.RemoveTempFiles(msg)
			return enqueued, ctx.Err()
		}
	}
	return enqueued, nil
}

// changeSlot is what a change replaces: the chat's name or photo (itemType),
// or its sender's tapback on a message part.
type changeSlot struct {
	itemType int
	target   imessage.PartRef
	isFromMe bool
	sender   string
}

// changeSlot returns raw's slot, or false if raw doesn't replace anything.
func (bb *blueBubbles) changeSlot(raw Message) (changeSlot, bool) {
	if raw.ItemType == itemTypeName || raw.ItemType == itemTypeAvatar {
		return changeSlot{itemType: raw.ItemType}, true
	}
	tapback := bb.convertTapback(raw, imessage.MessageHeader{})
	if tapback == nil {
		return changeSlot{}, false
	}
	return changeSlot{target: tapback.Target, isFromMe: raw.IsFromMe, sender: raw.Handle.Address}, true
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
