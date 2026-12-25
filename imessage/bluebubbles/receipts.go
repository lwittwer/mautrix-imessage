package bluebubbles

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

// SendReadReceipt enqueues a best-effort asynchronous mark-as-read request for chatID.
// Because delivery happens on the background worker, this method returns errors.ErrUnsupported
// only when Private API is disabled; HTTP/timeout failures and queue drops are logged by the worker.
func (bb *blueBubbles) SendReadReceipt(chatID, readUpTo string) error {
	bb.log.Trace().Str("chatID", chatID).Str("readUpTo", readUpTo).Msg("SendReadReceipt")

	if err := bb.requirePrivateAPI("read receipt"); err != nil {
		return err
	}
	if chatID == "" || bb.stopped() {
		return nil
	}

	bb.enqueueReadReceipt(chatID, time.Now().Add(bb.readReceiptMaxQueueAge))
	return nil
}

// enqueueReadReceipt queues a receipt, or refreshes the deadline of the one
// chatID already has queued. One per chat is all that bounds the queue: reading
// many chats at once must mark every one of them.
func (bb *blueBubbles) enqueueReadReceipt(chatID string, queueDeadline time.Time) {
	bb.readReceiptMu.Lock()
	if bb.readReceiptPending == nil {
		bb.readReceiptPending = make(map[string]time.Time)
	}
	if _, exists := bb.readReceiptPending[chatID]; exists {
		bb.readReceiptPending[chatID] = queueDeadline
		bb.readReceiptMu.Unlock()
		return
	}
	bb.readReceiptOrder = append(bb.readReceiptOrder, chatID)
	bb.readReceiptPending[chatID] = queueDeadline
	notify := bb.readReceiptNotify
	bb.readReceiptMu.Unlock()

	if notify != nil {
		select {
		case notify <- struct{}{}:
		default:
		}
	}
}

func (bb *blueBubbles) dequeueReadReceipt() (string, time.Time, bool) {
	bb.readReceiptMu.Lock()
	defer bb.readReceiptMu.Unlock()
	if len(bb.readReceiptOrder) == 0 {
		return "", time.Time{}, false
	}
	chatID := bb.readReceiptOrder[0]
	copy(bb.readReceiptOrder, bb.readReceiptOrder[1:])
	bb.readReceiptOrder[len(bb.readReceiptOrder)-1] = ""
	bb.readReceiptOrder = bb.readReceiptOrder[:len(bb.readReceiptOrder)-1]
	queueDeadline := bb.readReceiptPending[chatID]
	delete(bb.readReceiptPending, chatID)
	return chatID, queueDeadline, true
}

func (bb *blueBubbles) clearPendingReadReceipts() {
	bb.readReceiptMu.Lock()
	bb.readReceiptOrder = nil
	clear(bb.readReceiptPending)
	bb.readReceiptMu.Unlock()
}

func (bb *blueBubbles) readReceiptLoop() {
	ctx := bb.context()
	notify := make(chan struct{}, 1)
	bb.readReceiptMu.Lock()
	bb.readReceiptNotify = notify
	hasPending := len(bb.readReceiptOrder) > 0
	bb.readReceiptMu.Unlock()
	if hasPending {
		select {
		case notify <- struct{}{}:
		default:
		}
	}

	for {
		if ctx.Err() != nil {
			return
		}
		chatID, queueDeadline, ok := bb.dequeueReadReceipt()
		if !ok {
			select {
			case <-ctx.Done():
				return
			case <-notify:
				continue
			}
		}
		if ctx.Err() != nil {
			return
		}
		if err := bb.sendReadReceiptNow(ctx, chatID, queueDeadline); err != nil {
			// sendReadReceiptNow already logged why; a later read supersedes it.
			bb.log.Trace().Err(err).Str("chatID", chatID).Msg("Dropped read receipt")
		}
	}
}

func (bb *blueBubbles) sendReadReceiptNow(ctx context.Context, chatID string, queueDeadline time.Time) error {
	if !queueDeadline.IsZero() && !time.Now().Before(queueDeadline) {
		bb.log.Warn().Str("chatID", chatID).Msg("Dropping expired read receipt before sending")
		return context.DeadlineExceeded
	}
	reqCtx, cancel := context.WithTimeout(ctx, bb.readReceiptTimeout)
	defer cancel()
	// Older servers answer with an empty body. Any other body (even "null")
	// must be an envelope reporting success.
	var body json.RawMessage
	err := bb.do(apiRequest{
		method:     http.MethodPost,
		path:       "/api/v1/chat/" + chatID + "/read",
		ctx:        reqCtx,
		unlocked:   true,
		maxBody:    maxReadReceiptResponseBytes,
		allowEmpty: true,
	}, &body)
	if err != nil || len(body) == 0 {
		return err
	}
	var res statusResponse
	if err := json.Unmarshal(body, &res); err != nil {
		err = bb.sanitizeError(fmt.Errorf("failed to decode read receipt response: %w", err))
		bb.log.Warn().Err(err).Str("chatID", chatID).Msg("Failure when marking a chat as read")
		return err
	}
	if res.Status != 200 {
		err = bb.statusError("mark chat as read", res.Status, res.Message)
		bb.log.Warn().Err(err).Str("chatID", chatID).Msg("Failure when marking a chat as read")
		return err
	}
	bb.log.Trace().Str("chatID", chatID).Msg("Marked a chat as Read")
	return nil
}
