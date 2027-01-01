package bluebubbles

import (
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

// maxQueryPage is the largest page BlueBubbles serves for message and chat queries.
const maxQueryPage = 1000

// MaxInitialBackfillLimit is the most messages an initial backfill fetches,
// because it only asks for one page.
const MaxInitialBackfillLimit = maxQueryPage

// queryChatMessages fetches query's page of messages and, when paginate is
// set, every later page too.
func (bb *blueBubbles) queryChatMessages(query MessageQueryRequest, paginate bool) ([]Message, error) {
	var all []Message
	chatRoute := false
	for {
		bb.log.Debug().Interface("query", query).Bool("chatRoute", chatRoute).Msg("Querying chat messages")
		res, err := bb.queryMessagePage(query, chatRoute)
		if !chatRoute && chatNotFound(res, err) {
			// The query route only finds chats with participant rows
			// (chat_handle_join). The chat route finds the rest, but converts
			// every listed attachment.
			bb.log.Debug().Str("chatGUID", query.ChatGUID).Msg("Message query didn't find the chat, retrying with the chat's message route")
			chatRoute = true
			res, err = bb.queryMessagePage(query, chatRoute)
		}
		if err != nil {
			return nil, err
		}
		all = append(all, res.Data...)

		page := res.Metadata
		next := page.Offset + page.Limit
		if !paginate || len(res.Data) == 0 || page.Limit <= 0 || next >= page.Total {
			return all, nil
		}
		limit := int64(maxQueryPage)
		if query.Max > 0 {
			limit = min(int64(query.Max), maxQueryPage)
		}
		query.Offset = int(next)
		query.Limit = int(min(limit, page.Total-next))
	}
}

// chatNotFound reports whether a message query failed to find its chat.
// BlueBubbles 1.9.12 means to answer that with an empty success saying "No
// chat found", but never sends it, so Koa answers 404. The success is
// accepted too, in case a release sends it; its message tells it apart
// from an empty chat.
func chatNotFound(res apiResponse[[]Message], err error) bool {
	var statusErr *HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode == http.StatusNotFound
	}
	return err == nil && len(res.Data) == 0 && strings.HasPrefix(res.Message, "No chat found")
}

// queryMessagePage fetches one page of query, from POST /api/v1/message/query
// or, with chatRoute, from GET /api/v1/chat/:guid/message.
func (bb *blueBubbles) queryMessagePage(query MessageQueryRequest, chatRoute bool) (apiResponse[[]Message], error) {
	if !chatRoute {
		// Quiet: a 404 falls back to the chat route, and callers log other errors.
		return call[[]Message](bb, apiRequest{method: http.MethodPost, path: "/api/v1/message/query", body: query, quiet: true})
	}
	params := map[string]string{
		"limit":  strconv.Itoa(query.Limit),
		"offset": strconv.Itoa(query.Offset),
		"sort":   string(query.Sort),
	}
	if query.Before != nil {
		params["before"] = strconv.FormatInt(*query.Before, 10)
	}
	if query.After != nil {
		params["after"] = strconv.FormatInt(*query.After, 10)
	}
	if len(query.With) > 0 {
		with := make([]string, len(query.With))
		for i, w := range query.With {
			with[i] = string(w)
			if w != MessageQueryWithChat && w != MessageQueryWithAttachment {
				// The chat route's names for message fields have a "message." prefix.
				with[i] = "message." + with[i]
			}
		}
		params["with"] = strings.Join(with, ",")
	}
	return call[[]Message](bb, apiRequest{
		method: http.MethodGet,
		path:   "/api/v1/chat/" + query.ChatGUID + "/message",
		query:  params,
	})
}

// historyQueryWith is the related data needed to bridge history. The handle
// is always included. attributedBody carries Fitness reply breadcrumbs, and
// which attachments a message shows. messageSummaryInfo is left out:
// BlueBubbles fills in text from it either way, and the bridge doesn't read it.
func historyQueryWith() []MessageQueryWith {
	return []MessageQueryWith{
		MessageQueryWithChat,
		MessageQueryWithAttachment,
		MessageQueryWithPayloadData,
		MessageQueryWithAttributedBody,
	}
}

// chatLastMessageGUID fetches the GUID of chatID's newest message ("" if it
// has none). It asks GET /api/v1/chat/:guid for only the last message:
// BlueBubbles then skips the participant join (so it also finds chats
// without participant rows) and loads one message without attachments or a
// count. A one-message query would count the whole chat's history.
func (bb *blueBubbles) chatLastMessageGUID(chatID string) (string, error) {
	// The chat GUID isn't URL-encoded: BlueBubbles sometimes answers 404 when it is.
	res, err := call[*Chat](bb, apiRequest{
		method: http.MethodGet,
		path:   "/api/v1/chat/" + chatID,
		query:  map[string]string{"with": "lastMessage"},
		// Unlocked: called from wsLoop on read-status events, so a slow send
		// mustn't stall the WebSocket reader.
		unlocked: true,
		// Quiet: the caller logs failures with the chat.
		quiet: true,
	})
	if err != nil || res.Data == nil || res.Data.LastMessage == nil {
		return "", err
	}
	if lm := res.Data.LastMessage; isBreadcrumbRow(*lm) && lm.AssociatedMessageGUID != "" {
		// The breadcrumb row isn't bridged; its reply is the newest message
		// that is.
		return breadcrumbReplyGUID(*lm), nil
	}
	return res.Data.LastMessage.GUID, nil
}

// preferQueriedChat returns raw with the chat it was queried in as its
// first chat, which convertHeader routes by. BlueBubbles doesn't document
// the order of a message's chats, and a message can be linked to several
// (such as SMS and iMessage chats with the same person). The whole matching
// entry is used, so the chat GUID and group ID agree. If queried isn't
// listed, the first chat is kept; if none is, queried is used.
//
// A message listed in several chats is logged, so cross-portal duplicates
// can be found if they occur. Fitness breadcrumb rows aren't: they are
// linked to every chat with the handle and aren't bridged.
func (bb *blueBubbles) preferQueriedChat(raw Message, queried Chat) Message {
	if len(raw.Chats) == 0 {
		raw.Chats = []Chat{{GUID: queried.GUID, GroupID: queried.GroupID}}
		return raw
	}
	i := max(slices.IndexFunc(raw.Chats, func(c Chat) bool { return c.GUID == queried.GUID }), 0)
	if len(raw.Chats) > 1 && !isBreadcrumbRow(raw) {
		listed := make([]string, len(raw.Chats))
		for j, c := range raw.Chats {
			listed[j] = c.GUID
		}
		bb.log.Debug().Str("guid", raw.GUID).Strs("listedChats", listed).Str("queriedChat", queried.GUID).
			Str("chosenChat", raw.Chats[i].GUID).Msg("Message is linked to several chats")
	}
	if i > 0 {
		// A new slice: raw.Chats may be shared with the caller's copy.
		chats := make([]Chat, 0, len(raw.Chats))
		chats = append(chats, raw.Chats[i])
		chats = append(chats, raw.Chats[:i]...)
		raw.Chats = append(chats, raw.Chats[i+1:]...)
	}
	return raw
}

// convertChatQueryMessages converts newest-first query results to oldest-first
// messages. It returns no messages if the connector stops meanwhile, since that
// cancels the attachment downloads.
func (bb *blueBubbles) convertChatQueryMessages(chatID string, messages []Message) ([]imessage.Message, error) {
	resp := make([]imessage.Message, 0, len(messages))
	for _, msg := range messages {
		msg = bb.preferQueriedChat(msg, Chat{GUID: chatID})
		if time.Since(time.UnixMilli(msg.DateCreated)) > 24*time.Hour {
			// Each wait would hold up the whole backfill, and unlike a new
			// message's files, these are no longer about to arrive.
			for i := range msg.Attachments {
				msg.Attachments[i].onlyIfOnMac = true
			}
		}
		converted, err := bb.convertMessage(msg, asNew)
		if ctxErr := bb.context().Err(); ctxErr != nil {
			for _, done := range append(resp, converted) {
				imessage.RemoveTempFiles(done)
			}
			return nil, ctxErr
		}
		if errors.Is(err, errNotBridged) {
			bb.log.Debug().Err(err).Str("guid", msg.GUID).Msg("Not bridging message")
			continue
		} else if err != nil {
			bb.log.Warn().Err(err).Str("guid", msg.GUID).Msg("Failed to convert message from BlueBubbles format to Matrix format")
			continue
		}
		resp = append(resp, converted)
	}
	slices.Reverse(resp)
	return resp, nil
}

func (bb *blueBubbles) GetMessagesSinceDate(chatID string, minDate time.Time) ([]imessage.Message, error) {
	after := minDate.UnixMilli()
	messages, err := bb.queryChatMessages(MessageQueryRequest{
		ChatGUID: chatID,
		Limit:    100,
		With:     historyQueryWith(),
		After:    &after,
		Sort:     MessageQuerySortDesc,
	}, true)
	if err != nil {
		return nil, err
	}
	return bb.convertChatQueryMessages(chatID, messages)
}

func (bb *blueBubbles) GetMessagesWithLimit(chatID string, limit int) ([]imessage.Message, error) {
	messages, err := bb.queryChatMessages(MessageQueryRequest{
		ChatGUID: chatID,
		Limit:    min(limit, MaxInitialBackfillLimit),
		Max:      limit,
		With:     historyQueryWith(),
		Sort:     MessageQuerySortDesc,
	}, false)
	if err != nil {
		return nil, err
	}
	return bb.convertChatQueryMessages(chatID, messages)
}

func (bb *blueBubbles) GetMessagesBefore(chatID string, msg *imessage.MessageHeader, limit int) ([]imessage.Message, error) {
	// BlueBubbles' "before" is inclusive, but compares chat.db's nanoseconds to
	// this whole millisecond. Subtracting 1 would lose messages from the last
	// fraction of the millisecond before.
	before := msg.Time.UnixMilli()
	messages, err := bb.queryChatMessages(MessageQueryRequest{
		ChatGUID: chatID,
		Limit:    min(limit, MaxInitialBackfillLimit),
		Max:      limit,
		With:     historyQueryWith(),
		Before:   &before,
		Sort:     MessageQuerySortDesc,
	}, false)
	if err != nil {
		return nil, err
	}
	// Drop msg itself before its attachments are downloaded. Others from the
	// same millisecond are taken to be newer: a newer one that was kept would
	// be bridged without a notification, and an older one is very unlikely.
	messages = slices.DeleteFunc(messages, func(raw Message) bool {
		return raw.DateCreated >= before || raw.GUID == msg.GUID
	})
	return bb.convertChatQueryMessages(chatID, messages)
}

// getMessageWith is the related data getMessage asks GET
// /api/v1/message/:guid for, by that route's names.
const getMessageWith = "chats,attachment,payloadData,attributedBody"

// getMessage fetches one message with the related data needed to bridge it.
// It queries POST /api/v1/message/query, which unlike GET
// /api/v1/message/:guid doesn't convert attachments. It falls back to the GET
// route if the query fails or finds nothing: the query inner-joins the
// message's chats, so it misses a message whose chat link is gone.
func (bb *blueBubbles) getMessage(guid string) (*Message, error) {
	res, err := call[[]Message](bb, apiRequest{
		method: http.MethodPost,
		path:   "/api/v1/message/query",
		body: MessageQueryRequest{
			// No chatGuid: it would 404 on chats without participant rows.
			Limit: 1,
			With:  historyQueryWith(),
			Sort:  MessageQuerySortDesc,
			Where: []MessageQueryWhere{{Statement: "message.guid = :guid", Args: map[string]any{"guid": guid}}},
		},
		// Quiet: failures fall back to the GET route, which logs its own.
		quiet: true,
	})
	if err == nil && len(res.Data) > 0 {
		return &res.Data[0], nil
	}
	bb.log.Debug().Err(err).Str("guid", guid).Msg("Message query didn't find the message, retrying with the message route")
	one, err := call[Message](bb, apiRequest{
		method: http.MethodGet,
		path:   "/api/v1/message/" + guid,
		query:  map[string]string{"with": getMessageWith},
	})
	if err != nil {
		return nil, err
	}
	return &one.Data, nil
}

// queryChats lists chats newest-activity first. With stopBeforeCreatedMs set,
// it stops paginating after a page ending in a chat whose last message is
// older than that.
func (bb *blueBubbles) queryChats(stopBeforeCreatedMs int64) ([]Chat, error) {
	query := ChatQueryRequest{
		Limit: maxQueryPage,
		With:  []ChatQueryWith{ChatQueryWithLastMessage, ChatQueryWithSMS},
		Sort:  QuerySortLastMessage,
	}
	var all []Chat
	for {
		bb.log.Debug().Interface("query", query).Msg("Querying chats")
		res, err := call[[]Chat](bb, apiRequest{method: http.MethodPost, path: "/api/v1/chat/query", body: query})
		if err != nil {
			return nil, err
		}
		all = append(all, res.Data...)
		if len(res.Data) == 0 || res.Metadata.Limit <= 0 {
			return all, nil
		}
		last := res.Data[len(res.Data)-1].LastMessage
		if stopBeforeCreatedMs > 0 && (last == nil || last.DateCreated < stopBeforeCreatedMs) {
			return all, nil
		}
		next := res.Metadata.Offset + res.Metadata.Limit
		if next >= res.Metadata.Total {
			return all, nil
		}
		query.Offset, query.Limit = next, res.Metadata.Limit
	}
}

func (bb *blueBubbles) GetChatsWithMessagesAfter(minDate time.Time) ([]imessage.ChatIdentifier, error) {
	chats, err := bb.queryChats(minDate.UnixMilli())
	if err != nil {
		return nil, err
	}
	var resp []imessage.ChatIdentifier
	for _, chat := range chats {
		if chat.LastMessage == nil || chat.LastMessage.DateCreated/1000 < minDate.Unix() {
			continue
		}
		// A Fitness breadcrumb row is linked to the chats of every service
		// with the handle, so it is the last message of chats that may hold
		// nothing else. Sync them only if something else is recent enough.
		if isBreadcrumbRow(*chat.LastMessage) && !bb.hasMessagesBesidesBreadcrumbs(chat.GUID, minDate) {
			bb.log.Debug().Str("chatGUID", chat.GUID).Msg("Skipping chat whose recent messages are only Fitness breadcrumb rows")
			continue
		}
		resp = append(resp, imessage.ChatIdentifier{ChatGUID: chat.GUID, ThreadID: chat.GroupID})
	}
	return resp, nil
}

// breadcrumbScanLimit is the size of the first page
// hasMessagesBesidesBreadcrumbs fetches. A chat's newest message besides
// breadcrumb rows is nearly always on it; later pages are full size.
const breadcrumbScanLimit = 25

// breadcrumbScanMaxPages bounds hasMessagesBesidesBreadcrumbs, in case a
// server ignores the offset and keeps answering with full pages.
const breadcrumbScanMaxPages = 20

// hasMessagesBesidesBreadcrumbs reports whether chatID has a message other
// than a Fitness breadcrumb row since minDate. It pages through the messages
// since minDate, newest first, until it finds one or runs out. It reports
// true if it can't tell (a failed query, or breadcrumbScanMaxPages pages of
// breadcrumb rows), so a chat is never skipped without knowing.
func (bb *blueBubbles) hasMessagesBesidesBreadcrumbs(chatID string, minDate time.Time) bool {
	after := minDate.UnixMilli()
	query := MessageQueryRequest{
		ChatGUID: chatID,
		Limit:    breadcrumbScanLimit,
		With:     []MessageQueryWith{},
		After:    &after,
		Sort:     MessageQuerySortDesc,
	}
	for range breadcrumbScanMaxPages {
		messages, err := bb.queryChatMessages(query, false)
		if err != nil {
			bb.log.Warn().Err(err).Str("chatGUID", chatID).Msg("Failed to check whether a chat has messages besides Fitness breadcrumb rows")
			return true
		}
		if slices.ContainsFunc(messages, func(m Message) bool { return !isBreadcrumbRow(m) }) {
			return true
		}
		if len(messages) < query.Limit {
			return false
		}
		query.Offset += len(messages)
		query.Limit = maxQueryPage
	}
	bb.log.Warn().Str("chatGUID", chatID).Msg("Gave up checking whether a chat has messages besides Fitness breadcrumb rows")
	return true
}
