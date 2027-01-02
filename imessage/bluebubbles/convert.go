package bluebubbles

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

func parseThreadOriginatorPart(part string) (int, error) {
	trimmed := strings.TrimSpace(part)
	if trimmed == "" {
		return 0, nil
	}
	parts := strings.Split(trimmed, ":")
	return strconv.Atoi(parts[0])
}

func isEmptyHiddenPluginPayload(attachment Attachment) bool {
	if !attachment.HideAttachment || attachment.totalBytesMissing || attachment.TotalBytes != 0 {
		return false
	}
	name := strings.ToLower(strings.TrimSpace(attachment.TransferName))
	uti := strings.ToLower(strings.TrimSpace(attachment.UTI))
	return strings.HasSuffix(name, ".pluginpayloadattachment") ||
		strings.Contains(uti, "pluginpayloadattachment")
}

// isSkippedAttachment reports whether attachment isn't bridged. It still takes
// a slot, which convertAttachments leaves nil.
func isSkippedAttachment(attachment Attachment) bool {
	return attachment.duplicate || isEmptyHiddenPluginPayload(attachment)
}

func countEffectiveAttachments(attachments []Attachment) int {
	n := 0
	for _, att := range attachments {
		if !isSkippedAttachment(att) {
			n++
		}
	}
	return n
}

// BlueBubbles item types: group changes arrive as messages with an item type.
const (
	itemTypeMessage = 0
	itemTypeMember  = 1
	itemTypeName    = 2
	itemTypeAvatar  = 3
)

// BlueBubbles group action types, which depend on the item type.
const (
	groupActionAddMember    = 0
	groupActionRemoveMember = 1
	groupActionSetAvatar    = 1
	groupActionRemoveAvatar = 2
)

// errNotBridged marks a message the bridge deliberately doesn't bridge.
var errNotBridged = errors.New("message isn't bridged")

// convertMode says how convertMessage treats an edited message.
type convertMode int

const (
	// asNew converts an edited message to Text, as for a message Matrix
	// hasn't seen yet.
	asNew convertMode = iota
	// asEdit converts an edited message to Edit, downloading only an
	// attachment that caption_in_message merges with the caption.
	asEdit
)

// isUnsend reports whether raw is retracted. Some macOS versions unsend by
// editing a message to empty content instead of setting date_retracted.
func isUnsend(raw Message) bool {
	return raw.DateRetracted != 0 || isEmptyEditedMessage(raw)
}

// isEmptyEditedMessage reports whether raw is an empty-content edit, which
// some macOS versions use for an unsend (date_retracted stays 0).
func isEmptyEditedMessage(raw Message) bool {
	return raw.DateEdited != 0 &&
		raw.DateRetracted == 0 &&
		raw.ItemType == itemTypeMessage &&
		raw.Text == "" &&
		raw.Subject == "" &&
		countEffectiveAttachments(raw.Attachments) == 0 &&
		raw.AssociatedMessageGUID == ""
}

// convertMessage converts raw into the kind of message it is. It returns
// errNotBridged for messages the bridge skips.
func (bb *blueBubbles) convertMessage(raw Message, mode convertMode) (imessage.Message, error) {
	// Checked before the header: the row's first chat may be the wrong one.
	if isBreadcrumbRow(raw) {
		return nil, fmt.Errorf("%w: Fitness breadcrumb row of %s", errNotBridged, raw.AssociatedMessageGUID)
	}
	header, err := bb.convertHeader(raw)
	if err != nil {
		return nil, err
	}
	if tapback := bb.convertTapback(raw, header); tapback != nil {
		return tapback, nil
	}
	switch raw.ItemType {
	case itemTypeMessage:
	case itemTypeMember:
		return convertMemberChange(raw, header)
	case itemTypeName:
		return &imessage.Rename{MessageHeader: header, NewName: raw.GroupTitle}, nil
	case itemTypeAvatar:
		return bb.convertAvatarChange(raw, header)
	default:
		return nil, fmt.Errorf("%w: unknown item type %d", errNotBridged, raw.ItemType)
	}
	raw.Attachments = collapseRCSDuplicate(raw)
	switch {
	case isUnsend(raw):
		return &imessage.Unsend{MessageHeader: header}, nil
	case mode == asEdit && raw.DateEdited != 0:
		download := countEffectiveAttachments(raw.Attachments) == 1 && bb.bridge.IsCaptionInMessage()
		return &imessage.Edit{
			MessageHeader:  header,
			MessageContent: bb.convertContent(raw, download),
			EditedAt:       raw.DateEdited,
		}, nil
	}
	text := &imessage.Text{
		MessageHeader:  header,
		MessageContent: bb.convertContent(raw, true),
		IsAudioMessage: raw.IsAudioMessage,
		EditedAt:       raw.DateEdited,
	}
	if raw.ThreadOriginatorGUID != "" {
		part, err := parseThreadOriginatorPart(raw.ThreadOriginatorPart)
		if err != nil {
			bb.log.Debug().Err(err).Str("threadOriginatorPart", raw.ThreadOriginatorPart).Msg("Unable to parse ThreadOriginatorPart")
		}
		text.ReplyTo = &imessage.PartRef{GUID: raw.ThreadOriginatorGUID, Part: part}
	}
	return text, nil
}

func (bb *blueBubbles) convertHeader(raw Message) (imessage.MessageHeader, error) {
	if len(raw.Chats) == 0 || raw.Chats[0].GUID == "" {
		return imessage.MessageHeader{}, fmt.Errorf("BlueBubbles message %s has no chat GUID", raw.GUID)
	}
	chatGUID := raw.Chats[0].GUID
	header := imessage.MessageHeader{
		GUID:     raw.GUID,
		ChatGUID: chatGUID,
		ThreadID: raw.Chats[0].GroupID,
		IsFromMe: raw.IsFromMe,
		IsRead:   raw.DateRead != 0,
		Service:  raw.Handle.Service,
		Time:     time.UnixMilli(raw.DateCreated),
	}
	// The handle is always the other person, so it's only the sender of
	// messages that aren't from me.
	if !raw.IsFromMe {
		header.Sender = imessage.Identifier{LocalID: raw.Handle.Address, Service: raw.Handle.Service}
	}
	if header.Service == "" {
		header.Service = imessage.ParseIdentifier(chatGUID).Service
	}
	bb.services.set(chatGUID, header.Service)
	return header, nil
}

// convertMemberChange converts a member change made by me; its handle is the
// member. Changes by others name the actor rather than the member, so they
// aren't bridged (participant events resync the member list instead).
func convertMemberChange(raw Message, header imessage.MessageHeader) (imessage.Message, error) {
	if !raw.IsFromMe || raw.Handle.Address == "" {
		return nil, fmt.Errorf("%w: member change without a known member", errNotBridged)
	}
	change := &imessage.MemberChange{
		MessageHeader: header,
		Member:        imessage.Identifier{LocalID: raw.Handle.Address, Service: raw.Handle.Service},
	}
	switch raw.GroupActionType {
	case groupActionAddMember:
		change.Action = imessage.MemberAdded
	case groupActionRemoveMember:
		change.Action = imessage.MemberRemoved
	default:
		return nil, fmt.Errorf("%w: unknown member action %d", errNotBridged, raw.GroupActionType)
	}
	return change, nil
}

func (bb *blueBubbles) convertAvatarChange(raw Message, header imessage.MessageHeader) (imessage.Message, error) {
	switch raw.GroupActionType {
	case groupActionRemoveAvatar:
		return &imessage.AvatarChange{MessageHeader: header}, nil
	case groupActionSetAvatar:
		if len(raw.Attachments) != 1 {
			return nil, fmt.Errorf("%w: avatar change with %d attachments", errNotBridged, len(raw.Attachments))
		}
		avatar := bb.convertAttachments(raw.Attachments, true)[0]
		if avatar == nil {
			return nil, fmt.Errorf("%w: avatar change without an avatar", errNotBridged)
		}
		return &imessage.AvatarChange{MessageHeader: header, Avatar: avatar}, nil
	}
	return nil, fmt.Errorf("%w: unknown avatar action %d", errNotBridged, raw.GroupActionType)
}

// convertContent converts the text, attachments and rich link of raw.
func (bb *blueBubbles) convertContent(raw Message, download bool) imessage.MessageContent {
	content := imessage.MessageContent{Body: bb.textWithBreadcrumb(raw), Subject: raw.Subject}
	var attachments []imessage.Attachment
	if parsed := parseRichLinkPayload(raw); parsed != nil {
		content.RichLink = parsed.richLink
		attachments = bb.convertRichLinkAttachments(raw.Attachments, parsed, download)
	} else {
		attachments = bb.convertAttachments(raw.Attachments, download)
	}
	// Rich-link processing above needs the original attachment indices. Only now
	// remove the nil slots of skipped and preview attachments (also when not
	// downloading, so edit attachment counts match delivery).
	attachments = slices.DeleteFunc(attachments, func(a imessage.Attachment) bool { return a == nil })
	if len(attachments) > 0 {
		content.Attachments = attachments
	}
	return content
}

// convertTapback returns the tapback (classic, or iOS 18 / macOS Sequoia
// custom emoji) raw carries, if any.
func (bb *blueBubbles) convertTapback(raw Message, header imessage.MessageHeader) *imessage.Tapback {
	if raw.AssociatedMessageGUID == "" || (raw.AssociatedMessageType == "" && raw.AssociatedMessageEmoji == "") {
		return nil
	}
	tbType, customEmoji := bb.convertBBTapbackToImessageTapback(string(raw.AssociatedMessageType), raw.AssociatedMessageEmoji)
	remove := tbType >= 3000 && tbType < 4000
	if remove {
		tbType -= imessage.TapbackRemoveOffset
	}
	if tbType == 0 || (tbType == imessage.TapbackCustomEmoji && customEmoji == "" && !remove) {
		return nil
	}
	target, err := imessage.ParseTapbackTarget(raw.AssociatedMessageGUID)
	switch {
	case errors.Is(err, imessage.ErrUnknownTapbackTargetType):
		// An unprefixed target is the GUID of the whole message.
		target = imessage.PartRef{GUID: raw.AssociatedMessageGUID}
	case err != nil:
		bb.log.Debug().Err(err).Str("associatedMessageGuid", raw.AssociatedMessageGUID).Msg("Failed to parse tapback target GUID")
		return nil
	}
	return &imessage.Tapback{
		MessageHeader: header,
		Target:        target,
		Type:          tbType,
		CustomEmoji:   customEmoji,
		Remove:        remove,
	}
}

// convertAttachments keeps each attachment at its source part index, even when
// its download fails, so surviving parts don't shift and attachment-only
// messages aren't mistaken for retractions. Skipped attachments leave a nil slot.
func (bb *blueBubbles) convertAttachments(bbAttachments []Attachment, download bool) []imessage.Attachment {
	out := make([]imessage.Attachment, len(bbAttachments))
	for i := range bbAttachments {
		out[i] = bb.convertAttachment(&bbAttachments[i], download)
	}
	return out
}

// convertAttachment returns nil if bbAttachment is skipped.
func (bb *blueBubbles) convertAttachment(bbAttachment *Attachment, download bool) imessage.Attachment {
	if isSkippedAttachment(*bbAttachment) {
		return nil
	}
	if !download {
		return &imessage.AttachmentStub{FileName: bbAttachment.TransferName, MimeType: bbAttachment.MimeType}
	}
	if err := bb.context().Err(); err != nil {
		// Stopping: every further download would fail and log it.
		return &imessage.FailedDownload{FileName: bbAttachment.TransferName, Err: err.Error()}
	}
	downloaded, err := fetchWithAlternate(bb, bbAttachment, bb.downloadAttachment)
	if err != nil {
		return &imessage.FailedDownload{FileName: bbAttachment.TransferName, Err: err.Error()}
	}
	return downloaded
}

// fetchWithAlternate fetches bbAttachment, or its alternate if that fails. It
// logs the failure if both do.
func fetchWithAlternate[T any](bb *blueBubbles, bbAttachment *Attachment, fetch func(guid string, metadata *Attachment) (T, error)) (T, error) {
	fetched, err := fetch(bbAttachment.GUID, bbAttachment)
	if alternate := bbAttachment.alternate; err != nil && alternate != nil && bb.context().Err() == nil {
		bb.log.Warn().Err(err).Str("attachmentGUID", bbAttachment.GUID).Str("alternateGUID", alternate.GUID).
			Msg("Failed to download attachment, trying its other copy")
		// If this fails too, the first error is the one to report.
		if other, altErr := fetch(alternate.GUID, alternate); altErr == nil {
			return other, nil
		}
	}
	if errors.Is(err, errPreviewAttachmentTooLarge) {
		// The size cap is intentional, not a failure.
		bb.log.Warn().Err(err).Str("attachmentGUID", bbAttachment.GUID).Msg("Skipping oversized rich link preview attachment")
	} else if err != nil {
		bb.log.Err(err).Str("attachmentGUID", bbAttachment.GUID).Msg("Failed to download attachment")
	}
	return fetched, err
}

func (bb *blueBubbles) convertBBTapbackToImessageTapback(associatedMessageType, associatedMessageEmoji string) (tbType imessage.TapbackType, customEmoji string) {
	trimmed := strings.TrimSpace(associatedMessageType)
	raw := strings.ToLower(trimmed)

	// Numeric associated message types (2000-2006 add, 3000-3006 remove)
	if n, err := strconv.Atoi(raw); err == nil {
		if (n >= 2000 && n <= 2006) || (n >= 3000 && n <= 3006) {
			tbType = imessage.TapbackType(n)
			if n == int(imessage.TapbackCustomEmoji) || n == int(imessage.TapbackCustomEmoji+imessage.TapbackRemoveOffset) {
				customEmoji = associatedMessageEmoji
			}
			return tbType, customEmoji
		}
		return 0, ""
	}

	remove := strings.HasPrefix(raw, "-")
	name := strings.TrimPrefix(raw, "-")

	switch name {
	case "love", "loved":
		tbType = imessage.TapbackLove
	case "dislike", "disliked":
		tbType = imessage.TapbackDislike
	case "like", "liked":
		tbType = imessage.TapbackLike
	case "laugh", "laughed":
		tbType = imessage.TapbackLaugh
	case "emphasize", "emphasized", "emphasis":
		tbType = imessage.TapbackEmphasis
	case "question", "questioned":
		tbType = imessage.TapbackQuestion
	case "emoji":
		tbType = imessage.TapbackCustomEmoji
		customEmoji = associatedMessageEmoji
	default:
		if associatedMessageEmoji != "" {
			tbType = imessage.TapbackCustomEmoji
			customEmoji = associatedMessageEmoji
		} else {
			// Some BlueBubbles builds send the Unicode emoji directly in
			// associatedMessageType (e.g. "🔥" or "-🔥").
			direct := strings.TrimPrefix(trimmed, "-")
			if !imessage.IsValidCustomEmoji(direct) {
				return 0, ""
			}
			tbType = imessage.TapbackCustomEmoji
			customEmoji = direct
		}
	}

	if remove {
		tbType += imessage.TapbackRemoveOffset
	}
	return tbType, customEmoji
}

func (bb *blueBubbles) convertBBChatToiMessageChat(bbChat Chat) *imessage.ChatInfo {
	members := make([]string, len(bbChat.Participants))
	for i, participant := range bbChat.Participants {
		members[i] = participant.Address
	}

	parsed := imessage.ParseIdentifier(bbChat.GUID)
	service := parsed.Service
	// A breadcrumb row carries one handle's service but is linked to the
	// chats of every service, so it says nothing about this chat's.
	if lm := bbChat.LastMessage; lm != nil && !isBreadcrumbRow(*lm) && lm.Handle.Service != "" && lm.Handle.Service != "any" {
		service = lm.Handle.Service
	} else if service == "any" {
		service = ""
	}
	bb.services.set(bbChat.GUID, service)

	return &imessage.ChatInfo{
		Identifier:  parsed,
		DisplayName: bbChat.DisplayName,
		Members:     members,
		ThreadID:    bbChat.GroupID,
		Service:     service,
	}
}

// downloadAttachment saves attachment guid to a temp file. metadata is the
// attachment as listed on its message, if known; see attachmentInfo.
func (bb *blueBubbles) downloadAttachment(guid string, metadata *Attachment) (*imessage.LocalFile, error) {
	info, err := bb.attachmentInfo(guid, metadata)
	if err != nil {
		return nil, err
	}
	return bb.downloadAttachmentData(guid, metadata, info)
}

// attachmentInfo looks up attachment guid. metadata, if known, improves the
// log when that fails, and gets the image size from the info if it has none
// (history listings don't load it).
func (bb *blueBubbles) attachmentInfo(guid string, metadata *Attachment) (*Attachment, error) {
	// Like the download, this skips bbRequestLock: incoming messages mustn't
	// wait behind a slow send.
	info, err := call[Attachment](bb, apiRequest{method: http.MethodGet, path: "/api/v1/attachment/" + guid, unlocked: true, quiet: true})
	if err != nil {
		return nil, bb.downloadFailed(guid, metadata, nil, err, "Failed to get attachment from BlueBubbles")
	}
	if metadata != nil && (metadata.Width == 0 || metadata.Height == 0) {
		metadata.Width, metadata.Height = info.Data.Width, info.Data.Height
	}
	return &info.Data, nil
}

// openAttachmentData starts downloading attachment guid. The caller must close
// the returned body.
func (bb *blueBubbles) openAttachmentData(guid string, metadata, info *Attachment) (io.ReadCloser, error) {
	// By default BlueBubbles (1.9.10+, with the Private API) asks iCloud for a
	// file that isn't on disk and waits up to 10 minutes for it. force=false
	// makes it answer at once; versions before 1.9.2 ignore the parameter.
	var query map[string]string
	if metadata != nil && metadata.onlyIfOnMac {
		query = map[string]string{"force": "false"}
	}
	// The download skips bbRequestLock: a large file mustn't hold up sends.
	resp, err := bb.open(apiRequest{
		method:   http.MethodGet,
		path:     "/api/v1/attachment/" + guid + "/download",
		query:    query,
		client:   clientMedia,
		unlocked: true,
		quiet:    true,
	})
	if err != nil {
		return nil, bb.downloadFailed(guid, metadata, info, err, "BlueBubbles attachment download failed")
	}
	return resp.Body, nil
}

// downloadAttachmentData downloads attachment guid to a temp file. info, when
// known, supplies its file name and MIME type.
func (bb *blueBubbles) downloadAttachmentData(guid string, metadata, info *Attachment) (*imessage.LocalFile, error) {
	body, err := bb.openAttachmentData(guid, metadata, info)
	if err != nil {
		return nil, err
	}
	defer body.Close()

	tempFile, err := os.CreateTemp("", "bb-attachment-*")
	if err != nil {
		bb.log.Error().Err(err).Str("guid", guid).Msg("Error creating temp file")
		return nil, err
	}
	_, copyErr := io.Copy(tempFile, body)
	closeErr := tempFile.Close()
	if copyErr != nil || closeErr != nil {
		bb.removeTempFile(tempFile.Name())
	}
	if copyErr != nil {
		return nil, bb.downloadFailed(guid, metadata, info, copyErr, "Error copying response body to temp file")
	}
	if closeErr != nil {
		bb.log.Error().Err(closeErr).Str("guid", guid).Msg("Error closing temp file")
		return nil, closeErr
	}
	file := &imessage.LocalFile{Path: tempFile.Name()}
	if info != nil {
		file.FileName, file.MimeType = info.TransferName, info.MimeType
	}
	return file, nil
}

// downloadFailed sanitizes err and logs it. A timeout or transfer state 0
// usually means the file is in iCloud and not downloaded to the Mac, so those
// get a warning that says so instead of an error.
func (bb *blueBubbles) downloadFailed(guid string, metadata, info *Attachment, err error, msg string) error {
	err = bb.sanitizeError(err)
	var fileName string
	transferState, stateKnown := 0, false
	if info != nil {
		fileName, transferState, stateKnown = info.TransferName, info.TransferState, true
	}
	if metadata != nil {
		if fileName == "" {
			fileName = metadata.TransferName
		}
		if !stateKnown {
			transferState, stateKnown = metadata.TransferState, true
		}
	}
	timedOut := isTimeoutError(err)
	if !timedOut && (!stateKnown || transferState != 0) {
		bb.log.Error().Err(err).Str("guid", guid).Msg(msg)
		return err
	}
	warnMsg := "Attachment download failed; file may be iCloud-only and not downloaded locally"
	if timedOut {
		warnMsg = "Attachment download timed out; file may be iCloud-only or not downloaded locally"
	}
	bb.log.Warn().Err(err).Str("attachmentGUID", guid).Str("fileName", fileName).Int("transferState", transferState).Msg(warnMsg)
	return err
}
