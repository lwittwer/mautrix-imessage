package bluebubbles

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode"

	"go.mau.fi/mautrix-imessage/imessage"
)

// requirePrivateAPI returns errors.ErrUnsupported when the BlueBubbles Private
// API (needed for everything but plain sends) is off.
func (bb *blueBubbles) requirePrivateAPI(action string) error {
	if bb.usingPrivateAPI.Load() {
		return nil
	}
	bb.log.Warn().Str("action", action).Msg("The private-api isn't enabled in BlueBubbles")
	return errors.ErrUnsupported
}

// sendMethod picks how BlueBubbles sends a message: through the Private API
// when it's on, else through AppleScript.
func sendMethod(privateAPI bool) string {
	if privateAPI {
		return "private-api"
	}
	return "apple-script"
}

func tempGUID() string {
	const letters = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	b := make([]byte, 8)
	for i := range b {
		b[i] = letters[rand.Intn(len(letters))]
	}
	return "temp-" + string(b)
}

// postSend sends a request that creates or changes a message and returns the
// message BlueBubbles reports.
func (bb *blueBubbles) postSend(action string, r apiRequest) (Message, error) {
	r.method = http.MethodPost
	r.send = true
	if r.client == clientDefault {
		r.client = clientSend
	}
	res, err := call[Message](bb, r)
	if err != nil {
		return Message{}, err
	}
	if res.Status != 200 {
		err = bb.statusError(action, res.Status, res.Message)
		bb.log.Error().Err(err).Str("action", action).Msg("BlueBubbles rejected the request")
		return Message{}, err
	}
	return res.Data, nil
}

func buildSendResponse(chatID string, msg Message) *imessage.SendResponse {
	service := msg.Handle.Service
	if service == "" {
		service = imessage.ParseIdentifier(chatID).Service
	}
	respChatGUID := chatID
	if len(msg.Chats) > 0 && msg.Chats[0].GUID != "" {
		respChatGUID = msg.Chats[0].GUID
	}
	return &imessage.SendResponse{
		GUID:     msg.GUID,
		Service:  service,
		ChatGUID: respChatGUID,
		Time:     time.UnixMilli(msg.DateCreated),
	}
}

func (bb *blueBubbles) SendMessage(chatID, text string, replyTo string, replyToPart int) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("replyTo", replyTo).Int("replyToPart", replyToPart).Msg("SendMessage")

	privateAPI := bb.usingPrivateAPI.Load()
	request := SendTextRequest{
		ChatGUID: chatID,
		Method:   sendMethod(privateAPI),
		Message:  text,
		TempGUID: tempGUID(),
		DDScan:   privateAPI && textContainsURL(text),
	}
	if replyTo != "" {
		request.SelectedMessageGUID = replyTo
		request.PartIndex = replyToPart
	}
	msg, err := bb.postSend("send message", apiRequest{path: "/api/v1/message/text", body: request})
	if err != nil {
		return nil, err
	}
	return buildSendResponse(chatID, msg), nil
}

func (bb *blueBubbles) UnsendMessage(chatID, targetGUID string, targetPart int, wholeMessage bool) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("targetGUID", targetGUID).Int("targetPart", targetPart).Msg("UnsendMessage")
	if err := bb.requirePrivateAPI("unsend"); err != nil {
		return nil, err
	}
	if targetGUID == "" {
		return nil, errors.New("unsend target GUID is empty")
	}

	// Only unsending the whole message echoes as an unsend (a retraction, or
	// an empty edit on some macOS versions). After a part unsend the message
	// remains, and a later unsend of it from iMessage must be bridged, so
	// nothing is suppressed.
	if wholeMessage {
		// Expect the echo before the POST: it can arrive before the response.
		bb.echoes.expect("unsend:"+targetGUID, "")
	}
	msg, err := bb.postSend("unsend message", apiRequest{
		path: "/api/v1/message/" + targetGUID + "/unsend",
		body: UnsendMessage{PartIndex: targetPart},
	})
	if wholeMessage {
		if err == nil {
			// Record before forgetting, so no echo slips between the two.
			// The record suppresses every later echo, even after a restart.
			bb.noteOwnUnsend(targetGUID)
		}
		bb.echoes.forget("unsend:"+targetGUID, "")
	}
	if err != nil {
		return nil, err
	}
	return buildSendResponse(chatID, msg), nil
}

func (bb *blueBubbles) EditMessage(chatID string, targetGUID string, newText string, targetPart int) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("targetGUID", targetGUID).Int("targetPart", targetPart).Msg("EditMessage")
	if err := bb.requirePrivateAPI("edit"); err != nil {
		return nil, err
	}
	if targetGUID == "" {
		return nil, errors.New("edit target GUID is empty")
	}

	// Expect the echo before the POST: BlueBubbles's updated-message event can
	// arrive before the HTTP response, and the response may omit dateEdited.
	bb.echoes.expect("edit:"+targetGUID, newText)
	msg, err := bb.postSend("edit message", apiRequest{
		path: "/api/v1/message/" + targetGUID + "/edit",
		body: EditMessage{
			EditedMessage:                 newText,
			BackwardsCompatibilityMessage: "Edited to \"" + newText + "\"",
			PartIndex:                     targetPart,
		},
	})
	if err != nil {
		bb.echoes.forget("edit:"+targetGUID, newText)
		return nil, err
	}

	// Record the edit so its echo doesn't come back as a duplicate m.replace.
	if msg.DateEdited != 0 {
		bb.noteOwnEdit(targetGUID, msg.DateEdited)
		bb.echoes.forget("edit:"+targetGUID, newText)
	}
	return buildSendResponse(chatID, msg), nil
}

func (bb *blueBubbles) SendFile(chatID, text, filename string, pathOnDisk string, replyTo string, replyToPart int, _ string, voiceMemo bool) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("filename", filename).Str("replyTo", replyTo).Int("replyToPart", replyToPart).Bool("voiceMemo", voiceMemo).Msg("SendFile")

	file, err := os.Open(pathOnDisk) //nolint:gosec // G304: pathOnDisk is the bridge's own temp file
	if err != nil {
		return nil, err
	}
	defer func() {
		if err := file.Close(); err != nil {
			bb.log.Warn().Err(err).Msg("Failed to close attachment after sending")
		}
	}()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if filename == "" {
		filename = filepath.Base(pathOnDisk)
	}
	if filename == "" || filename == "." || filename == "/" {
		filename = "attachment"
	}

	// Snapshot Private API mode once so method, subject, and fallback caption stay consistent.
	privateAPI := bb.usingPrivateAPI.Load()
	fields := map[string]string{
		"chatGuid":       chatID,
		"tempGuid":       tempGUID(),
		"name":           filename,
		"method":         sendMethod(privateAPI),
		"isAudioMessage": strconv.FormatBool(voiceMemo),
	}
	if replyTo != "" {
		fields["selectedMessageGuid"] = replyTo
		fields["partIndex"] = strconv.Itoa(replyToPart)
	}
	if privateAPI && text != "" {
		fields["subject"] = text
	}
	msg, err := bb.postSend("send attachment", apiRequest{
		path:   "/api/v1/message/attachment",
		client: clientMedia,
		body:   form{fields: fields, fileKey: "attachment", fileName: filename, file: file, fileSize: info.Size()},
	})
	if err != nil {
		return nil, err
	}

	// AppleScript can't send a caption with the file, so send it as a second message.
	if !privateAPI && text != "" {
		if _, err := bb.SendMessage(chatID, text, replyTo, replyToPart); err != nil {
			bb.log.Warn().Err(err).Str("chatID", chatID).Msg("Failed to send caption text after attachment")
		}
	}
	return buildSendResponse(chatID, msg), nil
}

func (bb *blueBubbles) sendReaction(chatID, targetGUID string, targetPart int, reaction string, remove bool) (*imessage.SendResponse, error) {
	if err := bb.requirePrivateAPI("tapback"); err != nil {
		return nil, err
	}
	if reaction == "" {
		return nil, errors.New("empty tapback reaction")
	}
	if remove && !strings.HasPrefix(reaction, "-") {
		reaction = "-" + reaction
	}
	msg, err := bb.postSend("send reaction", apiRequest{
		path: "/api/v1/message/react",
		body: SendReactionRequest{
			ChatGUID:            chatID,
			SelectedMessageGUID: targetGUID,
			PartIndex:           targetPart,
			Reaction:            reaction,
		},
	})
	if err != nil {
		return nil, err
	}
	return buildSendResponse(chatID, msg), nil
}

func (bb *blueBubbles) SendTapback(chatID, targetGUID string, targetPart int, tapback imessage.TapbackType, remove bool) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("targetGUID", targetGUID).Int("targetPart", targetPart).Interface("tapback", tapback).Bool("remove", remove).Msg("SendTapback")
	return bb.sendReaction(chatID, targetGUID, targetPart, tapback.Name(), remove)
}

func (bb *blueBubbles) SendCustomEmojiTapback(chatID, targetGUID string, targetPart int, emoji string, remove bool) (*imessage.SendResponse, error) {
	bb.log.Trace().Str("chatID", chatID).Str("targetGUID", targetGUID).Int("targetPart", targetPart).Str("emoji", emoji).Bool("remove", remove).Msg("SendCustomEmojiTapback")
	if !bb.customEmojiTapbacksConfigured() {
		return nil, fmt.Errorf("%w: BlueBubbles server /api/v1/message/react does not support custom emoji reactions", errors.ErrUnsupported)
	}
	if !imessage.IsValidCustomEmoji(emoji) {
		return nil, fmt.Errorf("invalid custom emoji reaction %q", emoji)
	}
	return bb.sendReaction(chatID, targetGUID, targetPart, emoji, remove)
}

func (bb *blueBubbles) SendTypingNotification(chatID string, typing bool) error {
	bb.log.Trace().Str("chatID", chatID).Bool("typing", typing).Msg("SendTypingNotification")
	if err := bb.requirePrivateAPI("typing"); err != nil {
		return err
	}
	method := http.MethodDelete
	if typing {
		method = http.MethodPost
	}
	res, err := call[any](bb, apiRequest{method: method, path: "/api/v1/chat/" + chatID + "/typing"})
	if err != nil {
		return err
	}
	if res.Status != 200 {
		return bb.statusError("update typing status", res.Status, res.Message)
	}
	return nil
}

// textContainsURL reports whether text contains at least one valid http:// or https:// URL.
// It intentionally requires an explicit http(s):// scheme rather than matching bare domains
// to avoid false-positive ddScan requests on filenames or dotted tokens.
func textContainsURL(text string) bool {
	for i := 0; i < len(text); i++ {
		schemeLen, ok := hasHTTPSSchemeAt(text, i)
		if !ok {
			continue
		}

		// Ensure the scheme is not part of a longer scheme name (e.g. "foohttp://").
		if i > 0 && isURLSchemeChar(text[i-1]) {
			continue
		}

		end := i + schemeLen
		for end < len(text) {
			b := text[end]
			if b <= ' ' || b == '<' || b == '>' || b == '"' || b == '\'' || b == 0x7f {
				break
			}
			end++
		}

		candidate := trimTrailingURLPunctuation(text[i:end])
		if isValidHTTPURL(candidate) {
			return true
		}

		// Advance past the scheme prefix so we continue scanning any subsequent URLs.
		i += schemeLen - 1
	}
	return false
}

func hasHTTPSSchemeAt(s string, i int) (int, bool) {
	rem := s[i:]
	if len(rem) >= 8 && strings.EqualFold(rem[:8], "https://") {
		return 8, true
	}
	if len(rem) >= 7 && strings.EqualFold(rem[:7], "http://") {
		return 7, true
	}
	return 0, false
}

func isURLSchemeChar(b byte) bool {
	return (b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') ||
		b == '+' || b == '-' || b == '.'
}

func trimTrailingURLPunctuation(raw string) string {
	for len(raw) > 0 {
		last := raw[len(raw)-1]
		switch last {
		case '.', ',', '!', '?', ';', ':', '\'', '"':
			raw = raw[:len(raw)-1]
		case ')':
			if strings.Count(raw, ")") > strings.Count(raw, "(") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		case ']':
			if strings.Count(raw, "]") > strings.Count(raw, "[") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		case '}':
			if strings.Count(raw, "}") > strings.Count(raw, "{") {
				raw = raw[:len(raw)-1]
				continue
			}
			return raw
		default:
			return raw
		}
	}
	return raw
}

func isValidHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if u.Host == "" {
		return false
	}
	host := u.Hostname()
	if host == "" {
		return false
	}
	return isValidURLHost(host)
}

func isValidURLHost(host string) bool {
	if net.ParseIP(host) != nil {
		return true
	}
	if strings.HasPrefix(host, ".") || strings.HasSuffix(host, ".") || strings.Contains(host, "..") {
		return false
	}
	labels := strings.Split(host, ".")
	if len(labels) < 2 {
		return false
	}
	for _, label := range labels {
		if label == "" || strings.HasPrefix(label, "-") || strings.HasSuffix(label, "-") {
			return false
		}
		for _, r := range label {
			if !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '-' {
				return false
			}
		}
	}
	tld := labels[len(labels)-1]
	if strings.HasPrefix(strings.ToLower(tld), "xn--") {
		return len(tld) >= 5
	}
	letterCount := 0
	for _, r := range tld {
		if !unicode.IsLetter(r) {
			return false
		}
		letterCount++
	}
	return letterCount >= 2
}
