package bluebubbles

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

func (bb *blueBubbles) getChat(chatID string) (*Chat, error) {
	// The chat GUID isn't URL-encoded: BlueBubbles sometimes answers 404 when it is.
	res, err := call[*Chat](bb, apiRequest{
		method: http.MethodGet,
		path:   "/api/v1/chat/" + chatID,
		query:  map[string]string{"with": "participants,lastMessage"},
		// Not marked read: a chat read during a rename, photo or member change
		// from Matrix could sync the old state back over it.
	})
	if err != nil {
		return nil, err
	}
	if res.Data == nil {
		return nil, errors.New("chat is missing data payload")
	}
	return res.Data, nil
}

// groupPhotoTTL bounds how long GetGroupAvatar trusts the photo GetChatInfo saw.
const groupPhotoTTL = 10 * time.Second

type groupPhoto struct {
	guid    string
	expires time.Time
}

func chatPhotoGUID(chat *Chat) string {
	if len(chat.Properties) < 1 || chat.Properties[0].GroupPhotoGUID == nil {
		return ""
	}
	return *chat.Properties[0].GroupPhotoGUID
}

func (bb *blueBubbles) GetChatInfo(chatID string) (*imessage.ChatInfo, error) {
	bb.groupPhotoLock.Lock()
	seq := bb.groupPhotoSeq
	bb.groupPhotoLock.Unlock()

	chat, err := bb.getChat(chatID)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	bb.groupPhotoLock.Lock()
	if bb.groupPhotoSeq == seq {
		if bb.groupPhotos == nil {
			bb.groupPhotos = make(map[string]groupPhoto)
		}
		for id, p := range bb.groupPhotos {
			if now.After(p.expires) {
				delete(bb.groupPhotos, id)
			}
		}
		bb.groupPhotos[chatID] = groupPhoto{chatPhotoGUID(chat), now.Add(groupPhotoTTL)}
	}
	bb.groupPhotoLock.Unlock()
	return bb.convertBBChatToiMessageChat(*chat), nil
}

// GetGroupAvatar uses the photo from a GetChatInfo call just before it, as in
// group sync, instead of fetching the chat again (#23).
func (bb *blueBubbles) GetGroupAvatar(chatID string) (*imessage.LocalFile, error) {
	bb.groupPhotoLock.Lock()
	p, ok := bb.groupPhotos[chatID]
	delete(bb.groupPhotos, chatID)
	bb.groupPhotoLock.Unlock()
	if !ok || time.Now().After(p.expires) {
		chat, err := bb.getChat(chatID)
		if err != nil {
			return nil, err
		}
		p.guid = chatPhotoGUID(chat)
	}
	if p.guid == "" {
		return nil, nil
	}
	// Skip the attachment info request: UpdateAvatar doesn't use the file name,
	// and sniffs the downloaded bytes' MIME type instead of trusting the
	// original metadata (e.g. HEIC when BlueBubbles downloads JPEG).
	return bb.downloadAttachmentData(p.guid, nil, nil)
}

func isCarrierGroupService(service string) bool {
	return strings.EqualFold(service, "SMS") || strings.EqualFold(service, "RCS")
}

// participantAddress splits a CreateGroup user ("service;-;address" or a bare
// address) into its address and explicit service.
func participantAddress(user string) (address, service string) {
	if strings.Contains(user, ";") {
		parsed := imessage.ParseIdentifier(user)
		return parsed.LocalID, parsed.Service
	}
	return strings.TrimSpace(user), ""
}

// isCarrierRecipient reports whether address must be messaged over SMS/RCS.
func (bb *blueBubbles) isCarrierRecipient(address, explicitService string) bool {
	if explicitService != "" && explicitService != "any" {
		return isCarrierGroupService(explicitService)
	}
	service := bb.services.get(normalizeParticipantAddress(address))
	if service == "" {
		service = bb.lookupHandleService(address)
	}
	return isCarrierGroupService(service)
}

func (bb *blueBubbles) CreateGroup(users []string, initialMessage string) (*imessage.CreateGroupResponse, error) {
	bb.log.Trace().Interface("users", users).Msg("CreateGroup")
	if err := bb.requirePrivateAPI("create group"); err != nil {
		return nil, err
	}
	if len(users) == 0 {
		return nil, errors.New("at least one participant is required to create a group")
	}
	trimmedMsg := strings.TrimSpace(initialMessage)
	if trimmedMsg == "" {
		return nil, errors.New("initial message is required to create a group chat in BlueBubbles")
	}

	// BlueBubbles /api/v1/chat/new takes "iMessage" or "SMS" (the carrier
	// service), so any SMS or RCS recipient makes the whole group "SMS".
	service := "iMessage"
	addresses := make([]string, 0, len(users))
	for _, user := range users {
		addr, explicitService := participantAddress(user)
		if addr == "" {
			continue
		}
		addresses = append(addresses, addr)
		if service != "SMS" && bb.isCarrierRecipient(addr, explicitService) {
			service = "SMS"
		}
	}
	if len(addresses) == 0 {
		return nil, errors.New("no valid participant addresses provided")
	}

	res, err := call[Chat](bb, apiRequest{
		method: http.MethodPost,
		path:   "/api/v1/chat/new",
		client: clientSend,
		send:   true,
		body: CreateChatRequest{
			Addresses: addresses,
			Service:   service,
			Method:    "private-api",
			Message:   trimmedMsg,
			TempGUID:  tempGUID(),
		},
	})
	if err != nil {
		return nil, err
	}
	if res.Status != 200 || res.Data.GUID == "" {
		err = bb.statusError("create group chat", res.Status, res.Message)
		bb.log.Error().Err(err).Msg("Failure when creating group chat in BlueBubbles")
		return nil, err
	}
	return &imessage.CreateGroupResponse{GUID: res.Data.GUID, ThreadID: res.Data.GroupID}, nil
}

func normalizeParticipantAddress(address string) string {
	trimmed := strings.TrimSpace(address)
	if trimmed == "" {
		return ""
	}
	if strings.Contains(trimmed, ";") {
		if parsed := imessage.ParseIdentifier(trimmed); parsed.LocalID != "" {
			trimmed = parsed.LocalID
		}
	}
	if !strings.Contains(trimmed, "@") {
		if digits := numericOnly(trimmed); digits != "" {
			return "+" + digits
		}
	}
	return trimmed
}

// checkGroupAdmin reports why chatID can't be managed, if it can't.
func (bb *blueBubbles) checkGroupAdmin(action, chatID string) error {
	if err := bb.requirePrivateAPI(action); err != nil {
		return err
	}
	parsed := imessage.ParseIdentifier(chatID)
	if !parsed.IsGroup {
		return errors.New("chat is not a group chat")
	}
	if parsed.Service == "SMS" || (parsed.Service == "any" && bb.services.get(chatID) == "SMS") {
		return errors.New("SMS/MMS group chats cannot be modified")
	}
	return nil
}

// groupAdmin sends a group-management request for chatID after checking the
// chat can be managed at all.
func (bb *blueBubbles) groupAdmin(action, chatID string, r apiRequest) error {
	if err := bb.checkGroupAdmin(action, chatID); err != nil {
		return err
	}
	return bb.sendGroupAdmin(action, chatID, r)
}

func (bb *blueBubbles) sendGroupAdmin(action, chatID string, r apiRequest) error {
	r.path = "/api/v1/chat/" + chatID + r.path
	res, err := call[any](bb, r)
	if err != nil {
		return err
	}
	if res.Status != 0 && res.Status != 200 {
		return bb.statusError(action, res.Status, res.Message)
	}
	return nil
}

func (bb *blueBubbles) SetGroupName(chatID, name string) error {
	const action = "rename group chat"
	// Check first: a rename rejected locally must not displace the pending
	// echo of an earlier rename that did go through.
	if err := bb.checkGroupAdmin(action, chatID); err != nil {
		return err
	}
	bb.echoes.expect("rename:"+chatID, name)
	err := bb.sendGroupAdmin(action, chatID, apiRequest{method: http.MethodPut, body: UpdateChatRequest{DisplayName: name}})
	if err != nil {
		bb.echoes.forget("rename:"+chatID, name)
	}
	return err
}

func (bb *blueBubbles) changeParticipant(action, chatID, address string) error {
	normalized := normalizeParticipantAddress(address)
	if normalized == "" {
		return errors.New("participant address is empty")
	}
	err := bb.groupAdmin(action+" participant", chatID, apiRequest{
		method: http.MethodPost,
		path:   "/participant/" + action,
		body:   ChatParticipantRequest{Address: normalized},
	})
	if err != nil {
		return fmt.Errorf("%s %s: %w", action, normalized, err)
	}
	return nil
}

func (bb *blueBubbles) AddGroupParticipant(chatID, address string) error {
	return bb.changeParticipant("add", chatID, address)
}

func (bb *blueBubbles) RemoveGroupParticipant(chatID, address string) error {
	return bb.changeParticipant("remove", chatID, address)
}

func (bb *blueBubbles) SetGroupAvatar(chatID, filename string, data []byte) error {
	if len(data) == 0 {
		return errors.New("avatar data is empty")
	}
	if filename == "" {
		filename = "avatar.jpg"
	}
	err := bb.groupAdmin("set group avatar", chatID, apiRequest{
		method: http.MethodPost,
		path:   "/icon",
		client: clientMedia,
		send:   true,
		body:   form{fileKey: "icon", fileName: filename, file: data},
	})
	bb.forgetGroupPhoto(chatID)
	return err
}

func (bb *blueBubbles) RemoveGroupAvatar(chatID string) error {
	err := bb.groupAdmin("remove group avatar", chatID, apiRequest{method: http.MethodDelete, path: "/icon"})
	bb.forgetGroupPhoto(chatID)
	return err
}

// forgetGroupPhoto invalidates any cached groupPhotoGuid for chatID and bumps
// groupPhotoSeq so an in-flight GetChatInfo cannot publish a pre-change photo.
func (bb *blueBubbles) forgetGroupPhoto(chatID string) {
	bb.groupPhotoLock.Lock()
	bb.groupPhotoSeq++
	delete(bb.groupPhotos, chatID)
	bb.groupPhotoLock.Unlock()
}

func (bb *blueBubbles) LeaveGroup(chatID string) error {
	return bb.groupAdmin("leave group chat", chatID, apiRequest{method: http.MethodPost, path: "/leave"})
}
