package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

var roomFeaturesEvent = event.Type{Type: "com.beeper.room_features", Class: event.StateEventType}

// supportLevel is the com.beeper.room_features support level.
type supportLevel int

const (
	unsupported supportLevel = -2
	supported   supportLevel = 2
)

func level(ok bool) supportLevel {
	if ok {
		return supported
	}
	return unsupported
}

type fileFeatures struct {
	MimeTypes map[string]supportLevel `json:"mime_types"`
	Caption   supportLevel            `json:"caption"`
}

// RoomFeatures is the com.beeper.room_features state event Beeper clients read.
type RoomFeatures struct {
	ID               string                  `json:"id"`
	File             map[string]fileFeatures `json:"file"`
	MaxTextLength    int                     `json:"max_text_length"`
	Reply            supportLevel            `json:"reply"`
	Edit             supportLevel            `json:"edit"`
	Delete           supportLevel            `json:"delete"`
	Reaction         supportLevel            `json:"reaction"`
	ReactionCount    int                     `json:"reaction_count"`
	AllowedReactions []string                `json:"allowed_reactions,omitempty"`
	// CustomEmojiReactions means uploaded image emoji, not arbitrary Unicode.
	CustomEmojiReactions bool `json:"custom_emoji_reactions"`
	ReadReceipts         bool `json:"read_receipts"`
	TypingNotifications  bool `json:"typing_notifications"`
}

// isSMSLikeService reports whether service lacks iMessage-only features such as
// message editing, unsending, inline replies, and custom emoji tapbacks.
func isSMSLikeService(service string) bool {
	return service == "SMS" || service == "RCS"
}

func newRoomFeatures(caps imessage.Capabilities, service string) *RoomFeatures {
	iMessage := caps.PrivateAPI && !isSMSLikeService(service)
	signals := caps.PrivateAPI && service != "SMS"
	f := &RoomFeatures{
		File:                 make(map[string]fileFeatures),
		MaxTextLength:        20000,
		Reply:                level(iMessage),
		Edit:                 level(iMessage),
		Delete:               level(iMessage),
		Reaction:             level(caps.PrivateAPI),
		ReactionCount:        1,
		ReadReceipts:         signals,
		TypingNotifications:  signals,
		CustomEmojiReactions: false,
	}
	for _, kind := range []string{"m.image", "m.audio", "m.video", "m.file", "org.matrix.msc3245.voice", "fi.mau.gif", "m.sticker"} {
		f.File[kind] = fileFeatures{MimeTypes: map[string]supportLevel{"*/*": supported}, Caption: level(!isSMSLikeService(service))}
	}
	if !caps.CustomEmojiTapbacks || !iMessage {
		for _, t := range imessage.ClassicTapbacks {
			f.AllowedReactions = append(f.AllowedReactions, t.Emoji())
		}
	}
	digest := sha256.Sum256(mustMarshalJSON(f))
	f.ID = "fi.mau.imessage.bluebubbles.v4." + hex.EncodeToString(digest[:8])
	return f
}

func (portal *Portal) getRoomFeatures() *RoomFeatures {
	caps := portal.bridge.IM.Capabilities()
	if !caps.Known {
		return nil
	}
	return newRoomFeatures(caps, portal.effectiveService())
}

// roomFeatureStateKeys lists the state keys room features are published under:
// the m.bridge key current SDKs use and the empty key Beeper Android reads.
func roomFeatureStateKeys(bridgeInfoStateKey string) []string {
	if bridgeInfoStateKey == "" {
		return []string{""}
	}
	return []string{bridgeInfoStateKey, ""}
}

func roomFeatureStateEvents(bridgeInfoStateKey string, features *RoomFeatures) []*event.Event {
	var events []*event.Event
	for _, key := range roomFeatureStateKeys(bridgeInfoStateKey) {
		events = append(events, &event.Event{
			Type:     roomFeaturesEvent,
			StateKey: &key,
			Content:  event.Content{Parsed: features},
		})
	}
	return events
}

func (portal *Portal) roomFeaturesCacheKey() string {
	return database.KVRoomFeaturesPrefix + string(portal.MXID)
}

func (portal *Portal) roomFeaturesIntent() *appservice.IntentAPI {
	// Prefer the DM puppet for unencrypted DMs so the bridge bot is not forced to
	// join them, matching UpdateBridgeInfo().
	if portal.IsPrivateChat() && !portal.Encrypted {
		return portal.MainIntent()
	}
	return portal.bridge.Bot
}

// roomFeaturesToken identifies published features: the same payload under a
// new m.bridge state key (after a chat is re-identified) must be republished.
func roomFeaturesToken(bridgeInfoStateKey string, features *RoomFeatures) string {
	return bridgeInfoStateKey + "|" + features.ID
}

// cacheInitialRoomFeatures records the features sent in the createRoom request,
// then reconciles with the current capabilities in case they changed meanwhile.
func (portal *Portal) cacheInitialRoomFeatures(bridgeInfoStateKey string, sent *RoomFeatures) {
	if sent != nil {
		portal.bridge.DB.KV.Set(portal.roomFeaturesCacheKey(), roomFeaturesToken(bridgeInfoStateKey, sent))
	}
	portal.UpdateRoomFeatures()
}

func (portal *Portal) UpdateRoomFeatures() {
	if portal.MXID == "" {
		return
	}
	portal.roomFeaturesLock.Lock()
	defer portal.roomFeaturesLock.Unlock()
	// Compute features while holding the lock so a waiting caller can never
	// overwrite newer features with a stale snapshot.
	features := portal.getRoomFeatures()
	bridgeInfoStateKey := portal.getBridgeInfoStateKey()
	if features == nil {
		return
	}
	token := roomFeaturesToken(bridgeInfoStateKey, features)
	if portal.bridge.DB.KV.Get(portal.roomFeaturesCacheKey()) == token {
		return
	}
	// Attempt every key even if one fails (the empty key is what Beeper Android
	// reads), and cache only once all writes succeeded so failures are retried.
	intent := portal.roomFeaturesIntent()
	allSent := true
	for _, key := range roomFeatureStateKeys(bridgeInfoStateKey) {
		if _, err := intent.SendStateEvent(portal.MXID, roomFeaturesEvent, key, features); err != nil {
			portal.log.Warnfln("Failed to update Beeper room features under state key %q: %v", key, err)
			allSent = false
		}
	}
	if allSent {
		portal.bridge.DB.KV.Set(portal.roomFeaturesCacheKey(), token)
	}
}

// OnCapabilitiesChanged republishes room features. Calls that arrive while a
// refresh is running coalesce into one more pass.
func (br *IMBridge) OnCapabilitiesChanged() {
	if !br.waitReady() {
		return
	}
	br.roomFeaturesMu.Lock()
	if br.roomFeaturesRunning {
		br.roomFeaturesDirty = true
		br.roomFeaturesMu.Unlock()
		return
	}
	br.roomFeaturesRunning = true
	for {
		br.roomFeaturesDirty = false
		br.roomFeaturesMu.Unlock()
		for _, portal := range br.GetAllPortals() {
			portal.UpdateRoomFeatures()
		}
		br.roomFeaturesMu.Lock()
		if !br.roomFeaturesDirty {
			br.roomFeaturesRunning = false
			br.roomFeaturesMu.Unlock()
			return
		}
	}
}

// mustMarshalJSON encodes values built only from strings, numbers, bools,
// slices, maps with string keys and plain structs, which can't fail to encode.
func mustMarshalJSON(v any) []byte {
	encoded, err := json.Marshal(v)
	if err != nil {
		panic(fmt.Sprintf("json.Marshal(%T): %v", v, err))
	}
	return encoded
}
