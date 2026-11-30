package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

var (
	roomFeaturesEvent                               = event.Type{Type: "com.beeper.room_features", Class: event.StateEventType}
	_                 imessage.CapabilitiesListener = (*IMBridge)(nil)
)

// isSMSLikeService reports whether service lacks iMessage-only features such as
// message editing, unsending, inline replies, and custom emoji tapbacks.
func isSMSLikeService(service string) bool {
	return service == "SMS" || service == "RCS"
}

// blueBubblesRoomFeatures builds the client-facing com.beeper.room_features
// capability payload used by Beeper clients. It is distinct from the
// connector's internal capabilities and BlueBubbles server info.
func blueBubblesRoomFeatures(caps imessage.ConnectorCapabilities, unicodeEmoji bool, service string) map[string]any {
	// Explicit or resolved SMS/RCS rooms retain conservative transport restrictions,
	// while iMessage and unresolved "any" rooms retain full connector capabilities.
	if isSMSLikeService(service) {
		caps.EditMessages = false
		caps.UnsendMessages = false
		caps.SendCaptions = false
		caps.SendReplies = false
		unicodeEmoji = false
		if service == "SMS" {
			caps.SendReadReceipts = false
			caps.SendTypingNotifications = false
		}
	}
	level := func(supported bool) int {
		if supported {
			return 2
		}
		return -2
	}
	files := make(map[string]any)
	for _, kind := range []string{"m.image", "m.audio", "m.video", "m.file", "org.matrix.msc3245.voice", "fi.mau.gif", "m.sticker"} {
		files[kind] = map[string]any{
			"mime_types": map[string]int{"*/*": 2},
			"caption":    level(caps.SendCaptions),
		}
	}
	features := map[string]any{
		"file":            files,
		"max_text_length": 20000,
		"reply":           level(caps.SendReplies),
		"edit":            level(caps.EditMessages),
		"delete":          level(caps.UnsendMessages),
		"reaction":        level(caps.SendTapbacks),
		"reaction_count":  1,
		// This field means uploaded/custom image emoji, not arbitrary Unicode emoji.
		"custom_emoji_reactions": false,
		"read_receipts":          caps.SendReadReceipts,
		"typing_notifications":   caps.SendTypingNotifications,
	}
	if !unicodeEmoji || !caps.SendTapbacks {
		features["allowed_reactions"] = []string{
			imessage.TapbackLove.Emoji(),
			imessage.TapbackLike.Emoji(),
			imessage.TapbackDislike.Emoji(),
			imessage.TapbackLaugh.Emoji(),
			imessage.TapbackEmphasis.Emoji(),
			imessage.TapbackQuestion.Emoji(),
		}
	}
	encoded, _ := json.Marshal(features)
	digest := sha256.Sum256(encoded)
	features["id"] = "fi.mau.imessage.bluebubbles.v3." + hex.EncodeToString(digest[:8])
	return features
}

func (portal *Portal) getRoomFeatures() map[string]any {
	if portal == nil || portal.bridge == nil || portal.bridge.Config == nil || portal.bridge.IM == nil {
		return nil
	}
	if portal.bridge.Config.IMessage.Platform != "bluebubbles" {
		return nil
	}
	if readyAPI, ok := portal.bridge.IM.(imessage.CapabilitiesReadyAPI); ok && !readyAPI.CapabilitiesKnown() {
		return nil
	}
	service := portal.effectiveService()
	caps := portal.bridge.IM.Capabilities()
	unicodeEmoji := caps.SendCustomEmojiTapbacks && !isSMSLikeService(service)
	return blueBubblesRoomFeatures(caps, unicodeEmoji, service)
}

func roomFeatureStateEvents(bridgeInfoStateKey string, features map[string]any) []*event.Event {
	// Current bridge SDKs publish under the m.bridge state key. Beeper Android's
	// room state refresh reads only the empty state key, so publish the identical
	// payload under both keys.
	keys := []string{bridgeInfoStateKey, ""}
	if bridgeInfoStateKey == "" {
		keys = keys[:1]
	}
	events := make([]*event.Event, 0, len(keys))
	for _, key := range keys {
		stateKey := key
		events = append(events, &event.Event{
			Type:     roomFeaturesEvent,
			StateKey: &stateKey,
			Content:  event.Content{Parsed: features},
		})
	}
	return events
}

func roomFeaturesCacheKey(roomID id.RoomID, stateKey string) string {
	if stateKey == "" {
		return database.KVRoomFeaturesAndroidPrefix + string(roomID)
	}
	return database.KVRoomFeaturesPrefix + string(roomID)
}

func roomFeaturesCacheValue(stateKey, featureID string) string {
	if stateKey == "" {
		return featureID
	}
	return stateKey + "|" + featureID
}

func (portal *Portal) roomFeaturesIntent() *appservice.IntentAPI {
	if portal == nil || portal.bridge == nil {
		return nil
	}
	var intent *appservice.IntentAPI
	if portal.IsPrivateChat() && !portal.Encrypted {
		// Prefer the DM puppet for unencrypted DMs so the bridge bot is not forced to
		// join them, matching UpdateBridgeInfo(). Guard nil maps/AS so tests with only
		// br.Bot configured work cleanly.
		portal.bridge.puppetsLock.Lock()
		cachedPuppet := portal.bridge.puppets[portal.Identifier.LocalID]
		portal.bridge.puppetsLock.Unlock()
		if cachedPuppet != nil {
			intent = cachedPuppet.Intent
		} else if portal.bridge.puppets != nil && portal.bridge.AS != nil && portal.bridge.DB != nil && portal.bridge.DB.Puppet != nil {
			if puppet := portal.GetDMPuppet(); puppet != nil {
				intent = puppet.Intent
			}
		}
	}
	if intent == nil || intent.Client == nil {
		intent = portal.bridge.Bot
	}
	if intent == nil || intent.Client == nil {
		return nil
	}
	return intent
}

func (portal *Portal) cacheInitialRoomFeatures(initialState []*event.Event) {
	if portal == nil || portal.MXID == "" || portal.bridge == nil || portal.bridge.DB == nil || portal.bridge.DB.KV == nil {
		return
	}
	for _, evt := range initialState {
		if evt == nil || evt.Type != roomFeaturesEvent || evt.StateKey == nil {
			continue
		}
		features, ok := evt.Content.Parsed.(map[string]any)
		if !ok {
			continue
		}
		featureID, ok := features["id"].(string)
		if !ok || featureID == "" {
			continue
		}
		portal.bridge.DB.KV.Set(roomFeaturesCacheKey(portal.MXID, *evt.StateKey), roomFeaturesCacheValue(*evt.StateKey, featureID))
	}
}

func (portal *Portal) UpdateRoomFeatures() {
	if portal == nil || portal.MXID == "" || portal.bridge == nil {
		return
	}

	portal.roomFeaturesLock.Lock()
	defer portal.roomFeaturesLock.Unlock()

	// Compute features and featureID while holding roomFeaturesLock so a caller
	// waiting on the lock always publishes current capabilities and can never
	// overwrite newer features with a stale snapshot.
	features := portal.getRoomFeatures()
	if features == nil {
		return
	}
	intent := portal.roomFeaturesIntent()
	if intent == nil {
		return
	}
	featureID, _ := features["id"].(string)
	if featureID == "" {
		return
	}
	var kv *database.KeyValueQuery
	if portal.bridge.DB != nil {
		kv = portal.bridge.DB.KV
	}

	for _, evt := range roomFeatureStateEvents(portal.getBridgeInfoStateKey(), features) {
		stateKey := *evt.StateKey
		cacheKey := roomFeaturesCacheKey(portal.MXID, stateKey)
		cacheVal := roomFeaturesCacheValue(stateKey, featureID)
		if kv != nil && kv.Get(cacheKey) == cacheVal {
			continue
		}
		_, err := intent.SendStateEvent(portal.MXID, evt.Type, stateKey, evt.Content.Parsed)
		if err != nil {
			if portal.log != nil {
				portal.log.Warnln("Failed to update Beeper room features:", err)
			}
		} else {
			if kv != nil {
				kv.Set(cacheKey, cacheVal)
			}
			if portal.log != nil {
				portal.log.Debugln("Updated Beeper room features")
			}
		}
	}
}

func (br *IMBridge) OnCapabilitiesChanged() {
	if br == nil || !br.waitReady() {
		return
	}
	br.roomFeaturesMu.Lock()
	if br.roomFeaturesRunning {
		br.roomFeaturesDirty = true
		br.roomFeaturesMu.Unlock()
		return
	}
	br.roomFeaturesRunning = true
	br.roomFeaturesMu.Unlock()

	for {
		br.refreshRoomFeatures()
		br.roomFeaturesMu.Lock()
		if !br.roomFeaturesDirty {
			br.roomFeaturesRunning = false
			br.roomFeaturesMu.Unlock()
			return
		}
		br.roomFeaturesDirty = false
		br.roomFeaturesMu.Unlock()
	}
}

func (br *IMBridge) refreshRoomFeatures() {
	if br == nil || br.Config == nil || br.Config.IMessage.Platform != "bluebubbles" || br.DB == nil || br.DB.Portal == nil {
		return
	}
	if readyAPI, ok := br.IM.(imessage.CapabilitiesReadyAPI); ok && !readyAPI.CapabilitiesKnown() {
		return
	}
	for _, portal := range br.GetAllPortals() {
		if portal != nil {
			portal.UpdateRoomFeatures()
		}
	}
	if br.Log != nil {
		br.Log.Infoln("Beeper room feature refresh complete")
	}
}
