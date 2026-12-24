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
	"context"
	_ "embed"
	"errors"
	"regexp"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/configupgrade"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/bridge/commands"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
	"go.mau.fi/mautrix-imessage/imessage/bluebubbles"
)

var (
	// These are filled at build time with the -X linker flag
	Tag       = "unknown"
	Commit    = "unknown"
	BuildTime = "unknown"
)

//go:embed example-config.yaml
var ExampleConfig string

type IMBridge struct {
	bridge.Bridge
	Config    *config.Config
	DB        *database.Database
	IM        imessage.API
	IMHandler *iMessageHandler

	WebsocketHandler *WebsocketCommandHandler

	// user is loaded once via ensureUser() after DB upgrades complete. Direct
	// reads of br.user / portal.bridge.user are safe from code started after
	// Start() has initialized the user and double puppeting (including
	// IMHandler and Matrix handlers gated behind ready); earlier callers must
	// use ensureUser().
	user          *User
	userOnce      sync.Once
	ready         chan struct{}
	readyOnce     sync.Once
	stop          chan struct{}
	stopOnce      sync.Once
	portalsByMXID map[id.RoomID]*Portal
	portalsByGUID map[string]*Portal
	portalsLock   sync.Mutex
	dmBindLock    sync.Mutex
	puppets       map[string]*Puppet
	puppetsLock   sync.Mutex
	latestState   atomic.Pointer[imessage.BridgeStatus]
	// background tracks puppet profile updates spreading to portals, so Stop
	// can wait for them before the database closes. backgroundStopped, under
	// backgroundMu, refuses new ones once Stop starts draining.
	background        sync.WaitGroup
	backgroundMu      sync.Mutex
	backgroundStopped bool

	userIDRegex     *regexp.Regexp
	userIDRegexOnce sync.Once

	SendStatusStartTS    int64
	sendStatusUpdateInfo bool

	wsOnConnectWait        sync.WaitGroup
	syncInProgress         atomic.Bool
	roomFeaturesMu         sync.Mutex
	roomFeaturesRunning    bool
	roomFeaturesDirty      bool
	contactProfileSyncLock sync.Mutex
}

func (br *IMBridge) GetExampleConfig() string {
	return ExampleConfig
}

func (br *IMBridge) GetConfigPtr() any {
	br.Config = &config.Config{
		BaseConfig: &br.Bridge.Config,
	}
	br.Config.BaseConfig.Bridge = &br.Config.Bridge
	return br.Config
}

func (br *IMBridge) GetIPortal(roomID id.RoomID) bridge.Portal {
	if portal := br.GetPortalByMXID(roomID); portal != nil {
		return portal
	}
	return nil
}

func (br *IMBridge) GetAllIPortals() []bridge.Portal {
	portals := br.GetAllPortals()
	iportals := make([]bridge.Portal, len(portals))
	for i, portal := range portals {
		iportals[i] = portal
	}
	return iportals
}

// waitReady blocks until Start() has finished initializing, and reports false
// if the bridge stopped first. A bridge that never ran Init (nil ready) is
// treated as ready.
func (br *IMBridge) waitReady() bool {
	select {
	case <-br.stop:
		return false
	default:
	}
	if br.ready == nil {
		return true
	}
	select {
	case <-br.ready:
		return true
	case <-br.stop:
		return false
	}
}

func (br *IMBridge) markReady() {
	br.readyOnce.Do(func() {
		if br.ready != nil {
			close(br.ready)
		}
	})
}

func (br *IMBridge) ensureUser() *User {
	br.userOnce.Do(func() {
		// Preserve pre-populated br.user in unit tests that construct IMBridge directly.
		if br.user == nil {
			br.user = br.loadDBUser()
		}
	})
	return br.user
}

func (br *IMBridge) GetIUser(userID id.UserID, create bool) bridge.User {
	if !br.waitReady() {
		if !create {
			return nil
		}
		return blockedUser(userID)
	}
	user := br.ensureUser()
	if userID == user.MXID {
		return user
	}
	if !create {
		return nil
	}
	return blockedUser(userID)
}

func (br *IMBridge) IsGhost(userID id.UserID) bool {
	_, isPuppet := br.ParsePuppetMXID(userID)
	return isPuppet
}

func (br *IMBridge) GetIGhost(userID id.UserID) bridge.Ghost {
	if puppet := br.GetPuppetByMXID(userID); puppet != nil {
		return puppet
	}
	return nil
}

func (br *IMBridge) CreatePrivatePortal(id.RoomID, bridge.User, bridge.Ghost) {}

func logStartupConfigWarnings(zlog *zerolog.Logger, cfg *config.Config) {
	if cfg.IMessage.BlueBubblesCustomEmojiReactions {
		zlog.Warn().
			Str("option", "imessage.bluebubbles_custom_emoji_reactions").
			Msg("bluebubbles_custom_emoji_reactions is enabled; older BlueBubbles servers only accept the 6 classic tapbacks on /api/v1/message/react, so verify server support before relying on custom emoji reactions")
	}
	if cfg.BaseConfig == nil || cfg.Homeserver.Software != bridgeconfig.SoftwareHungry {
		return
	}
	if cfg.Bridge.PrivateChatPortalMeta != config.PrivateChatPortalMetaNever {
		zlog.Warn().
			Str("option", "bridge.private_chat_portal_meta").
			Str("value", string(cfg.Bridge.PrivateChatPortalMeta)).
			Msg("private_chat_portal_meta is not set to never on hungryserv; setting m.room.name or m.room.avatar on DM rooms causes Beeper to display them as group chats")
	}
}

func (br *IMBridge) Init() {
	br.DB = database.New(br.Bridge.DB, br.Log.Sub("Database"))
	if err := br.Config.IMessage.Validate(); err != nil {
		br.ZLog.Fatal().Err(err).Msg("Invalid iMessage connector configuration")
	}
	logStartupConfigWarnings(br.ZLog, br.Config)
	br.IM = bluebubbles.New(br)
	br.BeeperNetworkName = "imessage"
	br.BeeperServiceName = "imessage"

	br.IMHandler = NewiMessageHandler(br)
	br.WebsocketHandler = NewWebsocketCommandHandler(br)
	br.ready = make(chan struct{})
	br.stop = make(chan struct{})
	br.wsOnConnectWait.Add(1)

	br.CommandProcessor = commands.NewProcessor(&br.Bridge)
	br.RegisterCommands()
}

func (br *IMBridge) GetZLog() *zerolog.Logger                     { return br.ZLog }
func (br *IMBridge) GetConnectorConfig() *imessage.PlatformConfig { return &br.Config.IMessage }
func (br *IMBridge) GetKV(key string) string                      { return br.DB.KV.Get(key) }
func (br *IMBridge) SetKV(key, value string)                      { br.DB.KV.Set(key, value) }
func (br *IMBridge) DeleteKV(key string)                          { br.DB.KV.Delete(key) }
func (br *IMBridge) IsCaptionInMessage() bool                     { return br.Config.Bridge.CaptionInMessage }
func (br *IMBridge) IsPeriodicSyncEnabled() bool                  { return br.Config.Bridge.PeriodicSync }

const BridgeStatusConnected = "CONNECTED"

func (br *IMBridge) SendBridgeStatus(state imessage.BridgeStatus) {
	if state.Timestamp == 0 {
		state.Timestamp = time.Now().Unix()
	}
	if state.TTL == 0 {
		state.TTL = 600
	}
	if state.Source == "" {
		state.Source = "bridge"
	}
	if state.UserID == "" {
		state.UserID = br.ensureUser().MXID
	}
	br.ZLog.Debug().Any("state", state).Msg("Sending bridge status to server")
	br.latestState.Store(&state)
	err := br.AS.SendWebsocket(&appservice.WebsocketRequest{
		Command: "bridge_status",
		Data:    &state,
	})
	if err != nil {
		br.ZLog.Warn().Err(err).Msg("Error sending bridge status")
	}
}

func (br *IMBridge) OnWebsocketConnect() {
	br.wsOnConnectWait.Wait()
	if state := br.latestState.Load(); state != nil {
		go br.SendBridgeStatus(*state)
	}
}

// loadSendStatusStart returns the stored time message status events were
// first enabled, or 0 if none (or an invalid one) is stored.
func (br *IMBridge) loadSendStatusStart() int64 {
	raw := br.DB.KV.Get(database.KVSendStatusStart)
	if raw == "" {
		return 0
	}
	ts, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		br.ZLog.Warn().Err(err).Str("value", raw).Msg("Ignoring invalid stored send status start timestamp")
		return 0
	}
	return ts
}

func (br *IMBridge) Start() {
	defer br.markReady()
	user := br.ensureUser()
	user.initDoublePuppet()

	if br.Config.Bridge.MessageStatusEvents {
		br.SendStatusStartTS = br.loadSendStatusStart()
		if br.SendStatusStartTS == 0 {
			br.SendStatusStartTS = time.Now().UnixMilli()
			br.DB.KV.Set(database.KVSendStatusStart, strconv.FormatInt(br.SendStatusStartTS, 10))
			br.sendStatusUpdateInfo = true
		}
	}

	if err := br.IM.Start(); err != nil {
		br.ZLog.Fatal().Err(err).Msg("Error in iMessage connection")
	}
	go br.IMHandler.Start()
	// Unblock Matrix event handlers only after user, double puppeting and the
	// iMessage connector are ready, but before releasing
	// OnWebsocketConnect()/WaitWebsocketConnected() so a full event channel
	// cannot block websocket request/response handling.
	br.markReady()
	br.wsOnConnectWait.Done()
	br.WaitWebsocketConnected()

	go func() {
		members := br.StartupSync()
		br.syncContactProfiles(members)
	}()
	br.ZLog.Info().Msg("Initialization complete")
	go br.PeriodicSync()
	go br.pendingTapbackRedactionSweepLoop()
}

// StartupSync syncs every portal and returns the joined members it fetched
// for the rooms it kept, for the contact profile sync that follows it.
//
// The portals are synced one at a time, so those with recent activity go
// first: a message missed while the bridge was down waits for its portal's
// turn.
func (br *IMBridge) StartupSync() joinedMembersSnapshot {
	members := make(joinedMembersSnapshot)
	forceUpdateBridgeInfo := br.sendStatusUpdateInfo ||
		br.DB.KV.Get(database.KVBridgeInfoVersion) != database.ExpectedBridgeInfoVersion
	bridgeInfoUpdated := true
	portals := br.GetAllPortals()
	chats, chatsErr := br.recentChats()
	if chatsErr != nil {
		br.ZLog.Warn().Err(chatsErr).Msg("Failed to get chat list, syncing portals in stored order")
	}
	listed := br.sortByActivity(portals, chats)
	synced := make(map[*Portal]bool, len(portals))
	for _, portal := range portals {
		deleted, joined := portal.CleanupIfEmpty(true)
		if deleted || portal.MXID == "" {
			continue
		}
		if joined != nil {
			members[portal.MXID] = joined
		}
		portal.sync(true, members)
		synced[portal] = true
		if forceUpdateBridgeInfo {
			// Sync may rename the room in the background (applyMeta), which
			// holds roomCreateLock while it writes the name (#42).
			portal.roomCreateLock.Lock()
			ok := portal.updateBridgeInfo()
			portal.roomCreateLock.Unlock()
			if !ok {
				bridgeInfoUpdated = false
			}
		}
	}
	if forceUpdateBridgeInfo {
		if bridgeInfoUpdated {
			br.DB.KV.Set(database.KVBridgeInfoVersion, database.ExpectedBridgeInfoVersion)
		} else {
			// Leave the stored version alone so the next start retries. Rooms that
			// already succeeded just get the same state again.
			br.ZLog.Warn().Msg("Failed to update bridge info in some rooms, will retry on next start")
		}
	}
	if chatsErr != nil {
		if chats, chatsErr = br.recentChats(); chatsErr != nil {
			br.ZLog.Error().Err(chatsErr).Msg("Failed to get chat list to backfill")
			return members
		}
	}
	br.syncNewChats(chats, listed, synced, members)
	br.ZLog.Info().Msg("Startup sync complete")
	return members
}

// syncNewChats syncs the portals of chats that aren't in synced, creating rooms
// for new ones. listed holds the portals chats had when they were listed.
func (br *IMBridge) syncNewChats(chats []imessage.ChatIdentifier, listed map[string]*Portal, synced map[*Portal]bool, members joinedMembersSnapshot) {
	for _, chat := range chats {
		// The list is as old as this sync, so a chat's portal may have changed
		// GUID since: looking up the listed one would open a second room.
		if portal := listed[chat.ChatGUID]; portal != nil && (synced[portal] || portal.redirectTarget.Load() != nil) {
			continue
		}
		portal := br.GetPortalByGUID(chat.ChatGUID)
		if synced[portal] {
			continue
		}
		synced[portal] = true
		if portal.ThreadID == "" {
			portal.ThreadID = chat.ThreadID
		}
		portal.log.Infoln("Syncing portal (startup sync, new portal)")
		portal.sync(true, members)
	}
}

// recentChats lists the chats active within initial_sync_max_age, newest first.
func (br *IMBridge) recentChats() ([]imessage.ChatIdentifier, error) {
	return br.IM.GetChatsWithMessagesAfter(time.Now().Add(-daysToDuration(br.Config.Bridge.Backfill.InitialSyncMaxAge)))
}

// sortByActivity moves the portals of chats to the front of portals, in the
// order of chats, and keeps the order of the rest. It returns the portal each
// listed GUID belongs to, including GUIDs merged into another chat's portal.
func (br *IMBridge) sortByActivity(portals []*Portal, chats []imessage.ChatIdentifier) map[string]*Portal {
	listed := make(map[string]*Portal, len(chats))
	rank := make(map[*Portal]int, len(chats))
	// GetAllPortals cached every portal in portals under all of its GUIDs.
	br.portalsLock.Lock()
	for i, chat := range chats {
		portal := br.portalsByGUID[chat.ChatGUID]
		if portal == nil {
			continue
		}
		listed[chat.ChatGUID] = portal
		if _, ok := rank[portal]; !ok {
			rank[portal] = i - len(chats)
		}
	}
	br.portalsLock.Unlock()
	slices.SortStableFunc(portals, func(a, b *Portal) int { return rank[a] - rank[b] })
	return listed
}

func (br *IMBridge) PeriodicSync() {
	if !br.Config.Bridge.PeriodicSync {
		return
	}
	for {
		time.Sleep(time.Hour)
		if !br.syncInProgress.CompareAndSwap(false, true) {
			br.ZLog.Debug().Msg("Skipping periodic sync because another sync is already in progress")
			continue
		}
		br.periodicSyncOnce()
		br.syncInProgress.Store(false)
	}
}

func (br *IMBridge) periodicSyncOnce() {
	br.ZLog.Info().Msg("Executing periodic chat/contact info sync")
	if err := br.IM.RefreshContactList(); err != nil && !errors.Is(err, errors.ErrUnsupported) {
		br.ZLog.Warn().Err(err).Msg("Failed to refresh contact list during periodic sync")
	}
	br.syncBlueBubblesContactProfiles()
	for _, portal := range br.GetAllPortals() {
		if portal.MXID != "" {
			portal.Sync(false)
		}
	}
}

func (br *IMBridge) UpdateBotProfile() {
	botConfig := br.Config.AppService.Bot
	var err error
	if botConfig.Avatar == "remove" {
		err = br.Bot.SetAvatarURL(id.ContentURI{})
	} else if botConfig.Avatar != "" && !botConfig.ParsedAvatar.IsEmpty() {
		err = br.Bot.SetAvatarURL(botConfig.ParsedAvatar)
	}
	if err != nil {
		br.ZLog.Warn().Err(err).Msg("Failed to update bot avatar")
	}
	if botConfig.Displayname == "remove" {
		err = br.Bot.SetDisplayName("")
	} else if botConfig.Displayname != "" {
		err = br.Bot.SetDisplayName(botConfig.Displayname)
	}
	if err != nil {
		br.ZLog.Warn().Err(err).Msg("Failed to update bot displayname")
	}
}

func (br *IMBridge) Stop() {
	br.stopOnce.Do(func() {
		close(br.stop)
		br.IM.Stop()
		br.IMHandler.Stop()
		br.stopBackground()
	})
}

// stopContext returns a context that is cancelled once Stop starts, for
// background work that would otherwise hold up the drain.
func (br *IMBridge) stopContext() (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		select {
		case <-br.stop:
			cancel()
		case <-ctx.Done():
		}
	}()
	return ctx, cancel
}

// goBackground runs fn so that Stop waits for it, unless Stop has already
// started, in which case fn is skipped: the database may be closing.
func (br *IMBridge) goBackground(fn func()) {
	br.backgroundMu.Lock()
	defer br.backgroundMu.Unlock()
	if !br.backgroundStopped {
		br.background.Go(fn)
	}
}

// stopBackground refuses new background jobs and waits for running ones.
func (br *IMBridge) stopBackground() {
	br.backgroundMu.Lock()
	br.backgroundStopped = true
	br.backgroundMu.Unlock()
	br.background.Wait()
}

func main() {
	br := &IMBridge{
		portalsByMXID: make(map[id.RoomID]*Portal),
		portalsByGUID: make(map[string]*Portal),
		puppets:       make(map[string]*Puppet),
	}
	br.Bridge = bridge.Bridge{
		Name:            "mautrix-imessage",
		URL:             "https://github.com/mautrix/imessage",
		Description:     "A Matrix-iMessage puppeting bridge.",
		Version:         "0.1.0",
		ProtocolName:    "iMessage",
		CryptoPickleKey: "go.mau.fi/mautrix-imessage",
		ConfigUpgrader: &configupgrade.StructUpgrader{
			SimpleUpgrader: configupgrade.SimpleUpgrader(config.DoUpgrade),
			Blocks:         config.SpacedBlocks,
			Base:           ExampleConfig,
		},
		Child: br,
	}
	br.InitVersion(Tag, Commit, BuildTime)
	br.Main()
}

// daysToDuration converts a fractional day count from the config (such as
// initial_sync_max_age: 0.02) without truncating it to whole hours.
func daysToDuration(days float64) time.Duration {
	return time.Duration(days * float64(24*time.Hour))
}
