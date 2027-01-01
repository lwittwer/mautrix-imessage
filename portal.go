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
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"runtime/debug"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gabriel-vasile/mimetype"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/jsontime"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/maulogger/v2/maulogadapt"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/bridge/status"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

func (br *IMBridge) GetPortalByMXID(mxid id.RoomID) *Portal {
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	portal, ok := br.portalsByMXID[mxid]
	if !ok {
		return br.loadDBPortal(nil, br.DB.Portal.GetByMXID(mxid), "")
	}
	return portal
}

func (br *IMBridge) GetPortalByGUID(guid string) *Portal {
	return br.GetPortalByGUIDWithTransaction(nil, guid)
}

func (br *IMBridge) GetPortalByGUIDWithTransaction(txn dbutil.Execable, guid string) *Portal {
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	return br.maybeGetPortalByGUID(txn, guid, true)
}

func (br *IMBridge) GetPortalByGUIDIfExists(guid string) *Portal {
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	return br.maybeGetPortalByGUID(nil, guid, false)
}

func (br *IMBridge) maybeGetPortalByGUID(txn dbutil.Execable, guid string, createIfNotExist bool) *Portal {
	fallbackGUID := guid
	if !createIfNotExist {
		fallbackGUID = ""
	}
	portal, ok := br.portalsByGUID[guid]
	if !ok {
		return br.loadDBPortal(txn, br.DB.Portal.GetByGUID(guid), fallbackGUID)
	}
	return portal
}

func (br *IMBridge) GetMessagesSince(chatGUID string, since time.Time) (out []string) {
	return br.DB.Message.GetIDsSince(chatGUID, since)
}

type reIDOutcome int

const (
	reIDUnchanged  reIDOutcome = iota // already at the new GUID
	reIDMoved                         // moved to the new GUID
	reIDRetired                       // dropped in favor of the portal that has the new GUID
	reIDFailed                        // database error, nothing changed
	reIDNeedsPause                    // would move, but the loop isn't paused yet
)

// reID moves the portal to newGUID and reports whether it still exists under
// it. If a portal with a room already holds newGUID, this one is deleted
// instead and its queued messages are forwarded there.
//
// The cache and database change under br.portalsLock, but Matrix requests run
// after it is released so a slow homeserver doesn't block every portal lookup
// (#49). Moving rewrites GUID, Identifier and the loggers, which the portal's
// loop and backfill read without locks, so that happens with both parked
// (#63). The loop is parked before br.portalsLock is taken, because the event
// it is finishing may need that lock.
func (portal *Portal) reID(newGUID string) bool {
	// br.portalsLock isn't held throughout any more, so this keeps two re-IDs
	// of the portal from interleaving: one rewriting its identity while the
	// other publishes bridge info from it.
	portal.reIDLock.Lock()
	defer portal.reIDLock.Unlock()
	outcome := portal.reIDLocked(newGUID, false)
	if outcome == reIDNeedsPause {
		outcome = portal.pausedReID(newGUID)
	}
	switch outcome {
	case reIDRetired:
		portal.cleanupRetiredRoom()
		return false
	case reIDMoved:
		portal.log.Debugln("Chat ID changed successfully")
		return true
	case reIDUnchanged:
		return true
	case reIDFailed, reIDNeedsPause:
		return false
	}
	return false
}

// pausedReID moves the portal with its loop and backfill parked, and with
// roomCreateLock held so a background rename or avatar update (applyMeta) sees
// one identity from start to end, and the bridge info sent here has its result
// (#42, #72).
func (portal *Portal) pausedReID(newGUID string) reIDOutcome {
	portal.pauseForRoomUpdate()
	defer portal.roomCreateLock.Unlock()
	// Something may have claimed newGUID in between, so decide again.
	outcome := portal.reIDLocked(newGUID, true)
	portal.resumeLoop()
	if outcome == reIDMoved && len(portal.MXID) > 0 {
		portal.UpdateBridgeInfo()
	}
	return outcome
}

// pauseForRoomUpdate takes roomCreateLock and pauses the loop, without holding one
// while it waits for the other. The loop and backfill keep running while a
// rename waits for the homeserver, and a rename, which Stop waits for, never
// waits for a backfill. It also can't deadlock with CreateMatrixRoom, which
// takes backfillLock while holding roomCreateLock.
func (portal *Portal) pauseForRoomUpdate() {
	for {
		portal.pauseLoop(true)
		if portal.roomCreateLock.TryLock() {
			return
		}
		portal.resumeLoop()
		portal.roomCreateLock.Lock()
		portal.roomCreateLock.Unlock() //nolint:staticcheck // only waits for the holder to finish
	}
}

// reIDLocked is the part of reID that runs under br.portalsLock. It only
// changes the portal's identity when paused is set; otherwise it returns
// reIDNeedsPause instead.
func (portal *Portal) reIDLocked(newGUID string, paused bool) reIDOutcome {
	br := portal.bridge
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	// The portal may have been retired or deleted while reID waited for the
	// lock or the pause. Every such path stops it under br.portalsLock, and
	// moving it now would put a portal without a row back in the cache, maybe
	// evicting whatever took over its GUID.
	if portal.stopped.Load() {
		return reIDFailed
	}
	if portal.GUID == newGUID {
		return reIDUnchanged
	}
	newPortal := br.maybeGetPortalByGUID(nil, newGUID, false)
	if newPortal == portal {
		return reIDUnchanged
	}
	var replaceEmptyPortal *Portal
	if newPortal != nil {
		if newPortal.MXID != "" || portal.MXID == "" {
			br.Log.Warnfln("Got chat ID change %s->%s, but portal with new ID already exists. Nuking old portal and not changing ID", portal.GUID, newGUID)
			portal.stopLoopInto(newPortal)
			portal.unlockedDelete()
			return reIDRetired
		}
		if !paused {
			return reIDNeedsPause
		}
		br.Log.Infofln("Got chat ID change %s->%s. Portal with new ID already exists, but it doesn't have a room. Nuking new portal row before changing ID", portal.GUID, newGUID)
		replaceEmptyPortal = newPortal
	} else if !paused {
		return reIDNeedsPause
	}

	portal.log.Infoln("Changing chat ID to", newGUID)
	oldGUID := portal.GUID
	oldService := portal.Identifier.Service
	if replaceEmptyPortal != nil {
		txn, err := br.DB.Begin()
		if err != nil {
			portal.log.Warnfln("Aborting chat ID change %s->%s: failed to begin transaction: %v", oldGUID, newGUID, err)
			return reIDFailed
		}
		if err := replaceEmptyPortal.DeleteExec(txn); err != nil {
			_ = txn.Rollback()
			portal.log.Warnfln("Aborting chat ID change %s->%s: failed to delete empty target row: %v", oldGUID, newGUID, err)
			return reIDFailed
		}
		if err := portal.ReIDExec(txn, newGUID); err != nil {
			_ = txn.Rollback()
			portal.log.Warnfln("Aborting chat ID change %s->%s due to database error: %v", oldGUID, newGUID, err)
			return reIDFailed
		}
		if err := txn.Commit(); err != nil {
			portal.log.Warnfln("Aborting chat ID change %s->%s: failed to commit transaction: %v", oldGUID, newGUID, err)
			return reIDFailed
		}
		replaceEmptyPortal.unlockedRemoveFromCacheAndStop()
	} else if err := portal.ReIDExec(nil, newGUID); err != nil {
		portal.log.Warnfln("Aborting chat ID change %s->%s due to database error: %v", oldGUID, newGUID, err)
		return reIDFailed
	}
	delete(br.portalsByGUID, oldGUID)
	retry := portal.getTapbackRetry()
	portal.setTapbackRetry(nil)
	resume := portal.getBackfillResume()
	portal.setBackfillResume(nil)
	portal.GUID = newGUID
	portal.setTapbackRetry(retry)
	portal.setBackfillResume(resume)
	portal.Identifier = imessage.ParseIdentifier(newGUID)
	portal.zlog, portal.log = portalLoggers(br, newGUID)
	br.portalsByGUID[newGUID] = portal
	if portal.IsPrivateChat() {
		// Scope old-GUID aliasing to Sequoia "any;-;" migrations so other re-IDs
		// don't leave stale aliases behind,
		// while still maintaining the new GUID's self-mapping row in merged_chat.
		keepOldAlias := portal.Identifier.Service == "any"
		if br.DB != nil && br.DB.MergedChat != nil {
			if keepOldAlias {
				br.DB.MergedChat.Set(nil, newGUID, newGUID, oldGUID)
			} else {
				br.DB.MergedChat.Set(nil, newGUID, newGUID)
				br.DB.MergedChat.Remove(oldGUID)
			}
		}
		if keepOldAlias {
			br.portalsByGUID[oldGUID] = portal
			portal.addSecondaryGUIDs([]string{newGUID, oldGUID})
		} else {
			portal.removeSecondaryGUID(oldGUID)
			portal.addSecondaryGUIDs([]string{newGUID})
		}
	}
	if portal.Identifier.Service == "any" && oldService != "" && oldService != "any" {
		portal.serviceLock.Lock()
		portal.lastSeenService = oldService
		portal.serviceLoaded = true
		portal.serviceLock.Unlock()
		if br.DB != nil && br.DB.KV != nil {
			br.DB.KV.Set(database.KVPortalServicePrefix+newGUID, oldService)
		}
	}
	return reIDMoved
}

// cleanupRetiredRoom leaves the room of a portal reID dropped. The portal is
// already out of the caches and its row is gone, but it keeps its MXID and
// identity, which nothing changes any more.
func (portal *Portal) cleanupRetiredRoom() {
	if len(portal.MXID) == 0 {
		return
	}
	if dpIntent := portal.bridge.user.getDoublePuppetIntent(); dpIntent != nil {
		if _, err := dpIntent.LeaveRoom(portal.MXID); err != nil {
			portal.log.Warnfln("Failed to leave %s with double puppet: %v", portal.MXID, err)
		}
	}
	portal.Cleanup(false)
}

// pauseLoop takes backfillLock and parks handleMessageLoop between events
// until resumeLoop. With wait it blocks until the loop is parked or has
// exited; without, it only parks a loop that is idle right now. Don't hold
// br.portalsLock while waiting: the event the loop is finishing may need it.
func (portal *Portal) pauseLoop(wait bool) {
	portal.backfillLock.Lock()
	resume := make(chan struct{})
	portal.loopResume = resume
	if wait {
		select {
		case portal.loopPause <- resume:
		case <-portal.loopDone:
		}
	} else {
		select {
		case portal.loopPause <- resume:
		default:
		}
	}
}

// resumeLoop releases the loop parked by pauseLoop.
func (portal *Portal) resumeLoop() {
	close(portal.loopResume)
	portal.loopResume = nil
	portal.backfillLock.Unlock()
}

// bindExistingDMPortal reuses an existing Matrix DM room across Sequoia "any;-;"
// and concrete service ("iMessage;-;", "RCS;-;", "SMS;-;") GUIDs, persisting the
// binding in SQLite so both inbound messages and outbound replies share the same
// room and current BlueBubbles chat.
func (br *IMBridge) bindExistingDMPortal(targetGUID, preferredService string) *Portal {
	parsed := imessage.ParseIdentifier(targetGUID)
	if parsed.IsGroup || parsed.LocalID == "" {
		return nil
	}
	br.dmBindLock.Lock()
	defer br.dmBindLock.Unlock()

	if existing := br.GetPortalByGUIDIfExists(targetGUID); existing != nil && len(existing.MXID) > 0 {
		return existing
	}

	var fallbackServices []string
	if parsed.Service == "any" {
		if preferredService != "" && preferredService != "any" {
			fallbackServices = append(fallbackServices, preferredService)
		}
		for _, svc := range []string{"iMessage", "RCS", "SMS"} {
			if svc != preferredService {
				fallbackServices = append(fallbackServices, svc)
			}
		}
	} else {
		fallbackServices = []string{"any"}
	}

	var candPortal *Portal
	for _, svc := range fallbackServices {
		candGUID := imessage.Identifier{Service: svc, LocalID: parsed.LocalID}.String()
		if p := br.GetPortalByGUIDIfExists(candGUID); p != nil && len(p.MXID) > 0 {
			candPortal = p
			break
		}
	}
	if candPortal == nil {
		return nil
	}

	if parsed.Service == "any" {
		// Migrate the existing concrete-service portal to the current "any;-;" GUID
		// so outbound sends target the active BlueBubbles chat while keeping the old
		// GUID aliased in merged_chat.
		if candPortal.reID(targetGUID) {
			return candPortal
		}
		if rebound := br.GetPortalByGUIDIfExists(targetGUID); rebound != nil && len(rebound.MXID) > 0 {
			return rebound
		}
		return candPortal
	}

	// Existing portal is already "any;-;"; alias targetGUID -> candPortal.GUID.
	br.portalsLock.Lock()
	if br.DB != nil && br.DB.MergedChat != nil {
		br.DB.MergedChat.Set(nil, candPortal.GUID, targetGUID)
	}
	br.portalsByGUID[targetGUID] = candPortal
	candPortal.addSecondaryGUIDs([]string{targetGUID})
	br.portalsLock.Unlock()
	return candPortal
}

func (br *IMBridge) GetAllPortals() []*Portal {
	return br.dbPortalsToPortals(br.DB.Portal.GetAllWithMXID())
}

// filteredPortals returns the portals with a room for the SMS filter categories
// of a DM with localID. Plain aliases are handled by updatePortalMeta.
func (br *IMBridge) filteredPortals(localID string) []*Portal {
	// reID changes a portal's row and identity under this lock, so a row read
	// before taking it could load the portal again under its old GUID.
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	portals := br.unlockedDBPortalsToPortals(br.DB.Portal.FilteredFor(localID))
	return slices.DeleteFunc(portals, func(portal *Portal) bool {
		return portal == nil || !portal.IsPrivateChat() || imessage.StripSMSFilterSuffix(portal.Identifier.LocalID) != localID
	})
}

func (br *IMBridge) FindPortalsByThreadID(threadID string) []*Portal {
	return br.dbPortalsToPortals(br.DB.Portal.FindByThreadID(threadID))
}

func (br *IMBridge) dbPortalsToPortals(dbPortals []*database.Portal) []*Portal {
	br.portalsLock.Lock()
	defer br.portalsLock.Unlock()
	return br.unlockedDBPortalsToPortals(dbPortals)
}

func (br *IMBridge) unlockedDBPortalsToPortals(dbPortals []*database.Portal) []*Portal {
	output := make([]*Portal, len(dbPortals))
	for index, dbPortal := range dbPortals {
		if dbPortal == nil {
			continue
		}
		portal, ok := br.portalsByGUID[dbPortal.GUID]
		if !ok {
			portal = br.loadDBPortal(nil, dbPortal, "")
		}
		output[index] = portal
	}
	return output
}

func (br *IMBridge) loadDBPortal(txn dbutil.Execable, dbPortal *database.Portal, guid string) *Portal {
	if dbPortal == nil {
		if guid == "" {
			return nil
		}
		dbPortal = br.DB.Portal.New()
		dbPortal.GUID = guid
		dbPortal.Insert(txn)
	} else if guid != dbPortal.GUID {
		aliasedPortal, ok := br.portalsByGUID[dbPortal.GUID]
		if ok {
			br.portalsByGUID[guid] = aliasedPortal
			return aliasedPortal
		}
	}
	portal := br.NewPortal(dbPortal)
	br.portalsByGUID[portal.GUID] = portal
	if portal.IsPrivateChat() {
		portal.SecondaryGUIDs = br.DB.MergedChat.GetAllForTarget(portal.GUID)
		for _, sourceGUID := range portal.SecondaryGUIDs {
			br.portalsByGUID[sourceGUID] = portal
		}
	}
	if len(portal.MXID) > 0 {
		br.portalsByMXID[portal.MXID] = portal
	}
	return portal
}

// portalLoggers returns a portal's loggers for guid. The maulogger wraps its
// own copy of the zerolog logger rather than pointing at portal.zlog, so a
// goroutine holding a copy of it doesn't race reID replacing portal.zlog (#63).
func portalLoggers(br *IMBridge, guid string) (zerolog.Logger, log.Logger) {
	zlog := br.ZLog.With().Str("portal_guid", guid).Logger()
	wrapped := zlog
	return zlog, maulogadapt.ZeroAsMau(&wrapped)
}

func (br *IMBridge) NewPortal(dbPortal *database.Portal) *Portal {
	portal := &Portal{
		Portal: dbPortal,
		bridge: br,

		Identifier:     imessage.ParseIdentifier(dbPortal.GUID),
		Events:         make(chan imessage.Event, 100),
		MatrixMessages: make(chan *event.Event, 100),
		loopPause:      make(chan chan struct{}),
		stop:           make(chan struct{}),
		loopDone:       make(chan struct{}),
	}
	portal.zlog, portal.log = portalLoggers(br, dbPortal.GUID)
	if portal.Identifier.Service == "any" && br.DB != nil && br.DB.KV != nil {
		if savedSvc := br.DB.KV.Get(database.KVPortalServicePrefix + dbPortal.GUID); savedSvc != "" && savedSvc != "any" {
			portal.lastSeenService = savedSvc
		}
		portal.serviceLoaded = true
	}
	if portal.MXID != "" && portal.IsPrivateChat() && imessage.StripSMSFilterSuffix(portal.Identifier.LocalID) != portal.Identifier.LocalID {
		portal.filtered = &filteredDM{}
	}
	go portal.handleMessageLoop()
	return portal
}

const defaultTimeoutDedupTTL = 5 * time.Minute

type SentMessage struct {
	EventID   id.EventID
	Timestamp time.Time
	ExpiresAt time.Time
}

type Portal struct {
	*database.Portal

	bridge *IMBridge
	// Deprecated
	log  log.Logger
	zlog zerolog.Logger

	SecondaryGUIDs []string

	Events         chan imessage.Event
	MatrixMessages chan *event.Event
	// loopPause hands the loop a channel to wait on until it is closed.
	// backfillLock is held while it is paused, and loopResume is the channel
	// it waits on then.
	loopPause    chan chan struct{}
	loopResume   chan struct{}
	backfillLock sync.Mutex
	// startupResume is the newest message stored before startup or before the
	// room was created, until a backfill from there succeeds. Its timestamp is
	// 0 if there was none. backfillResumeSaved is whether it is also in the
	// database, which it is once a live message is stored after it. Changing
	// either takes br.portalsLock, and startupResume also takes backfillLock:
	// a new room's backfill may start without the loop being parked. The
	// exception is updateTrigger, which explains itself.
	startupResume       *database.Message
	backfillResumeSaved bool
	// trigger is the live message that created the room, until it and
	// everything queued behind it is handled. It is guarded by br.portalsLock.
	trigger *roomTrigger

	sendMu         sync.RWMutex
	stopped        atomic.Bool
	redirectTarget atomic.Pointer[Portal]
	stop           chan struct{}
	stopOnce       sync.Once
	loopDone       chan struct{}

	filtered       *filteredDM
	roomCreateLock sync.Mutex
	// Take reIDLock before other portal locks. Room creation takes
	// roomCreateLock before backfillLock. Re-ID and filtered handover only
	// try roomCreateLock while paused and resume before waiting for it.
	// Take br.portalsLock last and release it before Matrix requests.
	reIDLock         sync.Mutex
	messageDedup     map[string]SentMessage
	messageDedupLock sync.Mutex
	Identifier       imessage.Identifier

	userIsTyping bool
	typingLock   sync.Mutex

	lastSeenService  string
	serviceLoaded    bool
	serviceLock      sync.RWMutex
	roomFeaturesLock sync.Mutex
}

var (
	_ bridge.Portal                    = (*Portal)(nil)
	_ bridge.ReadReceiptHandlingPortal = (*Portal)(nil)
	_ bridge.TypingPortal              = (*Portal)(nil)
	_ bridge.MembershipHandlingPortal  = (*Portal)(nil)
	_ bridge.MetaHandlingPortal        = (*Portal)(nil)
	//	_ bridge.DisappearingPortal = (*Portal)(nil)
)

func (portal *Portal) knownService() string {
	if portal.Identifier.Service != "" && portal.Identifier.Service != "any" {
		return portal.Identifier.Service
	}
	portal.serviceLock.RLock()
	svc := portal.lastSeenService
	loaded := portal.serviceLoaded
	portal.serviceLock.RUnlock()
	if svc != "" && svc != "any" {
		return svc
	}
	if !loaded && portal.bridge != nil && portal.bridge.DB != nil && portal.bridge.DB.KV != nil {
		saved := portal.bridge.DB.KV.Get(database.KVPortalServicePrefix + portal.GUID)
		portal.serviceLock.Lock()
		if portal.lastSeenService == "" && saved != "" && saved != "any" {
			portal.lastSeenService = saved
		}
		portal.serviceLoaded = true
		svc = portal.lastSeenService
		portal.serviceLock.Unlock()
		if svc != "" && svc != "any" {
			return svc
		}
	}
	if portal.LastSeenHandle != "" {
		if parsed := imessage.ParseIdentifier(portal.LastSeenHandle); parsed.Service != "" && parsed.Service != "any" {
			return parsed.Service
		}
	}
	return ""
}

func (portal *Portal) effectiveService() string {
	if svc := portal.knownService(); svc != "" {
		return svc
	}
	return "iMessage"
}

func (portal *Portal) noteMessageService(service string) {
	if portal.Identifier.Service != "any" || service == "" || service == "any" {
		return
	}
	wasManageable := portal.canManageGroup()
	portal.serviceLock.Lock()
	changed := portal.lastSeenService != service
	if changed {
		portal.lastSeenService = service
	}
	portal.serviceLoaded = true
	portal.serviceLock.Unlock()
	if changed {
		if portal.bridge != nil && portal.bridge.DB != nil && portal.bridge.DB.KV != nil {
			portal.bridge.DB.KV.Set(database.KVPortalServicePrefix+portal.GUID, service)
		}
		if len(portal.MXID) > 0 {
			portal.log.Debugfln("Updated effective service for %s to %s", portal.GUID, service)
			portal.UpdateBridgeInfo()
			if !wasManageable && portal.canManageGroup() {
				portal.syncPowerLevels()
			}
		}
	}
}

func (portal *Portal) IsEncrypted() bool {
	return portal.Encrypted
}

func (portal *Portal) MarkEncrypted() {
	portal.Encrypted = true
	portal.Update(nil)
}

func (portal *Portal) ReceiveMatrixEvent(_ bridge.User, evt *event.Event) {
	if !portal.enqueueMatrixEvent(evt) {
		target := portal.resolveRedirectTarget()
		if target == portal {
			target = nil
		}
		portal.handleDrainedMatrixEvent(evt, target)
	}
}

func (portal *Portal) stopLoop() {
	portal.stopLoopInto(nil)
}

// stopLoopInto stops handleMessageLoop and forwards any buffered messages to
// target.Messages. Ordering across a concurrent merge or re-ID is best-effort,
// matching the pre-existing concurrent-loop behavior on master.
func (portal *Portal) stopLoopInto(target *Portal) {
	portal.stopOnce.Do(func() {
		if target != nil && target != portal {
			portal.redirectTarget.Store(target)
		}
		portal.stopped.Store(true)
		if portal.stop != nil {
			close(portal.stop)
		}
	})
}

func (portal *Portal) resolveRedirectTarget() *Portal {
	cur := portal.redirectTarget.Load()
	for hops := 0; cur != nil && hops < 8; hops++ {
		next := cur.redirectTarget.Load()
		if next == nil || next == cur {
			break
		}
		cur = next
	}
	return cur
}

// enqueue synchronizes admission to portal.Events with handleMessageLoop
// shutdown so no accepted send can occur after the loop's final drain.
func (portal *Portal) enqueue(evt imessage.Event, timeout time.Duration) (enqueued bool, stopped bool) {
	portal.sendMu.RLock()
	defer portal.sendMu.RUnlock()
	if portal.stopped.Load() {
		return false, true
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case portal.Events <- evt:
		return true, false
	case <-portal.stop:
		return false, true
	case <-timer.C:
		return false, false
	}
}

func (portal *Portal) enqueueMatrixEvent(evt *event.Event) bool {
	portal.sendMu.RLock()
	defer portal.sendMu.RUnlock()
	if portal.stopped.Load() {
		return false
	}
	select {
	case portal.MatrixMessages <- evt:
		return true
	case <-portal.stop:
		return false
	}
}

func (portal *Portal) handleDrainedEvent(evt imessage.Event, target *Portal) {
	for hops := 0; target != nil && hops < 8; hops++ {
		if resolved := target.resolveRedirectTarget(); resolved != nil {
			target = resolved
		}
		if len(target.MXID) == 0 {
			break
		}
		ok, stopped := target.enqueue(evt, PortalBufferTimeout)
		if ok {
			return
		}
		if !stopped {
			break
		}
		next := target.resolveRedirectTarget()
		if next == nil || next == target {
			break
		}
		target = next
	}
	if msg, ok := evt.(imessage.MessageEvent); ok {
		imessage.RemoveTempFiles(msg.Message)
	}
}

func (portal *Portal) handleDrainedMatrixEvent(evt *event.Event, target *Portal) {
	if evt == nil {
		return
	}
	for hops := 0; target != nil && hops < 8; hops++ {
		if resolved := target.resolveRedirectTarget(); resolved != nil {
			target = resolved
		}
		if len(target.MXID) == 0 {
			break
		}
		if target.enqueueMatrixEvent(evt) {
			return
		}
		next := target.resolveRedirectTarget()
		if next == nil || next == target {
			break
		}
		target = next
	}
	portal.log.Warnfln("Dropping drained Matrix event %s (%s) after portal stopped without active redirect target", evt.ID, evt.Type)
	if portal.bridge != nil && portal.bridge.Config != nil && portal.MXID != "" &&
		(evt.Type == event.EventMessage || evt.Type == event.EventSticker || evt.Type == event.EventReaction || evt.Type == event.EventRedaction) {
		portal.sendErrorMessage(evt, errors.New("portal closed before event could be bridged"), "Portal closed before event could be bridged", true, status.MsgStatusPermFailure)
	}
}

func (portal *Portal) removeSecondaryGUID(target string) {
	filtered := portal.SecondaryGUIDs[:0]
	for _, guid := range portal.SecondaryGUIDs {
		if guid != target {
			filtered = append(filtered, guid)
		}
	}
	portal.SecondaryGUIDs = filtered
}

func (portal *Portal) addSecondaryGUIDs(guids []string) {
	portal.SecondaryGUIDs = append(portal.SecondaryGUIDs, guids...)
	sort.Strings(portal.SecondaryGUIDs)
	filtered := portal.SecondaryGUIDs[:0]
	for i, guid := range portal.SecondaryGUIDs {
		if i >= len(portal.SecondaryGUIDs)-1 || guid != portal.SecondaryGUIDs[i+1] {
			filtered = append(filtered, guid)
		}
	}
	portal.SecondaryGUIDs = filtered
}

// joinedMembersSnapshot holds the joined members StartupSync fetched for each
// room, so the syncs right after it don't fetch them again. The member maps
// are never modified: a room whose membership the bridge changes is dropped
// instead, so later readers fetch it fresh.
type joinedMembersSnapshot map[id.RoomID]map[id.UserID]mautrix.JoinedMember

func (portal *Portal) SyncParticipants(chatInfo *imessage.ChatInfo) (memberIDs []id.UserID) {
	return portal.syncParticipants(chatInfo, nil)
}

func (portal *Portal) syncParticipants(chatInfo *imessage.ChatInfo, snapshot joinedMembersSnapshot) (memberIDs []id.UserID) {
	var joined map[id.UserID]mautrix.JoinedMember
	if portal.MXID != "" {
		var ok bool
		if joined, ok = snapshot[portal.MXID]; !ok {
			membersResp, err := portal.MainIntent().JoinedMembers(portal.MXID)
			if err != nil {
				portal.log.Warnfln("Failed to get members in room to remove extra members: %v", err)
			} else {
				joined = membersResp.Joined
			}
		}
	}
	portal.zlog.Debug().
		Int("chat_info_member_count", len(chatInfo.Members)).
		Int("room_member_count", len(joined)).
		Msg("Syncing participants")
	changed := false
	inChat := make(map[id.UserID]bool, len(chatInfo.Members))
	for _, member := range chatInfo.Members {
		puppet := portal.bridge.GetPuppetByLocalID(member)
		puppet.Sync()
		memberIDs = append(memberIDs, puppet.MXID)
		inChat[puppet.MXID] = true
		if portal.MXID != "" {
			if _, ok := joined[puppet.MXID]; !ok {
				changed = true
			}
			err := puppet.Intent.EnsureJoined(portal.MXID)
			if err != nil {
				portal.log.Warnfln("Failed to make puppet of %s join %s: %v", member, portal.MXID, err)
			}
		}
	}
	for userID := range joined {
		if inChat[userID] || userID == portal.bridge.Bot.UserID || userID == portal.bridge.user.MXID {
			continue
		}
		changed = true
		portal.log.Debugfln("Removing %s as they don't seem to be in the group anymore", userID)
		_, err := portal.MainIntent().KickUser(portal.MXID, &mautrix.ReqKickUser{
			Reason: "user is no longer in group",
			UserID: userID,
		})
		if err != nil {
			portal.log.Errorfln("Failed to remove %s: %v", userID, err)
		}
	}
	if changed {
		delete(snapshot, portal.MXID)
	}
	return memberIDs
}

func (portal *Portal) UpdateName(name string, intent *appservice.IntentAPI) *id.EventID {
	if portal.Name != name || intent != nil {
		if intent == nil {
			intent = portal.MainIntent()
		}
		resp, err := intent.SetRoomName(portal.MXID, name)
		if mainIntent := portal.MainIntent(); errors.Is(err, mautrix.MForbidden) && intent != mainIntent {
			resp, err = mainIntent.SetRoomName(portal.MXID, name)
		}
		if err != nil {
			portal.log.Warnln("Failed to set room name:", err)
			return nil
		}
		if portal.storeMeta(func() { portal.Name = name }) {
			portal.UpdateBridgeInfo()
		}
		return &resp.EventID
	}
	return nil
}

func (portal *Portal) SyncWithInfo(chatInfo *imessage.ChatInfo) {
	portal.syncWithInfo(chatInfo, nil)
}

func (portal *Portal) syncWithInfo(chatInfo *imessage.ChatInfo, members joinedMembersSnapshot) {
	portal.zlog.Debug().Interface("chat_info", chatInfo).Msg("Syncing with chat info")
	if chatInfo.Service != "" {
		portal.noteMessageService(chatInfo.Service)
	}
	threadChanged := false
	if chatInfo.ThreadID != "" && chatInfo.ThreadID != portal.ThreadID {
		portal.log.Infofln("Found portal thread ID in sync: %s (prev: %s)", chatInfo.ThreadID, portal.ThreadID)
		threadChanged = portal.storeMeta(func() { portal.ThreadID = chatInfo.ThreadID })
	}
	if len(chatInfo.DisplayName) > 0 && portal.UpdateName(chatInfo.DisplayName, nil) != nil {
		threadChanged = false // UpdateName already published the new thread ID.
	}
	if !portal.IsPrivateChat() && chatInfo.Members != nil {
		portal.syncParticipants(chatInfo, members)
	}
	if threadChanged {
		portal.UpdateBridgeInfo()
	}
}

// userJoined reports whether the bridge user is known to be in the room. With
// a snapshot, only the members it fetched count: the state store may hold a
// join from before a restart that a failed fetch didn't refresh. Without
// one, the state store counts, which live member events keep current.
func (portal *Portal) userJoined(members joinedMembersSnapshot) bool {
	if members != nil {
		_, ok := members[portal.MXID][portal.bridge.user.MXID]
		return ok
	}
	return portal.bridge.StateStore.IsInRoom(portal.MXID, portal.bridge.user.MXID)
}

func (portal *Portal) ensureUserInvited(user *User) {
	user.ensureInvited(portal.MainIntent(), portal.MXID, portal.IsPrivateChat())
}

func (portal *Portal) Sync(backfill bool) {
	portal.sync(backfill, nil)
}

// sync is Sync reusing the room's joined members from members if it has them.
// A nil members trusts the state store for whether the user is joined; a
// non-nil one, even empty, trusts only its own entries (see userJoined).
func (portal *Portal) sync(backfill bool, members joinedMembersSnapshot) {
	if len(portal.MXID) == 0 {
		portal.log.Infoln("Creating Matrix room due to sync")
		err := portal.CreateMatrixRoom(nil, nil)
		if err != nil {
			portal.log.Errorln("Failed to create portal room:", err)
		}
		return
	}

	if !backfill && portal.filtered != nil && !portal.filtered.complete.Load() {
		if _, ok := portal.syncFilteredRoom(false); !ok {
			return
		}
	}

	// hungryserv rejects inviting a joined user with a 403 that costs a round
	// trip per room, so skip the invite when the user is known to be joined.
	if !portal.userJoined(members) {
		portal.ensureUserInvited(portal.bridge.user)
	}
	portal.addToSpace(portal.bridge.user)
	portal.syncPowerLevels()

	if !portal.IsPrivateChat() {
		chatInfo, err := portal.bridge.IM.GetChatInfo(portal.GUID)
		if err != nil {
			portal.log.Errorln("Failed to get chat info:", err)
		}
		if chatInfo != nil {
			portal.syncWithInfo(chatInfo, members)
		} else {
			portal.log.Warnln("Didn't get any chat info")
		}

		avatar, err := portal.bridge.IM.GetGroupAvatar(portal.GUID)
		if err != nil {
			portal.log.Warnln("Failed to get avatar:", err)
		} else if avatar != nil {
			portal.UpdateAvatar(avatar, portal.MainIntent())
		}
	} else if portal.filtered == nil || portal.MainIntent() == portal.GetDMPuppet().Intent {
		portal.GetDMPuppet().Sync()
	}

	if backfill && portal.bridge.Config.Bridge.Backfill.Enable {
		portal.lockBackfill()
		defer portal.unlockBackfill()
		// The loop may have exited while we waited for it to park.
		if !portal.stopped.Load() {
			portal.forwardBackfill()
		}
	}
}

type CustomReadReceipt struct {
	Timestamp          int64  `json:"ts,omitempty"`
	DoublePuppetSource string `json:"fi.mau.double_puppet_source,omitempty"`
}

type CustomReadMarkers struct {
	mautrix.ReqSetReadMarkers
	ReadExtra      CustomReadReceipt `json:"com.beeper.read.extra"`
	FullyReadExtra CustomReadReceipt `json:"com.beeper.fully_read.extra"`
}

func (portal *Portal) markRead(intent *appservice.IntentAPI, eventID id.EventID, readAt time.Time) error {
	if intent == nil {
		return nil
	}

	var extra CustomReadReceipt
	if intent.IsCustomPuppet || intent == portal.bridge.user.getDoublePuppetIntent() {
		extra.DoublePuppetSource = portal.bridge.Name
	}
	if !readAt.IsZero() {
		extra.Timestamp = readAt.UnixMilli()
	}
	content := CustomReadMarkers{
		ReqSetReadMarkers: mautrix.ReqSetReadMarkers{
			Read:      eventID,
			FullyRead: eventID,
		},
		ReadExtra:      extra,
		FullyReadExtra: extra,
	}
	return portal.bridge.user.retryAsDoublePuppet(intent, "marking read", func(intent *appservice.IntentAPI) error {
		return intent.SetReadMarkers(portal.MXID, &content)
	})
}

func (portal *Portal) HandleiMessageReadReceipt(rr *imessage.ReadReceipt) {
	if len(portal.MXID) == 0 {
		return
	}
	var intent *appservice.IntentAPI
	if rr.IsFromMe {
		intent = portal.bridge.user.getDoublePuppetIntent()
	} else if rr.SenderGUID == rr.ChatGUID {
		intent = portal.MainIntent()
	} else {
		portal.log.Debugfln("Dropping unexpected read receipt %+v", *rr)
		return
	}
	if intent == nil {
		return
	}

	if message := portal.bridge.DB.Message.GetLastByGUID(portal.GUID, rr.ReadUpTo); message != nil {
		err := portal.markRead(intent, message.MXID, rr.ReadAt)
		if err != nil {
			portal.log.Warnfln("Failed to send read receipt for %s from %s: %v", message.MXID, intent.UserID, err)
		}
	} else if tapback := portal.bridge.DB.Tapback.GetByTapbackGUID(portal.GUID, rr.ReadUpTo); tapback != nil {
		err := portal.markRead(intent, tapback.MXID, rr.ReadAt)
		if err != nil {
			portal.log.Warnfln("Failed to send read receipt for %s from %s: %v", tapback.MXID, intent.UserID, err)
		}
	} else {
		portal.log.Debugfln("Dropping read receipt for %s: not found in db messages or tapbacks", rr.ReadUpTo)
	}
}

func (portal *Portal) handleMessageLoop() {
	defer func() {
		// Wait for any in-flight enqueue callers to finish after portal.stop closed,
		// then drain all accepted messages while holding sendMu.Lock so no new send
		// can slip in after the drain.
		portal.sendMu.Lock()
		var drained []imessage.Event
		for {
			select {
			case evt := <-portal.Events:
				drained = append(drained, evt)
			default:
				goto drainedMessages
			}
		}
	drainedMessages:
		var drainedMatrix []*event.Event
		for {
			select {
			case evt := <-portal.MatrixMessages:
				if evt != nil {
					drainedMatrix = append(drainedMatrix, evt)
				}
			default:
				goto drainedAll
			}
		}
	drainedAll:
		target := portal.resolveRedirectTarget()
		portal.sendMu.Unlock()

		for _, evt := range drained {
			portal.handleDrainedEvent(evt, target)
		}
		for _, evt := range drainedMatrix {
			portal.handleDrainedMatrixEvent(evt, target)
		}
		if portal.loopDone != nil {
			close(portal.loopDone)
		}
	}()
	for {
		select {
		case <-portal.stop:
			return
		default:
		}
		var start time.Time
		var thing string
		select {
		case <-portal.stop:
			return
		case evt := <-portal.Events:
			start = time.Now()
			switch evt := evt.(type) {
			case imessage.MessageEvent:
				thing = "iMessage"
				portal.HandleiMessage(evt.Message)
			case *imessage.ReadReceipt:
				thing = "read receipt"
				portal.HandleiMessageReadReceipt(evt)
			case *imessage.SendMessageStatus:
				thing = "message status"
				portal.HandleiMessageSendMessageStatus(evt)
			case *imessage.TypingNotification, *imessage.ChatInfo:
				thing = "unexpected event"
			}
			portal.updateTrigger(evt)
		case resume := <-portal.loopPause:
			thing = "loop pause"
			start = time.Now()
			<-resume
		case evt := <-portal.MatrixMessages:
			start = time.Now()
			switch evt.Type {
			case event.EventMessage, event.EventSticker:
				thing = "Matrix message"
				portal.HandleMatrixMessage(evt)
			case event.EventRedaction:
				thing = "Matrix redaction"
				portal.HandleMatrixRedaction(evt)
			case event.EventReaction:
				thing = "Matrix reaction"
				portal.HandleMatrixReaction(evt)
			case event.StateRoomName, event.StateRoomAvatar:
				thing = "Matrix room metadata"
				portal.handleMatrixMetaEvent(evt)
			default:
				thing = "unsupported Matrix event"
				portal.log.Warnln("Unsupported event type %+v in portal message channel", evt.Type)
			}
		}
		portal.log.Debugfln("Handled %s in %s (queued: %d/%d)", thing, time.Since(start), len(portal.Events), len(portal.MatrixMessages))
	}
}

func (portal *Portal) HandleiMessageSendMessageStatus(msgStatus *imessage.SendMessageStatus) {
	var eventID id.EventID
	if msg := portal.bridge.DB.Message.GetLastByGUID(portal.GUID, msgStatus.GUID); msg != nil {
		eventID = msg.MXID
	} else if tapback := portal.bridge.DB.Tapback.GetByTapbackGUID(portal.GUID, msgStatus.GUID); tapback != nil {
		eventID = tapback.MXID
	} else {
		portal.log.Debugfln("Dropping send message status for %s: not found in db messages or tapbacks", msgStatus.GUID)
		return
	}
	portal.log.Debugfln("Processing message status with type %s/%s for event %s/%s in %s/%s", msgStatus.Status, msgStatus.StatusCode, eventID, msgStatus.GUID, portal.MXID, msgStatus.ChatGUID)
	switch msgStatus.Status {
	case "delivered":
		go portal.bridge.SendRawMessageCheckpoint(&status.MessageCheckpoint{
			EventID:    eventID,
			RoomID:     portal.MXID,
			Step:       status.MsgStepRemote,
			Timestamp:  jsontime.UnixMilliNow(),
			Status:     status.MsgStatusDelivered,
			ReportedBy: status.MsgReportedByBridge,
		})
		if portal.IsPrivateChat() {
			send := portal.successMessageStatus(eventID, []id.UserID{portal.MainIntent().UserID})
			go send()
		}
	case "sent":
		portal.sendSuccessCheckpoint(eventID)
	case "failed":
		evt, err := portal.MainIntent().GetEvent(portal.MXID, eventID)
		if err != nil {
			portal.log.Warnfln("Failed to lookup event %s/%s %s/%s: %v", string(eventID), portal.MXID, msgStatus.GUID, msgStatus.ChatGUID, err)
			return
		}
		errString := "internal error"
		humanReadableError := "internal error"
		if len(msgStatus.Message) != 0 {
			humanReadableError = msgStatus.Message
			if len(msgStatus.StatusCode) != 0 {
				errString = fmt.Sprintf("%s: %s", msgStatus.StatusCode, msgStatus.Message)
			} else {
				errString = msgStatus.Message
			}
		} else if len(msgStatus.StatusCode) != 0 {
			errString = msgStatus.StatusCode
		}
		portal.sendErrorMessage(evt, errors.New(errString), humanReadableError, true, status.MsgStatusPermFailure)
	default:
		portal.log.Warnfln("Unrecognized message status type %s", msgStatus.Status)
	}
}

func (portal *Portal) canManageGroup() bool {
	return !portal.IsPrivateChat() &&
		portal.bridge.IM.Capabilities().PrivateAPI &&
		portal.knownService() == "iMessage"
}

func (portal *Portal) GetBasePowerLevels() *event.PowerLevelsEventContent {
	anyone := 0
	moderator := 50
	nope := 99
	inviteLevel := nope
	kickLevel := nope
	users := map[id.UserID]int{
		portal.MainIntent().UserID: 100,
		portal.bridge.Bot.UserID:   100,
	}
	if portal.canManageGroup() {
		inviteLevel = moderator
		kickLevel = moderator
		if portal.bridge.user != nil && portal.bridge.user.MXID != "" {
			users[portal.bridge.user.MXID] = moderator
		}
	}
	return &event.PowerLevelsEventContent{
		UsersDefault:    anyone,
		EventsDefault:   anyone,
		RedactPtr:       &anyone,
		StateDefaultPtr: &nope,
		BanPtr:          &nope,
		InvitePtr:       &inviteLevel,
		KickPtr:         &kickLevel,
		Users:           users,
		Events: map[string]int{
			event.StateRoomName.Type:   anyone,
			event.StateRoomAvatar.Type: anyone,
			event.StateTopic.Type:      anyone,
		},
	}
}

func (portal *Portal) syncPowerLevels() {
	if len(portal.MXID) == 0 {
		return
	}
	intent := portal.MainIntent()
	if intent == nil || intent.Client == nil {
		return
	}
	pls, err := intent.PowerLevels(portal.MXID)
	if err != nil {
		portal.zlog.Warn().Err(err).Msg("Failed to get power levels")
	} else if portal.updatePowerLevels(pls) {
		resp, err := intent.SetPowerLevels(portal.MXID, pls)
		if err != nil {
			portal.zlog.Warn().Err(err).Msg("Failed to update power levels")
		} else {
			portal.zlog.Debug().Str("event_id", resp.EventID.String()).Msg("Updated power levels")
		}
	}
}

func (portal *Portal) updatePowerLevels(pl *event.PowerLevelsEventContent) bool {
	changed := pl.EnsureUserLevel(portal.bridge.Bot.UserID, 100)
	if portal.canManageGroup() && portal.bridge.user != nil && portal.bridge.user.MXID != "" {
		moderator := 50
		if pl.Invite() > moderator {
			pl.InvitePtr = &moderator
			changed = true
		}
		if pl.Kick() > moderator {
			pl.KickPtr = &moderator
			changed = true
		}
		if pl.GetUserLevel(portal.bridge.user.MXID) < moderator {
			if pl.EnsureUserLevel(portal.bridge.user.MXID, moderator) {
				changed = true
			}
		}
	}
	return changed
}

func (portal *Portal) getBridgeInfoStateKey() string {
	key := fmt.Sprintf("%s://%s/%s",
		bridgeInfoProto, strings.ToLower(portal.Identifier.Service), portal.GUID)
	if len(key) > 255 {
		key = fmt.Sprintf("%s://%s/%s", bridgeInfoProto, strings.ToLower(portal.Identifier.Service), sha256.Sum256([]byte(portal.GUID)))
	}
	return key
}

func (portal *Portal) getBridgeInfo() (string, CustomBridgeInfoContent) {
	effectiveSvc := portal.effectiveService()
	// storeMeta may be changing these for a rename or a new thread ID.
	portal.bridge.portalsLock.Lock()
	name, avatarURL, threadID := portal.Name, portal.AvatarURL, portal.ThreadID
	portal.bridge.portalsLock.Unlock()
	bridgeInfo := CustomBridgeInfoContent{
		BridgeEventContent: event.BridgeEventContent{
			BridgeBot: portal.bridge.Bot.UserID,
			Creator:   portal.MainIntent().UserID,
			Protocol: event.BridgeInfoSection{
				ID:          "imessage",
				DisplayName: "iMessage",
				AvatarURL:   id.ContentURIString(portal.bridge.Config.AppService.Bot.Avatar),
				ExternalURL: "https://support.apple.com/messages",
			},
		},
		Channel: CustomBridgeInfoSection{
			BridgeInfoSection: event.BridgeInfoSection{
				ID:          portal.Identifier.LocalID,
				DisplayName: name,
				AvatarURL:   avatarURL.CUString(),
			},

			GUID:     portal.GUID,
			ThreadID: threadID,
			IsGroup:  portal.Identifier.IsGroup,
			Service:  effectiveSvc,

			SendStatusStart: portal.bridge.SendStatusStartTS,
			TimeoutSeconds:  portal.bridge.Config.Bridge.MaxHandleSeconds,
		},
	}
	switch effectiveSvc {
	case "SMS", "RCS":
		bridgeInfo.Protocol.ID = "imessage-sms"
		bridgeInfo.Protocol.DisplayName = "iMessage (" + effectiveSvc + ")"
	default:
		bridgeInfo.Protocol.ID = "imessagego"
	}
	if portal.IsPrivateChat() {
		bridgeInfo.BeeperRoomType = "dm"
		bridgeInfo.BeeperRoomTypeV2 = "dm"
	}
	return portal.getBridgeInfoStateKey(), bridgeInfo
}

// UpdateBridgeInfo republishes the bridge info and functional members state.
func (portal *Portal) UpdateBridgeInfo() {
	portal.updateBridgeInfo()
}

// updateBridgeInfo is UpdateBridgeInfo, but reports whether every bridge info
// and functional members write succeeded (or there was no room to update), so
// a startup migration can be retried on the next start. Room features are
// published too but aren't part of the result.
func (portal *Portal) updateBridgeInfo() bool {
	if len(portal.MXID) == 0 {
		portal.log.Debugln("Not updating bridge info: no Matrix room created")
		return true
	}
	intent := portal.MainIntent()
	if portal.Encrypted && intent != portal.bridge.Bot && portal.IsPrivateChat() {
		intent = portal.bridge.Bot
	}
	if intent == nil || intent.Client == nil {
		return false
	}
	portal.log.Debugln("Updating bridge info...")
	ok := true
	stateKey, content := portal.getBridgeInfo()
	_, err := intent.SendStateEvent(portal.MXID, event.StateBridge, stateKey, content)
	if err != nil {
		portal.log.Warnln("Failed to update m.bridge:", err)
		ok = false
	}
	_, err = intent.SendStateEvent(portal.MXID, event.StateHalfShotBridge, stateKey, content)
	if err != nil {
		portal.log.Warnln("Failed to update uk.half-shot.bridge:", err)
		ok = false
	}
	// Rooms created before functional members were added to the initial state
	// get them here. The sending intent is the main intent or the bridge bot,
	// both of which have power level 100 (state default is 99).
	_, err = intent.SendStateEvent(portal.MXID, StateElementFunctionalMembers, "", portal.getFunctionalMembers())
	if err != nil {
		portal.log.Warnln("Failed to update io.element.functional_members:", err)
		ok = false
	}
	portal.UpdateRoomFeatures()
	return ok
}

// getFunctionalMembers marks the bridge bot as a service member, like bridgev2
// does, so Beeper and Element don't count it as a participant (a DM portal has
// the user, the contact's ghost and the bot).
func (portal *Portal) getFunctionalMembers() *ElementFunctionalMembersContent {
	return &ElementFunctionalMembersContent{
		ServiceMembers: []id.UserID{portal.bridge.Bot.UserID},
	}
}

func (portal *Portal) GetEncryptionEventContent() (evt *event.EncryptionEventContent) {
	evt = &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1}
	if rot := portal.bridge.Config.Bridge.Encryption.Rotation; rot.EnableCustom {
		evt.RotationPeriodMillis = rot.Milliseconds
		evt.RotationPeriodMessages = rot.Messages
	}
	return
}

func (portal *Portal) shouldSetDMRoomMetadata() bool {
	return !portal.IsPrivateChat() ||
		portal.bridge.Config.Bridge.PrivateChatPortalMeta == "always" ||
		(portal.IsEncrypted() && portal.bridge.Config.Bridge.PrivateChatPortalMeta != "never")
}

// getRoomCreateContent builds the createRoom request and returns the room
// features included in it (nil if capabilities are not yet known).
func (portal *Portal) getRoomCreateContent() (*mautrix.ReqCreateRoom, *RoomFeatures) {
	bridgeInfoStateKey, bridgeInfo := portal.getBridgeInfo()
	emptyStateKey := ""

	initialState := []*event.Event{{
		Type: event.StatePowerLevels,
		Content: event.Content{
			Parsed: portal.GetBasePowerLevels(),
		},
	}, {
		Type:     event.StateBridge,
		Content:  event.Content{Parsed: bridgeInfo},
		StateKey: &bridgeInfoStateKey,
	}, {
		// TODO remove this once https://github.com/matrix-org/matrix-doc/pull/2346 is in spec
		Type:     event.StateHalfShotBridge,
		Content:  event.Content{Parsed: bridgeInfo},
		StateKey: &bridgeInfoStateKey,
	}, {
		Type:     StateElementFunctionalMembers,
		Content:  event.Content{Parsed: portal.getFunctionalMembers()},
		StateKey: &emptyStateKey,
	}}
	features := portal.getRoomFeatures()
	if features != nil {
		initialState = append(initialState, roomFeatureStateEvents(bridgeInfoStateKey, features)...)
	}
	if portal.bridge.Config.Bridge.Encryption.Default {
		initialState = append(initialState, &event.Event{
			Type: event.StateEncryption,
			Content: event.Content{
				Parsed: portal.GetEncryptionEventContent(),
			},
		})
		portal.Encrypted = true
	}
	if !portal.AvatarURL.IsEmpty() && portal.shouldSetDMRoomMetadata() {
		initialState = append(initialState, &event.Event{
			Type: event.StateRoomAvatar,
			Content: event.Content{
				Parsed: event.RoomAvatarEventContent{URL: portal.AvatarURL},
			},
		})
	}

	var invite []id.UserID

	if portal.IsPrivateChat() {
		invite = append(invite, portal.bridge.Bot.UserID)
	}

	autoJoinInvites := portal.bridge.Config.Homeserver.Software == bridgeconfig.SoftwareHungry
	if autoJoinInvites {
		invite = append(invite, portal.bridge.user.MXID)
	}

	creationContent := make(map[string]interface{})
	if !portal.bridge.Config.Bridge.FederateRooms {
		creationContent["m.federate"] = false
	}
	req := &mautrix.ReqCreateRoom{
		Visibility:      "private",
		Name:            portal.Name,
		Invite:          invite,
		Preset:          "private_chat",
		IsDirect:        portal.IsPrivateChat(),
		InitialState:    initialState,
		CreationContent: creationContent,
		RoomVersion:     "11",

		BeeperAutoJoinInvites: autoJoinInvites,
	}
	if !portal.shouldSetDMRoomMetadata() {
		req.Name = ""
	}
	return req, features
}

func (portal *Portal) preCreateDMSync(profileOverride *ProfileOverride) {
	puppet := portal.bridge.GetPuppetByLocalID(portal.Identifier.LocalID)
	puppet.Sync()
	if profileOverride != nil {
		puppet.SyncWithProfileOverride(*profileOverride)
	}
	portal.Name, portal.AvatarURL, portal.AvatarHash = puppet.profileSnapshot()
}

func (portal *Portal) CreateMatrixRoom(chatInfo *imessage.ChatInfo, profileOverride *ProfileOverride) error {
	return portal.createMatrixRoom(chatInfo, profileOverride, nil)
}

// createMatrixRoomForMessage creates the room for a live message, which the
// caller then queues. The initial backfill stops before that message, so that
// it and any later ones are bridged, and notified about, as live messages.
func (portal *Portal) createMatrixRoomForMessage(msg *imessage.MessageHeader) error {
	return portal.createMatrixRoom(nil, nil, msg)
}

func (portal *Portal) createMatrixRoom(chatInfo *imessage.ChatInfo, profileOverride *ProfileOverride, liveMessage *imessage.MessageHeader) error {
	portal.roomCreateLock.Lock()
	defer portal.roomCreateLock.Unlock()
	if len(portal.MXID) > 0 {
		return nil
	}

	intent := portal.MainIntent()
	err := intent.EnsureRegistered()
	if err != nil {
		return err
	}

	if chatInfo == nil {
		portal.log.Debugln("Getting chat info to create Matrix room")
		chatInfo, err = portal.bridge.IM.GetChatInfo(portal.GUID)
		if err != nil && !portal.IsPrivateChat() {
			// If there's no chat info for a group, it probably doesn't exist, and we shouldn't auto-create a Matrix room for it.
			return fmt.Errorf("failed to get chat info: %w", err)
		}
	}
	if chatInfo != nil {
		portal.Name = chatInfo.DisplayName
		portal.ThreadID = chatInfo.ThreadID
		if chatInfo.Service != "" {
			portal.noteMessageService(chatInfo.Service)
		}
	} else {
		portal.log.Warnln("Didn't get any chat info")
	}

	if portal.IsPrivateChat() {
		portal.preCreateDMSync(profileOverride)
	} else {
		avatar, err := portal.bridge.IM.GetGroupAvatar(portal.GUID)
		if err != nil {
			portal.log.Warnln("Failed to get avatar:", err)
		} else if avatar != nil {
			portal.UpdateAvatar(avatar, portal.MainIntent())
		}
	}

	req, sentFeatures := portal.getRoomCreateContent()
	if req.BeeperAutoJoinInvites && !portal.IsPrivateChat() {
		req.Invite = append(req.Invite, portal.SyncParticipants(chatInfo)...)
	}
	resp, err := intent.CreateRoom(req)
	if err != nil {
		return err
	}
	doBackfill := portal.bridge.Config.Bridge.Backfill.Enable && portal.bridge.Config.Bridge.Backfill.InitialLimit > 0
	if doBackfill {
		portal.log.Debugln("Locking backfill (create)")
		// We still hold roomCreateLock. Don't wait for an in-flight event
		// while creating the room.
		portal.pauseLoop(false)
		portal.setStartupResume(&database.Message{})
	}
	portal.setTrigger(liveMessage, !doBackfill)
	portal.MXID = resp.RoomID
	portal.log.Debugln("Storing created room ID", portal.MXID, "in database")
	portal.Update(nil)
	portal.bridge.portalsLock.Lock()
	portal.bridge.portalsByMXID[portal.MXID] = portal
	portal.bridge.portalsLock.Unlock()

	portal.log.Debugln("Updating state store with initial memberships")
	inviteeMembership := event.MembershipInvite
	if req.BeeperAutoJoinInvites {
		inviteeMembership = event.MembershipJoin
	}
	for _, user := range req.Invite {
		portal.bridge.StateStore.SetMembership(portal.MXID, user, inviteeMembership)
	}

	portal.cacheInitialRoomFeatures(portal.getBridgeInfoStateKey(), sentFeatures)

	if portal.Encrypted && !req.BeeperAutoJoinInvites {
		portal.log.Debugln("Ensuring bridge bot is joined to portal")
		err = portal.bridge.Bot.EnsureJoined(portal.MXID)
		if err != nil {
			portal.log.Errorln("Failed to join created portal with bridge bot for e2be:", err)
		}
	}

	if !req.BeeperAutoJoinInvites {
		portal.ensureUserInvited(portal.bridge.user)
	}
	portal.addToSpace(portal.bridge.user)

	if !portal.IsPrivateChat() && !req.BeeperAutoJoinInvites {
		portal.log.Debugln("New portal is group chat, syncing participants")
		portal.SyncParticipants(chatInfo)
	}
	if portal.bridge.Config.Homeserver.Software != bridgeconfig.SoftwareHungry {
		firstEventResp, err := portal.MainIntent().SendMessageEvent(portal.MXID, PortalCreationDummyEvent, struct{}{})
		if err != nil {
			portal.log.Errorln("Failed to send dummy event to mark portal creation:", err)
		} else {
			portal.FirstEventID = firstEventResp.EventID
			portal.Update(nil)
		}
	}
	if doBackfill {
		portal.startInitialBackfill()
	}
	portal.log.Debugln("Finished creating Matrix room")

	return nil
}

// startInitialBackfill backfills a new room in the background, then resumes the
// loop. If the bridge is stopping, the next start does the backfill instead.
func (portal *Portal) startInitialBackfill() {
	if !portal.bridge.beginBackground() {
		portal.resumeLoop()
		return
	}
	go func() {
		defer portal.bridge.background.Done()
		portal.log.Debugln("Starting initial backfill")
		portal.forwardBackfill()
		portal.log.Debugln("Unlocking backfill (create)")
		portal.resumeLoop()
	}()
}

func (portal *Portal) addToSpace(user *User) {
	spaceID := user.GetSpaceRoom()
	if len(spaceID) == 0 || portal.InSpace {
		return
	}
	_, err := portal.bridge.Bot.SendStateEvent(spaceID, event.StateSpaceChild, portal.MXID.String(), &event.SpaceChildEventContent{
		Via: []string{portal.bridge.Config.Homeserver.Domain},
	})
	if err != nil {
		portal.log.Errorfln("Failed to add room to %s's personal filtering space (%s): %v", user.MXID, spaceID, err)
	} else {
		portal.log.Debugfln("Added room to %s's personal filtering space (%s)", user.MXID, spaceID)
		portal.InSpace = true
		portal.Update(nil)
	}
}

func (portal *Portal) IsPrivateChat() bool {
	return !portal.Identifier.IsGroup
}

func (portal *Portal) GetDMPuppet() *Puppet {
	if portal.IsPrivateChat() {
		return portal.bridge.GetPuppetByLocalID(portal.Identifier.LocalID)
	}
	return nil
}

func (portal *Portal) MainIntent() *appservice.IntentAPI {
	if portal.filtered != nil {
		if sender := portal.filtered.sender.Load(); sender != nil {
			return sender
		}
		return portal.initialFilteredSender()
	}
	if portal.IsPrivateChat() {
		return portal.GetDMPuppet().Intent
	}
	return portal.bridge.Bot
}

func (portal *Portal) encrypt(intent *appservice.IntentAPI, content *event.Content, eventType event.Type) (event.Type, error) {
	if portal.Encrypted && portal.bridge.Crypto != nil {
		intent.AddDoublePuppetValue(content)
		handle, ok := content.Raw[bridgeInfoHandle].(string)
		err := portal.bridge.Crypto.Encrypt(portal.MXID, eventType, content)
		if err != nil {
			return eventType, fmt.Errorf("failed to encrypt event: %w", err)
		}
		eventType = event.EventEncrypted
		if ok && content.Raw == nil {
			content.Raw = map[string]any{
				bridgeInfoHandle: handle,
			}
		}
	}
	return eventType, nil
}

func (portal *Portal) sendMessage(intent *appservice.IntentAPI, eventType event.Type, content interface{}, extraContent map[string]interface{}, timestamp int64) (*mautrix.RespSendEvent, error) {
	wrappedContent := &event.Content{Parsed: content}
	wrappedContent.Raw = extraContent
	var err error
	eventType, err = portal.encrypt(intent, wrappedContent, eventType)
	if err != nil {
		return nil, err
	}

	var resp *mautrix.RespSendEvent
	err = portal.bridge.user.retryAsDoublePuppet(intent, "sending message", func(intent *appservice.IntentAPI) (err error) {
		if timestamp == 0 {
			resp, err = intent.SendMessageEvent(portal.MXID, eventType, &wrappedContent)
		} else {
			resp, err = intent.SendMassagedMessageEvent(portal.MXID, eventType, &wrappedContent, timestamp)
		}
		return
	})
	return resp, err
}

// uploadMedia uploads an attachment, logging in again and retrying once if the
// double puppet token was invalidated. With async media, the MXC is allocated
// synchronously and the upload finishes in the background; the background
// upload retries into the same MXC.
func (portal *Portal) uploadMedia(intent *appservice.IntentAPI, req mautrix.ReqUploadMedia, msgGUID string) (id.ContentURI, error) {
	user := portal.bridge.user
	if !portal.bridge.Config.Homeserver.AsyncMedia {
		var mxc id.ContentURI
		err := user.retryAsDoublePuppet(intent, "uploading attachment", func(intent *appservice.IntentAPI) error {
			uploaded, err := intent.UploadMedia(req)
			if err == nil {
				mxc = uploaded.ContentURI
			}
			return err
		})
		return mxc, err
	}
	var created *mautrix.RespCreateMXC
	err := user.retryAsDoublePuppet(intent, "creating attachment MXC", func(newIntent *appservice.IntentAPI) (err error) {
		intent = newIntent
		created, err = intent.CreateMXC()
		return
	})
	if err != nil {
		return id.ContentURI{}, err
	}
	req.MXC = created.ContentURI
	req.UnstableUploadURL = created.UnstableUploadURL
	// The upload can outlive the event, and reID replaces portal.log (#63).
	log := portal.log
	go func() {
		err := user.retryAsDoublePuppet(intent, "uploading attachment", func(intent *appservice.IntentAPI) error {
			_, err := intent.UploadMedia(req)
			return err
		})
		if err != nil {
			log.Errorfln("Async upload of attachment in %s to %s failed: %v", msgGUID, req.MXC, err)
		}
	}()
	return created.ContentURI, nil
}

func (portal *Portal) encryptFile(data []byte, mimeType string) (string, *event.EncryptedFileInfo) {
	if !portal.Encrypted {
		return mimeType, nil
	}

	file := &event.EncryptedFileInfo{
		EncryptedFile: *attachment.NewEncryptedFile(),
		URL:           "",
	}
	file.EncryptInPlace(data)
	return "application/octet-stream", file
}

func (portal *Portal) sendErrorMessage(evt *event.Event, rootErr error, humanReadableError string, isCertain bool, checkpointStatus status.MessageCheckpointStatus) {
	portal.bridge.SendMessageCheckpoint(evt, status.MsgStepRemote, rootErr, checkpointStatus, 0)

	possibility := "may not have been"
	if isCertain {
		possibility = "was not"
	}

	errorIntent := portal.bridge.Bot
	if !portal.Encrypted && (portal.bridge.Config.Bridge.MessageStatusEvents || portal.bridge.Config.Bridge.SendErrorNotices) {
		// Bridge bot isn't present in unencrypted DMs
		errorIntent = portal.MainIntent()
	}

	if portal.bridge.Config.Bridge.MessageStatusEvents && !portal.isForeignRoomEvent(evt) {
		reason := event.MessageStatusGenericError
		msgStatusCode := event.MessageStatusRetriable
		switch checkpointStatus {
		case status.MsgStatusUnsupported:
			reason = event.MessageStatusUnsupported
			msgStatusCode = event.MessageStatusFail
		case status.MsgStatusTimeout:
			if isCertain {
				reason = event.MessageStatusTooOld
			} else {
				reason = event.MessageStatusNetworkError
				msgStatusCode = event.MessageStatusPending
			}
		}

		content := event.BeeperMessageStatusEventContent{
			Network: portal.getBridgeInfoStateKey(),
			RelatesTo: event.RelatesTo{
				Type:    event.RelReference,
				EventID: evt.ID,
			},
			Reason:  reason,
			Status:  msgStatusCode,
			Error:   rootErr.Error(),
			Message: humanReadableError,
		}
		_, err := errorIntent.SendMessageEvent(portal.MXID, event.BeeperMessageStatus, &content)
		if err != nil {
			portal.log.Warnln("Failed to send message send status event:", err)
			return
		}
	}
	if portal.bridge.Config.Bridge.SendErrorNotices {
		_, err := portal.sendMessage(errorIntent, event.EventMessage, event.MessageEventContent{
			MsgType: event.MsgNotice,
			Body:    fmt.Sprintf("\u26a0 Your message %s bridged: %v", possibility, rootErr),
		}, map[string]interface{}{}, 0)
		if err != nil {
			portal.log.Warnfln("Failed to send bridging error message:", err)
			return
		}
	}
}

func (portal *Portal) sendDeliveryReceipt(eventID id.EventID, sendCheckpoint bool) {
	if portal.bridge.Config.Bridge.DeliveryReceipts {
		err := portal.bridge.Bot.MarkRead(portal.MXID, eventID)
		if err != nil {
			portal.log.Debugfln("Failed to send delivery receipt for %s: %v", eventID, err)
		}
	}

	if sendCheckpoint {
		portal.sendSuccessCheckpoint(eventID)
	}
}

func (portal *Portal) sendSuccessCheckpoint(eventID id.EventID) {
	// We don't have access to the entire event, so we are omitting some
	// metadata here. However, that metadata can be inferred from previous
	// checkpoints.
	checkpoint := status.MessageCheckpoint{
		EventID:    eventID,
		RoomID:     portal.MXID,
		Step:       status.MsgStepRemote,
		Timestamp:  jsontime.UnixMilliNow(),
		Status:     status.MsgStatusSuccess,
		ReportedBy: status.MsgReportedByBridge,
	}
	// Decide here rather than in the goroutine: a re-ID may rewrite the
	// portal's identity once this event is handled (#63).
	fakeDelivered := (portal.Identifier.IsGroup || portal.effectiveService() == "SMS") && portal.bridge.IM.Capabilities().PrivateAPI
	go func() {
		portal.bridge.SendRawMessageCheckpoint(&checkpoint)
		if fakeDelivered {
			portal.bridge.SendRawMessageCheckpoint(&status.MessageCheckpoint{
				EventID:    eventID,
				RoomID:     checkpoint.RoomID,
				Step:       status.MsgStepRemote,
				Timestamp:  jsontime.UnixMilliNow(),
				Status:     status.MsgStatusDelivered,
				ReportedBy: status.MsgReportedByBridge,
				Info:       "fake group delivered status",
			})
		}
	}()

	portal.successMessageStatus(eventID, []id.UserID{})()
}

// successMessageStatus builds the success status event for eventID and
// returns a function that sends it. Everything it needs from the portal is
// read up front, so the sender can run in a goroutine without racing a re-ID
// (#63).
func (portal *Portal) successMessageStatus(eventID id.EventID, deliveredTo []id.UserID) (send func()) {
	if !portal.bridge.Config.Bridge.MessageStatusEvents {
		return func() {}
	}

	mainContent := &event.BeeperMessageStatusEventContent{
		Network: portal.getBridgeInfoStateKey(),
		RelatesTo: event.RelatesTo{
			Type:    event.RelReference,
			EventID: eventID,
		},
		Status: event.MessageStatusSuccess,
	}

	effectiveSvc := portal.effectiveService()
	if !portal.Identifier.IsGroup && (effectiveSvc == "iMessage" || effectiveSvc == "RCS") && portal.bridge.IM.Capabilities().PrivateAPI {
		// This is an iMessage or RCS DM, so include the list of users
		// that the message has been delivered to.
		mainContent.DeliveredToUsers = &deliveredTo
	}

	content := mainContent

	statusIntent := portal.bridge.Bot
	if !portal.Encrypted {
		statusIntent = portal.MainIntent()
	}
	roomID, log := portal.MXID, portal.log
	return func() {
		_, err := statusIntent.SendMessageEvent(roomID, event.BeeperMessageStatus, content)
		if err != nil {
			log.Warnln("Failed to send message send status event:", err)
		}
	}
}

func (portal *Portal) addTimeoutDedup(eventID id.EventID, key string) {
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return
	}
	now := time.Now()
	portal.messageDedupLock.Lock()
	if portal.messageDedup == nil {
		portal.messageDedup = make(map[string]SentMessage)
	}
	for k, entry := range portal.messageDedup {
		if !entry.ExpiresAt.IsZero() && now.After(entry.ExpiresAt) {
			delete(portal.messageDedup, k)
		}
	}
	portal.messageDedup[trimmed] = SentMessage{
		EventID:   eventID,
		Timestamp: now.Add(-10 * time.Second),
		ExpiresAt: now.Add(defaultTimeoutDedupTTL),
	}
	portal.messageDedupLock.Unlock()
}

// isForeignRoomEvent reports whether evt was sent in a different Matrix room
// than this portal's current room. This happens when queued outbound events
// are drained from a retired portal into a surviving portal whose room was not
// merged with the retired one (e.g. reIDInto nukes or non-Hungry merges). The
// event ID does not exist in portal.MXID in that case, so it must not be
// recorded as the Matrix mapping for an iMessage GUID, used as an echo dedup
// target, or referenced by status events sent into portal.MXID.
func (portal *Portal) isForeignRoomEvent(evt *event.Event) bool {
	return evt != nil && evt.RoomID != "" && portal.MXID != "" && evt.RoomID != portal.MXID
}

func (portal *Portal) shouldHandleMessage(evt *event.Event) error {
	if portal.bridge.Config.Bridge.MaxHandleSeconds == 0 {
		return nil
	}
	if time.Since(time.UnixMilli(evt.Timestamp)) < time.Duration(portal.bridge.Config.Bridge.MaxHandleSeconds)*time.Second {
		return nil
	}

	return fmt.Errorf("message is too old (over %d seconds)", portal.bridge.Config.Bridge.MaxHandleSeconds)
}

func (portal *Portal) HandleMatrixMessage(evt *event.Event) {
	msg, ok := evt.Content.Parsed.(*event.MessageEventContent)
	if !ok {
		// TODO log
		return
	}
	portal.log.Debugln("Starting handling Matrix message", evt.ID)
	foreignRoom := portal.isForeignRoomEvent(evt)
	if foreignRoom {
		portal.log.Debugfln("Matrix message %s was redirected from %s into %s; its echo will be bridged as a new event", evt.ID, evt.RoomID, portal.MXID)
	}

	var messageReplyID string
	var messageReplyPart int
	replyToID := msg.RelatesTo.GetReplyTo()
	if len(replyToID) > 0 {
		imsg := portal.bridge.DB.Message.GetByMXID(replyToID)
		if imsg != nil {
			messageReplyID = imsg.GUID
			messageReplyPart = imsg.Part
		}
	}

	if err := portal.shouldHandleMessage(evt); err != nil {
		portal.log.Debug(err)
		portal.sendErrorMessage(evt, err, err.Error(), true, status.MsgStatusTimeout)
		return
	}

	editEventID := msg.RelatesTo.GetReplaceID()
	if editEventID != "" && msg.NewContent != nil {
		msg = msg.NewContent
	}

	var err error
	var resp *imessage.SendResponse
	var dedupKey string // what the echo is matched by if the send times out
	var wasEdit bool

	if editEventID != "" {
		wasEdit = true
		if !portal.bridge.IM.Capabilities().PrivateAPI {
			portal.zlog.Err(errors.ErrUnsupported).Msg("Bridge doesn't support editing messages!")
			return
		}

		editedMessage := portal.bridge.DB.Message.GetByMXID(editEventID)
		if editedMessage == nil {
			portal.zlog.Error().Msg("Failed to get message by MXID")
			return
		}

		resp, err = portal.bridge.IM.EditMessage(portal.GUID, editedMessage.GUID, msg.Body, editedMessage.Part)
	}

	if (msg.MsgType == event.MsgText || msg.MsgType == event.MsgNotice || msg.MsgType == event.MsgEmote) && !wasEdit {
		if msg.MsgType == event.MsgEmote {
			msg.Body = "/me " + msg.Body
		}
		dedupKey = msg.Body
		resp, err = portal.bridge.IM.SendMessage(portal.GUID, msg.Body, messageReplyID, messageReplyPart)
	} else if len(msg.URL) > 0 || msg.File != nil {
		resp, dedupKey, err = portal.handleMatrixMedia(msg, evt, messageReplyID, messageReplyPart)
	}

	if err != nil {
		portal.log.Errorln("Error sending to iMessage:", err)
		statusCode := status.MsgStatusPermFailure
		certain := false
		humanReadable := ""
		if errors.Is(err, imessage.ErrSendTimeout) {
			certain = false
			statusCode = status.MsgStatusTimeout
			humanReadable = "Timed out waiting for remote server response; message may still be delivered"
			_, isVoice := evt.Content.Raw["org.matrix.msc3245.voice"]
			if !wasEdit && !isVoice && !foreignRoom {
				portal.addTimeoutDedup(evt.ID, dedupKey)
			}
		}
		portal.sendErrorMessage(evt, err, humanReadable, certain, statusCode)
	} else if resp != nil {
		portal.noteMessageService(resp.Service)
		sendCheckpoint := true
		if foreignRoom {
			// evt.ID doesn't exist in portal.MXID: only report the checkpoint
			// (which carries the original room ID) and don't map the GUID to
			// the foreign event so that the echo bridges into this room.
			if sendCheckpoint {
				portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
			}
		} else {
			portal.sendDeliveryReceipt(evt.ID, sendCheckpoint)
		}
		if !wasEdit && !foreignRoom {
			dbMessage := portal.bridge.DB.Message.New()
			dbMessage.PortalGUID = portal.GUID
			dbMessage.HandleGUID = resp.ChatGUID
			dbMessage.GUID = resp.GUID
			dbMessage.MXID = evt.ID
			dbMessage.Timestamp = resp.Time.UnixMilli()
			portal.insertMessage(dbMessage)
		}
		portal.log.Debugln("Handled Matrix message", evt.ID, "->", resp.GUID)
	} else {
		portal.log.Debugln("Handled Matrix message", evt.ID, "(waiting for echo)")
	}
}

// handleMatrixMedia sends a media message. dedupKey is the text or file name
// that was sent, which its echo will have; it's empty if nothing was sent.
func (portal *Portal) handleMatrixMedia(msg *event.MessageEventContent, evt *event.Event, messageReplyID string, messageReplyPart int) (resp *imessage.SendResponse, dedupKey string, err error) {
	var url id.ContentURI
	var file *event.EncryptedFileInfo
	if msg.File != nil {
		file = msg.File
		url, err = msg.File.URL.Parse()
	} else {
		url, err = msg.URL.Parse()
	}
	if err != nil {
		portal.sendErrorMessage(evt, fmt.Errorf("malformed attachment URL: %w", err), "malformed attachment URL", true, status.MsgStatusPermFailure)
		portal.log.Warnfln("Malformed content URI in %s: %v", evt.ID, err)
		return nil, "", nil
	}
	var caption string
	filename := msg.Body
	if msg.FileName != "" && msg.FileName != msg.Body {
		filename = msg.FileName
		caption = msg.Body
	}

	mediaViewerMinSize := portal.bridge.Config.Bridge.MediaViewer.IMMinSize
	if portal.effectiveService() == "SMS" {
		mediaViewerMinSize = portal.bridge.Config.Bridge.MediaViewer.SMSMinSize
	}
	if len(portal.bridge.Config.Bridge.MediaViewer.URL) > 0 && mediaViewerMinSize > 0 && msg.Info != nil && msg.Info.Size >= mediaViewerMinSize {
		// SMS chat and the file is too big, make a media viewer URL
		var mediaURL string
		mediaURL, err = portal.bridge.createMediaViewerURL(&evt.Content)
		if err != nil {
			return nil, "", fmt.Errorf("failed to create media viewer URL: %w", err)
		}
		if len(caption) > 0 {
			caption += ": "
		}
		caption += fmt.Sprintf(portal.bridge.Config.Bridge.MediaViewer.Template, mediaURL)

		// Check if there's a thumbnail we can bridge.
		// If not, just send the link. If yes, send the thumbnail and the link as a caption.
		// TODO: we could try to compress images to fit even if the provided thumbnail is too big.
		var hasUsableThumbnail bool
		if msg.Info.ThumbnailInfo != nil && msg.Info.ThumbnailInfo.Size < mediaViewerMinSize {
			file = msg.Info.ThumbnailFile
			if file != nil {
				url, err = file.URL.Parse()
			} else {
				url, err = msg.Info.ThumbnailURL.Parse()
			}
			hasUsableThumbnail = err == nil && !url.IsEmpty()
		}
		if !hasUsableThumbnail {
			resp, err = portal.bridge.IM.SendMessage(portal.GUID, caption, messageReplyID, messageReplyPart)
			return resp, caption, err
		}
	}

	return portal.handleMatrixMediaDirect(url, file, filename, caption, evt, messageReplyID, messageReplyPart)
}

// handleMatrixMediaDirect downloads and sends a file. dedupKey is the file name
// it was sent with, or empty if it wasn't sent.
func (portal *Portal) handleMatrixMediaDirect(url id.ContentURI, file *event.EncryptedFileInfo, filename, caption string, evt *event.Event, messageReplyID string, messageReplyPart int) (resp *imessage.SendResponse, dedupKey string, err error) {
	var data []byte
	data, err = portal.MainIntent().DownloadBytes(url)
	if err != nil {
		portal.sendErrorMessage(evt, fmt.Errorf("failed to download attachment: %w", err), "failed to download attachment", true, status.MsgStatusPermFailure)
		portal.log.Errorfln("Failed to download media in %s: %v", evt.ID, err)
		return
	}
	if file != nil {
		err = file.DecryptInPlace(data)
		if err != nil {
			portal.sendErrorMessage(evt, fmt.Errorf("failed to decrypt attachment: %w", err), "failed to decrypt attachment", true, status.MsgStatusPermFailure)
			portal.log.Errorfln("Failed to decrypt media in %s: %v", evt.ID, err)
			return
		}
	}

	filename = filepath.Base(filename) // drop any directory, as in ../x
	if filename == "." || filename == ".." || filename == string(filepath.Separator) {
		filename = "file" // the name was empty or had no file part
	}
	detectedMime := mimetype.Detect(data)
	mimeType := detectedMime.String()
	if filepath.Ext(filename) == "" {
		ext := detectedMime.Extension()
		if ext == ".oga" {
			ext = ".ogg"
		}
		if ext != "" &&
			(strings.HasPrefix(mimeType, "video/") || strings.HasPrefix(mimeType, "image/") || strings.HasPrefix(mimeType, "audio/")) {
			filename += ext
		}
	}

	isVoiceMemo := false
	_, isMSC3245Voice := evt.Content.Raw["org.matrix.msc3245.voice"]

	// Only convert when sending to iMessage. SMS/RCS users probably don't want CAF.
	if portal.effectiveService() == "iMessage" && isMSC3245Voice && strings.HasPrefix(mimeType, "audio/") {
		ext := filepath.Ext(filename)
		data, err = portal.convertVoiceMemoToCAF(context.TODO(), data)
		if err != nil {
			portal.log.Errorfln("Failed to transcode voice message to CAF. Error: %v", err)
			return
		}
		mimeType = "audio/x-caf"
		isVoiceMemo = true
		filename = strings.TrimSuffix(filename, ext) + ".caf"
	}

	dedupKey = filename
	resp, err = portal.bridge.IM.SendFile(portal.GUID, caption, filename, data, messageReplyID, messageReplyPart, mimeType, isVoiceMemo)
	return
}

func (portal *Portal) sendUnsupportedCheckpoint(evt *event.Event, step status.MessageCheckpointStep, err error) {
	portal.log.Errorf("Sending unsupported checkpoint for %s: %+v", evt.ID, err)
	portal.bridge.SendMessageCheckpoint(evt, step, err, status.MsgStatusUnsupported, 0)

	if portal.bridge.Config.Bridge.MessageStatusEvents && !portal.isForeignRoomEvent(evt) {
		content := event.BeeperMessageStatusEventContent{
			Network: portal.getBridgeInfoStateKey(),
			RelatesTo: event.RelatesTo{
				Type:    event.RelReference,
				EventID: evt.ID,
			},
			Status: event.MessageStatusFail,
			Reason: event.MessageStatusUnsupported,
			Error:  err.Error(),
		}

		errorIntent := portal.bridge.Bot
		if !portal.Encrypted {
			errorIntent = portal.MainIntent()
		}
		_, sendErr := errorIntent.SendMessageEvent(portal.MXID, event.BeeperMessageStatus, &content)
		if sendErr != nil {
			portal.log.Warnln("Failed to send message send status event:", sendErr)
		}
	}
}

func (portal *Portal) HandleMatrixReadReceipt(user bridge.User, eventID id.EventID, _ event.ReadReceipt) {
	if user.GetMXID() != portal.bridge.user.MXID {
		return
	}

	if message := portal.bridge.DB.Message.GetByMXID(eventID); message != nil {
		portal.log.Debugfln("Marking %s/%s as read", message.GUID, message.MXID)
		err := portal.bridge.IM.SendReadReceipt(portal.GUID, message.GUID)
		if err != nil {
			portal.log.Warnln("Error marking message as read:", err)
		}
	} else if tapback := portal.bridge.DB.Tapback.GetByMXID(eventID); tapback != nil {
		portal.log.Debugfln("Marking %s/%s as read", tapback.GUID, tapback.MXID)
		err := portal.bridge.IM.SendReadReceipt(portal.GUID, tapback.GUID)
		if err != nil {
			portal.log.Warnln("Error marking tapback as read:", err)
		}
	}
}

const typingNotificationsTemporarilyDisabled = false

func (portal *Portal) HandleMatrixTyping(userIDs []id.UserID) {
	if portal.effectiveService() == "SMS" {
		return
	} else if typingNotificationsTemporarilyDisabled {
		portal.log.Debugfln("Dropping typing notification %v", userIDs)
		return
	}
	if !portal.bridge.waitReady() {
		return
	}
	portal.typingLock.Lock()
	defer portal.typingLock.Unlock()

	user := portal.bridge.ensureUser()
	isTyping := false
	for _, userID := range userIDs {
		if userID == user.MXID {
			isTyping = true
			break
		}
	}
	if isTyping != portal.userIsTyping {
		portal.userIsTyping = isTyping
		if !isTyping {
			portal.log.Debugfln("Sending typing stop notification")
		} else {
			portal.log.Debugfln("Sending typing start notification")
		}
		err := portal.bridge.IM.SendTypingNotification(portal.GUID, isTyping)
		if err != nil {
			portal.log.Warnfln("Failed to bridge typing status change: %v", err)
		} else {
			portal.log.Debugfln("Typing update sent")
		}
	}
}

func (portal *Portal) HandleMatrixReaction(evt *event.Event) {
	if !portal.bridge.IM.Capabilities().PrivateAPI {
		portal.sendUnsupportedCheckpoint(evt, status.MsgStepRemote, errors.New("reactions are not supported"))
		return
	}
	portal.log.Debugln("Starting handling of Matrix reaction", evt.ID)

	if err := portal.shouldHandleMessage(evt); err != nil {
		portal.log.Debug(err)
		portal.sendErrorMessage(evt, err, err.Error(), true, status.MsgStatusTimeout)
		return
	}

	doError := func(msg string, args ...any) {
		portal.log.Errorfln(msg, args...)
		portal.bridge.SendMessageErrorCheckpoint(evt, status.MsgStepRemote, fmt.Errorf(msg, args...), true, 0)
	}

	reaction, ok := evt.Content.Parsed.(*event.ReactionEventContent)
	if !ok || reaction.RelatesTo.Type != event.RelAnnotation {
		doError("Ignoring reaction %s due to unknown m.relates_to data", evt.ID)
		return
	}

	allowCustom := portal.bridge.IM.Capabilities().CustomEmojiTapbacks && !isSMSLikeService(portal.effectiveService())
	tapbackType, customEmoji := imessage.ReactionFromEmoji(reaction.RelatesTo.Key, allowCustom)
	if tapbackType == 0 {
		doError("Unknown reaction type %s in %s", reaction.RelatesTo.Key, reaction.RelatesTo.EventID)
		return
	}

	target := portal.bridge.DB.Message.GetByMXID(reaction.RelatesTo.EventID)
	if target == nil {
		doError("Unknown reaction target %s", reaction.RelatesTo.EventID)
		return
	}

	existing := portal.bridge.DB.Tapback.GetByGUID(portal.GUID, target.GUID, target.Part, "")
	if existing != nil && existing.Type == tapbackType && existing.Emoji == customEmoji {
		doError("Ignoring outgoing tapback to %s/%s: type is same", reaction.RelatesTo.EventID, target.GUID)
		return
	}

	foreignRoom := portal.isForeignRoomEvent(evt)
	targetChatGUID := portal.GUID
	var resp *imessage.SendResponse
	var err error
	if tapbackType == imessage.TapbackCustomEmoji {
		resp, err = portal.bridge.IM.SendCustomEmojiTapback(targetChatGUID, target.GUID, target.Part, customEmoji, false)
	} else {
		resp, err = portal.bridge.IM.SendTapback(targetChatGUID, target.GUID, target.Part, tapbackType, false)
	}
	if err != nil {
		doError("Failed to send tapback %d to %s: %v", tapbackType, target.GUID, err)
	} else if foreignRoom {
		// The reaction event lives in another room, so don't store it as the
		// tapback's Matrix mapping: the echo will bridge (and replace any
		// existing reaction) in this room.
		portal.log.Debugfln("Handled redirected Matrix reaction %s from %s into iMessage tapback %s", evt.ID, evt.RoomID, resp.GUID)
		portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
	} else if existing == nil {
		// TODO should timestamp be stored?
		portal.log.Debugfln("Handled Matrix reaction %s into new iMessage tapback %s", evt.ID, resp.GUID)
		portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
		tapback := portal.bridge.DB.Tapback.New()
		tapback.PortalGUID = portal.GUID
		tapback.HandleGUID = resp.ChatGUID
		tapback.GUID = resp.GUID
		tapback.MessageGUID = target.GUID
		tapback.MessagePart = target.Part
		tapback.Type = tapbackType
		tapback.Emoji = customEmoji
		tapback.MXID = evt.ID
		tapback.Insert(nil)
	} else {
		portal.log.Debugfln("Handled Matrix reaction %s into iMessage tapback %s, replacing old %s", evt.ID, resp.GUID, existing.MXID)
		portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
		_, err = portal.MainIntent().RedactEvent(portal.MXID, existing.MXID)
		if err != nil {
			portal.log.Warnfln("Failed to redact old tapback %s to %s: %v", existing.MXID, target.MXID, err)
		}
		existing.GUID = resp.GUID
		existing.Type = tapbackType
		existing.Emoji = customEmoji
		existing.MXID = evt.ID
		existing.Update()
	}
}

func (portal *Portal) HandleMatrixRedaction(evt *event.Event) {
	if err := portal.shouldHandleMessage(evt); err != nil {
		portal.log.Debug(err)
		portal.sendErrorMessage(evt, err, err.Error(), true, status.MsgStatusTimeout)
		return
	}

	redactedTapback := portal.bridge.DB.Tapback.GetByMXID(evt.Redacts)
	if redactedTapback != nil {
		if !portal.bridge.IM.Capabilities().PrivateAPI {
			portal.sendUnsupportedCheckpoint(evt, status.MsgStepRemote, errors.New("reactions are not supported"))
			return
		}
		portal.log.Debugln("Starting handling of Matrix redaction of tapback", evt.ID)
		targetChatGUID := portal.GUID
		var err error
		if redactedTapback.Type == imessage.TapbackCustomEmoji {
			_, err = portal.bridge.IM.SendCustomEmojiTapback(targetChatGUID, redactedTapback.MessageGUID, redactedTapback.MessagePart, redactedTapback.Emoji, true)
		} else {
			_, err = portal.bridge.IM.SendTapback(targetChatGUID, redactedTapback.MessageGUID, redactedTapback.MessagePart, redactedTapback.Type, true)
		}
		if err != nil {
			portal.log.Errorfln("Failed to send removal of tapback %d to %s/%d: %v", redactedTapback.Type, redactedTapback.MessageGUID, redactedTapback.MessagePart, err)
			portal.bridge.SendMessageErrorCheckpoint(evt, status.MsgStepRemote, err, true, 0)
		} else {
			redactedTapback.Delete()
			portal.log.Debugfln("Handled Matrix redaction %s of iMessage tapback %d to %s/%d", evt.ID, redactedTapback.Type, redactedTapback.MessageGUID, redactedTapback.MessagePart)
			portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
		}
		return
	}

	redactedText := portal.bridge.DB.Message.GetByMXID(evt.Redacts)
	if redactedText != nil {
		if !portal.bridge.IM.Capabilities().PrivateAPI {
			portal.sendUnsupportedCheckpoint(evt, status.MsgStepRemote, errors.New("redactions of messages are not supported"))
			return
		}
		portal.log.Debugln("Starting handling of Matrix redaction of text", evt.ID)

		_, err := portal.bridge.IM.UnsendMessage(portal.GUID, redactedText.GUID, redactedText.Part, portal.isLastBridgedPart(redactedText))

		if err != nil {
			portal.log.Errorfln("Failed to send unsend of message %s/%d: %v", redactedText.GUID, redactedText.Part, err)
			portal.bridge.SendMessageErrorCheckpoint(evt, status.MsgStepRemote, err, true, 0)
		} else {
			// Delete only this part: the message's other parts stay on Matrix.
			if err := redactedText.DeletePart(); err != nil {
				// DeletePart logged it. The stale row only makes a later
				// redaction of this event unsend the part again.
				portal.log.Debugfln("Keeping mapping of redacted part %s/%d", redactedText.GUID, redactedText.Part)
			}
			portal.log.Debugfln("Handled Matrix redaction %s of iMessage message %s/%d", evt.ID, redactedText.GUID, redactedText.Part)
			portal.bridge.SendMessageSuccessCheckpoint(evt, status.MsgStepRemote, 0)
		}
		return
	}
	portal.sendUnsupportedCheckpoint(evt, status.MsgStepRemote, fmt.Errorf("can't redact unknown event"))
}

// isLastBridgedPart reports whether part is the only part of its message
// left on Matrix. If the parts can't be read, it reports false.
func (portal *Portal) isLastBridgedPart(part *database.Message) bool {
	parts, err := portal.bridge.DB.Message.GetAllByGUID(portal.GUID, part.GUID)
	if err != nil {
		portal.log.Warnfln("Failed to get parts of %s: %v", part.GUID, err)
		return false
	}
	for _, other := range parts {
		if other.Part != part.Part && other.MXID != "" {
			return false
		}
	}
	return true
}

func (portal *Portal) UpdateAvatar(file *imessage.LocalFile, intent *appservice.IntentAPI) *id.EventID {
	defer file.Remove()
	data, err := file.Read()
	if err != nil {
		portal.log.Errorfln("Failed to read avatar attachment: %v", err)
		return nil
	}
	hash := sha256.Sum256(data)
	if portal.AvatarHash != nil && hash == *portal.AvatarHash {
		portal.log.Debugfln("Not updating avatar: hash matches current avatar")
		return nil
	}
	portal.AvatarHash = &hash
	uploadResp, err := intent.UploadBytes(data, file.DetectMimeType())
	if err != nil {
		portal.AvatarHash = nil
		portal.log.Errorfln("Failed to upload avatar attachment: %v", err)
		return nil
	}
	portal.AvatarURL = uploadResp.ContentURI
	if len(portal.MXID) > 0 {
		resp, err := intent.SetRoomAvatar(portal.MXID, portal.AvatarURL)
		if errors.Is(err, mautrix.MForbidden) && intent != portal.MainIntent() {
			resp, err = portal.MainIntent().SetRoomAvatar(portal.MXID, portal.AvatarURL)
		}
		if err != nil {
			portal.AvatarHash = nil
			portal.log.Errorfln("Failed to set room avatar: %v", err)
			return nil
		}
		portal.Update(nil)
		portal.UpdateBridgeInfo()
		portal.log.Debugfln("Successfully updated room avatar (%s / %s)", portal.AvatarURL, resp.EventID)
		return &resp.EventID
	}
	return nil
}

// isDuplicate reports whether msg is the echo of a message sent from Matrix,
// and if so stores it under the Matrix event.
func (portal *Portal) isDuplicate(dbMessage *database.Message, msg *imessage.Text) bool {
	dedupKey := msg.Body
	if len(msg.Attachments) == 1 {
		dedupKey = msg.Attachments[0].Name()
	}
	portal.messageDedupLock.Lock()
	if portal.messageDedup == nil {
		portal.messageDedupLock.Unlock()
		return false
	}
	trimmedKey := strings.TrimSpace(dedupKey)
	dedup, isDup := portal.messageDedup[trimmedKey]
	if isDup {
		delete(portal.messageDedup, trimmedKey)
		portal.messageDedupLock.Unlock()
		if !dedup.ExpiresAt.IsZero() && time.Now().After(dedup.ExpiresAt) {
			return false
		}
		portal.log.Debugfln("Received echo for Matrix message %s -> %s", dedup.EventID, msg.GUID)
		if !dedup.Timestamp.Before(msg.Time) {
			portal.log.Warnfln("Echo for Matrix message %s has lower timestamp than expected (message: %d, expected: %d)", dedup.EventID, msg.Time.Unix(), dedup.Timestamp.Unix())
		}
		dbMessage.MXID = dedup.EventID
		dbMessage.Timestamp = msg.Time.UnixMilli()
		portal.insertMessage(dbMessage)
		portal.sendDeliveryReceipt(dbMessage.MXID, true)
		return true
	}
	portal.messageDedupLock.Unlock()
	return false
}

func (portal *Portal) handleIMAvatarChange(msg *imessage.AvatarChange, intent *appservice.IntentAPI) *id.EventID {
	switch avatar := msg.Avatar.(type) {
	case nil:
		portal.zlog.Warn().Msg("Removing group avatars is not supported at this time")
	case *imessage.LocalFile:
		return portal.UpdateAvatar(avatar, intent)
	case *imessage.FailedDownload:
		portal.log.Errorfln("Failed to download new group avatar in %s: %s", msg.GUID, avatar.Err)
	case *imessage.AttachmentStub:
		portal.log.Warnfln("New group avatar in %s wasn't downloaded", msg.GUID)
	}
	return nil
}

func (portal *Portal) setMembership(inviter *appservice.IntentAPI, puppet *Puppet, membership event.Membership, ts int64) *id.EventID {
	err := inviter.EnsureInvited(portal.MXID, puppet.MXID)
	if err != nil {
		if errors.Is(err, mautrix.MForbidden) {
			err = portal.MainIntent().EnsureInvited(portal.MXID, puppet.MXID)
		}
		if err != nil {
			portal.log.Warnfln("Failed to ensure %s is invited to %s: %v", puppet.MXID, portal.MXID, err)
		}
	}
	name, avatar, _ := puppet.profileSnapshot()
	resp, err := puppet.Intent.SendMassagedStateEvent(portal.MXID, event.StateMember, puppet.MXID.String(), &event.MemberEventContent{
		Membership:  membership,
		AvatarURL:   avatar.CUString(),
		Displayname: name,
	}, ts)
	if err != nil {
		puppet.log.Warnfln("Failed to set membership to %s in %s: %v", membership, portal.MXID, err)
		var fallbackErr error
		switch membership {
		case event.MembershipJoin:
			fallbackErr = puppet.Intent.EnsureJoined(portal.MXID, appservice.EnsureJoinedParams{IgnoreCache: true})
		case event.MembershipLeave:
			_, fallbackErr = portal.MainIntent().KickUser(portal.MXID, &mautrix.ReqKickUser{UserID: puppet.MXID})
		}
		if fallbackErr != nil {
			puppet.log.Warnfln("Fallback for membership %s in %s also failed: %v", membership, portal.MXID, fallbackErr)
		}
		return nil
	}
	portal.bridge.AS.StateStore.SetMembership(portal.MXID, puppet.MXID, membership)
	return &resp.EventID
}

func (portal *Portal) handleIMMemberChange(msg *imessage.MemberChange, intent *appservice.IntentAPI) *id.EventID {
	puppet := portal.bridge.GetPuppetByLocalID(msg.Member.LocalID)
	puppet.Sync()
	membership := event.MembershipJoin
	switch msg.Action {
	case imessage.MemberAdded:
	case imessage.MemberRemoved:
		membership = event.MembershipLeave
	}
	return portal.setMembership(intent, puppet, membership, msg.Time.UnixMilli())
}

// convertIMAttachment uploads att and returns its Matrix content. It deletes
// the downloaded temp file.
func (portal *Portal) convertIMAttachment(guid string, att imessage.Attachment, isAudioMessage bool, intent *appservice.IntentAPI) (*event.MessageEventContent, map[string]interface{}, error) {
	var file *imessage.LocalFile
	switch att := att.(type) {
	case *imessage.LocalFile:
		file = att
	case *imessage.FailedDownload:
		return nil, nil, fmt.Errorf("failed to download attachment: %s", att.Err)
	case *imessage.AttachmentStub:
		return nil, nil, errors.New("attachment wasn't downloaded")
	}
	defer file.Remove()
	data, err := file.Read()
	if err != nil {
		portal.log.Errorfln("Failed to read attachment in %s: %v", guid, err)
		return nil, nil, fmt.Errorf("failed to read attachment: %w", err)
	}

	mimeType := file.DetectMimeType()
	fileName := file.FileName
	extraContent := map[string]interface{}{}
	var audioDuration int

	if isAudioMessage {
		inputMime := mimeType
		if inputMime == "" || inputMime == "application/octet-stream" {
			inputMime = "audio/x-caf"
		}
		ogg, durationMs, waveform, err := portal.convertVoiceToOgg(data, inputMime)
		if err == nil {
			audioMeta := map[string]interface{}{}
			if durationMs > 0 {
				audioMeta["duration"] = durationMs
				audioDuration = durationMs
			}
			if len(waveform) > 0 {
				audioMeta["waveform"] = waveform
			}
			extraContent["org.matrix.msc1767.audio"] = audioMeta
			extraContent["org.matrix.msc3245.voice"] = map[string]interface{}{}
			mimeType = "audio/ogg"
			fileName = "Voice Message.ogg"
			data = ogg
		} else {
			portal.log.Errorf("Failed to convert audio message to ogg/opus: %v - sending without conversion", err)
		}
	}

	if portal.bridge.Config.Bridge.ConvertTIFF && mimeType == "image/tiff" {
		convertedData, err := ConvertTIFF(data)
		if err == nil {
			mimeType = "image/jpeg"
			fileName += ".jpg"
			data = convertedData
		} else {
			portal.log.Errorf("Failed to convert tiff image to jpeg: %v - sending without conversion", err)
		}
	}

	uploadMime, uploadInfo := portal.encryptFile(data, mimeType)

	req := mautrix.ReqUploadMedia{
		ContentBytes: data,
		ContentType:  uploadMime,
	}
	mxc, err := portal.uploadMedia(intent, req, guid)
	if err != nil {
		if portal.bridge.Config.Homeserver.AsyncMedia {
			portal.log.Errorfln("Failed to asynchronously upload attachment in %s: %v", guid, err)
		} else {
			portal.log.Errorfln("Failed to upload attachment in %s: %v", guid, err)
		}
		return nil, nil, err
	}

	var content event.MessageEventContent
	if uploadInfo != nil {
		uploadInfo.URL = mxc.CUString()
		content.File = uploadInfo
	} else {
		content.URL = mxc.CUString()
	}
	content.Body = fileName
	content.Info = &event.FileInfo{
		MimeType: mimeType,
		Size:     len(data),
		Duration: audioDuration,
	}
	switch strings.Split(mimeType, "/")[0] {
	case "image":
		content.MsgType = event.MsgImage
	case "video":
		content.MsgType = event.MsgVideo
	case "audio":
		content.MsgType = event.MsgAudio
	default:
		content.MsgType = event.MsgFile
	}
	return &content, extraContent, nil
}

type ConvertedMessage struct {
	Type    event.Type
	Content *event.MessageEventContent
	Extra   map[string]any
}

func (portal *Portal) convertIMAttachments(guid string, attachments []imessage.Attachment, isAudioMessage bool, intent *appservice.IntentAPI) []*ConvertedMessage {
	converted := make([]*ConvertedMessage, len(attachments))
	for index, attach := range attachments {
		portal.log.Debugfln("Converting iMessage attachment %s.%d", guid, index)
		content, extra, err := portal.convertIMAttachment(guid, attach, isAudioMessage, intent)
		if extra == nil {
			extra = map[string]interface{}{}
		}
		if err != nil {
			content = &event.MessageEventContent{
				MsgType: event.MsgNotice,
				Body:    err.Error(),
			}
		}
		converted[index] = &ConvertedMessage{
			Type:    event.EventMessage,
			Content: content,
			Extra:   extra,
		}
	}
	return converted
}

func (portal *Portal) convertIMText(guid string, msg *imessage.MessageContent) *ConvertedMessage {
	body := strings.ReplaceAll(msg.Body, "￼", "")
	subject := strings.ReplaceAll(msg.Subject, "￼", "")
	if len(body) == 0 && len(subject) == 0 {
		return nil
	}
	content := &event.MessageEventContent{
		MsgType: event.MsgText,
		Body:    body,
	}
	if len(subject) > 0 {
		content.Format = event.FormatHTML
		content.FormattedBody = fmt.Sprintf("<strong>%s</strong><br>%s", event.TextToHTML(subject), event.TextToHTML(body))
		content.Body = fmt.Sprintf("**%s**\n%s", subject, body)
	}
	extraAttrs := map[string]any{}
	if msg.RichLink != nil {
		portal.log.Debugfln("Handling rich link in iMessage %s", guid)
		linkPreview := portal.convertRichLinkToBeeper(msg.RichLink)
		if linkPreview != nil {
			extraAttrs["com.beeper.linkpreviews"] = []*BeeperLinkPreview{linkPreview}
			portal.log.Debugfln("Link preview metadata converted for %s", guid)
		}
	}
	return &ConvertedMessage{
		Type:    event.EventMessage,
		Content: content,
		Extra:   extraAttrs,
	}
}

// parseEventContent parses evt's raw content unless it's already parsed (as
// it is on events returned by Crypto.Decrypt).
func parseEventContent(evt *event.Event) error {
	if evt.Content.Parsed != nil {
		return nil
	}
	return evt.Content.ParseRaw(evt.Type)
}

// getTargetMessage finds the stored part that ref (a reply or tapback target)
// points at. If that part isn't stored but the message's last stored part is
// lower, the part was folded into it when bridging (e.g. a caption merged into
// its attachment by caption_in_message, or a hidden attachment dropped), so
// that part is the target. It never falls forward to a higher part.
func (portal *Portal) getTargetMessage(ref imessage.PartRef) *database.Message {
	message := portal.bridge.DB.Message.GetByGUID(portal.GUID, ref.GUID, ref.Part)
	if message != nil || ref.Part <= 0 {
		return message
	}
	if last := portal.bridge.DB.Message.GetLastByGUID(portal.GUID, ref.GUID); last != nil && last.Part < ref.Part {
		portal.log.Debugfln("Target %s.%d isn't stored, using its last part %d", ref.GUID, ref.Part, last.Part)
		return last
	}
	return nil
}

func (portal *Portal) GetReplyEvent(replyTo imessage.PartRef) (id.EventID, *event.Event) {
	message := portal.getTargetMessage(replyTo)
	if message != nil {
		evt, err := portal.MainIntent().GetEvent(portal.MXID, message.MXID)
		if err != nil {
			portal.log.Warnln("Failed to get reply target event:", err)
			return message.MXID, nil
		}
		// A parse failure still leaves a usable event: the reply relation and
		// the quoted fallback come from its ID, sender and whatever content
		// parsed, so log it and keep going.
		if err = parseEventContent(evt); err != nil {
			portal.log.Warnln("Failed to parse reply target:", err)
		}
		if evt.Type == event.EventEncrypted {
			decryptedEvt, err := portal.bridge.Crypto.Decrypt(evt)
			if err != nil {
				portal.log.Warnln("Failed to decrypt reply target:", err)
				return message.MXID, evt
			}
			// Decrypt returns the event with its content already parsed.
			evt = decryptedEvt
			if err = parseEventContent(evt); err != nil {
				portal.log.Warnln("Failed to parse decrypted reply target:", err)
			}
		}
		return message.MXID, evt
	}
	if portal.bridge.Config.Homeserver.Software == bridgeconfig.SoftwareHungry {
		portal.log.Debugfln("Using deterministic event ID for unknown reply target %s.%d", replyTo.GUID, replyTo.Part)
		return portal.deterministicEventID(replyTo.GUID, replyTo.Part), nil
	}
	portal.log.Debugfln("Unknown reply target %s.%d", replyTo.GUID, replyTo.Part)
	return "", nil
}

// convertContent converts msg into Matrix events: one per attachment, then
// the text. With caption_in_message, the text of a single attachment goes
// into the attachment's event instead.
func (portal *Portal) convertContent(guid string, msg *imessage.MessageContent, isAudioMessage bool, intent *appservice.IntentAPI) []*ConvertedMessage {
	parts := portal.convertIMAttachments(guid, msg.Attachments, isAudioMessage, intent)
	text := portal.convertIMText(guid, msg)
	if text != nil && len(parts) == 1 && portal.bridge.Config.Bridge.CaptionInMessage && parts[0].Content.MsgType != event.MsgNotice {
		attach := parts[0].Content
		attach.FileName = attach.Body
		attach.Body = text.Content.Body
		attach.Format = text.Content.Format
		attach.FormattedBody = text.Content.FormattedBody
	} else if text != nil {
		parts = append(parts, text)
	}
	return parts
}

func (portal *Portal) convertiMessage(msg *imessage.Text, intent *appservice.IntentAPI) []*ConvertedMessage {
	return portal.convertiMessageReplyingTo(msg, msg.ReplyTo, intent)
}

// convertiMessageReplyingTo is convertiMessage with the reply target replyTo
// in place of msg.ReplyTo, so callers can resolve it without changing msg.
func (portal *Portal) convertiMessageReplyingTo(msg *imessage.Text, replyTo *imessage.PartRef, intent *appservice.IntentAPI) []*ConvertedMessage {
	parts := portal.convertContent(msg.GUID, &msg.MessageContent, msg.IsAudioMessage, intent)
	if replyTo == nil {
		return parts
	}
	replyToMXID, replyToEvt := portal.GetReplyEvent(*replyTo)
	if replyToMXID == "" {
		return parts
	}
	for _, part := range parts {
		if replyToEvt != nil {
			part.Content.SetReply(replyToEvt)
		} else {
			part.Content.RelatesTo = (&event.RelatesTo{}).SetReplyTo(replyToMXID)
		}
	}
	return parts
}

// convertEditediMessage converts msg to a single Matrix edit of dbMessage.
// It returns nil if the edit can never be one (e.g. no stored caption part),
// and an error if it can't be one now but may be on a replay.
func (portal *Portal) convertEditediMessage(msg *imessage.Edit, dbMessage *database.Message, intent *appservice.IntentAPI) ([]*ConvertedMessage, error) {
	// When attachments and caption are bridged as separate events (caption_in_message: false,
	// 2+ attachments, or an attachment that failed when first bridged), target only the
	// stored caption event instead of re-uploading media.
	var captionPart *database.Message
	if len(msg.Attachments) > 0 {
		captionPart = portal.bridge.DB.Message.GetByGUID(portal.GUID, msg.GUID, len(msg.Attachments))
	}
	isSingleCombinedCaption := len(msg.Attachments) == 1 && portal.bridge.Config.Bridge.CaptionInMessage && captionPart == nil
	if len(msg.Attachments) > 0 && !isSingleCombinedCaption {
		text := portal.convertIMText(msg.GUID, &msg.MessageContent)
		if text == nil {
			return nil, nil
		}
		if captionPart == nil {
			portal.log.Debugfln("Skipping edit for %s: no stored caption part at index %d", msg.GUID, len(msg.Attachments))
			return nil, nil
		}
		text.Content.SetEdit(captionPart.MXID)
		return []*ConvertedMessage{text}, nil
	}

	parts := portal.convertContent(msg.GUID, &msg.MessageContent, false, intent)
	if isSingleCombinedCaption && parts[0].Content.MsgType == event.MsgNotice {
		// The attachment failed to download, read or upload, which may work
		// on a replay.
		return nil, fmt.Errorf("attachment failed: %s", parts[0].Content.Body)
	} else if len(parts) == 1 {
		parts[0].Content.SetEdit(dbMessage.MXID)
		return parts, nil
	}
	portal.log.Warnfln("Skipping edit for %s: converted into %d parts instead of 1", msg.GUID, len(parts))
	return nil, nil
}

// sendParts sends the converted parts of message guid. If dbMessage is set,
// it stores each sent part as a new message. It reports whether all parts
// sent.
func (portal *Portal) sendParts(guid string, parts []*ConvertedMessage, intent *appservice.IntentAPI, ts int64, dbMessage *database.Message) bool {
	allSucceeded := true
	for index, converted := range parts {
		portal.log.Debugfln("Sending iMessage attachment %s.%d", guid, index)
		resp, err := portal.sendMessage(intent, converted.Type, converted.Content, converted.Extra, ts)
		if err != nil {
			allSucceeded = false
			portal.log.Errorfln("Failed to send attachment %s.%d: %v", guid, index, err)
			continue
		}
		portal.log.Debugfln("Handled iMessage attachment %s.%d -> %s", guid, index, resp.EventID)
		if dbMessage != nil {
			dbMessage.MXID = resp.EventID
			dbMessage.Part = index
			portal.insertMessage(dbMessage)
		}
	}
	return allSucceeded
}

func (portal *Portal) getIntentForMessage(msg *imessage.MessageHeader) *appservice.IntentAPI {
	if msg.IsFromMe {
		intent := portal.bridge.user.getDoublePuppetIntent()
		if intent == nil {
			portal.log.Debugfln("Dropping own message in %s as double puppeting is not initialized", msg.ChatGUID)
		}
		return intent
	} else if portal.filtered != nil {
		return portal.MainIntent()
	} else if len(msg.Sender.LocalID) > 0 {
		localID := msg.Sender.LocalID
		if portal.bridge.Config.Bridge.ForceUniformDMSenders && portal.IsPrivateChat() && msg.Sender.LocalID != portal.Identifier.LocalID {
			portal.log.Debugfln("Message received from %s, which is not the expected sender %s. Forcing the original puppet.", localID, portal.Identifier.LocalID)
			localID = portal.Identifier.LocalID
		}
		puppet := portal.bridge.GetPuppetByLocalID(localID)
		if len(puppet.GetDisplayname()) == 0 {
			portal.log.Debugfln("Displayname of %s is empty, syncing before handling %s", puppet.ID, msg.GUID)
			puppet.Sync()
		}
		return puppet.Intent
	}
	return portal.MainIntent()
}

// lastBridgedEdit returns when message guid was last edited on Matrix (Unix ms), or 0.
func (portal *Portal) lastBridgedEdit(guid string) int64 {
	return imessage.ParseEditTime(portal.bridge.DB.KV.Get(imessage.LastEditKey(guid)))
}

func (portal *Portal) setLastBridgedEdit(guid string, editedAt int64) {
	if editedAt > portal.lastBridgedEdit(guid) {
		portal.bridge.DB.KV.Set(imessage.LastEditKey(guid), strconv.FormatInt(editedAt, 10))
	}
}

// HandleiMessage bridges an incoming message. Run it in the portal's loop:
// edit and unsend idempotence relies on handling one message at a time.
func (portal *Portal) HandleiMessage(msg imessage.Message) {
	defer imessage.RemoveTempFiles(msg)
	header := msg.Header()
	defer func() {
		if err := recover(); err != nil {
			portal.log.Errorfln("Panic while handling %s: %v\n%s", header.GUID, err, string(debug.Stack()))
		}
	}()

	portal.noteMessageService(header.Service)
	if portal.IsPrivateChat() && header.ChatGUID != portal.LastSeenHandle {
		portal.log.Debugfln("Updating last seen handle from %s to %s", portal.LastSeenHandle, header.ChatGUID)
		portal.storeMeta(func() { portal.LastSeenHandle = header.ChatGUID })
	}

	switch msg := msg.(type) {
	case *imessage.Text:
		portal.handleIMText(msg)
	case *imessage.Edit:
		portal.handleIMEdit(msg)
	case *imessage.Unsend:
		portal.handleIMUnsend(msg)
	case *imessage.Tapback:
		portal.HandleiMessageTapback(msg)
	case *imessage.Rename:
		portal.handleIMGroupChange(header, func(intent *appservice.IntentAPI) *id.EventID {
			return portal.UpdateName(msg.NewName, intent)
		})
	case *imessage.MemberChange:
		portal.handleIMGroupChange(header, func(intent *appservice.IntentAPI) *id.EventID {
			return portal.handleIMMemberChange(msg, intent)
		})
	case *imessage.AvatarChange:
		portal.handleIMGroupChange(header, func(intent *appservice.IntentAPI) *id.EventID {
			return portal.handleIMAvatarChange(msg, intent)
		})
	}
}

// isBridged reports whether message guid is already in the room.
func (portal *Portal) isBridged(guid string) bool {
	if existing := portal.bridge.DB.Message.GetLastByGUID(portal.GUID, guid); existing != nil && existing.MXID != "" {
		portal.log.Debugln("Message", guid, "is already bridged")
		return true
	}
	return false
}

func (portal *Portal) newDBMessage(msg *imessage.MessageHeader) *database.Message {
	dbMessage := portal.bridge.DB.Message.New()
	dbMessage.PortalGUID = portal.GUID
	dbMessage.HandleGUID = msg.ChatGUID
	dbMessage.SenderGUID = msg.Sender.String()
	dbMessage.GUID = msg.GUID
	dbMessage.Timestamp = msg.Time.UnixMilli()
	return dbMessage
}

// insertMessage stores a live message. If the chat's backfill is still pending,
// it saves where to resume first: the next start would otherwise resume from
// this message and skip what was missed before it.
func (portal *Portal) insertMessage(dbMessage *database.Message) {
	portal.persistStartupResume()
	dbMessage.Insert(nil)
}

// finishNewMessage sends receipts for a newly bridged message.
func (portal *Portal) finishNewMessage(msg *imessage.MessageHeader, eventID id.EventID) {
	portal.sendDeliveryReceipt(eventID, false)
	if !msg.IsFromMe && msg.IsRead {
		if err := portal.markRead(portal.bridge.user.getDoublePuppetIntent(), eventID, time.Time{}); err != nil {
			portal.log.Warnfln("Failed to mark %s as read after bridging: %v", eventID, err)
		}
	}
}

func (portal *Portal) handleIMText(msg *imessage.Text) {
	if portal.isBridged(msg.GUID) {
		// Catch-up sends a message edited while disconnected as an edited
		// snapshot. If the live original got here first, apply the snapshot
		// as an edit of it.
		if msg.EditedAt > 0 {
			portal.handleIMEdit(&imessage.Edit{MessageHeader: msg.MessageHeader, MessageContent: msg.MessageContent, EditedAt: msg.EditedAt})
		}
		return
	}
	portal.log.Debugfln("Starting handling of iMessage %s (attachments: %d, text: %d)", msg.GUID, len(msg.Attachments), len(msg.Body))
	dbMessage := portal.newDBMessage(&msg.MessageHeader)
	if msg.IsFromMe && portal.isDuplicate(dbMessage, msg) {
		return
	}
	intent := portal.getIntentForMessage(&msg.MessageHeader)
	if intent == nil {
		return
	}
	parts := portal.convertiMessage(msg, intent)
	if len(parts) == 0 {
		portal.log.Warnfln("iMessage %s doesn't contain any attachments nor text", msg.GUID)
		return
	}
	// Each part is retried by the HTTP client, so a part that still fails
	// isn't retried later: the parts that did send stay as they are.
	allSent := portal.sendParts(msg.GUID, parts, intent, dbMessage.Timestamp, dbMessage)
	if dbMessage.MXID == "" {
		portal.log.Debugfln("Unhandled message %s", msg.GUID)
		return
	}
	// A recorded edit time means the edit is fully on Matrix.
	if allSent && msg.EditedAt > 0 {
		portal.setLastBridgedEdit(msg.GUID, msg.EditedAt)
	}
	portal.finishNewMessage(&msg.MessageHeader, dbMessage.MXID)
}

// handleIMEdit bridges an edit unless its message isn't in the room (never
// bridged, or already unsent) or a newer edit already is. The edit time is
// recorded only once the edit is on Matrix, so a failed edit is retried when
// it's replayed.
func (portal *Portal) handleIMEdit(msg *imessage.Edit) {
	dbMessage := portal.bridge.DB.Message.GetLastByGUID(portal.GUID, msg.GUID)
	if dbMessage == nil || dbMessage.MXID == "" {
		portal.log.Debugfln("Dropping edit of unknown message %s", msg.GUID)
		return
	} else if msg.EditedAt <= portal.lastBridgedEdit(msg.GUID) {
		portal.log.Debugfln("Ignoring already bridged edit of %s", msg.GUID)
		return
	}
	// An own edit while double puppeting is off is dropped on purpose.
	if intent := portal.getIntentForMessage(&msg.MessageHeader); intent != nil {
		// An edit that can never be converted (e.g. no stored caption part)
		// is skipped for good, so it isn't retried on every replay.
		parts, err := portal.convertEditediMessage(msg, dbMessage, intent)
		if err != nil {
			portal.log.Warnfln("Failed to convert edit of %s, will retry on replay: %v", msg.GUID, err)
			return
		}
		if !portal.sendParts(msg.GUID, parts, intent, dbMessage.Timestamp, nil) {
			return
		}
	}
	portal.setLastBridgedEdit(msg.GUID, msg.EditedAt)
}

// handleIMUnsend redacts every part of the message. Parts that fail to redact
// stay in the database, so a replay of the unsend retries them; once all are
// gone a replay does nothing.
func (portal *Portal) handleIMUnsend(msg *imessage.Unsend) {
	if !portal.HandleMessageRevoke(&msg.MessageHeader) {
		portal.zlog.Warn().Str("messageGUID", msg.GUID).Str("chatGUID", msg.ChatGUID).Msg("Failed to revoke message")
		return
	}
	portal.bridge.DB.KV.Delete(imessage.LastEditKey(msg.GUID))
	portal.zlog.Debug().Str("messageGUID", msg.GUID).Str("chatGUID", msg.ChatGUID).Msg("Revoked message")
}

// handleIMGroupChange bridges a group change with apply, which returns the
// Matrix event it sent, if any.
func (portal *Portal) handleIMGroupChange(msg *imessage.MessageHeader, apply func(intent *appservice.IntentAPI) *id.EventID) {
	if portal.isBridged(msg.GUID) {
		return
	}
	intent := portal.getIntentForMessage(msg)
	if intent == nil {
		return
	}
	eventID := apply(intent)
	if eventID == nil {
		return
	}
	dbMessage := portal.newDBMessage(msg)
	dbMessage.MXID = *eventID
	portal.insertMessage(dbMessage)
	portal.finishNewMessage(msg, *eventID)
}

func (portal *Portal) HandleiMessageTapback(msg *imessage.Tapback) {
	portal.handleiMessageTapback(msg, nil)
}

// Backfill passes its working retry map so its next checkpoint cannot
// restore a pending write cancelled by a removal.
func (portal *Portal) handleiMessageTapback(msg *imessage.Tapback, retry tapbackRetry) {
	portal.log.Debugln("Starting handling of iMessage tapback", msg.GUID, "to", msg.Target.GUID)
	target := portal.getTargetMessage(msg.Target)
	if target == nil {
		portal.log.Debugfln("Unknown tapback target %s.%d", msg.Target.GUID, msg.Target.Part)
		return
	}
	intent := portal.getIntentForMessage(&msg.MessageHeader)
	if intent == nil {
		return
	}
	senderGUID := msg.Sender.String()

	key := tapbackBatchKey{
		targetGUID: target.GUID,
		targetPart: target.Part,
		senderGUID: senderGUID,
	}
	existing := portal.bridge.DB.Tapback.GetByGUID(portal.GUID, target.GUID, target.Part, senderGUID)
	if retry == nil {
		retry = portal.getTapbackRetry()
	}
	if msg.Remove {
		if portal.retireTapback(key, intent, msg, existing, retry) {
			portal.saveTapbackRetry(retry)
		}
		if existing != nil {
			existing.Delete()
		}
		return
	} else if retry.isDuplicate(key, msg, existing) {
		portal.redactReplacedTapbacks(key, intent, msg.SenderText())
		portal.log.Debugfln("Ignoring tapback from %s to %s: type is same", msg.SenderText(), target.GUID)
		return
	}

	content := &event.ReactionEventContent{
		RelatesTo: event.RelatesTo{
			EventID: target.MXID,
			Type:    event.RelAnnotation,
			Key:     msg.Emoji(),
		},
	}

	var resp *mautrix.RespSendEvent
	err := portal.bridge.user.retryAsDoublePuppet(intent, "sending tapback", func(newIntent *appservice.IntentAPI) (err error) {
		intent = newIntent
		resp, err = intent.SendMassagedMessageEvent(portal.MXID, event.EventReaction, &content, msg.Time.UnixMilli())
		return
	})

	if err != nil {
		portal.log.Errorfln("Failed to send tapback from %s: %v", msg.SenderText(), err)
		return
	}

	if resp == nil || resp.EventID == "" {
		portal.log.Errorfln("Missing event ID for tapback %s", msg.GUID)
		return
	}
	if portal.retireTapback(key, intent, msg, existing, retry) {
		portal.saveTapbackRetry(retry)
	}

	if existing == nil {
		tapback := portal.bridge.DB.Tapback.New()
		tapback.PortalGUID = portal.GUID
		tapback.MessageGUID = target.GUID
		tapback.MessagePart = target.Part
		tapback.SenderGUID = senderGUID
		tapback.HandleGUID = msg.ChatGUID
		tapback.GUID = msg.GUID
		tapback.Type = msg.Type
		tapback.Emoji = msg.CustomEmoji
		tapback.MXID = resp.EventID
		tapback.Insert(nil)
	} else {
		existing.GUID = msg.GUID
		existing.Type = msg.Type
		existing.Emoji = msg.CustomEmoji
		existing.MXID = resp.EventID
		existing.Update()
	}
}

// HandleMessageRevoke redacts every stored part of msg and deletes the parts
// it redacted. It reports whether no parts remain.
func (portal *Portal) HandleMessageRevoke(msg *imessage.MessageHeader) bool {
	dbMessages, err := portal.bridge.DB.Message.GetAllByGUID(portal.GUID, msg.GUID)
	if err != nil {
		portal.log.Errorfln("Failed to load message parts for revoke %s: %v", msg.GUID, err)
		return false
	}
	if len(dbMessages) == 0 {
		return true
	}
	intent := portal.getIntentForMessage(msg)
	if intent == nil {
		// e.g. own message retracted while double puppeting is disabled: the
		// Matrix event still has to be redacted, so use the portal bot.
		intent = portal.MainIntent()
	}
	allSucceeded := true
	for _, dbMessage := range dbMessages {
		if dbMessage.MXID == "" {
			if err := dbMessage.DeletePart(); err != nil {
				allSucceeded = false
			}
			continue
		}
		err := portal.bridge.user.retryAsDoublePuppet(intent, "redacting unsent message", func(newIntent *appservice.IntentAPI) error {
			intent = newIntent
			_, err := intent.RedactEvent(portal.MXID, dbMessage.MXID)
			return err
		})
		if err != nil && errors.Is(err, mautrix.MForbidden) && intent != portal.MainIntent() {
			_, err = portal.MainIntent().RedactEvent(portal.MXID, dbMessage.MXID)
		}
		if err == nil || errors.Is(err, mautrix.MNotFound) {
			if delErr := dbMessage.DeletePart(); delErr != nil {
				allSucceeded = false
			}
		} else {
			portal.log.Errorfln("Failed to redact %s.%d (%s): %v", msg.GUID, dbMessage.Part, dbMessage.MXID, err)
			allSucceeded = false
		}
	}
	return allSucceeded
}

func (portal *Portal) Delete() {
	portal.bridge.portalsLock.Lock()
	portal.unlockedDelete()
	portal.bridge.portalsLock.Unlock()
}

func (portal *Portal) unlockedDelete() {
	portal.Portal.Delete()
	portal.setTapbackRetry(nil)
	portal.setBackfillResume(nil)
	portal.unlockedRemoveFromCacheAndStop()
}

func (portal *Portal) unlockedRemoveFromCacheAndStop() {
	delete(portal.bridge.portalsByGUID, portal.GUID)
	for _, guid := range portal.SecondaryGUIDs {
		if storedPortal := portal.bridge.portalsByGUID[guid]; storedPortal == portal {
			delete(portal.bridge.portalsByGUID, guid)
		}
	}
	if len(portal.MXID) > 0 && portal.bridge.portalsByMXID[portal.MXID] == portal {
		delete(portal.bridge.portalsByMXID, portal.MXID)
	}
	portal.stopLoop()
}

// filteredGhost returns the intent of the suffixed ghost that a DM portal with
// an SMS filter category used before ghosts ignored the suffix, or nil if the
// portal has no suffix. GetPuppetByLocalID would return the plain ghost.
func (portal *Portal) filteredGhost() *appservice.IntentAPI {
	rawID := portal.Identifier.LocalID
	if !portal.IsPrivateChat() || imessage.StripSMSFilterSuffix(rawID) == rawID {
		return nil
	}
	return portal.bridge.AS.Intent(portal.bridge.FormatPuppetMXID(rawID))
}

// Only existing filtered rooms may still be using the suffixed account.
// Sender changes happen between events, while the loop and backfill are
// parked. Typing and metadata updates also read the sender outside the loop.
type filteredDM struct {
	sender   atomic.Pointer[appservice.IntentAPI]
	complete atomic.Bool
}

// Events can arrive before StartupSync. A raw read never invites the old
// account back. Both ghosts may be joined after a partial migration.
func (portal *Portal) initialFilteredSender() *appservice.IntentAPI {
	plain := portal.GetDMPuppet().Intent
	sender := plain
	if old := portal.filteredGhost(); old != nil {
		members, err := old.JoinedMembers(portal.MXID)
		if err != nil && !errors.Is(err, mautrix.MForbidden) {
			// Leave the choice uncached so the next event retries membership.
			return plain
		}
		if err == nil && portal.useLegacySender(members, old, plain) {
			sender = old
		}
	}
	portal.filtered.sender.CompareAndSwap(nil, sender)
	return portal.filtered.sender.Load()
}

func (portal *Portal) useLegacySender(members *mautrix.RespJoinedMembers, old, plain *appservice.IntentAPI) bool {
	if !hasJoined(members, old.UserID) {
		return false
	}
	var levels event.PowerLevelsEventContent
	if err := old.Client.StateEvent(portal.MXID, event.StatePowerLevels, "", &levels); err != nil {
		// An unavailable power-level read doesn't invalidate confirmed membership.
		return true
	}
	if hasJoined(members, plain.UserID) && levels.GetUserLevel(plain.UserID) >= 100 {
		return false
	}
	return levels.GetUserLevel(old.UserID) >= levels.GetEventLevel(event.EventMessage)
}

func (portal *Portal) startupMembers() (bool, map[id.UserID]mautrix.JoinedMember) {
	if portal.filtered == nil {
		return portal.CleanupIfEmpty(true)
	}
	joined, ok := portal.syncFilteredRoom(true)
	return !ok, joined
}

func (portal *Portal) syncFilteredRoom(startup bool) (map[id.UserID]mautrix.JoinedMember, bool) {
	portal.pauseForRoomUpdate()
	defer portal.roomCreateLock.Unlock()
	defer portal.resumeLoop()
	if portal.stopped.Load() {
		return nil, false
	}
	old := portal.filteredGhost()
	if old == nil {
		portal.filtered.sender.Store(portal.GetDMPuppet().Intent)
		portal.filtered.complete.Store(true)
	}
	if portal.filtered.complete.Load() {
		if !startup {
			return nil, true
		}
		deleted, joined := portal.CleanupIfEmpty(false)
		return joined, !deleted
	}
	joined := portal.migrateFilteredRoom(old, startup)
	return joined, joined != nil
}

func (portal *Portal) migrateFilteredRoom(old *appservice.IntentAPI, startup bool) map[id.UserID]mautrix.JoinedMember {
	f := portal.filtered
	ghost := portal.GetDMPuppet().Intent
	members, err := portal.joinFilteredRoom(ghost, old)
	if err == nil {
		err = portal.empowerPlainGhost(ghost, old, hasJoined(members, portal.bridge.Bot.UserID))
	}
	if err != nil {
		portal.log.Warnln("Failed to migrate filtered room, will retry on sync:", err)
		if members == nil {
			var readErr error
			members, readErr = old.JoinedMembers(portal.MXID)
			if readErr != nil {
				portal.log.Warnln("Could not verify old ghost membership:", readErr)
				if errors.Is(readErr, mautrix.MForbidden) {
					f.sender.Store(ghost)
				}
				return nil
			}
		}
	}
	if startup && portal.cleanupIfNoUsers(members.Joined) {
		return nil
	}
	if err != nil && portal.useLegacySender(members, old, ghost) {
		f.sender.Store(old)
		return members.Joined
	}
	f.sender.Store(ghost)
	if !hasJoined(members, ghost.UserID) {
		return nil
	}
	if err != nil {
		return members.Joined
	}
	if hasJoined(members, old.UserID) {
		if err := portal.finishFilteredRoom(old); err != nil {
			portal.log.Warnln("Failed to finish filtered room metadata, will retry on sync:", err)
			return members.Joined
		}
		delete(members.Joined, old.UserID)
	}
	f.complete.Store(true)
	return members.Joined
}

func (portal *Portal) joinFilteredRoom(ghost, old *appservice.IntentAPI) (*mautrix.RespJoinedMembers, error) {
	if err := ghost.EnsureRegistered(); err != nil {
		return nil, err
	}
	members, err := ghost.JoinedMembers(portal.MXID)
	if err != nil && !errors.Is(err, mautrix.MForbidden) {
		return nil, err
	}
	if err != nil || !hasJoined(members, ghost.UserID) {
		if err = portal.joinPlainGhost(ghost, old); err != nil {
			return nil, err
		}
		members, err = ghost.JoinedMembers(portal.MXID)
		if err != nil {
			return nil, err
		}
		if !hasJoined(members, ghost.UserID) {
			return nil, fmt.Errorf("%s isn't in the room after joining", ghost.UserID)
		}
	}
	return members, nil
}

func hasJoined(members *mautrix.RespJoinedMembers, user id.UserID) bool {
	_, ok := members.Joined[user]
	return ok
}

func (portal *Portal) finishFilteredRoom(old *appservice.IntentAPI) error {
	puppet := portal.GetDMPuppet()
	if err := portal.syncHandoverProfile(puppet); err != nil {
		return err
	}
	if _, err := old.LeaveRoom(portal.MXID); err != nil {
		return fmt.Errorf("failed to leave as %s: %w", old.UserID, err)
	}
	portal.log.Infofln("Moved room from %s to %s", old.UserID, puppet.MXID)
	return nil
}

// Keep the old ghost joined as a retry marker until room metadata and the
// creator in both bridge events have been published successfully.
func (portal *Portal) syncHandoverProfile(puppet *Puppet) error {
	contact, err := portal.bridge.IM.GetContactInfo(puppet.ID)
	if err != nil && !errors.Is(err, imessage.ErrContactNotFound) {
		return fmt.Errorf("failed to get contact: %w", err)
	}
	puppet.syncForHandover(contact)
	name, avatar, hash := puppet.profileSnapshot()
	if name == "" || (contact != nil && len(contact.Avatar) > 0 && (hash == nil || avatar.IsEmpty())) {
		return errors.New("plain ghost profile sync incomplete")
	}
	// syncFilteredRoom holds roomCreateLock and has paused the loop.
	if portal.stopped.Load() {
		return errors.New("portal stopped during handover")
	}
	if portal.shouldSetDMRoomMetadata() {
		if portal.Name != name {
			if _, err = puppet.Intent.SetRoomName(portal.MXID, name); err != nil {
				return fmt.Errorf("failed to set room name: %w", err)
			}
		}
		if portal.AvatarURL != avatar {
			if _, err = puppet.Intent.SetRoomAvatar(portal.MXID, avatar); err != nil {
				return fmt.Errorf("failed to set room avatar: %w", err)
			}
		}
	}
	if !portal.storeMeta(func() {
		portal.Name, portal.AvatarURL, portal.AvatarHash = name, avatar, hash
	}) {
		return errors.New("portal stopped during handover")
	}
	if !portal.updateBridgeInfo() {
		return errors.New("failed to publish handover bridge info")
	}
	return nil
}

// joinPlainGhost joins ghost, invited by the bot or else by old.
func (portal *Portal) joinPlainGhost(ghost, old *appservice.IntentAPI) error {
	// The bot may only be invited so far, and can't invite until it joins.
	botErr := portal.bridge.Bot.EnsureJoined(portal.MXID, appservice.EnsureJoinedParams{IgnoreCache: true})
	err := ghost.EnsureJoined(portal.MXID, appservice.EnsureJoinedParams{IgnoreCache: true})
	if err == nil {
		return nil
	}
	oldErr := ghost.EnsureJoined(portal.MXID, appservice.EnsureJoinedParams{IgnoreCache: true, BotOverride: old.Client})
	if oldErr == nil {
		return nil
	}
	return fmt.Errorf("failed to join as %s: %w", ghost.UserID, errors.Join(botErr, err, oldErr))
}

// empowerPlainGhost gives ghost power level 100, as the bot or else as old. It
// uses the raw clients: the intents would trust cached power levels, and join
// old again if it already left.
func (portal *Portal) empowerPlainGhost(ghost, old *appservice.IntentAPI, botJoined bool) error {
	var levels event.PowerLevelsEventContent
	if err := ghost.Client.StateEvent(portal.MXID, event.StatePowerLevels, "", &levels); err != nil {
		return fmt.Errorf("failed to get power levels: %w", err)
	}
	empowered := levels.GetUserLevel(ghost.UserID) >= 100
	if !botJoined && (portal.Encrypted || !empowered) {
		if err := portal.bridge.Bot.EnsureJoined(portal.MXID, appservice.EnsureJoinedParams{IgnoreCache: true}); err != nil {
			portal.log.Warnln("Failed to join as bot:", err)
		}
	}
	if empowered {
		return nil
	}
	levels.SetUserLevel(ghost.UserID, 100)
	levels.EnsureUserLevel(portal.bridge.Bot.UserID, 100)
	_, err := portal.bridge.Bot.Client.SendStateEvent(portal.MXID, event.StatePowerLevels, "", &levels)
	if err != nil {
		var oldErr error
		if _, oldErr = old.Client.SendStateEvent(portal.MXID, event.StatePowerLevels, "", &levels); oldErr != nil {
			return fmt.Errorf("failed to set power levels: %w", errors.Join(err, oldErr))
		}
	}
	portal.bridge.AS.StateStore.SetPowerLevels(portal.MXID, &levels)
	return nil
}

// CleanupIfEmpty deletes the portal if no real user is left in its room. If
// it keeps the portal, it also returns the room's joined members when it
// could fetch them.
func (portal *Portal) CleanupIfEmpty(deleteIfForbidden bool) (deleted bool, joined map[id.UserID]mautrix.JoinedMember) {
	if len(portal.MXID) == 0 {
		return false, nil
	}

	members, err := portal.MainIntent().JoinedMembers(portal.MXID)
	if err != nil {
		err = fmt.Errorf("failed to get member list: %w", err)
		if deleteIfForbidden && errors.Is(err, mautrix.MForbidden) {
			portal.log.Errorfln("Got %v while checking if portal is empty, assuming it's gone", err)
			portal.Delete()
			return true, nil
		}
		portal.log.Errorfln("Failed to get Matrix user list to determine if portal needs to be cleaned up: %v", err)
		return false, nil
	}

	if portal.cleanupIfNoUsers(members.Joined) {
		return true, nil
	}
	return false, members.Joined
}

func (portal *Portal) cleanupIfNoUsers(joined map[id.UserID]mautrix.JoinedMember) bool {
	for userID := range joined {
		if _, isPuppet := portal.bridge.ParsePuppetMXID(userID); !isPuppet && userID != portal.bridge.Bot.UserID {
			return false
		}
	}
	portal.log.Infoln("Room seems to be empty, cleaning up...")
	portal.Delete()
	portal.Cleanup(false)
	return true
}

func (portal *Portal) Cleanup(puppetsOnly bool) {
	if len(portal.MXID) == 0 {
		return
	}
	intent := portal.MainIntent()
	if portal.bridge.SpecVersions.UnstableFeatures["com.beeper.room_yeeting"] {
		err := intent.BeeperDeleteRoom(portal.MXID)
		if err != nil && !errors.Is(err, mautrix.MNotFound) {
			portal.zlog.Err(err).Msg("Failed to delete room using hungryserv yeet endpoint")
		}
		return
	}
	if portal.IsPrivateChat() {
		_, err := portal.GetDMPuppet().Intent.LeaveRoom(portal.MXID)
		if err != nil {
			portal.log.Warnln("Failed to leave private chat portal with main intent:", err)
		}
		// Leave both accounts even if MainIntent still selects the old one.
		if old := portal.filteredGhost(); old != nil {
			if _, err := old.LeaveRoom(portal.MXID); err != nil {
				portal.log.Debugln("Failed to leave private chat portal with suffixed ghost:", err)
			}
		}
		return
	}
	members, err := intent.JoinedMembers(portal.MXID)
	if err != nil {
		portal.log.Errorln("Failed to get portal members for cleanup:", err)
		return
	}
	if _, isJoined := members.Joined[portal.bridge.user.MXID]; !puppetsOnly && !isJoined {
		// Kick the user even if they're not joined in case they're invited.
		if _, err = intent.KickUser(portal.MXID, &mautrix.ReqKickUser{UserID: portal.bridge.user.MXID, Reason: "Deleting portal"}); err != nil {
			portal.log.Warnfln("Failed to kick %s while deleting portal: %v", portal.bridge.user.MXID, err)
		}
	}
	for member := range members.Joined {
		if member == intent.UserID {
			continue
		}
		// Not GetPuppetByMXID: that returns the plain ghost for a suffixed one.
		if _, isPuppet := portal.bridge.ParsePuppetMXID(member); isPuppet {
			_, err = portal.bridge.AS.Intent(member).LeaveRoom(portal.MXID)
			if err != nil {
				portal.log.Errorln("Error leaving as puppet while cleaning up portal:", err)
			}
		} else if !puppetsOnly {
			_, err = intent.KickUser(portal.MXID, &mautrix.ReqKickUser{UserID: member, Reason: "Deleting portal"})
			if err != nil {
				portal.log.Errorln("Error kicking user while cleaning up portal:", err)
			}
		}
	}
	_, err = intent.LeaveRoom(portal.MXID)
	if err != nil {
		portal.log.Errorln("Error leaving with main intent while cleaning up portal:", err)
	}
}

func (portal *Portal) sendGroupAdminNotice(msg string) {
	if len(portal.MXID) == 0 {
		return
	}
	_, err := portal.sendMessage(portal.MainIntent(), event.EventMessage, &event.MessageEventContent{
		MsgType: event.MsgNotice,
		Body:    msg,
	}, map[string]interface{}{}, 0)
	if err != nil {
		portal.log.Warnfln("Failed to send group admin notice: %v", err)
	}
}

func (portal *Portal) HandleMatrixMeta(sender bridge.User, evt *event.Event) {
	if portal.IsPrivateChat() || sender.GetMXID() != portal.bridge.user.MXID {
		return
	}
	if evt.Type != event.StateRoomName && evt.Type != event.StateRoomAvatar {
		return
	}
	if !portal.canManageGroup() {
		return
	}
	if !portal.enqueueMatrixEvent(evt) {
		target := portal.resolveRedirectTarget()
		if target == portal {
			target = nil
		}
		portal.handleDrainedMatrixEvent(evt, target)
	}
}

func (portal *Portal) handleMatrixMetaEvent(evt *event.Event) {
	if !portal.canManageGroup() {
		return
	}
	if err := parseEventContent(evt); err != nil {
		portal.log.Warnfln("Failed to parse %s %s: %v", evt.Type, evt.ID, err)
		return
	}

	switch evt.Type {
	case event.StateRoomName:
		content, ok := evt.Content.Parsed.(*event.RoomNameEventContent)
		if !ok {
			return
		}
		if content.Name == portal.Name {
			return
		}
		if err := portal.bridge.IM.SetGroupName(portal.GUID, content.Name); err != nil {
			portal.log.Warnfln("Failed to rename iMessage group %s to %q: %v", portal.GUID, content.Name, err)
			portal.sendGroupAdminNotice(fmt.Sprintf("Failed to rename iMessage group: %v", err))
			if portal.Name != "" {
				if _, err := portal.MainIntent().SetRoomName(portal.MXID, portal.Name); err != nil {
					portal.log.Warnfln("Failed to restore room name in %s: %v", portal.MXID, err)
				}
			}
			return
		}
		portal.Name = content.Name
		portal.Update(nil)
		portal.UpdateBridgeInfo()

	case event.StateRoomAvatar:
		content, ok := evt.Content.Parsed.(*event.RoomAvatarEventContent)
		if !ok {
			return
		}
		if content.URL == portal.AvatarURL {
			return
		}
		if content.URL.IsEmpty() {
			if err := portal.bridge.IM.RemoveGroupAvatar(portal.GUID); err != nil {
				portal.log.Warnfln("Failed to remove iMessage group avatar for %s: %v", portal.GUID, err)
				portal.sendGroupAdminNotice(fmt.Sprintf("Failed to remove iMessage group avatar: %v", err))
				return
			}
			portal.AvatarURL = id.ContentURI{}
			portal.AvatarHash = nil
			portal.Update(nil)
			portal.UpdateBridgeInfo()
			return
		}
		data, err := portal.MainIntent().DownloadBytes(content.URL)
		if err != nil {
			portal.log.Warnfln("Failed to download room avatar %s: %v", content.URL, err)
			portal.sendGroupAdminNotice(fmt.Sprintf("Failed to download room avatar: %v", err))
			return
		}
		hash := sha256.Sum256(data)
		if portal.AvatarHash != nil && *portal.AvatarHash == hash {
			portal.AvatarURL = content.URL
			portal.Update(nil)
			return
		}
		ext := mimetype.Detect(data).Extension()
		if ext == "" {
			ext = ".jpg"
		}
		if err := portal.bridge.IM.SetGroupAvatar(portal.GUID, "avatar"+ext, data); err != nil {
			portal.log.Warnfln("Failed to set iMessage group avatar for %s: %v", portal.GUID, err)
			portal.sendGroupAdminNotice(fmt.Sprintf("Failed to set iMessage group avatar: %v", err))
			return
		}
		portal.AvatarURL = content.URL
		portal.AvatarHash = &hash
		portal.Update(nil)
		portal.UpdateBridgeInfo()
	}
}

func (portal *Portal) HandleMatrixInvite(sender bridge.User, ghost bridge.Ghost) {
	if portal.IsPrivateChat() || sender.GetMXID() != portal.bridge.user.MXID {
		return
	}
	if !portal.canManageGroup() {
		return
	}
	puppet, ok := ghost.(*Puppet)
	if !ok || puppet == nil {
		return
	}
	if err := portal.bridge.IM.AddGroupParticipant(portal.GUID, puppet.ID); err != nil {
		portal.log.Warnfln("Failed to add %s to iMessage group %s: %v", puppet.ID, portal.GUID, err)
		portal.sendGroupAdminNotice(fmt.Sprintf("Failed to add %s to iMessage group: %v", puppet.ID, err))
		if _, err := portal.MainIntent().KickUser(portal.MXID, &mautrix.ReqKickUser{
			UserID: puppet.MXID,
			Reason: "Failed to add participant to iMessage group",
		}); err != nil {
			portal.log.Warnfln("Failed to kick %s after failed add: %v", puppet.MXID, err)
		}
		return
	}
	puppet.Sync()
	if err := puppet.Intent.EnsureJoined(portal.MXID); err != nil {
		portal.log.Warnfln("Failed to join newly added puppet %s to %s: %v", puppet.MXID, portal.MXID, err)
	}
}

func (portal *Portal) HandleMatrixKick(sender bridge.User, ghost bridge.Ghost) {
	if portal.IsPrivateChat() || sender.GetMXID() != portal.bridge.user.MXID {
		return
	}
	if !portal.canManageGroup() {
		return
	}
	puppet, ok := ghost.(*Puppet)
	if !ok || puppet == nil {
		return
	}
	if err := portal.bridge.IM.RemoveGroupParticipant(portal.GUID, puppet.ID); err != nil {
		portal.log.Warnfln("Failed to remove %s from iMessage group %s: %v", puppet.ID, portal.GUID, err)
		portal.sendGroupAdminNotice(fmt.Sprintf("Failed to remove %s from iMessage group: %v", puppet.ID, err))
		if joinErr := puppet.Intent.EnsureJoined(portal.MXID); joinErr != nil {
			portal.log.Warnfln("Failed to re-join puppet %s after failed remove: %v", puppet.MXID, joinErr)
		}
	}
}

func (portal *Portal) HandleMatrixLeave(sender bridge.User) {
	if portal.IsPrivateChat() || sender.GetMXID() != portal.bridge.user.MXID {
		return
	}
	// Leaving a Matrix room is often used to dismiss a chat without permanently exiting
	// an iMessage group. Use the explicit `group-leave` command to leave on iMessage.
	portal.log.Debugfln("Ignoring Matrix leave by %s in group %s (use group-leave command to leave iMessage group)", sender.GetMXID(), portal.GUID)
}
