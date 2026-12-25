// mautrix-imessage - A Matrix-iMessage puppeting bridge.
// Copyright (C) 2021 Tulir Asokan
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
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gabriel-vasile/mimetype"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
	"go.mau.fi/mautrix-imessage/imessage"
)

func (br *IMBridge) ParsePuppetMXID(mxid id.UserID) (string, bool) {
	br.userIDRegexOnce.Do(func() { br.userIDRegex = br.Config.MakeUserIDRegex("(.+)") })
	match := br.userIDRegex.FindStringSubmatch(string(mxid))
	if match == nil || len(match) != 2 {
		return "", false
	}

	localID := match[1]
	if number, err := strconv.Atoi(localID); err == nil {
		return fmt.Sprintf("+%d", number), true
	}
	localpart, err := id.DecodeUserLocalpart(localID)
	if err != nil {
		br.Log.Debugfln("Failed to decode user localpart '%s': %v", localID, err)
		return "", false
	}
	return localpart, true
}

func (br *IMBridge) GetPuppetByMXID(mxid id.UserID) *Puppet {
	localID, ok := br.ParsePuppetMXID(mxid)
	if !ok {
		return nil
	}

	return br.GetPuppetByLocalID(localID)
}

func (br *IMBridge) GetPuppetByGUID(guid string) *Puppet {
	return br.GetPuppetByLocalID(imessage.ParseIdentifier(guid).LocalID)
}

func (br *IMBridge) GetPuppetByLocalID(id string) *Puppet {
	br.puppetsLock.Lock()
	defer br.puppetsLock.Unlock()
	puppet, ok := br.puppets[id]
	if !ok {
		dbPuppet := br.DB.Puppet.Get(id)
		if dbPuppet == nil {
			dbPuppet = br.DB.Puppet.New()
			dbPuppet.ID = id
			dbPuppet.Insert()
		}
		puppet = br.NewPuppet(dbPuppet)
		br.puppets[puppet.ID] = puppet
	}
	return puppet
}

func (br *IMBridge) GetAllPuppets() []*Puppet {
	return br.dbPuppetsToPuppets(br.DB.Puppet.GetAll())
}

func (br *IMBridge) dbPuppetsToPuppets(dbPuppets []*database.Puppet) []*Puppet {
	br.puppetsLock.Lock()
	defer br.puppetsLock.Unlock()
	output := make([]*Puppet, len(dbPuppets))
	for index, dbPuppet := range dbPuppets {
		if dbPuppet == nil {
			continue
		}
		puppet, ok := br.puppets[dbPuppet.ID]
		if !ok {
			puppet = br.NewPuppet(dbPuppet)
			br.puppets[dbPuppet.ID] = puppet
		}
		output[index] = puppet
	}
	return output
}

func (br *IMBridge) FormatPuppetMXID(guid string) id.UserID {
	return id.NewUserID(
		br.Config.Bridge.FormatUsername(guid),
		br.Config.Homeserver.Domain)
}

func (br *IMBridge) NewPuppet(dbPuppet *database.Puppet) *Puppet {
	mxid := br.FormatPuppetMXID(dbPuppet.ID)
	return &Puppet{
		Puppet: dbPuppet,
		bridge: br,
		log:    br.Log.Sub(fmt.Sprintf("Puppet/%s", dbPuppet.ID)),

		MXID:   mxid,
		Intent: br.AS.Intent(mxid),
	}
}

type Puppet struct {
	*database.Puppet

	bridge *IMBridge
	log    log.Logger

	MXID   id.UserID
	Intent *appservice.IntentAPI
}

var _ bridge.Ghost = (*Puppet)(nil)
var _ bridge.GhostWithProfile = (*Puppet)(nil)

func (puppet *Puppet) GetDisplayname() string {
	return puppet.Displayname
}

func (puppet *Puppet) GetAvatarURL() id.ContentURI {
	return puppet.AvatarURL
}

func (puppet *Puppet) CustomIntent() *appservice.IntentAPI {
	return nil
}

func (puppet *Puppet) SwitchCustomMXID(_ string, _ id.UserID) error {
	panic("Puppet.SwitchCustomMXID is not implemented")
}

func (puppet *Puppet) DefaultIntent() *appservice.IntentAPI {
	return puppet.Intent
}

func (puppet *Puppet) GetMXID() id.UserID {
	return puppet.MXID
}

func (puppet *Puppet) UpdateName(contact *imessage.Contact) bool {
	if puppet.NameOverridden {
		// Never replace custom names with contact list names
		return false
	} else if puppet.Displayname != "" && !contact.HasName() {
		// Don't update displayname if there's no contact list name available
		return false
	}
	updated, err := puppet.UpdateNameDirect(contact.Name())
	if err != nil {
		puppet.log.Warnln(err)
	}
	return updated
}

// UpdateNameDirect sets the ghost's name, or its handle if name is empty, and
// returns whether it changed. The caller saves the puppet.
func (puppet *Puppet) UpdateNameDirect(name string) (bool, error) {
	if len(name) == 0 {
		// TODO format if phone numbers
		name = puppet.ID
	}
	newName := puppet.bridge.Config.Bridge.FormatDisplayname(name)
	if puppet.Displayname == newName {
		return false, nil
	}
	err := puppet.setFormattedName(newName)
	return err == nil, err
}

func (puppet *Puppet) setFormattedName(name string) error {
	if err := puppet.Intent.SetDisplayName(name); err != nil {
		return fmt.Errorf("failed to set display name: %w", err)
	}
	puppet.Displayname = name
	puppet.bridge.goBackground(func() { puppet.updatePortalNameValue(name) })
	return nil
}

func (puppet *Puppet) UpdateAvatar(contact *imessage.Contact) bool {
	if contact == nil {
		return false
	}
	return puppet.UpdateAvatarFromBytes(context.Background(), contact.Avatar)
}

func (puppet *Puppet) UpdateAvatarFromBytes(ctx context.Context, avatar []byte) bool {
	if len(avatar) == 0 {
		return false
	}
	avatarHash := sha256.Sum256(avatar)
	if puppet.AvatarHash == nil || *puppet.AvatarHash != avatarHash {
		puppet.AvatarHash = &avatarHash
		mimeTypeData := mimetype.Detect(avatar)
		resp, err := uploadAvatar(ctx, puppet.Intent, avatar, mimeTypeData.String(), "avatar"+mimeTypeData.Extension())
		if err != nil {
			puppet.AvatarHash = nil
			puppet.log.Warnln("Failed to upload avatar:", err)
			return false
		}
		return puppet.UpdateAvatarFromMXC(ctx, resp.ContentURI)
	}
	return false
}

func (puppet *Puppet) UpdateAvatarFromMXC(ctx context.Context, mxc id.ContentURI) bool {
	err := setAvatarURL(ctx, puppet.Intent, mxc)
	if err != nil {
		puppet.AvatarHash = nil
		puppet.log.Warnln("Failed to set avatar:", err)
		return false
	}
	puppet.AvatarURL = mxc
	avatarHash := copyAvatarHash(puppet.AvatarHash)
	puppet.bridge.goBackground(func() { puppet.updatePortalAvatarValue(mxc, avatarHash) })
	return true
}

// avatarMaxAttempts turns off retries for a cancellable context: mautrix sleeps
// between attempts without checking the context, which would hold up Stop. 0
// keeps the client's default.
func avatarMaxAttempts(ctx context.Context) int {
	if ctx.Done() != nil {
		return 1
	}
	return 0
}

// uploadAvatar is intent.UploadBytesWithName, and setAvatarURL is
// intent.SetAvatarURL, with a context so Stop can cancel them: this mautrix
// version's methods take none.
func uploadAvatar(ctx context.Context, intent *appservice.IntentAPI, data []byte, contentType, fileName string) (*mautrix.RespMediaUpload, error) {
	var resp mautrix.RespMediaUpload
	_, err := intent.MakeFullRequest(mautrix.FullRequest{
		Method:       http.MethodPost,
		URL:          intent.BuildURLWithQuery(mautrix.MediaURLPath{"v3", "upload"}, map[string]string{"filename": fileName}),
		Headers:      http.Header{"Content-Type": {contentType}},
		RequestBytes: data,
		ResponseJSON: &resp,
		Context:      ctx,
		MaxAttempts:  avatarMaxAttempts(ctx),
	})
	return &resp, err
}

func setAvatarURL(ctx context.Context, intent *appservice.IntentAPI, mxc id.ContentURI) error {
	if err := intent.EnsureRegistered(); err != nil {
		return err
	}
	urlPath := intent.BuildClientURL("v3", "profile", intent.UserID, "avatar_url")
	var current struct {
		AvatarURL id.ContentURI `json:"avatar_url"`
	}
	_, err := intent.MakeFullRequest(mautrix.FullRequest{
		Method:       http.MethodGet,
		URL:          urlPath,
		ResponseJSON: &current,
		Context:      ctx,
		MaxAttempts:  avatarMaxAttempts(ctx),
	})
	if err != nil {
		return fmt.Errorf("failed to check current avatar URL: %w", err)
	} else if current.AvatarURL == mxc {
		return nil
	}
	_, err = intent.MakeFullRequest(mautrix.FullRequest{
		Method:      http.MethodPut,
		URL:         urlPath,
		RequestJSON: map[string]string{"avatar_url": mxc.String()},
		Context:     ctx,
		MaxAttempts: avatarMaxAttempts(ctx),
	})
	return err
}

func copyAvatarHash(hash *[32]byte) *[32]byte {
	if hash == nil {
		return nil
	}
	copied := *hash
	return &copied
}

func applyMeta(portal *Portal, meta func(portal *Portal)) {
	if portal == nil {
		return
	}
	portal.roomCreateLock.Lock()
	defer portal.roomCreateLock.Unlock()
	meta(portal)
}

func (puppet *Puppet) updatePortalMeta(meta func(portal *Portal)) {
	seen := make(map[*Portal]bool)
	for _, service := range []string{"iMessage", "SMS", "RCS", "any"} {
		chatID := imessage.Identifier{Service: service, LocalID: puppet.ID}.String()
		portal := puppet.bridge.GetPortalByGUIDIfExists(chatID)
		if portal == nil || seen[portal] {
			continue
		}
		seen[portal] = true
		applyMeta(portal, meta)
	}
}

func (puppet *Puppet) updatePortalAvatarValue(avatarURL id.ContentURI, avatarHash *[32]byte) {
	if avatarURL.IsEmpty() {
		return
	}
	puppet.updatePortalMeta(func(portal *Portal) {
		if portal.AvatarURL == avatarURL {
			return
		}
		if len(portal.MXID) > 0 && portal.shouldSetDMRoomMetadata() {
			_, err := portal.MainIntent().SetRoomAvatar(portal.MXID, avatarURL)
			if err != nil {
				portal.log.Warnln("Failed to set avatar:", err)
				return
			}
		}
		portal.AvatarURL = avatarURL
		portal.AvatarHash = copyAvatarHash(avatarHash)
		portal.Update(nil)
		portal.UpdateBridgeInfo()
	})
}

func (puppet *Puppet) updatePortalNameValue(displayname string) {
	if displayname == "" {
		return
	}
	puppet.updatePortalMeta(func(portal *Portal) {
		if portal.Name == displayname {
			return
		}
		if len(portal.MXID) > 0 && portal.shouldSetDMRoomMetadata() {
			_, err := portal.MainIntent().SetRoomName(portal.MXID, displayname)
			if err != nil {
				portal.log.Warnln("Failed to set name:", err)
				return
			}
		}
		portal.Name = displayname
		portal.Update(nil)
		portal.UpdateBridgeInfo()
	})
}

func (puppet *Puppet) Sync() {
	puppet.SyncWithContact(puppet.fetchContact())
}

// maxParallelPuppetSetups limits how many ghosts setUpNewPuppets syncs at once.
const maxParallelPuppetSetups = 8

// setUpNewPuppets syncs the members' ghosts that have no name yet, several at
// once: each takes several requests, and a new group's room waits for all of
// them. The caller still syncs every member afterwards, which costs no requests
// for a finished ghost and retries one that failed here.
func (br *IMBridge) setUpNewPuppets(members []string) {
	seen := make(map[*Puppet]bool)
	slots := make(chan struct{}, maxParallelPuppetSetups)
	var wg sync.WaitGroup
	for _, member := range members {
		puppet := br.GetPuppetByLocalID(member)
		// A member can be listed twice, and its first sync may be running, so
		// check seen before reading the name.
		if seen[puppet] || puppet.Displayname != "" {
			continue
		}
		seen[puppet] = true
		slots <- struct{}{}
		wg.Go(func() {
			defer func() { <-slots }()
			puppet.Sync()
		})
	}
	wg.Wait()
}

// fetchContact registers the ghost and returns its contact, or nil.
func (puppet *Puppet) fetchContact() *imessage.Contact {
	err := puppet.Intent.EnsureRegistered()
	if err != nil {
		puppet.log.Errorln("Failed to ensure registered:", err)
	}

	contact, err := puppet.bridge.IM.GetContactInfo(puppet.ID)
	if err != nil {
		puppet.log.Errorln("Failed to get contact info:", err)
	}
	return contact
}

var avatarDownloadClient = http.Client{
	Timeout: 30 * time.Second,
}

func (puppet *Puppet) backgroundAvatarUpdate(url string) {
	puppet.log.Debugfln("Updating avatar from remote URL in background")
	ctx, cancel := puppet.bridge.stopContext()
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		puppet.log.Warnfln("Failed to prepare override avatar request for %s: %v", url, err)
		return
	}
	resp, err := avatarDownloadClient.Do(req)
	if err != nil {
		puppet.log.Warnfln("Failed to request override avatar from %s: %v", url, err)
		return
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		puppet.log.Warnfln("Failed to read override avatar from %s: %v", url, err)
		return
	}
	puppet.UpdateAvatarFromBytes(ctx, body)
}

func (puppet *Puppet) syncAvatarWithRawURL(rawURL string) {
	mxc, err := id.ParseContentURI(rawURL)
	if err != nil {
		puppet.bridge.goBackground(func() { puppet.backgroundAvatarUpdate(rawURL) })
		return
	}
	puppet.UpdateAvatarFromMXC(context.Background(), mxc)
}

// SyncWithProfileOverride applies a client's profile hint. Contact names can
// replace the name later, and it doesn't replace one set by EditProfile.
func (puppet *Puppet) SyncWithProfileOverride(override ProfileOverride) {
	if len(override.Displayname) > 0 && !puppet.NameOverridden {
		updated, err := puppet.UpdateNameDirect(override.Displayname)
		if err != nil {
			puppet.log.Warnln(err)
		} else if updated {
			puppet.Update()
		}
	}
	if len(override.PhotoURL) > 0 {
		puppet.syncAvatarWithRawURL(override.PhotoURL)
	}
}

func (puppet *Puppet) saveProfileName(name string, overridden bool) error {
	// After a failed save and restart, the stored name can be stale. Let
	// the intent check Matrix and skip the PUT if the name already matches.
	if err := puppet.setFormattedName(puppet.bridge.Config.Bridge.FormatDisplayname(name)); err != nil {
		return err
	}
	// Keep the name Matrix accepted in memory. Always retry the write even
	// when the name is unchanged after a previous database failure.
	puppet.NameOverridden = overridden
	if err := puppet.UpdateWithError(); err != nil {
		return fmt.Errorf("failed to save ghost name: %w", err)
	}
	return nil
}

// EditProfile applies an explicit profile edit. The name is kept until
// ResetProfile.
func (puppet *Puppet) EditProfile(override ProfileOverride) error {
	if len(override.Displayname) > 0 {
		// Save before the avatar download starts changing fields in the background.
		if err := puppet.saveProfileName(override.Displayname, true); err != nil {
			return err
		}
	}
	if len(override.PhotoURL) > 0 {
		puppet.syncAvatarWithRawURL(override.PhotoURL)
	}
	return nil
}

// ResetProfile goes back to the contact's name and avatar, or to the handle if
// there's no contact name. If Matrix rejects the change, the edited name is kept.
func (puppet *Puppet) ResetProfile() error {
	contact := puppet.fetchContact()
	name := puppet.ID
	if contact.HasName() {
		name = contact.Name()
	}
	if err := puppet.saveProfileName(name, false); err != nil {
		return err
	}
	puppet.SyncWithContact(contact)
	return nil
}

func (puppet *Puppet) UpdateContactInfo() bool {
	if puppet.bridge.Config.Homeserver.Software != bridgeconfig.SoftwareHungry {
		return false
	}
	if !puppet.ContactInfoSet {
		contactInfo := map[string]any{
			"com.beeper.bridge.remote_id": puppet.ID,
		}
		if strings.ContainsRune(puppet.ID, '@') {
			contactInfo["com.beeper.bridge.identifiers"] = []string{fmt.Sprintf("mailto:%s", puppet.ID)}
		} else {
			contactInfo["com.beeper.bridge.identifiers"] = []string{fmt.Sprintf("tel:%s", puppet.ID)}
		}
		contactInfo["com.beeper.bridge.service"] = "imessagecloud"
		contactInfo["com.beeper.bridge.network"] = "imessage"
		err := puppet.DefaultIntent().BeeperUpdateProfile(contactInfo)
		if err != nil {
			puppet.log.Warnln("Failed to store custom contact info in profile:", err)
			return false
		}
		puppet.ContactInfoSet = true
		return true
	}
	return false
}

func (puppet *Puppet) SyncWithContact(contact *imessage.Contact) {
	puppet.syncWithContact(contact)
}

func (puppet *Puppet) syncWithContact(contact *imessage.Contact) (nameUpdated, avatarUpdated bool) {
	nameUpdated = puppet.UpdateName(contact)
	avatarUpdated = puppet.UpdateAvatar(contact)
	contactInfoUpdated := puppet.UpdateContactInfo()
	if nameUpdated || avatarUpdated || contactInfoUpdated {
		puppet.Update()
	}
	return nameUpdated, avatarUpdated
}
