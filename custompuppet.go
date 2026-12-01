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
	"crypto/hmac"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/database"
)

var (
	ErrMismatchingMXID = errors.New("whoami result does not match custom mxid")
)

// reloginFailureCooldown is how long tryRelogin waits after a failed login
// before trying again for the same dead token, so a broken shared secret or
// login endpoint doesn't cause one login attempt per failing request.
const reloginFailureCooldown = time.Minute

var _ bridge.DoublePuppet = (*User)(nil)

func (user *User) SwitchCustomMXID(accessToken string, mxid id.UserID) error {
	user.doublePuppetSwitchLock.Lock()
	defer user.doublePuppetSwitchLock.Unlock()

	if accessToken == "" && (mxid == "" || mxid == user.MXID) {
		user.clearCustomMXID()
		user.Update()
		if user.bridge != nil && user.bridge.DB != nil && user.bridge.DB.KV != nil {
			user.bridge.DB.KV.Set(database.KVDoublePuppetLoggedOut, "true")
		}
		return nil
	}
	if mxid != user.MXID {
		return errors.New("mismatching mxid")
	}
	intent, err := user.validateCustomMXID(accessToken)
	if err != nil {
		return err
	}
	user.doublePuppetMu.Lock()
	user.AccessToken = accessToken
	user.DoublePuppetIntent = intent
	user.doublePuppetMu.Unlock()
	user.Update()
	if user.bridge != nil && user.bridge.DB != nil && user.bridge.DB.KV != nil {
		user.bridge.DB.KV.Delete(database.KVDoublePuppetLoggedOut)
	}
	return nil
}

func (user *User) CustomIntent() *appservice.IntentAPI {
	return user.getDoublePuppetIntent()
}

func (user *User) initDoublePuppet() {
	user.doublePuppetSwitchLock.Lock()
	defer user.doublePuppetSwitchLock.Unlock()

	var err error
	user.doublePuppetMu.RLock()
	accessToken := user.AccessToken
	user.doublePuppetMu.RUnlock()
	if len(accessToken) > 0 {
		var intent *appservice.IntentAPI
		intent, err = user.validateCustomMXID(accessToken)
		if err == nil {
			user.doublePuppetMu.Lock()
			user.DoublePuppetIntent = intent
			user.doublePuppetMu.Unlock()
		} else if errors.Is(err, mautrix.MUnknownToken) && len(user.bridge.Config.Bridge.LoginSharedSecret) > 0 {
			user.log.Debugln("Unknown token while starting custom puppet, trying to relogin with shared secret")
			err = user.reloginWithSharedSecretLocked()
			if err != nil {
				user.clearCustomMXID()
			}
		} else {
			user.clearCustomMXID()
		}
	} else if len(user.bridge.Config.Bridge.LoginSharedSecret) > 0 {
		if user.bridge.DB != nil && user.bridge.DB.KV != nil && user.bridge.DB.KV.Get(database.KVDoublePuppetLoggedOut) == "true" {
			user.log.Debugln("Skipping shared secret double puppet login because user logged out manually")
			return
		}
		err = user.reloginWithSharedSecretLocked()
		if err != nil {
			user.clearCustomMXID()
		}
	} else {
		user.log.Debugln("Double puppeting not configured (no access token or login_shared_secret); use login-matrix command to enable")
		return
	}
	if err != nil {
		user.log.Warnln("Failed to switch to auto-logined custom puppet:", err)
	} else {
		user.log.Infoln("Successfully automatically enabled custom puppet")
	}
}

func (user *User) loginWithSharedSecretToken() (string, error) {
	user.log.Debugfln("Logging in with shared secret")
	loginSecret := user.bridge.Config.Bridge.LoginSharedSecret
	client, err := user.bridge.AS.NewExternalMautrixClient(user.MXID, "", user.bridge.Config.Bridge.DoublePuppetServerURL)
	if err != nil {
		return "", err
	}
	req := mautrix.ReqLogin{
		Identifier:               mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: string(user.MXID)},
		DeviceID:                 id.DeviceID(user.bridge.Config.IMessage.BridgeName()),
		InitialDeviceDisplayName: user.bridge.Config.IMessage.BridgeName(),
	}
	if loginSecret == "appservice" {
		client.AccessToken = user.bridge.AS.Registration.AppToken
		req.Type = mautrix.AuthTypeAppservice
	} else {
		mac := hmac.New(sha512.New, []byte(loginSecret))
		mac.Write([]byte(user.MXID))
		req.Password = hex.EncodeToString(mac.Sum(nil))
		req.Type = mautrix.AuthTypePassword
	}
	resp, err := client.Login(&req)
	if err != nil {
		return "", fmt.Errorf("failed to log in with shared secret: %w", err)
	}
	return resp.AccessToken, nil
}

func (user *User) reloginWithSharedSecretLocked() error {
	accessToken, err := user.loginWithSharedSecretToken()
	if err != nil {
		return err
	}
	intent, err := user.validateCustomMXID(accessToken)
	if err != nil {
		return err
	}
	user.doublePuppetMu.Lock()
	user.AccessToken = accessToken
	user.DoublePuppetIntent = intent
	user.doublePuppetMu.Unlock()
	user.Update()
	return nil
}

func (user *User) newDoublePuppetIntent(accessToken string) (*appservice.IntentAPI, error) {
	client, err := user.bridge.AS.NewExternalMautrixClient(user.MXID, accessToken, user.bridge.Config.Bridge.DoublePuppetServerURL)
	if err != nil {
		return nil, err
	}

	ia := user.bridge.AS.NewIntentAPI("custom")
	ia.Client = client
	ia.Localpart, _, _ = user.MXID.Parse()
	ia.UserID = user.MXID
	ia.IsCustomPuppet = true
	return ia, nil
}

func (user *User) clearCustomMXID() {
	user.doublePuppetMu.Lock()
	user.AccessToken = ""
	user.NextBatch = ""
	user.DoublePuppetIntent = nil
	user.doublePuppetMu.Unlock()
}

func (user *User) validateCustomMXID(accessToken string) (*appservice.IntentAPI, error) {
	intent, err := user.newDoublePuppetIntent(accessToken)
	if err != nil {
		return nil, fmt.Errorf("failed to create double puppet intent: %w", err)
	}
	resp, err := intent.Whoami()
	if err != nil {
		return nil, fmt.Errorf("failed to ensure double puppet token is valid: %w", err)
	}
	if resp.UserID != user.MXID {
		return nil, ErrMismatchingMXID
	}
	return intent, nil
}

// tryRelogin logs in again with the shared secret after a request made with
// failedToken was rejected (normally with M_UNKNOWN_TOKEN). It returns true when
// a usable double puppet intent is available afterwards.
//
// Callers must not hold doublePuppetSwitchLock. If another caller already
// replaced failedToken, no new login is made: the login uses a fixed device ID,
// so each extra login would invalidate the token the previous one returned.
func (user *User) tryRelogin(failedToken string, cause error, action string) bool {
	user.doublePuppetSwitchLock.Lock()
	defer user.doublePuppetSwitchLock.Unlock()

	user.doublePuppetMu.RLock()
	currentToken := user.AccessToken
	currentIntent := user.DoublePuppetIntent
	user.doublePuppetMu.RUnlock()
	if currentIntent == nil {
		// Logged out (or never logged in) since the request was made.
		return false
	} else if currentToken != failedToken {
		user.log.Debugfln("Not relogging in after '%v' while %s: token was already replaced", cause, action)
		return true
	} else if len(user.bridge.Config.Bridge.LoginSharedSecret) == 0 {
		return false
	} else if user.bridge.DB != nil && user.bridge.DB.KV != nil && user.bridge.DB.KV.Get(database.KVDoublePuppetLoggedOut) == "true" {
		return false
	} else if user.reloginFailedToken == failedToken && time.Since(user.reloginFailedAt) < reloginFailureCooldown {
		return false
	}

	user.log.Debugfln("Trying to relogin after '%v' while %s", cause, action)
	err := user.reloginWithSharedSecretLocked()
	if err != nil {
		user.log.Errorfln("Failed to relogin after '%v' while %s: %v", cause, action, err)
		user.reloginFailedToken = failedToken
		user.reloginFailedAt = time.Now()
		return false
	}
	user.reloginFailedToken = ""
	user.log.Infofln("Successfully relogined after '%v' while %s", cause, action)
	return true
}

// retryAsDoublePuppet calls fn with intent. If that fails because intent's
// double puppet token was invalidated, it logs in again and calls fn once more
// with the new intent. Callers must not hold doublePuppetSwitchLock.
func (user *User) retryAsDoublePuppet(intent *appservice.IntentAPI, action string, fn func(*appservice.IntentAPI) error) error {
	err := fn(intent)
	if newIntent := user.refreshedDoublePuppetIntent(intent, err, action); newIntent != nil {
		err = fn(newIntent)
	}
	return err
}

// refreshedDoublePuppetIntent returns a replacement for intent when a request
// made with it failed because its double puppet token was invalidated, or nil
// if the request shouldn't be retried.
func (user *User) refreshedDoublePuppetIntent(intent *appservice.IntentAPI, err error, action string) *appservice.IntentAPI {
	if user == nil || intent == nil || !intent.IsCustomPuppet || !errors.Is(err, mautrix.MUnknownToken) {
		return nil
	}
	if !user.tryRelogin(intent.AccessToken, err, action) {
		return nil
	}
	newIntent := user.getDoublePuppetIntent()
	if newIntent == nil || newIntent.AccessToken == intent.AccessToken {
		return nil
	}
	return newIntent
}
