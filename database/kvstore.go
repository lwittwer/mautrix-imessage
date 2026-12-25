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

package database

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"

	log "maunium.net/go/maulogger/v2"
)

type KeyValueQuery struct {
	db  *Database
	log log.Logger
}

const (
	KVSendStatusStart               = "com.beeper.send_status_start"
	KVBridgeInfoVersion             = "bridge_info_version"
	KVDoublePuppetLoggedOut         = "double_puppet_logged_out"
	KVPortalServicePrefix           = "portal_service:"
	KVRoomFeaturesPrefix            = "bluebubbles_room_features:"
	KVPendingTapbackRedactionPrefix = "pending_tapback_redaction:"
	KVBackfillTapbackRetryPrefix    = "backfill_tapback_retry:"
	KVBackfillResumePrefix          = "backfill_resume:"

	ExpectedBridgeInfoVersion = "2"
)

func (kvq *KeyValueQuery) Get(key string) (value string) {
	err := kvq.db.QueryRow("SELECT value FROM kv_store WHERE key=$1", key).Scan(&value)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		panic(fmt.Errorf("failed to scan value for %s: %w", key, err))
	}
	return
}

func (kvq *KeyValueQuery) Set(key, value string) {
	_, err := kvq.db.Exec(`
		INSERT INTO kv_store (key, value) VALUES ($1, $2)
		ON CONFLICT (key) DO UPDATE SET value=excluded.value
	`, key, value)
	if err != nil {
		panic(fmt.Errorf("failed to insert %s: %w", key, err))
	}
}

func (kvq *KeyValueQuery) Delete(key string) {
	_, err := kvq.db.Exec("DELETE FROM kv_store WHERE key=$1", key)
	if err != nil {
		panic(fmt.Errorf("failed to delete %s: %w", key, err))
	}
}

// GetPrefix returns all kv_store rows whose key starts with prefix.
func (kvq *KeyValueQuery) GetPrefix(prefix string) (map[string]string, error) {
	if prefix == "" {
		return nil, errors.New("prefix must not be empty")
	}
	rows, err := kvq.db.Query("SELECT key, value FROM kv_store WHERE key LIKE $1 ESCAPE '\\'", escapeLikePrefix(prefix))
	if err != nil {
		return nil, fmt.Errorf("failed to query kv_store for prefix %s: %w", prefix, err)
	}
	defer rows.Close()
	out := make(map[string]string)
	for rows.Next() {
		var key, value string
		if err := rows.Scan(&key, &value); err != nil {
			return nil, fmt.Errorf("failed to scan kv_store row for prefix %s: %w", prefix, err)
		}
		if strings.HasPrefix(key, prefix) {
			out[key] = value
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed iterating kv_store rows for prefix %s: %w", prefix, err)
	}
	return out, nil
}

// CompareAndSwap replaces the value of key with newValue only if its current
// value is still oldValue. An empty newValue deletes the row. It reports
// whether the row was changed.
func (kvq *KeyValueQuery) CompareAndSwap(key, oldValue, newValue string) (bool, error) {
	var query string
	args := []any{key, oldValue}
	if newValue == "" {
		query = "DELETE FROM kv_store WHERE key=$1 AND value=$2"
	} else {
		query = "UPDATE kv_store SET value=$3 WHERE key=$1 AND value=$2"
		args = append(args, newValue)
	}
	res, err := kvq.db.Exec(query, args...)
	if err != nil {
		return false, fmt.Errorf("failed to compare-and-swap %s: %w", key, err)
	}
	if n, err := res.RowsAffected(); err == nil {
		return n > 0, nil
	}
	// The statement ran; a driver that can't count rows still succeeded.
	return true, nil
}

func escapeLikePrefix(prefix string) string {
	r := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return r.Replace(prefix) + "%"
}
