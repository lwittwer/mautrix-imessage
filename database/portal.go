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

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

type PortalQuery struct {
	db  *Database
	log log.Logger
}

func (pq *PortalQuery) New() *Portal {
	return &Portal{
		db:  pq.db,
		log: pq.log,
	}
}

func (pq *PortalQuery) Count() (count int) {
	err := pq.db.QueryRow("SELECT COUNT(*) FROM portal").Scan(&count)
	if err != nil {
		pq.log.Warnln("Failed to scan number of portals:", err)
		count = -1
	}
	return
}

const portalColumns = "guid, mxid, name, avatar_hash, avatar_url, encrypted, backfill_start_ts, in_space, thread_id, last_seen_handle, first_event_id"
const selectPortal = "SELECT " + portalColumns + " FROM portal"
const selectMergedPortalByGUID = "SELECT " + portalColumns + " FROM merged_chat LEFT JOIN portal ON merged_chat.target_guid=portal.guid WHERE source_guid=$1"

func (pq *PortalQuery) GetAllWithMXID() []*Portal {
	return pq.getAll(selectPortal + " WHERE mxid<>''")
}

var selectFilteredPortals = func() string {
	ranges := make([]string, len(imessage.DMServices))
	for i := range ranges {
		ranges[i] = fmt.Sprintf("(guid >= $%d AND guid < $%d)", 2*i+1, 2*i+2)
	}
	return selectPortal + " WHERE mxid<>'' AND (" + strings.Join(ranges, " OR ") + ")"
}()

// FilteredFor uses the GUID index to find candidates. The half-open range
// matches a literal "(sms" prefix even for handles containing SQL wildcards.
// The caller validates the full suffix and resolves cached portals.
func (pq *PortalQuery) FilteredFor(handle string) []*Portal {
	args := make([]any, 0, 2*len(imessage.DMServices))
	for _, service := range imessage.DMServices {
		prefix := service + ";-;" + handle
		args = append(args, prefix+"(sms", prefix+"(smt")
	}
	return pq.getAll(selectFilteredPortals, args...)
}

func (pq *PortalQuery) GetByGUID(guid string) *Portal {
	parsed := imessage.ParseIdentifier(guid)
	if parsed.IsGroup {
		return pq.get(selectPortal+" WHERE guid=$1", guid)
	}
	return pq.get(selectMergedPortalByGUID, guid)
}

func (pq *PortalQuery) FindByThreadID(threadID string) []*Portal {
	return pq.getAll(selectPortal+" WHERE thread_id=$1", threadID)
}

func (pq *PortalQuery) GetByMXID(mxid id.RoomID) *Portal {
	return pq.get(selectPortal+" WHERE mxid=$1", mxid)
}

func (pq *PortalQuery) getAll(query string, args ...interface{}) (portals []*Portal) {
	rows, err := pq.db.Query(query, args...)
	if err != nil || rows == nil {
		return nil
	}
	defer rows.Close()
	for rows.Next() {
		portals = append(portals, pq.New().Scan(rows))
	}
	return
}

func (pq *PortalQuery) get(query string, args ...interface{}) *Portal {
	row := pq.db.QueryRow(query, args...)
	if row == nil {
		return nil
	}
	return pq.New().Scan(row)
}

type Portal struct {
	db  *Database
	log log.Logger

	GUID string
	MXID id.RoomID

	Name            string
	AvatarHash      *[32]byte
	AvatarURL       id.ContentURI
	Encrypted       bool
	BackfillStartTS int64
	InSpace         bool
	ThreadID        string
	LastSeenHandle  string

	FirstEventID id.EventID
}

func (portal *Portal) avatarHashSlice() []byte {
	if portal.AvatarHash == nil {
		return nil
	}
	return (*portal.AvatarHash)[:]
}

func (portal *Portal) Scan(row dbutil.Scannable) *Portal {
	var mxid, avatarURL sql.NullString
	var avatarHashSlice []byte
	err := row.Scan(&portal.GUID, &mxid, &portal.Name, &avatarHashSlice, &avatarURL, &portal.Encrypted, &portal.BackfillStartTS, &portal.InSpace, &portal.ThreadID, &portal.LastSeenHandle, &portal.FirstEventID)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			portal.log.Errorln("Database scan failed:", err)
		}
		return nil
	}
	portal.MXID = id.RoomID(mxid.String)
	if portal.AvatarURL, err = id.ParseContentURI(avatarURL.String); err != nil {
		portal.log.Warnfln("Ignoring invalid stored avatar URL %q: %v", avatarURL.String, err)
	}
	if avatarHashSlice != nil || len(avatarHashSlice) == 32 {
		var avatarHash [32]byte
		copy(avatarHash[:], avatarHashSlice)
		portal.AvatarHash = &avatarHash
	}
	return portal
}

func (portal *Portal) mxidPtr() *id.RoomID {
	if len(portal.MXID) > 0 {
		return &portal.MXID
	}
	return nil
}

func (portal *Portal) Insert(txn dbutil.Execable) {
	if txn == nil {
		txn = portal.db
	}
	_, err := txn.Exec(fmt.Sprintf("INSERT INTO portal (%s) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)", portalColumns),
		portal.GUID, portal.mxidPtr(), portal.Name, portal.avatarHashSlice(), portal.AvatarURL.String(), portal.Encrypted, portal.BackfillStartTS, portal.InSpace, portal.ThreadID, portal.LastSeenHandle, portal.FirstEventID)
	if err != nil {
		portal.log.Warnfln("Failed to insert %s: %v", portal.GUID, err)
	} else {
		portal.log.Debugfln("Inserted new portal %s", portal.GUID)
	}
}

func (portal *Portal) Update(txn dbutil.Execable) {
	if txn == nil {
		txn = portal.db
	}
	var mxid *id.RoomID
	if len(portal.MXID) > 0 {
		mxid = &portal.MXID
	}
	_, err := txn.Exec("UPDATE portal SET mxid=$1, name=$2, avatar_hash=$3, avatar_url=$4, encrypted=$5, backfill_start_ts=$6, in_space=$7, thread_id=$8, last_seen_handle=$9, first_event_id=$10 WHERE guid=$11",
		mxid, portal.Name, portal.avatarHashSlice(), portal.AvatarURL.String(), portal.Encrypted, portal.BackfillStartTS, portal.InSpace, portal.ThreadID, portal.LastSeenHandle, portal.FirstEventID, portal.GUID)
	if err != nil {
		portal.log.Warnfln("Failed to update %s: %v", portal.GUID, err)
	}
}

// ReIDExec moves the stored row to newGUID. It leaves portal.GUID alone: the
// caller sets it once the change is committed, so a rolled-back transaction
// never shows the new GUID to concurrent readers.
func (portal *Portal) ReIDExec(txn dbutil.Execable, newGUID string) error {
	if txn == nil {
		txn = portal.db
	}
	_, err := txn.Exec("UPDATE portal SET guid=$1 WHERE guid=$2", newGUID, portal.GUID)
	if err != nil {
		portal.log.Warnfln("Failed to re-id %s: %v", portal.GUID, err)
	}
	return err
}

func (portal *Portal) Delete() {
	if err := portal.DeleteExec(nil); err != nil {
		portal.log.Warnfln("Failed to delete %s: %v", portal.GUID, err)
	}
}

func (portal *Portal) DeleteExec(txn dbutil.Execable) error {
	if txn == nil {
		txn = portal.db
	}
	_, err := txn.Exec("DELETE FROM portal WHERE guid=$1", portal.GUID)
	return err
}
