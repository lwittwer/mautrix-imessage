package database

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mau.fi/util/dbutil"
	log "maunium.net/go/maulogger/v2"
	"maunium.net/go/mautrix/id"
)

// queryRecorder keeps the last query, so its plan can be checked without
// copying the SQL into the test.
type queryRecorder struct {
	dbutil.DatabaseLogger
	query string
	args  []any
}

func (r *queryRecorder) QueryTiming(_ context.Context, _, query string, args []any, _ int, _ time.Duration, _ error) {
	r.query, r.args = query, args
}

func queryStrings(t *testing.T, db *Database, query string, args ...any) (out []string) {
	t.Helper()
	rows, err := db.RawDB.QueryContext(t.Context(), query, args...)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var s string
		if err = rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		out = append(out, s)
	}
	if err = rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestLookupIndexes(t *testing.T) {
	const chat, other = "iMessage;-;+15551234567", "iMessage;-;+15557654321"
	raw, err := dbutil.NewWithDialect(filepath.Join(t.TempDir(), "bridge.db")+"?_foreign_keys=on", "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	rec := &queryRecorder{DatabaseLogger: dbutil.NoopLogger}
	raw.Log = rec
	db := New(raw, log.DefaultLogger)
	if err = db.Upgrade(); err != nil {
		t.Fatal(err)
	}

	for _, guid := range []string{chat, other} {
		portal := db.Portal.New()
		portal.GUID, portal.MXID = guid, id.RoomID("!"+guid)
		portal.Insert(nil)
		// Inserted newest first, so timestamp order isn't insertion order.
		for i, msgGUID := range []string{"new", "mid", "old"} {
			for part := range 2 {
				msg := db.Message.New()
				msg.PortalGUID, msg.GUID, msg.Part = guid, msgGUID, part
				msg.MXID = id.EventID(strings.Join([]string{"$", guid, msgGUID, string(rune('0' + part))}, "/"))
				msg.Timestamp = int64(3-i) * 1000
				msg.Insert(nil)
			}
		}
		tapback := db.Tapback.New()
		tapback.PortalGUID, tapback.GUID, tapback.MessageGUID = guid, "tapback", "mid"
		tapback.MXID = id.EventID("$tapback/" + guid)
		tapback.Insert(nil)
	}
	db.MergedChat.Set(nil, chat, "SMS;-;+15551234567")

	check := func(t *testing.T) {
		for _, tc := range []struct {
			name, plan string
			run        func() bool
		}{
			{"GetLastInChat", "message_portal_guid_timestamp_idx (portal_guid=?)", func() bool {
				msg := db.Message.GetLastInChat(chat)
				return msg != nil && msg.PortalGUID == chat && msg.GUID == "new"
			}},
			{"GetIDsSince", "message_portal_guid_timestamp_idx (portal_guid=? AND timestamp>?)", func() bool {
				return slices.Equal(db.Message.GetIDsSince(chat, time.UnixMilli(2000)), []string{"mid", "new"})
			}},
			{"GetByTapbackGUID", "tapback_portal_guid_guid_idx (portal_guid=? AND guid=?)", func() bool {
				tapback := db.Tapback.GetByTapbackGUID(chat, "tapback")
				return tapback != nil && tapback.PortalGUID == chat
			}},
			{"GetAllForTarget", "merged_chat_target_guid_idx (target_guid=?)", func() bool {
				return slices.Equal(db.MergedChat.GetAllForTarget(chat), []string{chat, "SMS;-;+15551234567"})
			}},
		} {
			if !tc.run() {
				t.Errorf("%s returned the wrong rows", tc.name)
			}
			rows, err := db.RawDB.QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+rec.query, rec.args...)
			if err != nil {
				t.Fatal(err)
			}
			var plan []string
			for rows.Next() {
				var a, b, c int
				var detail string
				if err = rows.Scan(&a, &b, &c, &detail); err != nil {
					t.Fatal(err)
				}
				plan = append(plan, detail)
			}
			if err = rows.Close(); err != nil {
				t.Fatal(err)
			}
			if len(plan) != 1 || !strings.HasSuffix(plan[0], "INDEX "+tc.plan) {
				t.Errorf("%s: plan %q, want only %q", tc.name, plan, tc.plan)
			}
		}
	}
	t.Run("fresh", check)

	const (
		schema   = "SELECT sql FROM sqlite_master WHERE sql IS NOT NULL ORDER BY name"
		messages = "SELECT portal_guid||guid||part||mxid||timestamp FROM message ORDER BY 1"
		version  = "SELECT version||'/'||compat FROM version"
	)
	freshSchema, freshMessages := queryStrings(t, db, schema), queryStrings(t, db, messages)
	// v23 only added indexes, so without them this is a v22 database.
	for _, query := range []string{
		"DROP INDEX message_portal_guid_timestamp_idx",
		"DROP INDEX tapback_portal_guid_guid_idx",
		"DROP INDEX merged_chat_target_guid_idx",
		"UPDATE version SET version=22",
	} {
		if _, err = db.Exec(query); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Upgrade(); err != nil {
		t.Fatal(err)
	}
	t.Run("upgraded", check)
	if got := queryStrings(t, db, schema); !slices.Equal(got, freshSchema) {
		t.Errorf("upgraded schema differs from a fresh one:\n%q\n%q", got, freshSchema)
	}
	if got := queryStrings(t, db, messages); !slices.Equal(got, freshMessages) {
		t.Errorf("upgrade changed messages:\n%q\n%q", got, freshMessages)
	}
	// Older binaries refuse the database if compat is above their version.
	if got := queryStrings(t, db, version); !slices.Equal(got, []string{"23/18"}) {
		t.Errorf("version/compat %q, want 23/18", got)
	}
}
