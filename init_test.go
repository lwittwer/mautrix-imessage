package main

import (
	"path/filepath"
	"testing"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/appservice"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/database"
)

// The WAL isn't checkpointed after every write while a connection stays open,
// so commits only survive a power loss if they sync the WAL (synchronous=FULL).
func TestInitSyncsEveryCommit(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	for _, uri := range []string{
		path,
		"file:" + path + "?_txlock=immediate",
		"file:" + path + "?_txlock=immediate&_synchronous=NORMAL",
	} {
		rawDB, err := dbutil.NewWithDialect(uri, "sqlite3-fk-wal")
		if err != nil {
			t.Fatal(err)
		}
		br, _, _ := newUnstartedTestBridge(t, func(cfg *config.Config) {
			cfg.IMessage.BlueBubblesURL = "http://localhost:1234"
			cfg.IMessage.BlueBubblesPassword = "password"
		})
		br.Bridge.DB = rawDB
		br.EventProcessor = appservice.NewEventProcessor(br.AS)
		br.Init()

		var synchronous, foreignKeys int
		if err = rawDB.QueryRow("PRAGMA synchronous").Scan(&synchronous); err != nil {
			t.Fatal(err)
		}
		if err = rawDB.QueryRow("PRAGMA foreign_keys").Scan(&foreignKeys); err != nil {
			t.Fatal(err)
		}
		if synchronous != 2 || foreignKeys != 1 {
			t.Errorf("%s: synchronous=%d foreign_keys=%d, want 2 and 1", uri, synchronous, foreignKeys)
		}
		if err = rawDB.Close(); err != nil {
			t.Error(err)
		}
	}
}

func TestSyncEveryCommitIgnoresPostgres(t *testing.T) {
	rawDB, err := dbutil.NewWithDialect("postgres://localhost/unused", "postgres")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawDB.Close() }()
	database.SyncEveryCommit(rawDB)
}
