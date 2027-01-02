//go:build (linux || darwin || windows) && sqlite

package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Scans whose clients do not read leave connections of the pool to the others.
// SQLite stands in for the stores that scan on their main pool.
func TestScansLeaveConnectionsToOthers(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "filer.db")
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		store := &SqliteStore{}
		if err := store.initialize(dbFile, createTableSql, upsertQuerySql); err != nil {
			t.Fatal(err)
		}
		defer store.Shutdown()
		if _, err := store.DB.Exec("PRAGMA journal_mode=WAL"); err != nil {
			t.Fatal(err)
		}
		if err := store.InsertEntry(ctx, &filer.Entry{FullPath: "/a"}); err != nil {
			t.Fatal(err)
		}
		store.ScanDB.Close()
		store.ScanDB = nil
		kvDB := store.KvDB
		defer kvDB.Close()
		const maxOpen = 5 // 4 of them for other than key-value reads
		if err := store.UseConnectionPools(store.DB, func() (*sql.DB, error) {
			return sql.Open("sqlite", sqliteDSN(dbFile))
		}, 1, maxOpen, 0); err != nil {
			t.Fatal(err)
		}

		read := make(chan struct{})
		done := make(chan error, maxOpen)
		for range maxOpen {
			go func() {
				done <- store.ScanEntries(ctx, "/", func(context.Context, *filer.Entry) error {
					<-read
					return nil
				})
			}()
		}
		synctest.Wait()
		gone, leave := context.WithCancel(ctx)
		left := make(chan error, 1)
		go func() {
			left <- store.ScanEntries(gone, "/", func(context.Context, *filer.Entry) error { return nil })
		}()
		synctest.Wait()
		if inUse := store.DB.Stats().InUse; inUse != 2 {
			t.Errorf("the scans have %d of 4 connections, want 2", inUse)
		} else if _, err := store.FindEntry(ctx, util.FullPath("/a")); err != nil {
			t.Errorf("read during the scans: %v", err)
		}
		leave()
		if err := <-left; !errors.Is(err, context.Canceled) {
			t.Errorf("a scan that waits is canceled: %v", err)
		}
		close(read)
		for range maxOpen {
			if err := <-done; err != nil {
				t.Errorf("scan: %v", err)
			}
		}
	})
}
