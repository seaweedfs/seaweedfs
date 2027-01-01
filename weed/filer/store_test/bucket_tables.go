package store_test

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// TestBucketTables checks a store that keeps each bucket in a table of its own
// and has one connection, in the pool db, for all but the key-value records.
func TestBucketTables(t *testing.T, store filer.FilerStore, db *sql.DB) {
	require.Equal(t, 1, db.Stats().MaxOpenConnections)
	ctx := context.Background()
	hasTable := func(bucket string) bool {
		rows, err := db.Query(`SELECT 1 FROM ` + bucket + ` WHERE 1 = 0`)
		if err != nil {
			return false
		}
		return rows.Close() == nil
	}
	insert := func(ctx context.Context, path util.FullPath) {
		t.Helper()
		require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644}}))
	}
	names := func(ctx context.Context, dir util.FullPath) (names []string) {
		t.Helper()
		_, err := store.ListDirectoryEntries(ctx, dir, "", true, 10, func(entry *filer.Entry) (bool, error) {
			names = append(names, entry.Name())
			return true, nil
		})
		require.NoError(t, err)
		return names
	}
	readMissing := func(ctx context.Context, bucket util.FullPath) {
		t.Helper()
		_, err := store.FindEntry(ctx, bucket.Child("a"))
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
		require.Empty(t, names(ctx, bucket))
		require.Empty(t, names(ctx, bucket.Child("dir")))
	}
	deleteMissing := func(ctx context.Context, bucket util.FullPath) {
		t.Helper()
		require.NoError(t, store.DeleteEntry(ctx, bucket.Child("a")))
		require.NoError(t, store.DeleteFolderChildren(ctx, bucket.Child("dir")))
		require.NoError(t, store.DeleteFolderChildren(ctx, bucket))
	}
	begin := func() context.Context {
		t.Helper()
		txCtx, err := store.BeginTransaction(ctx)
		require.NoError(t, err)
		return txCtx
	}
	wait := func(done <-chan struct{}) {
		t.Helper()
		select {
		case <-done:
		case <-time.After(time.Minute):
			t.Fatalf("waits for ever: %+v", db.Stats())
		}
	}

	t.Run("reads make no table", func(t *testing.T) {
		readMissing(ctx, "/buckets/unknown")
		require.False(t, hasTable("unknown")) // a delete of the bucket would drop it
		deleteMissing(ctx, "/buckets/unknown")
		txCtx := begin()
		defer store.RollbackTransaction(txCtx)
		readMissing(txCtx, "/buckets/unknown")
		deleteMissing(txCtx, "/buckets/unknown")
		insert(txCtx, "/other") // the transaction goes on
		require.NoError(t, store.CommitTransaction(txCtx))
		require.False(t, hasTable("unknown"))
		_, err := store.FindEntry(ctx, "/other")
		require.NoError(t, err)
	})

	t.Run("first write in a transaction", func(t *testing.T) {
		for _, commits := range []bool{false, true} {
			done := make(chan struct{})
			go func() {
				defer close(done)
				txCtx := begin()
				defer store.RollbackTransaction(txCtx)
				insert(txCtx, "/buckets/firstwrite/a")
				insert(txCtx, "/buckets/firstwrite/b")
				require.Equal(t, []string{"a", "b"}, names(txCtx, "/buckets/firstwrite"))
				if commits {
					require.NoError(t, store.CommitTransaction(txCtx))
				} else {
					require.NoError(t, store.RollbackTransaction(txCtx))
				}
			}()
			wait(done)
			// The bucket has no directory entry to find it by. A scan declines
			// to take the only connection.
			db.SetMaxOpenConns(2)
			var scanned []util.FullPath
			err := store.(filer.EntryScanner).ScanEntries(ctx, "/", func(_ context.Context, entry *filer.Entry) error {
				if strings.HasPrefix(string(entry.FullPath), "/buckets/firstwrite/") {
					scanned = append(scanned, entry.FullPath)
				}
				return nil
			})
			db.SetMaxOpenConns(1)
			require.NoError(t, err)
			if commits {
				require.Len(t, scanned, 2)
				require.Equal(t, []string{"a", "b"}, names(ctx, "/buckets/firstwrite"))
			} else {
				require.Empty(t, scanned)
				require.Empty(t, names(ctx, "/buckets/firstwrite"))
			}
		}
		insert(ctx, "/buckets/firstwrite/c")
	})

	t.Run("bucket emptied in a transaction", func(t *testing.T) {
		insert(ctx, "/buckets/emptied/a")
		insert(ctx, "/buckets/emptied/dir/b")
		for _, commits := range []bool{false, true} {
			done := make(chan struct{})
			go func() {
				defer close(done)
				txCtx := begin()
				defer store.RollbackTransaction(txCtx)
				require.Equal(t, []string{"a"}, names(txCtx, "/buckets/emptied"))
				require.NoError(t, store.DeleteFolderChildren(txCtx, "/buckets/emptied"))
				require.Empty(t, names(txCtx, "/buckets/emptied"))
				require.Empty(t, names(txCtx, "/buckets/emptied/dir"))
				if commits {
					require.NoError(t, store.CommitTransaction(txCtx))
				} else {
					require.NoError(t, store.RollbackTransaction(txCtx))
				}
			}()
			wait(done)
			if !commits {
				require.Equal(t, []string{"b"}, names(ctx, "/buckets/emptied/dir"))
			}
		}
		require.Empty(t, names(ctx, "/buckets/emptied"))
		insert(ctx, "/buckets/emptied/c")
	})

	// What makes or drops a table waits for the connection of the transaction,
	// which must not wait for it.
	insert(ctx, "/buckets/known/a")
	insert(ctx, "/buckets/dropped/a")
	for name, change := range map[string]func(){
		"lookup":    func() { store.FindEntry(ctx, "/buckets/lookedup/a") },
		"first use": func() { store.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/used/a"}) },
		"creation":  func() { store.(filer.BucketAware).OnBucketCreation("created") },
		"deletion":  func() { store.(filer.BucketAware).OnBucketDeletion("dropped") },
	} {
		t.Run("transaction during "+name, func(t *testing.T) {
			txCtx := begin()
			defer store.RollbackTransaction(txCtx)
			waited := db.Stats().WaitCount
			changed := make(chan struct{})
			go func() { defer close(changed); change() }()
			for db.Stats().WaitCount == waited {
				time.Sleep(time.Millisecond)
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				for _, bucket := range []string{"lookedup", "used", "created", "dropped", "known"} {
					insert(txCtx, util.FullPath("/buckets/"+bucket+"/b"))
				}
			}()
			wait(done)
			require.NoError(t, store.RollbackTransaction(txCtx))
			wait(changed)
			insert(ctx, "/buckets/known/c")
			if name == "deletion" {
				require.False(t, hasTable("dropped"))
			}
		})
	}
}
