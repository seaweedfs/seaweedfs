//go:build (linux || darwin || windows) && sqlite

package weed_server

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/sqlite"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// The SQLite store has one connection and the rename's transaction holds it,
// so a check that reads outside the transaction waits for it forever.
func TestStreamRenameOntoDirectoryOnSqlite(t *testing.T) {
	store := &sqlite.SqliteStore{}
	if err := store.Initialize(testConfig{"dbFile": filepath.Join(t.TempDir(), "filer.db")}, ""); err != nil {
		t.Fatal(err)
	}
	defer store.Shutdown()
	ctx := context.Background()
	for _, entry := range []*filer.Entry{
		newDirectoryEntry("/a", 101),
		newFileEntry("/a/y.txt", 102),
		newDirectoryEntry("/e", 103),
	} {
		if err := store.InsertEntry(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}

	done := make(chan error, 1)
	go func() {
		_, err := streamRename(t, store, "a", "e")
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StreamRenameEntry: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("StreamRenameEntry onto an existing directory never returned: %+v", store.DB.Stats())
	}
	if _, err := store.FindEntry(ctx, "/e/y.txt"); err != nil {
		t.Fatalf("moved child: %v", err)
	}
}

// A path-specific store gets its paths without its location, and the default
// store can have other entries at those: a rename moves the ones it names.
func TestRenameWithPathSpecificSqliteStore(t *testing.T) {
	for _, tc := range []struct {
		oldPath, newPath util.FullPath
		moved            map[util.FullPath]util.FullPath
	}{
		{"/mnt/big/a", "/mnt/big/moved", map[util.FullPath]util.FullPath{"/mnt/big/a": "/mnt/big/moved"}},
		{"/mnt/big/a", "/mnt/big/c", map[util.FullPath]util.FullPath{"/mnt/big/a": "/mnt/big/c"}},
		{"/mnt/big/a", "/moved", map[util.FullPath]util.FullPath{"/mnt/big/a": "/moved"}},
		{"/b", "/mnt/big/moved", map[util.FullPath]util.FullPath{"/b": "/mnt/big/moved"}},
		{"/mnt/big/dir", "/mnt/big/moved", map[util.FullPath]util.FullPath{
			"/mnt/big/dir": "/mnt/big/moved", "/mnt/big/dir/d": "/mnt/big/moved/d",
		}},
		{"/mnt", "/moved", map[util.FullPath]util.FullPath{
			"/mnt": "/moved", "/mnt/big": "/moved/big", "/mnt/big/a": "/moved/big/a", "/mnt/big/c": "/moved/big/c",
			"/mnt/big/dir": "/moved/big/dir", "/mnt/big/dir/d": "/moved/big/dir/d",
		}},
	} {
		t.Run(string(tc.oldPath)+" to "+string(tc.newPath), func(t *testing.T) {
			open := func() *sqlite.SqliteStore {
				store := &sqlite.SqliteStore{}
				require.NoError(t, store.Initialize(testConfig{"dbFile": filepath.Join(t.TempDir(), "filer.db")}, ""))
				t.Cleanup(store.Shutdown)
				return store
			}
			swapNotificationQueue(t, &captureQueue{})
			f := newRenameTestFiler(t, open())
			f.Store.AddPathSpecificStore("/mnt/big/", "big", open())
			ctx := context.Background()
			want := map[util.FullPath]uint64{}
			for i, entry := range []*filer.Entry{
				newDirectoryEntry("/a", 0), newFileEntry("/a/x", 0), newFileEntry("/b", 0), newFileEntry("/c", 0), newDirectoryEntry("/dir", 0),
				newFileEntry("/dir/x", 0), newDirectoryEntry("/mnt", 0), newDirectoryEntry("/mnt/big", 0), newFileEntry("/mnt/big/a", 0),
				newFileEntry("/mnt/big/c", 0), newDirectoryEntry("/mnt/big/dir", 0), newFileEntry("/mnt/big/dir/d", 0),
			} {
				entry.Inode = uint64(i + 1)
				want[entry.FullPath] = entry.Inode
				require.NoError(t, f.Store.InsertEntry(ctx, entry))
			}
			for from, to := range tc.moved {
				want[to] = want[from]
				want[from] = 0
			}
			server := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}

			require.NoError(t, renameFile(server, tc.oldPath, tc.newPath))

			for p, inode := range want {
				stored, err := f.Store.FindEntry(ctx, p)
				if inode == 0 {
					require.ErrorIs(t, err, filer_pb.ErrNotFound, p)
					continue
				}
				require.NoError(t, err, p)
				require.Equal(t, inode, stored.Inode, p)
			}
		})
	}
}

// A directory renamed into the buckets folder, or over an empty bucket, goes to
// the table of a bucket, while the rename has the only connection.
func TestRenameIntoBucketsFolderOnSqlite(t *testing.T) {
	store := &sqlite.SqliteStore{}
	require.NoError(t, store.Initialize(testConfig{"dbFile": filepath.Join(t.TempDir(), "filer.db")}, ""))
	defer store.Shutdown()
	server := newBucketRenameServer(t, store)
	ctx := context.Background()
	for name, rename := range map[string]func(oldName, newName string) error{
		"atomic": func(oldName, newName string) error {
			_, err := server.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
				OldDirectory: "/buckets", OldName: oldName, NewDirectory: "/buckets", NewName: newName,
			})
			return err
		},
		"stream": func(oldName, newName string) error {
			return server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
				OldDirectory: "/buckets", OldName: oldName, NewDirectory: "/buckets", NewName: newName,
			}, &renameTestStream{})
		},
	} {
		require.NoError(t, store.InsertEntry(ctx, newDirectoryEntry("/buckets/"+name+"-empty", 101)))
		// its collection is not its own, so no master is asked to delete it
		require.NoError(t, store.InsertEntry(ctx, newFileEntry(filer.SharedCollectionsDir+"/test_"+name+"-empty", 102)))
		for _, target := range []string{name + "-empty", name + "-new"} {
			require.NoError(t, store.InsertEntry(ctx, newDirectoryEntry("/buckets/.staged", 103)))
			require.NoError(t, store.InsertEntry(ctx, newFileEntry("/buckets/.staged/y.txt", 104)))
			requireReturns(t, func() error { return rename(".staged", target) })
			_, err := store.FindEntry(ctx, util.NewFullPath("/buckets/"+target, "y.txt"))
			require.NoError(t, err, "what was moved to %s", target)
		}
	}
}

// Each directory in one that is renamed to the buckets folder becomes a bucket.
func TestRenameToBucketsFolderOnSqlite(t *testing.T) {
	store := &sqlite.SqliteStore{}
	require.NoError(t, store.Initialize(testConfig{"dbFile": filepath.Join(t.TempDir(), "filer.db")}, ""))
	defer store.Shutdown()
	ctx := context.Background()
	for _, entry := range []*filer.Entry{
		newDirectoryEntry("/stage", 100),
		newDirectoryEntry("/stage/bucket1", 101),
		newFileEntry("/stage/bucket1/y.txt", 102),
	} {
		require.NoError(t, store.InsertEntry(ctx, entry))
	}
	server := newBucketRenameServer(t, store)
	requireReturns(t, func() error {
		_, err := server.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: "/", OldName: "stage", NewDirectory: "/", NewName: "buckets",
		})
		return err
	})
	_, err := store.FindEntry(ctx, "/buckets/bucket1/y.txt")
	require.NoError(t, err)
}

func newBucketRenameServer(t *testing.T, store filer.FilerStore) *FilerServer {
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath = "/buckets"
	return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
}

func requireReturns(t *testing.T, call func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(time.Minute):
		t.Fatal("the call never returned")
	}
}
