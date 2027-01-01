package leveldb

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func readMissingBucket(t *testing.T, store *LevelDB3Store, ctx context.Context) {
	t.Helper()
	_, err := store.FindEntry(ctx, "/buckets/unknown/a")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
	for _, dir := range []util.FullPath{"/buckets/unknown", "/buckets/unknown/dir"} {
		_, err = store.ListDirectoryEntries(ctx, dir, "", true, 10, func(entry *filer.Entry) (bool, error) {
			t.Errorf("listed %s", entry.FullPath)
			return false, nil
		})
		require.NoError(t, err)
	}
	for _, key := range [][]byte{filer.InodeRowKey(7), filer.NewHardLinkId()} {
		_, err = store.KvGet(filer.WithKvPath(ctx, "/buckets/unknown/a"), key)
		require.ErrorIs(t, err, filer.ErrKvNotFound)
	}
}

func deleteFromMissingBucket(t *testing.T, store *LevelDB3Store, ctx context.Context) {
	t.Helper()
	require.NoError(t, store.DeleteEntry(ctx, "/buckets/unknown/a"))
	require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/unknown/dir"))
	require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/unknown"))
	require.NoError(t, store.DropInodePointers(ctx, "/buckets/unknown", nil))
	for _, key := range [][]byte{filer.InodeRowKey(7), filer.NewHardLinkId()} {
		require.NoError(t, store.KvDelete(filer.WithKvPath(ctx, "/buckets/unknown/a"), key))
	}
}

func TestOnlyWritesMakeTheDatabaseOfABucket(t *testing.T) {
	dir := t.TempDir()
	store := &LevelDB3Store{}
	require.NoError(t, store.initialize(dir))
	ctx := context.Background()

	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	for _, ctx := range []context.Context{ctx, txCtx} {
		for _, use := range []func(*testing.T, *LevelDB3Store, context.Context){readMissingBucket, deleteFromMissingBucket} {
			use(t, store, ctx)
			require.Len(t, store.dbs, 1)
			folders, err := os.ReadDir(dir)
			require.NoError(t, err)
			require.Len(t, folders, 1)
		}
	}
	require.NoError(t, store.CommitTransaction(txCtx))

	require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/written/a"}))
	store.OnBucketCreation("created")
	require.DirExists(t, filepath.Join(dir, "written"))
	require.DirExists(t, filepath.Join(dir, "created"))
	store.Shutdown()

	// A bucket that is on disk is opened by the first read.
	for _, readOnly := range []bool{false, true} {
		store = &LevelDB3Store{ReadOnly: readOnly}
		require.NoError(t, store.initialize(dir))
		_, err = store.FindEntry(ctx, "/buckets/written/a")
		require.NoError(t, err)
		readMissingBucket(t, store, ctx)
		require.Len(t, store.dbs, 2)
		store.Shutdown()
	}
}

// A folder that cannot be opened is no missing bucket.
func TestBucketThatCannotBeOpenedFailsReads(t *testing.T) {
	dir := t.TempDir()
	store := &LevelDB3Store{}
	require.NoError(t, store.initialize(dir))
	defer store.Shutdown()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "damaged"), nil, 0644))
	_, err := store.FindEntry(context.Background(), "/buckets/damaged/a")
	require.Error(t, err)
	require.NotErrorIs(t, err, filer_pb.ErrNotFound)
}

func TestTransactionThatFoundNoBucket(t *testing.T) {
	for _, madeByAnother := range []bool{false, true} {
		store := &LevelDB3Store{}
		require.NoError(t, store.initialize(t.TempDir()))
		defer store.Shutdown()
		ctx := context.Background()
		entry := &filer.Entry{FullPath: "/buckets/b/a"}

		txCtx, err := store.BeginTransaction(ctx)
		require.NoError(t, err)
		_, err = store.FindEntry(txCtx, entry.FullPath)
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
		if madeByAnother {
			require.NoError(t, store.InsertEntry(ctx, entry))
		}
		require.NoError(t, store.InsertEntry(txCtx, entry))
		_, err = store.FindEntry(txCtx, entry.FullPath)
		require.NoError(t, err)
		if err = store.CommitTransaction(txCtx); madeByAnother {
			require.ErrorIs(t, err, filer.ErrTransactionConflict)
			continue
		}
		require.NoError(t, err)
		_, err = store.FindEntry(ctx, entry.FullPath)
		require.NoError(t, err)
	}
}
