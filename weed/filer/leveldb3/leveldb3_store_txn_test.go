package leveldb

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func openLevelDB3(t *testing.T, dir string) *LevelDB3Store {
	t.Helper()
	store := &LevelDB3Store{}
	require.NoError(t, store.Initialize(fakeConfiguration{"leveldb3.dir": dir}, "leveldb3."))
	t.Cleanup(store.Shutdown)
	return store
}

func namedFile(path util.FullPath, size uint64) *filer.Entry {
	return &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644, FileSize: size}}
}

func TestLevelDB3Conformance(t *testing.T) {
	store_test.TestFilerStoreConformance(t, openLevelDB3(t, t.TempDir()))
}

func TestTransactionReadsItsOwnWrites(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	ctx := context.Background()
	for _, name := range []string{"b", "d", "f"} {
		require.NoError(t, store.InsertEntry(ctx, namedFile(util.FullPath("/buckets/x/dir/"+name), 1)))
	}
	list := func(ctx context.Context, start string, limit int64) (names []string) {
		_, err := store.ListDirectoryEntries(ctx, "/buckets/x/dir", start, false, limit, func(e *filer.Entry) (bool, error) {
			names = append(names, fmt.Sprintf("%s%d", e.Name(), e.FileSize))
			return true, nil
		})
		require.NoError(t, err)
		return names
	}

	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/a", 2)))
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/d", 2)))
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/g", 2)))
	require.NoError(t, store.DeleteEntry(txCtx, "/buckets/x/dir/b"))
	require.Equal(t, []string{"a2", "d2", "f1", "g2"}, list(txCtx, "", 10))
	require.Equal(t, []string{"d2", "f1"}, list(txCtx, "a", 2))
	require.Equal(t, []string{"b1", "d1", "f1"}, list(ctx, "", 10))
	_, err = store.FindEntry(txCtx, "/buckets/x/dir/b")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)

	require.NoError(t, store.CommitTransaction(txCtx))
	require.Equal(t, []string{"a2", "d2", "f1", "g2"}, list(ctx, "", 10))

	txCtx, err = store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/z", 3)))
	require.NoError(t, store.DeleteFolderChildren(txCtx, "/buckets/x/dir"))
	require.Empty(t, list(txCtx, "", 10))
	require.NoError(t, store.RollbackTransaction(txCtx))
	require.Error(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/late", 1)))
	require.Equal(t, []string{"a2", "d2", "f1", "g2"}, list(ctx, "", 10))
}

func TestCommitRefusedAfterAnotherWrite(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	ctx := context.Background()
	const read, unread, other = util.FullPath("/buckets/x/read"), util.FullPath("/buckets/x/unread"), util.FullPath("/buckets/y/other")
	require.NoError(t, store.InsertEntry(ctx, namedFile(read, 1)))

	begin := func(paths ...util.FullPath) context.Context {
		txCtx, err := store.BeginTransaction(ctx)
		require.NoError(t, err)
		for _, p := range paths {
			if _, err = store.FindEntry(txCtx, p); err != nil {
				require.ErrorIs(t, err, filer_pb.ErrNotFound)
			}
			require.NoError(t, store.InsertEntry(txCtx, namedFile(p, 5)))
		}
		return txCtx
	}

	txCtx := begin(read, other)
	require.NoError(t, store.InsertEntry(ctx, namedFile(read, 2)))
	require.ErrorIs(t, store.CommitTransaction(txCtx), filer.ErrTransactionConflict)
	entry, err := store.FindEntry(ctx, read)
	require.NoError(t, err)
	require.Equal(t, uint64(2), entry.FileSize)
	_, err = store.FindEntry(ctx, other)
	require.ErrorIs(t, err, filer_pb.ErrNotFound, "nothing of a refused commit is stored")

	txCtx = begin(other)
	require.NoError(t, store.InsertEntry(ctx, namedFile(other, 1)))
	require.ErrorIs(t, store.CommitTransaction(txCtx), filer.ErrTransactionConflict, "a key found missing")

	txCtx = begin()
	require.NoError(t, store.InsertEntry(txCtx, namedFile(unread, 3)))
	require.NoError(t, store.InsertEntry(ctx, namedFile(unread, 1)))
	require.NoError(t, store.CommitTransaction(txCtx), "a key written without a read")

	txCtx = begin(read, other)
	require.NoError(t, store.CommitTransaction(txCtx))
}

func newLinkingFiler(t *testing.T, store filer.FilerStore) *filer.Filer {
	f := filer.NewFiler(pb.ServerDiscovery{}, nil, "", "", "", "", "", 255, nil)
	f.SetStore(store)
	return f
}

func linkedName(path util.FullPath, id filer.HardLinkId, count int32) *filer.Entry {
	entry := namedFile(path, 4)
	entry.HardLinkId, entry.HardLinkCounter = id, count
	return entry
}

func TestLinksAddedAndDroppedAtOnce(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	// two filers' locks do not keep each other out; the commits do
	filers := []*filer.Filer{newLinkingFiler(t, store), newLinkingFiler(t, store)}
	ctx := context.Background()
	id := filer.NewHardLinkId()
	require.NoError(t, filers[0].Store.InsertEntry(ctx, linkedName("/buckets/x/first", id, 1)))

	const names = 40
	var wg sync.WaitGroup
	errs := make([]error, names)
	for i := range names {
		wg.Go(func() {
			path := util.FullPath(fmt.Sprintf("/buckets/x/n%d", i))
			for {
				if errs[i] = filers[i%2].Store.InsertEntry(ctx, linkedName(path, id, 2)); !errors.Is(errs[i], filer.ErrTransactionConflict) {
					break
				}
			}
		})
	}
	wg.Wait()
	require.False(t, slices.ContainsFunc(errs, func(err error) bool { return err != nil }), "%v", errs)
	entry, err := filers[0].FindEntry(ctx, "/buckets/x/first")
	require.NoError(t, err)
	require.Equal(t, int32(names+1), entry.HardLinkCounter)
}
