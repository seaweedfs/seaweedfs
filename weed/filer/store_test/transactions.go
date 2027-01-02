package store_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// TestFilerStoreTransactions checks a store that isolates its transactions and
// refuses conflicting commits.
func TestFilerStoreTransactions(t *testing.T, store filer.FilerStore) {
	t.Run("ReadsItsOwnWrites", func(t *testing.T) { testTransactionReadsItsOwnWrites(t, store) })
	t.Run("CommitRefusedAfterAnotherWrite", func(t *testing.T) { testCommitRefusedAfterAnotherWrite(t, store) })
}

func namedFile(path util.FullPath, size uint64) *filer.Entry {
	return &filer.Entry{FullPath: path, Attr: filer.Attr{Mode: 0644, FileSize: size}}
}

func testTransactionReadsItsOwnWrites(t *testing.T, store filer.FilerStore) {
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
	defer store.RollbackTransaction(txCtx) // closing the store may wait for it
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
	defer store.RollbackTransaction(txCtx)
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/z", 3)))
	require.NoError(t, store.DeleteFolderChildren(txCtx, "/buckets/x/dir"))
	require.Empty(t, list(txCtx, "", 10))
	require.NoError(t, store.RollbackTransaction(txCtx))
	require.Error(t, store.InsertEntry(txCtx, namedFile("/buckets/x/dir/late", 1)))
	require.Equal(t, []string{"a2", "d2", "f1", "g2"}, list(ctx, "", 10))
}

func testCommitRefusedAfterAnotherWrite(t *testing.T, store filer.FilerStore) {
	ctx := context.Background()
	const read, unread, other = util.FullPath("/buckets/x/read"), util.FullPath("/buckets/x/unread"), util.FullPath("/buckets/y/other")
	require.NoError(t, store.InsertEntry(ctx, namedFile(read, 1)))

	begin := func(paths ...util.FullPath) context.Context {
		txCtx, err := store.BeginTransaction(ctx)
		require.NoError(t, err)
		t.Cleanup(func() { store.RollbackTransaction(txCtx) })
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

// TestLockedRead checks that an entry looked up under filer.WithLockedRead stays as
// it is until the transaction ends: a write of it waits.
func TestLockedRead(t *testing.T, store filer.FilerStore) {
	ctx := context.Background()
	const path = util.FullPath("/topics/locked")
	require.NoError(t, store.InsertEntry(ctx, namedFile(path, 1)))
	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { store.RollbackTransaction(txCtx) })
	entry, err := store.FindEntry(filer.WithLockedRead(txCtx), path)
	require.NoError(t, err)
	require.Equal(t, uint64(1), entry.FileSize)

	written := make(chan error, 1)
	go func() { written <- store.UpdateEntry(ctx, namedFile(path, 2)) }()
	select {
	case err := <-written:
		t.Fatalf("the write did not wait: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	require.NoError(t, store.CommitTransaction(txCtx))
	require.NoError(t, <-written)
	entry, err = store.FindEntry(ctx, path)
	require.NoError(t, err)
	require.Equal(t, uint64(2), entry.FileSize)
	require.NoError(t, store.DeleteEntry(ctx, path))
}
