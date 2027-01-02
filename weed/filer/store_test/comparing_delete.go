package store_test

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

type comparingDeleteStore interface {
	filer.ComparingDeleteStore
	InsertEntry(context.Context, *filer.Entry) error
	FindEntry(context.Context, util.FullPath) (*filer.Entry, error)
	DeleteEntry(context.Context, util.FullPath) error
	ListDirectoryEntries(ctx context.Context, dir util.FullPath, start string, includeStart bool, limit int64, each filer.ListEachEntryFunc) (string, error)
}

// TestDeleteEntryIf checks DeleteEntryIf in the empty folder dir.
func TestDeleteEntryIf(t *testing.T, store comparingDeleteStore, dir util.FullPath) {
	ctx := context.Background()
	path := dir.Child("f")
	// the size of the entry that a lookup finds and a listing shows
	stored := func() (size uint64) {
		entry, err := store.FindEntry(ctx, path)
		var listed []uint64
		_, listErr := store.ListDirectoryEntries(ctx, dir, "", true, 10, func(entry *filer.Entry) (bool, error) {
			listed = append(listed, entry.FileSize)
			return true, nil
		})
		require.NoError(t, listErr)
		if err != nil {
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			require.Empty(t, listed)
			return 0
		}
		require.Equal(t, []uint64{entry.FileSize}, listed)
		return entry.FileSize
	}
	deleteIf := func(condition func(entry *filer.Entry) bool) (gone bool) {
		gone, err := store.DeleteEntryIf(ctx, path, condition)
		require.NoError(t, err)
		return gone
	}

	require.True(t, deleteIf(func(*filer.Entry) bool {
		t.Error("asked about an entry that is not there")
		return true
	}))

	require.NoError(t, store.InsertEntry(ctx, namedFile(path, 1)))
	require.False(t, deleteIf(func(entry *filer.Entry) bool { return entry.FileSize != 1 }))
	require.Equal(t, uint64(1), stored())

	require.False(t, deleteIf(func(*filer.Entry) bool {
		require.NoError(t, store.InsertEntry(ctx, namedFile(path, 2)))
		return true
	}), "it is written again after the look")
	require.Equal(t, uint64(2), stored())

	require.True(t, deleteIf(func(*filer.Entry) bool {
		require.NoError(t, store.DeleteEntry(ctx, path))
		return true
	}), "it is deleted after the look")
	require.Zero(t, stored())

	require.NoError(t, store.InsertEntry(ctx, namedFile(path, 3)))
	require.True(t, deleteIf(func(entry *filer.Entry) bool { return entry.FileSize == 3 }))
	require.Zero(t, stored())
}
