package filer

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func pathsRecorded(t *testing.T, wrapper *FilerStoreWrapper, id HardLinkId) []string {
	t.Helper()
	_, paths, _, err := wrapper.readLinkNames(context.Background(), id)
	require.NoError(t, err)
	return paths
}

func TestPathsOfAHardLinkAreRecorded(t *testing.T) {
	store := newStubFilerStore()
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()

	require.NoError(t, wrapper.InsertEntry(ctx, &Entry{FullPath: "/d/x"}))
	require.NoError(t, wrapper.UpdateEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/y", 1)))
	require.Equal(t, []string{"/d/x", "/d/y"}, pathsRecorded(t, wrapper, id))
	require.EqualValues(t, 2, linkCount(t, store, id))

	require.NoError(t, wrapper.UpdateEntry(ctx, linkName(id, "/d/y", 2)))
	require.Equal(t, []string{"/d/x", "/d/y"}, pathsRecorded(t, wrapper, id), "a write through a name")

	require.NoError(t, wrapper.InsertEntry(WithMovedLink(ctx, "/d/x"), linkName(id, "/e/z", 2)))
	require.NoError(t, wrapper.DeleteEntry(context.WithValue(ctx, "OP", "MV"), "/d/x"))
	require.Equal(t, []string{"/d/y", "/e/z"}, pathsRecorded(t, wrapper, id), "a rename")

	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/y"))
	require.Equal(t, []string{"/e/z"}, pathsRecorded(t, wrapper, id))
	require.NoError(t, wrapper.InsertEntry(ctx, &Entry{FullPath: "/e/z"}), "another file takes the last name")
	require.EqualValues(t, -1, namesCounted(t, store, id))
}

// A record from before the paths were kept gets them as its names are written.
func TestPathsJoinAnOlderCount(t *testing.T) {
	store := newStubFilerStore()
	id := linkedFile(t, store, "/d/x", "/d/y")
	value := make([]byte, 4)
	util.Uint32toBytes(value, 2)
	require.NoError(t, store.KvPut(context.Background(), LinkNamesKey(id), value))
	wrapper := countingWrapper(store)
	require.NoError(t, wrapper.UpdateEntry(context.Background(), linkName(id, "/d/x", 2)))
	require.Equal(t, []string{"/d/x"}, pathsRecorded(t, wrapper, id))
	require.EqualValues(t, 2, namesCounted(t, store, id))
}

func TestPathsOfAHardLinkAreBounded(t *testing.T) {
	store := newStubFilerStore()
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	const names = maxLinkPaths + 10
	for i := range names {
		require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, util.FullPath(fmt.Sprintf("/d/%d", i)), 1)))
	}
	require.Len(t, pathsRecorded(t, wrapper, id), maxLinkPaths)
	require.EqualValues(t, names, linkCount(t, store, id))
	for i := range names - 1 {
		require.NoError(t, wrapper.DeleteEntry(ctx, util.FullPath(fmt.Sprintf("/d/%d", i))))
	}
	checkNames(t, wrapper, 1, util.FullPath(fmt.Sprintf("/d/%d", names-1)))
}

// Whatever left the count too low, the file stays with the names it still has,
// and goes with the last of them.
func TestFileCountedTooLowStaysWithItsNames(t *testing.T) {
	store := newStubFilerStore()
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	for _, name := range []util.FullPath{"/d/w", "/d/x", "/d/y", "/d/z"} {
		require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, name, 1)))
	}
	setLinkCount(t, store, id, 1)
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1, pathsRecorded(t, wrapper, id)))
	// gone behind the count's back: its path is no name
	require.NoError(t, store.DeleteEntry(ctx, "/d/w"))

	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/x"))
	checkNames(t, wrapper, 2, "/d/y", "/d/z")
	require.EqualValues(t, 2, namesCounted(t, store, id))
	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/y"))
	checkNames(t, wrapper, 1, "/d/z")
	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/z"))
	_, err := store.KvGet(ctx, id)
	require.ErrorIs(t, err, ErrKvNotFound)
	require.EqualValues(t, -1, namesCounted(t, store, id))
}

// The file is not given up over a name that its store cannot be asked for.
func TestPathInAnotherStoreCountsInsideATransaction(t *testing.T) {
	store := newVersionedStore()
	wrapper := countingWrapper(store)
	wrapper.AddPathSpecificStore("/s/", "s", newVersionedStore())
	f := &Filer{Store: wrapper}
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/s/y", 1)))
	setLinkCount(t, store.stubFilerStore, id, 1)
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1, pathsRecorded(t, wrapper, id)))

	txCtx, err := f.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, wrapper.DeleteEntry(txCtx, "/d/x"))
	require.NoError(t, f.CommitTransaction(txCtx))
	checkNames(t, wrapper, 1, "/s/y")
}

func TestRefusedRenameKeepsThePath(t *testing.T) {
	store := newStubFilerStore()
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/y", 1)))
	store.insertErr = storeRefusal
	require.ErrorIs(t, wrapper.InsertEntry(WithMovedLink(ctx, "/d/x"), linkName(id, "/d/z", 2)), storeRefusal)
	store.insertErr = nil
	require.ElementsMatch(t, []string{"/d/x", "/d/y"}, pathsRecorded(t, wrapper, id))
	checkNames(t, wrapper, 2, "/d/x", "/d/y")
	require.EqualValues(t, 2, namesCounted(t, store, id))
}

// slowLookupStore runs onFind before it looks an entry up.
type slowLookupStore struct {
	*stubFilerStore
	onFind func(util.FullPath)
}

func (s *slowLookupStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	if s.onFind != nil {
		s.onFind(p)
	}
	return s.stubFilerStore.FindEntry(ctx, p)
}

func TestLockLostWhileTheNamesAreLookedUp(t *testing.T) {
	store := &slowLookupStore{stubFilerStore: newStubFilerStore()}
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/y", 1)))
	require.NoError(t, store.stubFilerStore.DeleteEntry(ctx, "/d/y"))
	setLinkCount(t, store.stubFilerStore, id, 1)
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1, pathsRecorded(t, wrapper, id)))

	held := true
	wrapper.linkLock = func(context.Context, HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return held }, nil
	}
	store.onFind = func(p util.FullPath) { held = held && p != "/d/y" }
	require.Error(t, wrapper.DeleteHardLink(ctx, "/d/x", id))
	_, err := store.KvGet(ctx, id)
	require.NoError(t, err, "another filer may have counted a name since")
}
