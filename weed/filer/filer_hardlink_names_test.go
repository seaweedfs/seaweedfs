package filer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func pathsRecorded(t *testing.T, wrapper *FilerStoreWrapper, id HardLinkId) []string {
	t.Helper()
	paths, err := wrapper.readLinkPaths(context.Background(), id)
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
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1))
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
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1))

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

	// a source that is not recorded
	require.NoError(t, wrapper.writeLinkPaths(ctx, id, []string{"/d/y"}))
	store.insertErr = storeRefusal
	require.ErrorIs(t, wrapper.InsertEntry(WithMovedLink(ctx, "/d/x"), linkName(id, "/d/z", 2)), storeRefusal)
	require.Equal(t, []string{"/d/y"}, pathsRecorded(t, wrapper, id))
}

// A filer from before the paths reads the count, and leaves the paths as they are.
func TestFilerFromBeforeThePathsCountsAName(t *testing.T) {
	store := newStubFilerStore()
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/y", 1)))
	value, err := store.KvGet(ctx, LinkNamesKey(id))
	require.NoError(t, err)
	require.Len(t, value, 4)

	require.NoError(t, store.DeleteEntry(ctx, "/d/x"))
	setLinkCount(t, store, id, 1)
	util.Uint32toBytes(value, 1)
	require.NoError(t, store.KvPut(ctx, LinkNamesKey(id), value))

	require.NoError(t, wrapper.DeleteEntry(ctx, "/d/y"))
	for _, key := range LinkKeys(id) {
		_, err = store.KvGet(ctx, key)
		require.ErrorIs(t, err, ErrKvNotFound, "%q", key)
	}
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
	require.NoError(t, wrapper.writeLinkNames(ctx, id, 1))

	held := true
	wrapper.linkLock = func(context.Context, HardLinkId) (func(), func() bool, error) {
		return func() {}, func() bool { return held }, nil
	}
	store.onFind = func(p util.FullPath) { held = held && p != "/d/y" }
	require.Error(t, wrapper.DeleteHardLink(ctx, "/d/x", id))
	_, err := store.KvGet(ctx, id)
	require.NoError(t, err, "another filer may have counted a name since")
}

// failingLookupStore fails the next fails lookups of path.
type failingLookupStore struct {
	*stubFilerStore
	path  util.FullPath
	fails int
}

func (s *failingLookupStore) FindEntry(ctx context.Context, p util.FullPath) (*Entry, error) {
	if p == s.path && s.fails > 0 {
		s.fails--
		return nil, errors.New("the store does not answer")
	}
	return s.stubFilerStore.FindEntry(ctx, p)
}

// A deleted name is counted off even when the store fails the lookup that asks
// whether the name has the link again. The path stays listed then, and does not
// keep the record once the last name goes.
func TestNameIsCountedOffWhenItsPathCannotBeLookedUp(t *testing.T) {
	store := &failingLookupStore{stubFilerStore: newStubFilerStore(), path: "/d/x"}
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/y", 1)))

	require.NoError(t, store.stubFilerStore.DeleteEntry(ctx, "/d/x"))
	store.fails = 1
	require.NoError(t, wrapper.DeleteHardLink(ctx, "/d/x", id))
	require.Zero(t, store.fails)
	require.Equal(t, int32(1), linkCount(t, store.stubFilerStore, id))
	require.Equal(t, int32(1), namesCounted(t, store.stubFilerStore, id))

	require.NoError(t, store.stubFilerStore.DeleteEntry(ctx, "/d/y"))
	store.path, store.fails = "/d/y", 1
	require.NoError(t, wrapper.DeleteHardLink(ctx, "/d/y", id))
	require.Zero(t, store.fails)
	for _, key := range LinkKeys(id) {
		_, err := store.KvGet(ctx, key)
		require.ErrorIs(t, err, ErrKvNotFound, "%q", key)
	}
}

// A name that cannot be looked up may have the link again: the record stays.
func TestRecordStaysWhileANameCannotBeLookedUp(t *testing.T) {
	store := &failingLookupStore{stubFilerStore: newStubFilerStore(), path: "/d/x"}
	wrapper := countingWrapper(store)
	ctx := context.Background()
	id := NewHardLinkId()
	require.NoError(t, wrapper.InsertEntry(ctx, linkName(id, "/d/x", 1)))

	store.fails = 1
	require.NoError(t, wrapper.DeleteHardLink(ctx, "/d/x", id))
	require.Equal(t, int32(1), linkCount(t, store.stubFilerStore, id), "/d/x has the link")

	store.fails = 2
	require.Error(t, wrapper.DeleteHardLink(ctx, "/d/x", id))
	require.Equal(t, int32(1), linkCount(t, store.stubFilerStore, id), "/d/x may have the link")
}

// Another filer moves a name after this one has read it and before it has the
// lock of the file: the name is not taken off the file a second time.
func TestNameMovedBeforeItsFileIsLocked(t *testing.T) {
	for _, tc := range []struct {
		name string
		take func(wrapper *FilerStoreWrapper, read *Entry) error
	}{
		{"delete", func(wrapper *FilerStoreWrapper, read *Entry) error {
			return wrapper.DeleteEntry(context.Background(), "/d/x")
		}},
		{"delete of the entry read", func(wrapper *FilerStoreWrapper, read *Entry) error {
			return wrapper.DeleteOneEntry(context.Background(), read)
		}},
		{"insert", func(wrapper *FilerStoreWrapper, read *Entry) error {
			return wrapper.InsertEntry(context.Background(), &Entry{FullPath: "/d/x", Attr: Attr{Mode: 0o644}})
		}},
		{"update over the entry read", func(wrapper *FilerStoreWrapper, read *Entry) error {
			return wrapper.UpdateEntryReplaces(context.Background(), &Entry{FullPath: "/d/x", Attr: Attr{Mode: 0o644}}, read)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newStubFilerStore()
			id := linkedFile(t, store, "/d/x", "/d/y")
			wrapper, other := countingWrapper(store), countingWrapper(store)
			ctx := context.Background()
			read, err := wrapper.FindEntry(ctx, "/d/x")
			require.NoError(t, err)
			moved := false
			wrapper.linkLock = func(context.Context, HardLinkId) (func(), func() bool, error) {
				if !moved {
					moved = true
					require.NoError(t, other.InsertEntry(WithMovedLink(ctx, "/d/x"), linkName(id, "/d/z", 2)))
					require.NoError(t, other.DeleteEntry(context.WithValue(ctx, "OP", "MV"), "/d/x"))
				}
				return func() {}, func() bool { return true }, nil
			}
			require.NoError(t, tc.take(wrapper, read))
			require.True(t, moved)
			checkNames(t, wrapper, 2, "/d/y", "/d/z")
		})
	}
}

// refreshedWhileLocked makes f wait for the lock of the linked file at /d/x and
// has another filer write the name through meanwhile.
func refreshedWhileLocked(t *testing.T, f *Filer, other *FilerStoreWrapper, fresh *Entry) (waited *bool) {
	waited = new(bool)
	f.SetLinkLock(func(context.Context, HardLinkId) (func(), func() bool, error) {
		if !*waited {
			*waited = true
			require.NoError(t, other.UpdateEntry(context.Background(), fresh))
		}
		return func() {}, func() bool { return true }, nil
	})
	return waited
}

func TestLinkedNameRefreshedBeforeItsExpiryDelete(t *testing.T) {
	old := time.Now().Add(-time.Hour)
	for _, s3Expiring := range []bool{false, true} {
		for _, tc := range []struct {
			name  string
			visit func(f *Filer) error
		}{
			{"listed", func(f *Filer) error { return f.deleteExpiredEntry(context.Background(), "/d/x") }},
			{"looked up", func(f *Filer) error {
				if _, err := f.FindEntry(context.Background(), "/d/x"); !errors.Is(err, filer_pb.ErrNotFound) {
					return err
				}
				return nil
			}},
		} {
			t.Run(fmt.Sprintf("%s s3=%v", tc.name, s3Expiring), func(t *testing.T) {
				f, store := newTestFilerWithStubStore(t)
				f.Store = countingWrapper(store)
				other := countingWrapper(store)
				id := linkedFile(t, store, "/d/x", "/d/y")
				expired := linkName(id, "/d/x", 2)
				expired.Crtime, expired.Mtime, expired.TtlSec = old, old, 120
				if s3Expiring {
					expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
				}
				require.NoError(t, other.UpdateEntry(context.Background(), expired))
				fresh := linkName(id, "/d/x", 2)
				fresh.Crtime, fresh.Mtime = old, time.Now()
				waited := refreshedWhileLocked(t, f, other, fresh)

				require.NoError(t, tc.visit(f))
				require.True(t, *waited)
				checkNames(t, other, 2, "/d/x", "/d/y")
			})
		}
	}
}

func TestLinkedNameRefreshedBeforeItsConditionalDelete(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	f.Store = countingWrapper(store)
	other := countingWrapper(store)
	id := linkedFile(t, store, "/d/x", "/d/y")
	cutoff := time.Now().Add(-time.Minute)
	fresh := linkName(id, "/d/x", 2)
	fresh.Mtime = time.Now()
	waited := refreshedWhileLocked(t, f, other, fresh)

	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), "/d/x", false, false, true, false, nil, cutoff))
	require.True(t, *waited)
	checkNames(t, other, 2, "/d/x", "/d/y")

	require.NoError(t, f.DeleteEntryMetaAndData(context.Background(), "/d/x", false, false, true, false, nil, time.Time{}))
	checkNames(t, other, 1, "/d/y")
}
