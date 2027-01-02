package leveldb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"github.com/syndtr/goleveldb/leveldb"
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
	store_test.TestFilerStoreTransactions(t, openLevelDB3(t, t.TempDir()))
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

func TestLinkRecordsLiveInTheBucket(t *testing.T) {
	dir := t.TempDir()
	store := openLevelDB3(t, dir)
	f := newLinkingFiler(t, store)
	ctx := context.Background()
	id := filer.NewHardLinkId()
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/a", id, 2)))
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/b", id, 2)))

	_, err := store.dbs["x"].Get(id, nil)
	require.NoError(t, err)
	_, err = store.dbs[DEFAULT].Get(id, nil)
	require.Error(t, err)
	record, err := f.Store.KvGet(ctx, id)
	require.NoError(t, err, "a mount asks by the id alone")
	require.NotEmpty(t, record)
	unknown, err := f.CanAddLink(ctx, "/buckets/y/c", filer.NewHardLinkId(), false)
	require.NoError(t, err)
	require.True(t, unknown, "a restored name brings its record along")
	for path, want := range map[util.FullPath]bool{"/buckets/x/c": true, "/buckets/y/c": false, "/c": false} {
		ok, err := f.CanAddLink(ctx, path, id, false)
		require.NoError(t, err)
		require.Equal(t, want, ok, path)
	}
	f.FindBucketOwner = func(util.FullPath) (pb.ServerAddress, bool) { return "owner:8888", true }
	for _, isFirst := range []bool{true, false} {
		ok, err := f.CanAddLink(ctx, "/buckets/y/c", filer.NewHardLinkId(), isFirst)
		require.NoError(t, err)
		require.Equal(t, isFirst, ok, "a linked file not found here may be with another owner")
	}

	store.Shutdown()
	store = openLevelDB3(t, dir)
	f = newLinkingFiler(t, store)
	entry, err := f.FindEntry(ctx, "/buckets/x/b")
	require.NoError(t, err)
	require.Equal(t, int32(2), entry.HardLinkCounter)

	store.Shutdown()
	store = openLevelDB3(t, dir)
	f = newLinkingFiler(t, store)
	_, err = f.Store.KvGet(ctx, id)
	require.NoError(t, err, "found though its bucket was not opened yet")
	require.NoError(t, f.Store.KvPut(ctx, id, []byte("other")), "a write by the id alone")
	written, err := store.dbs["x"].Get(id, nil)
	require.NoError(t, err)
	require.Equal(t, "other", string(written))
	written, err = f.Store.KvGet(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "other", string(written))
	_, err = store.dbs[DEFAULT].Get(id, nil)
	require.Error(t, err)
	require.NoError(t, f.Store.KvPut(ctx, id, record))

	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/a"))
	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/b"))
	_, err = store.dbs["x"].Get(id, nil)
	require.Error(t, err, "the last name takes the record along")
	_, err = store.dbs[DEFAULT].Get(linkBucketKey(id), nil)
	require.Error(t, err)
	_, err = f.Store.KvGet(ctx, id)
	require.ErrorIs(t, err, filer.ErrKvNotFound)
}

func TestLinkIdThatLooksLikeACounterKey(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := newLinkingFiler(t, store)
	id := []byte("names.0123456789\x01")
	require.NoError(t, f.Store.InsertEntry(context.Background(), linkedName("/buckets/x/a", id, 1)))
	_, err := f.Store.KvGet(context.Background(), id)
	require.NoError(t, err)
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

// A record from before records were kept with the bucket is shared by names in
// any bucket, and stays where it is.
func TestOldLinkRecordsStayInTheDefaultDB(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := newLinkingFiler(t, store)
	ctx := context.Background()
	id := filer.NewHardLinkId()
	names := []util.FullPath{"/buckets/x/a", "/buckets/y/b"}
	record, err := linkedName(names[0], id, 2).EncodeAttributesAndChunks()
	require.NoError(t, err)
	require.NoError(t, store.KvPut(ctx, id, record))
	for _, name := range names {
		require.NoError(t, store.InsertEntry(ctx, linkedName(name, id, 2)))
	}

	ok, err := f.CanAddLink(ctx, "/buckets/z/c", id, false)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/z/c", id, 3)))
	written := linkedName(names[0], id, 3)
	written.FileSize = 9
	require.NoError(t, f.Store.UpdateEntry(ctx, written))
	for _, name := range append(names, "/buckets/z/c") {
		entry, err := f.FindEntry(ctx, name)
		require.NoError(t, err)
		require.Equal(t, int32(3), entry.HardLinkCounter, name)
		require.Equal(t, uint64(9), entry.FileSize, name)
	}
	for _, bucket := range []string{"x", "y", "z"} {
		for _, key := range [][]byte{id, append([]byte("names."), id...)} {
			_, err = store.dbs[bucket].Get(key, nil)
			require.Error(t, err, bucket)
		}
	}

	for _, name := range append(names, "/buckets/z/c") {
		require.NoError(t, f.Store.DeleteEntry(ctx, name))
	}
	for _, key := range [][]byte{id, append([]byte("names."), id...)} {
		_, err = store.dbs[DEFAULT].Get(key, nil)
		require.Error(t, err)
	}
}

func TestLinkRecordsWithAnotherBucketsFolder(t *testing.T) {
	store := &LevelDB3Store{}
	require.NoError(t, store.Initialize(fakeConfiguration{"dir": t.TempDir(), "filer.options.buckets_folder": "/b"}, ""))
	defer store.Shutdown()
	f := newLinkingFiler(t, store)
	id := filer.NewHardLinkId()
	require.NoError(t, f.Store.InsertEntry(context.Background(), linkedName("/buckets/x/a", id, 1)))
	_, err := store.dbs[DEFAULT].Get(id, nil)
	require.NoError(t, err)
	ok, err := f.CanAddLink(context.Background(), "/buckets/y/a", id, false)
	require.NoError(t, err)
	require.True(t, ok)
}

// Taking a name off a record still in the default db, the name goes before the
// record counts one name less: a commit stopped in between leaves the count
// too high, never lower than the names left.
func TestCommitDropsTheNameBeforeTheCount(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	ctx := context.Background()
	id := filer.NewHardLinkId()
	record, err := linkedName("/buckets/x/a", id, 2).EncodeAttributesAndChunks()
	require.NoError(t, err)
	require.NoError(t, store.KvPut(ctx, id, record))
	for _, name := range []util.FullPath{"/buckets/x/a", "/buckets/x/b"} {
		require.NoError(t, store.InsertEntry(ctx, linkedName(name, id, 2)))
	}

	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, store.DeleteEntry(txCtx, "/buckets/x/a"))
	dropped, err := linkedName("/buckets/x/a", id, 1).EncodeAttributesAndChunks()
	require.NoError(t, err)
	require.NoError(t, store.KvPut(filer.WithKvPath(txCtx, "/buckets/x/a"), id, dropped))
	require.NoError(t, store.dbs["x"].Close())
	require.Error(t, store.CommitTransaction(txCtx))

	value, err := store.dbs[DEFAULT].Get(id, nil)
	require.NoError(t, err)
	require.Equal(t, record, value)
}

// A name written over in another bucket does not start a second record of a
// file whose record is in its bucket.
func TestLinkRecordStaysInItsBucket(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := newLinkingFiler(t, store)
	ctx := context.Background()
	id := filer.NewHardLinkId()
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/a", id, 1)))

	require.Error(t, f.Store.InsertEntry(ctx, linkedName("/buckets/y/b", id, 2)))
	_, err := store.dbs["y"].Get(id, nil)
	require.Error(t, err)
	bucket, err := store.dbs[DEFAULT].Get(linkBucketKey(id), nil)
	require.NoError(t, err)
	require.Equal(t, "x", string(bucket))
	_, err = f.FindEntry(ctx, "/buckets/y/b")
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
	entry, err := f.FindEntry(ctx, "/buckets/x/a")
	require.NoError(t, err)
	require.Equal(t, int32(1), entry.HardLinkCounter)
}

// A filer started again with another buckets_folder still finds the records
// kept in a bucket, so their names keep their chunks. A record it writes moves
// to the default db: a name outside the bucket keeps it when the bucket goes.
func TestBucketLinkRecordsFoundWithAnotherBucketsFolder(t *testing.T) {
	dir := t.TempDir()
	store := openLevelDB3(t, dir)
	ctx := context.Background()
	id := filer.NewHardLinkId()
	require.NoError(t, newLinkingFiler(t, store).Store.InsertEntry(ctx, linkedName("/buckets/x/a", id, 1)))
	require.NoError(t, newLinkingFiler(t, store).Store.InsertEntry(ctx, linkedName("/buckets/x/b", id, 2)))
	store.Shutdown()

	store = &LevelDB3Store{}
	require.NoError(t, store.Initialize(fakeConfiguration{"dir": dir, "filer.options.buckets_folder": "/b"}, ""))
	defer store.Shutdown()
	f := newLinkingFiler(t, store)
	_, err := f.Store.KvGet(ctx, id)
	require.NoError(t, err)
	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/a"))
	entry, err := f.FindEntry(ctx, "/buckets/x/b")
	require.NoError(t, err)
	require.Equal(t, int32(1), entry.HardLinkCounter)

	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/c", id, 2)))
	for _, key := range filer.LinkKeys(id) {
		_, err = store.dbs["x"].Get(key, nil)
		require.Error(t, err, "%s", key)
	}
	_, err = store.dbs[DEFAULT].Get(linkBucketKey(id), nil)
	require.Error(t, err)
	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/b"))
	require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/x"))
	_, err = f.Store.KvGet(ctx, id)
	require.NoError(t, err)
	entry, err = f.FindEntry(ctx, "/c")
	require.NoError(t, err)
	require.Equal(t, int32(1), entry.HardLinkCounter)
}

// Writes that go to a bucket, elsewhere and to the bucket again are not stored
// at all when a db they go to was closed before the commit.
func TestCommitKeepsTheOldNameUntilTheNewOneIsStored(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	ctx := context.Background()
	require.NoError(t, store.InsertEntry(ctx, namedFile("/buckets/x/a", 1)))

	txCtx, err := store.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/b", 2)))
	require.NoError(t, store.InsertEntry(txCtx, namedFile("/moved", 1)))
	require.NoError(t, store.DeleteEntry(txCtx, "/buckets/x/a"))
	require.NoError(t, store.dbs[DEFAULT].Close())
	require.ErrorIs(t, store.CommitTransaction(txCtx), filer.ErrTransactionConflict)

	_, err = store.dbs["x"].Get(genKey("/", "a"), nil)
	require.NoError(t, err)
	_, err = store.dbs["x"].Get(genKey("/", "b"), nil)
	require.ErrorIs(t, err, leveldb.ErrNotFound)
}

// A transaction that empties a bucket leaves its DB for what comes after.
func TestBucketEmptiedInATransaction(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	ctx := context.Background()
	old := []util.FullPath{"/buckets/x/a", "/buckets/x/sub/b"}
	folder := namedFile("/buckets/x/sub", 0)
	folder.Mode |= os.ModeDir
	require.NoError(t, store.InsertEntry(ctx, folder))
	for _, path := range old {
		require.NoError(t, store.InsertEntry(ctx, namedFile(path, 1)))
	}
	for _, commits := range []bool{false, true} {
		txCtx, err := store.BeginTransaction(ctx)
		require.NoError(t, err)
		require.NoError(t, store.DeleteFolderChildren(txCtx, "/buckets/x"))
		require.NoError(t, store.InsertEntry(txCtx, namedFile("/buckets/x/new", 1)))
		if commits {
			require.NoError(t, store.CommitTransaction(txCtx))
		} else {
			require.NoError(t, store.RollbackTransaction(txCtx))
		}
		for _, path := range append(old, folder.FullPath) {
			_, err = store.FindEntry(ctx, path)
			require.Equal(t, commits, errors.Is(err, filer_pb.ErrNotFound), "%s: %v", path, err)
		}
		_, err = store.FindEntry(ctx, "/buckets/x/new")
		require.Equal(t, commits, err == nil, "%v", err)
	}
}
