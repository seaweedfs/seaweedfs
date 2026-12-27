package leveldb

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/leveldb_handle"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	weed_util "github.com/seaweedfs/seaweedfs/weed/util"
)

func ignoreRecord(string, uint64) {}

func copyBucket(t *testing.T, from, to *LevelDB3Store, bucket string) leveldb_handle.LogRecord {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, to.ReplaceBucket(ctx, bucket, func(add func([]byte) error) (leveldb_handle.LogRecord, error) {
		return from.CopyBucket(ctx, bucket, add)
	}))
	db, err := to.BucketLog(bucket)
	require.NoError(t, err)
	last, err := db.LastLog()
	require.NoError(t, err)
	return last
}

func follow(t *testing.T, from, to *LevelDB3Store, bucket string, after leveldb_handle.LogRecord) leveldb_handle.LogRecord {
	t.Helper()
	db, err := from.BucketLog(bucket)
	require.NoError(t, err)
	var records []leveldb_handle.LogRecord
	require.NoError(t, db.ReadLog(after, func(r leveldb_handle.LogRecord) bool { records = append(records, r); return true }))
	for _, record := range records {
		require.NoError(t, to.ApplyBucketLog(context.Background(), bucket, record))
		after = record
	}
	return after
}

func requireSameBucket(t *testing.T, a, b *LevelDB3Store, bucket string) {
	t.Helper()
	contents := func(store *LevelDB3Store) map[string]string {
		db, err := store.BucketLog(bucket)
		require.NoError(t, err)
		iter := db.NewIterator(nil, nil)
		defer iter.Release()
		all := map[string]string{}
		for iter.Next() {
			if string(iter.Key()[:4]) != "\x00log" {
				all[string(iter.Key())] = string(iter.Value())
			}
		}
		require.NoError(t, iter.Error())
		return all
	}
	require.Equal(t, contents(a), contents(b))
}

func TestOwnerWithoutALeaseStoresNothing(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(store), DirBucketsPath: "/buckets"}
	var hasLease atomic.Bool
	hasLease.Store(true)
	store.SetBucketLogs(map[string]uint64{"x": 1}, ignoreRecord, hasLease.Load)
	require.NoError(t, f.Store.InsertEntry(t.Context(), namedFile("/buckets/x/a", 1)))

	inTransaction, err := f.Store.BeginTransaction(t.Context())
	require.NoError(t, err)
	require.NoError(t, f.Store.InsertEntry(inTransaction, namedFile("/buckets/x/b", 1)))
	hasLease.Store(false)
	require.ErrorIs(t, f.Store.CommitTransaction(inTransaction), filer.ErrFollowsLog)
	require.ErrorIs(t, f.Store.InsertEntry(t.Context(), namedFile("/buckets/x/c", 1)), filer.ErrFollowsLog)
	require.ErrorIs(t, f.Store.DeleteEntry(t.Context(), "/buckets/x/a"), filer.ErrFollowsLog)
	require.NoError(t, f.Store.InsertEntry(t.Context(), namedFile("/buckets/y/a", 1)), "a bucket without copies")

	hasLease.Store(true)
	for name, found := range map[weed_util.FullPath]bool{"a": true, "b": false, "c": false} {
		_, err = f.Store.FindEntry(t.Context(), "/buckets/x/"+name)
		require.Equal(t, found, err == nil, "%s: %v", name, err)
	}
	require.NoError(t, f.Store.InsertEntry(t.Context(), namedFile("/buckets/x/c", 1)))
}

func TestOwnerWhoseLeaseRunsOutAsItStores(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(store), DirBucketsPath: "/buckets"}
	var checks atomic.Int32
	store.SetBucketLogs(map[string]uint64{"x": 1}, ignoreRecord, func() bool { return checks.Add(1) == 1 })
	err := f.Store.InsertEntry(t.Context(), namedFile("/buckets/x/a", 1))
	require.Error(t, err, "a takeover may have begun before the change was stored")
	require.NotErrorIs(t, err, filer.ErrFollowsLog, "the change is stored, so it must not run again at the new owner")
}

func TestCopyOfABucket(t *testing.T) {
	ctx, copyDir := context.Background(), t.TempDir()
	owner, copied := openLevelDB3(t, t.TempDir()), openLevelDB3(t, copyDir)
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(owner), DirBucketsPath: "/buckets"}
	other := &filer.Filer{Store: filer.NewFilerStoreWrapper(copied), DirBucketsPath: "/buckets"}
	for i := range 100 {
		require.NoError(t, f.Store.InsertEntry(ctx, namedFile("/buckets/x/old"+weed_util.FullPath(fmt.Sprint(i)), 1)))
	}
	require.NoError(t, other.Store.InsertEntry(ctx, namedFile("/buckets/x/stale", 1)))
	id := filer.NewHardLinkId()
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/a", id, 1)))

	var recorded []string
	owner.SetBucketLogs(map[string]uint64{"x": 1}, func(bucket string, _ uint64) { recorded = append(recorded, bucket) }, nil)
	copied.SetBucketLogs(map[string]uint64{"x": 0}, ignoreRecord, nil)
	require.False(t, copied.FollowsBucketLog("x"), "events fill a bucket that has not been copied yet")
	require.NoError(t, other.Store.InsertEntry(ctx, namedFile("/buckets/x/stale2", 1)))
	last := copyBucket(t, owner, copied, "x")
	require.True(t, copied.FollowsBucketLog("x"))
	requireSameBucket(t, owner, copied, "x")
	require.ErrorContains(t, other.Store.InsertEntry(ctx, namedFile("/buckets/x/c", 1)), filer.ErrFollowsLog.Error())
	require.NoError(t, other.Store.InsertEntry(ctx, namedFile("/buckets/y/c", 1)))

	recorded = nil
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/b", id, 2)))
	require.NotEmpty(t, recorded)
	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/old1"))
	last = follow(t, owner, copied, "x", last)
	requireSameBucket(t, owner, copied, "x")

	// the copy goes on after a restart, and then as the owner
	copied.Shutdown()
	require.NoError(t, os.MkdirAll(filepath.Join(copyDir, newCopyPrefix+"x"), 0o755))
	copied = openLevelDB3(t, copyDir)
	require.NoDirExists(t, filepath.Join(copyDir, newCopyPrefix+"x"))
	copied.SetBucketLogs(map[string]uint64{"x": 0}, ignoreRecord, nil)
	require.True(t, copied.FollowsBucketLog("x"))
	require.NoError(t, f.Store.DeleteEntry(ctx, "/buckets/x/a"))
	last = follow(t, owner, copied, "x", last)
	owner.SetBucketLogs(map[string]uint64{"x": 0}, ignoreRecord, nil)
	copied.SetBucketLogs(map[string]uint64{"x": 2}, ignoreRecord, nil)
	other = &filer.Filer{Store: filer.NewFilerStoreWrapper(copied), DirBucketsPath: "/buckets"}
	bucket, err := copied.LinkBucket(ctx, id)
	require.NoError(t, err)
	require.Equal(t, "x", bucket)
	entry, err := other.FindEntry(ctx, "/buckets/x/b")
	require.NoError(t, err)
	require.Equal(t, int32(1), entry.HardLinkCounter)
	require.NoError(t, other.Store.DeleteEntry(ctx, "/buckets/x/b"))
	follow(t, copied, owner, "x", last)
	requireSameBucket(t, owner, copied, "x")
	for _, store := range []*LevelDB3Store{owner, copied} {
		_, err = store.KvGet(ctx, id)
		require.ErrorIs(t, err, filer.ErrKvNotFound)
		bucket, err = store.LinkBucket(ctx, id)
		require.NoError(t, err)
		require.Empty(t, bucket)
	}
}

// Link records from before buckets had them are not in the db of the bucket.
func TestCopyTakesOldLinkRecords(t *testing.T) {
	ctx := context.Background()
	owner, copied := openLevelDB3(t, t.TempDir()), openLevelDB3(t, t.TempDir())
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(owner), DirBucketsPath: "/buckets"}
	id, outside := filer.NewHardLinkId(), filer.NewHardLinkId()
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/out", outside, 1)))
	owner.linksInDefaultDB = true
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/a", id, 1)))
	require.NoError(t, f.Store.InsertEntry(ctx, linkedName("/buckets/x/b", id, 2)))
	owner.linksInDefaultDB = false

	owner.SetBucketLogs(map[string]uint64{"x": 1}, ignoreRecord, nil)
	copied.SetBucketLogs(map[string]uint64{"x": 0}, ignoreRecord, nil)
	last := copyBucket(t, owner, copied, "x")
	follow(t, owner, copied, "x", last)
	requireSameBucket(t, owner, copied, "x")
	_, err := owner.dbs[DEFAULT].Get(id, nil)
	require.Error(t, err)
	_, err = owner.dbs[DEFAULT].Get(outside, nil)
	require.NoError(t, err)
	for _, store := range []*LevelDB3Store{owner, copied} {
		one := &filer.Filer{Store: filer.NewFilerStoreWrapper(store), DirBucketsPath: "/buckets"}
		entry, err := one.FindEntry(ctx, "/buckets/x/b")
		require.NoError(t, err)
		require.Equal(t, int32(2), entry.HardLinkCounter)
		value, err := store.KvGet(ctx, id)
		require.NoError(t, err)
		require.NotEmpty(t, value)
	}
}

func TestBucketLogOfAnOpenBucketTakesNoStoreLock(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	store.SetBucketLogs(map[string]uint64{"x": 1}, ignoreRecord, nil)
	_, err := store.BucketLog("x")
	require.NoError(t, err)

	store.dbsLock.RLock()
	defer store.dbsLock.RUnlock()
	done := make(chan error, 1)
	go func() {
		_, err := store.BucketLog("x")
		done <- err
	}()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("BucketLog waited for the store's write lock")
	}
}

func TestBucketSize(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(store), DirBucketsPath: "/buckets"}
	value := make([]byte, 1000)
	for i := range 20_000 { // more than the write buffer has
		rand.Read(value)
		file := namedFile(weed_util.FullPath(fmt.Sprint("/buckets/large/", i)), 1)
		file.Content = value
		require.NoError(t, f.Store.InsertEntry(context.Background(), file))
	}
	size, isBucket := store.BucketSize("large")
	require.True(t, isBucket)
	require.Greater(t, size, int64(100_000))
	for name, want := range map[string]bool{"not-open": true, ".system": false, DEFAULT: false} {
		size, isBucket = store.BucketSize(name)
		require.Zero(t, size)
		require.Equal(t, want, isBucket, name)
	}
}

func TestBucketSizeLeavesAnUnusedBucketClosed(t *testing.T) {
	store := openLevelDB3(t, t.TempDir())
	f := &filer.Filer{Store: filer.NewFilerStoreWrapper(store), DirBucketsPath: "/buckets"}
	require.NoError(t, f.Store.InsertEntry(context.Background(), namedFile("/buckets/idle/a", 1)))
	db := store.dbs["idle"]
	require.False(t, db.CloseIfUnused(), "it was just used")
	store.BucketSize("idle")
	require.True(t, db.CloseIfUnused(), "measuring is no use")
	size, isBucket := store.BucketSize("idle")
	require.Zero(t, size)
	require.True(t, isBucket)
	require.False(t, db.IsOpen())
}

func TestChangesOfTheFormerOwner(t *testing.T) {
	ctx, owner, next := context.Background(), &LevelDB3Store{}, &LevelDB3Store{}
	for _, store := range []*LevelDB3Store{owner, next} {
		require.NoError(t, store.initialize(t.TempDir()))
		defer store.Shutdown()
	}
	insert := func(store *LevelDB3Store, path weed_util.FullPath) {
		t.Helper()
		require.NoError(t, store.InsertEntry(ctx, &filer.Entry{FullPath: path}))
	}
	insert(owner, "/buckets/one/before it had an owner")
	owner.SetBucketLogs(map[string]uint64{"one": 3}, ignoreRecord, nil)
	next.SetBucketLogs(map[string]uint64{"one": 0}, ignoreRecord, nil)
	last := copyBucket(t, owner, next, "one")
	insert(owner, "/buckets/one/long ago")
	time.Sleep(60 * time.Millisecond)
	for _, path := range []weed_util.FullPath{"/buckets/one/a", "/buckets/one/d/e/f", "/buckets/one/d/e/g", "/buckets/one/gone"} {
		insert(owner, path)
	}
	require.NoError(t, owner.DeleteEntry(ctx, "/buckets/one/gone"))
	txn, err := owner.BeginTransaction(ctx)
	require.NoError(t, err)
	require.NoError(t, owner.InsertEntry(txn, &filer.Entry{FullPath: "/buckets/one/x/new"}))
	require.NoError(t, owner.DeleteEntry(txn, "/buckets/one/a"))
	require.NoError(t, owner.CommitTransaction(txn))
	require.NoError(t, owner.DeleteFolderChildren(ctx, "/buckets/one/d/e"))
	changed := map[weed_util.FullPath]bool{"/buckets/one/a": true, "/buckets/one/d/e/f": true, "/buckets/one/d/e/g": true, "/buckets/one/gone": true, "/buckets/one/x/new": true}
	former := func(store *LevelDB3Store, within time.Duration) map[weed_util.FullPath]bool {
		t.Helper()
		paths, _, err := store.FormerChanges("one", within)
		require.NoError(t, err)
		return paths
	}
	last = follow(t, owner, next, "one", last)
	requireSameBucket(t, owner, next, "one")

	next.SetBucketLogs(map[string]uint64{"one": 4}, ignoreRecord, nil)
	require.Equal(t, changed, former(next, 50*time.Millisecond))
	insert(next, "/buckets/one/its own")
	require.Equal(t, changed, former(next, 50*time.Millisecond))
	require.Contains(t, former(next, time.Hour), weed_util.FullPath("/buckets/one/long ago"))
	require.NotContains(t, former(next, time.Hour), weed_util.FullPath("/buckets/one/before it had an owner"))

	// handed over, there is nothing left to tell
	db, err := next.BucketLog("one")
	require.NoError(t, err)
	require.NoError(t, db.HandOverLog())
	require.ErrorIs(t, next.InsertEntry(ctx, &filer.Entry{FullPath: "/buckets/one/late"}), filer.ErrFollowsLog)
	owner.SetBucketLogs(map[string]uint64{"one": 0}, ignoreRecord, nil)
	follow(t, next, owner, "one", last)
	owner.SetBucketLogs(map[string]uint64{"one": 5}, ignoreRecord, nil)
	require.Empty(t, former(owner, time.Hour))
	requireSameBucket(t, owner, next, "one")
}

func TestLoggedDirectoryWhoseHashLooksLikeALogKey(t *testing.T) {
	ctx, owner, next := context.Background(), &LevelDB3Store{}, &LevelDB3Store{}
	for _, store := range []*LevelDB3Store{owner, next} {
		require.NoError(t, store.initialize(t.TempDir()))
		defer store.Shutdown()
	}
	owner.SetBucketLogs(map[string]uint64{"one": 3}, ignoreRecord, nil)
	next.SetBucketLogs(map[string]uint64{"one": 0}, ignoreRecord, nil)
	last := copyBucket(t, owner, next, "one")
	// md5("/d43wox3o") starts with "\x00dir"
	path := weed_util.FullPath("/buckets/one/d43wox3o/file")
	require.NoError(t, owner.InsertEntry(ctx, &filer.Entry{FullPath: path}))
	require.NoError(t, owner.InsertEntry(ctx, &filer.Entry{FullPath: path + "2"}))
	require.NoError(t, owner.DeleteEntry(ctx, path))
	follow(t, owner, next, "one", last)
	for _, store := range []*LevelDB3Store{owner, next} {
		_, err := store.FindEntry(ctx, path)
		require.ErrorIs(t, err, filer_pb.ErrNotFound)
		_, err = store.FindEntry(ctx, path+"2")
		require.NoError(t, err)
	}
	requireSameBucket(t, owner, next, "one")
	next.SetBucketLogs(map[string]uint64{"one": 4}, ignoreRecord, nil)
	paths, _, err := next.FormerChanges("one", time.Hour)
	require.NoError(t, err)
	require.Equal(t, map[weed_util.FullPath]bool{path: true, path + "2": true}, paths)
}
