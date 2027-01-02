package filer

import (
	"context"
	"errors"
	"math"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func putSweepTestEntry(t *testing.T, store *stubFilerStore, path string, isDir bool, ttlSec int32, crtime time.Time) {
	t.Helper()
	mode := os.FileMode(0o644)
	if isDir {
		mode = os.ModeDir | 0o755
	}
	entry := &Entry{FullPath: util.FullPath(path), Attr: Attr{Mode: mode, Crtime: crtime, Mtime: crtime, TtlSec: ttlSec}}
	if err := store.InsertEntry(context.Background(), entry); err != nil {
		t.Fatal(err)
	}
}

func TestDeleteExpiredEntryKeepsAReplacement(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	ctx := context.Background()
	p := util.FullPath("/logs/current")

	putSweepTestEntry(t, store, string(p), false, 120, time.Now())
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	if store.getEntry(string(p)) == nil {
		t.Fatal("live replacement removed")
	}

	putSweepTestEntry(t, store, string(p), false, 120, time.Now().Add(-time.Hour))
	lock := f.EntryLockTable.AcquireLock("test", p, util.ExclusiveLock)
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	f.EntryLockTable.ReleaseLock(p, lock)
	if store.getEntry(string(p)) == nil {
		t.Fatal("removed while a writer held the path")
	}

	s3Expiring := &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: time.Now().Add(-time.Hour), Mtime: time.Now(), TtlSec: 120},
		Extended: map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}}
	if err := store.InsertEntry(ctx, s3Expiring); err != nil {
		t.Fatal(err)
	}
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	if store.getEntry(string(p)) == nil {
		t.Fatal("replacement under S3 expiration removed by its creation time")
	}

	putSweepTestEntry(t, store, string(p), false, 120, time.Now().Add(-time.Hour))
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	if store.getEntry(string(p)) != nil {
		t.Fatal("expired entry kept")
	}
}

// Another filer on the same store does not take this filer's lock: a write it
// makes between the re-read and the delete gets the delete's commit refused.
func TestDeleteExpiredEntryKeepsAReplacementFromAnotherFiler(t *testing.T) {
	f, _ := newTestFilerWithStubStore(t)
	store := newVersionedStore()
	f.Store = NewFilerStoreWrapper(store)
	other := NewFilerStoreWrapper(store)
	ctx := context.Background()
	p := util.FullPath("/logs/current")
	old := time.Now().Add(-time.Hour)
	expired := &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: old, Mtime: old, TtlSec: 120}}

	if err := other.InsertEntry(ctx, expired); err != nil {
		t.Fatal(err)
	}
	ran := store.once(t, "r"+string(p), func() error {
		return other.InsertEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: time.Now(), Mtime: time.Now(), TtlSec: 120}})
	})
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	if !*ran {
		t.Fatal("the expired entry was not re-read in a transaction")
	}
	if store.getEntry(string(p)) == nil {
		t.Fatal("replacement written through another filer removed")
	}

	store.afterRead = nil
	if err := other.InsertEntry(ctx, expired); err != nil {
		t.Fatal(err)
	}
	if err := f.deleteExpiredEntry(ctx, p); err != nil {
		t.Fatal(err)
	}
	if store.getEntry(string(p)) != nil {
		t.Fatal("expired entry kept")
	}
}

// replacingStore writes a fresh entry over replaced once a listing has read
// the directory, as an upload would between the listing and its expiry delete.
type replacingStore struct {
	*stubFilerStore
	replaced util.FullPath
}

func (s *replacingStore) ListDirectoryPrefixedEntries(ctx context.Context, dirPath util.FullPath, startFileName string, includeStartFile bool, limit int64, prefix string, eachEntryFunc ListEachEntryFunc) (string, error) {
	last, err := s.stubFilerStore.ListDirectoryPrefixedEntries(ctx, dirPath, startFileName, includeStartFile, limit, prefix, eachEntryFunc)
	if err == nil && s.replaced != "" {
		now := time.Now()
		fresh := &Entry{FullPath: s.replaced, Attr: Attr{Mode: 0o644, Crtime: now, Mtime: now, TtlSec: 120}}
		s.replaced = ""
		if err := s.stubFilerStore.InsertEntry(ctx, fresh); err != nil {
			return last, err
		}
	}
	return last, err
}

func TestListingKeepsAnExpiredEntryReplacedMeanwhile(t *testing.T) {
	for _, s3Expiring := range []bool{false, true} {
		f, stub := newTestFilerWithStubStore(t)
		p := util.FullPath("/clips/latest.mp4")
		f.Store = NewFilerStoreWrapper(&replacingStore{stubFilerStore: stub, replaced: p})
		putSweepTestEntry(t, stub, "/clips", true, 0, time.Now())
		old := time.Now().Add(-time.Hour)
		expired := &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: old, Mtime: old, TtlSec: 120}}
		if s3Expiring {
			expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
		}
		if err := stub.InsertEntry(context.Background(), expired); err != nil {
			t.Fatal(err)
		}

		if _, _, err := f.ListDirectoryEntries(context.Background(), "/clips", "", false, 100, "", "", ""); err != nil {
			t.Fatal(err)
		}
		if stub.getEntry(string(p)) == nil {
			t.Fatalf("s3Expiring=%v: replacement written after the listing read the expired row was removed", s3Expiring)
		}
	}
}

func TestDeleteExpiredEntryRemovesAnExpiredS3Object(t *testing.T) {
	f, store := newTestFilerWithStubStore(t)
	p := util.FullPath("/buckets/b/old.txt")
	old := time.Now().Add(-time.Hour)
	if err := store.InsertEntry(context.Background(), &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: old, Mtime: old, TtlSec: 120},
		Extended: map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}}); err != nil {
		t.Fatal(err)
	}
	if err := f.deleteExpiredEntry(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	if store.getEntry(string(p)) != nil {
		t.Fatal("expired S3 object kept")
	}
}

// A lookup through another filer on the same store meets an expired row that
// this filer's writer is replacing: the lookup's delete re-reads in a
// transaction the replacement makes it refuse.
func TestFindEntryKeepsAReplacementFromAnotherFiler(t *testing.T) {
	for _, s3Expiring := range []bool{false, true} {
		f, _ := newTestFilerWithStubStore(t)
		store := newVersionedStore()
		f.Store = NewFilerStoreWrapper(store)
		other := NewFilerStoreWrapper(store)
		ctx := context.Background()
		p := util.FullPath("/logs/current")
		old := time.Now().Add(-time.Hour)
		expired := &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: old, Mtime: old, TtlSec: 120}}
		if s3Expiring {
			expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
		}

		if err := other.InsertEntry(ctx, expired); err != nil {
			t.Fatal(err)
		}
		ran := store.once(t, "r"+string(p), func() error {
			return other.InsertEntry(ctx, &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: time.Now(), Mtime: time.Now(), TtlSec: 120}})
		})
		if _, err := f.FindEntry(ctx, p); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Fatalf("s3Expiring=%v: lookup of the expired row: %v", s3Expiring, err)
		}
		if !*ran {
			t.Fatalf("s3Expiring=%v: the expired row was not re-read in a transaction", s3Expiring)
		}
		if store.getEntry(string(p)) == nil {
			t.Fatalf("s3Expiring=%v: replacement written through another filer removed", s3Expiring)
		}
	}
}

// Another filer deletes a name of the file while an expired one waits for the file's lock.
// The event of the expired one has the count of the names that were left then.
func TestAnExpiredLinkedNameIsAnnouncedWithItsCount(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, NewFilerRemoteStorage())
	id := linkedFile(t, store, "/logs/a", "/logs/b", "/logs/c")
	shared := store.entries["/logs/a"]
	shared.Crtime, shared.TtlSec = shared.Mtime, 120
	shared.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
	store.kv[string(id)] = encodeLinkRecord(t, shared)
	waited := false
	CountLinksForTesting(f)
	f.SetLinkLock(func(context.Context, HardLinkId) (func(), func() bool, error) {
		if !waited {
			waited = true
			delete(store.entries, "/logs/b")
			setLinkCount(t, store, id, 2)
		}
		release := func() {
			if len(announcedDeletes(t, f)) != 1 {
				t.Error("the lock is let go before the delete is announced")
			}
		}
		return release, func() bool { return true }, nil
	})

	if _, err := f.FindEntry(context.Background(), "/logs/a"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("lookup of the expired name: %v", err)
	}
	if count := linkCount(t, store, id); !waited || count != 1 {
		t.Fatalf("%d names counted, and %v waited for the lock", count, waited)
	}
	deletes := announcedDeletes(t, f)
	if len(deletes) != 1 || deletes[0].EventNotification.OldEntry.HardLinkCounter != 2 {
		t.Fatalf("announced %v, want one delete with a count of 2", deletes)
	}
}

type failingDeleteStore struct {
	*stubFilerStore
}

func (s *failingDeleteStore) DeleteEntry(context.Context, util.FullPath) error {
	return errors.New("store unavailable")
}

func TestFindEntryReportsAFailedExpiryDelete(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	f.Store = NewFilerStoreWrapper(&failingDeleteStore{stubFilerStore: stub})
	p := util.FullPath("/logs/old")
	putSweepTestEntry(t, stub, string(p), false, 120, time.Now().Add(-time.Hour))

	if _, err := f.FindEntry(context.Background(), p); err == nil || errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("lookup hid a failed delete of the expired row: %v", err)
	}
}

// leftoverStore stands for a store whose rows expire on their own, leaving
// something only it can remove.
type leftoverStore struct {
	*stubFilerStore
	leftovers map[util.FullPath]bool
	asked     []util.FullPath
}

func (s *leftoverStore) RemoveExpiredLeftover(_ context.Context, p util.FullPath) (bool, error) {
	s.asked = append(s.asked, p)
	left := s.leftovers[p]
	delete(s.leftovers, p)
	return left, nil
}

// A lookup has the store remove what expiry left of a name under a TTL rule,
// and nothing else: a directory this leaves empty is not removed from here.
func TestRemoveExpiredLeftoverAsksTheStoreAndLeavesDirectories(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	store := &leftoverStore{stubFilerStore: stub, leftovers: map[util.FullPath]bool{
		"/buckets/cam/day1/a.mp4":             true,
		"/buckets/cam/.uploads/abc/0001.part": true,
		"/buckets/other/day1/a.mp4":           true,
	}}
	f.Store = NewFilerStoreWrapper(store)
	f.DirBucketsPath = "/buckets"
	f.FilerConf = NewFilerConf()
	if err := f.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/cam/", Ttl: "1h"}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	dirs := []string{"/buckets", "/buckets/cam", "/buckets/cam/day1", "/buckets/cam/.uploads", "/buckets/cam/.uploads/abc", "/buckets/other", "/buckets/other/day1"}
	for _, dir := range dirs {
		putSweepTestEntry(t, stub, dir, true, 0, now)
	}
	ctx := context.Background()

	f.RemoveExpiredLeftover(ctx, "/buckets/other/day1/a.mp4")
	if len(store.asked) != 0 {
		t.Fatalf("asked the store about %v, which no TTL rule covers", store.asked)
	}

	f.RemoveExpiredLeftover(ctx, "/buckets/cam/day1/a.mp4")
	f.RemoveExpiredLeftover(ctx, "/buckets/cam/.uploads/abc/0001.part")
	if len(store.asked) != 2 || len(store.leftovers) != 1 {
		t.Fatalf("asked %v, left %v: want both names under the TTL rule removed", store.asked, store.leftovers)
	}
	for _, dir := range dirs {
		if stub.getEntry(dir) == nil {
			t.Fatalf("%s was removed by a lookup's cleanup", dir)
		}
	}
}

// A file promoted to a directory by a child write keeps its own object data,
// so it is not an empty parent to remove once its last child is gone.
func TestDeleteEmptyParentDirectoriesKeepsADirectoryHoldingAnObject(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	f.DirBucketsPath = "/buckets"
	now := time.Now()
	for _, dir := range []string{"/buckets", "/buckets/cam", "/buckets/cam/day2"} {
		putSweepTestEntry(t, stub, dir, true, 0, now)
	}
	promoted := &Entry{FullPath: "/buckets/cam/day1", Attr: Attr{Mode: os.ModeDir | 0o755, Crtime: now, Mtime: now}, Content: []byte("day1 object")}
	if err := stub.InsertEntry(context.Background(), promoted); err != nil {
		t.Fatal(err)
	}

	f.DeleteEmptyParentDirectories(context.Background(), "/buckets/cam/day1", "/buckets")
	if stub.getEntry("/buckets/cam/day1") == nil {
		t.Fatal("removed the directory that still holds the day1 object")
	}
	f.DeleteEmptyParentDirectories(context.Background(), "/buckets/cam/day2", "/buckets")
	if stub.getEntry("/buckets/cam/day2") != nil {
		t.Fatal("an empty directory holding no object is still stored")
	}
}

// S3 Tables stores a namespace, table or view in the attributes of its directory.
func TestListingExpiryKeepsCatalogRecords(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	f.DirBucketsPath = "/buckets"
	ctx, now := context.Background(), time.Now()
	for _, dir := range []string{"/buckets", "/buckets/lake", "/buckets/lake/finance/salary/data", "/buckets/lake/finance/plain/data"} {
		putSweepTestEntry(t, stub, dir, true, 0, now)
	}
	putSweepTestEntry(t, stub, "/buckets/lake/finance/plain", true, 0, now)
	records := []util.FullPath{"/buckets/lake/finance", "/buckets/lake/finance/salary"}
	for _, record := range records {
		entry := &Entry{FullPath: record, Attr: Attr{Mode: os.ModeDir | 0o755, Crtime: now, Mtime: now},
			Extended: map[string][]byte{s3_constants.ExtS3TablesPrefix + "metadata": []byte("{}")}}
		if err := stub.InsertEntry(ctx, entry); err != nil {
			t.Fatal(err)
		}
	}

	for _, dir := range []string{"/buckets/lake/finance/plain/data", "/buckets/lake/finance/salary/data"} {
		putSweepTestEntry(t, stub, dir+"/x.parquet", false, 60, now.Add(-time.Hour))
		if _, _, err := f.ListDirectoryEntries(ctx, util.FullPath(dir), "", false, 10, "", "", ""); err != nil {
			t.Fatal(err)
		}
		if stub.getEntry(dir) != nil {
			t.Fatalf("the emptied %s is still stored", dir)
		}
	}
	if stub.getEntry("/buckets/lake/finance/plain") != nil {
		t.Fatal("the emptied folder without a record is still stored")
	}
	for _, record := range records {
		if stub.getEntry(string(record)) == nil {
			t.Fatalf("removed the record %s", record)
		}
		// the empty folder cleaner asks this
		if kept, err := f.IsKeptWhenEmpty(ctx, record); err != nil || !kept {
			t.Fatalf("IsKeptWhenEmpty(%s) = %v, %v", record, kept, err)
		}
	}
}

// A file can take the name of a folder that was emptied before.
func TestDeleteEmptyParentDirectoriesKeepsAFile(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	f.DirBucketsPath = "/buckets"
	now := time.Now()
	for _, dir := range []string{"/buckets", "/buckets/cam"} {
		putSweepTestEntry(t, stub, dir, true, 0, now)
	}
	putSweepTestEntry(t, stub, "/buckets/cam/day1", false, 0, now)

	f.DeleteEmptyParentDirectories(context.Background(), "/buckets/cam/day1", "/buckets")
	if stub.getEntry("/buckets/cam/day1") == nil {
		t.Fatal("removed the file stored at the folder's path")
	}
}

func TestDeleteEmptyParentDirectoriesLeavesAPathInUse(t *testing.T) {
	f, stub := newTestFilerWithStubStore(t)
	f.DirBucketsPath = "/buckets"
	now := time.Now()
	for _, dir := range []string{"/buckets", "/buckets/cam", "/buckets/cam/2024", "/buckets/cam/2024/day1"} {
		putSweepTestEntry(t, stub, dir, true, 0, now)
	}

	for _, written := range []util.FullPath{"/buckets/cam/2024", "/buckets/cam/2024/day1", "/buckets/cam/2024/day1/a.mp4"} {
		unlock, _ := LockEntryPaths(f.EntryLockTable, "write", written)
		f.DeleteEmptyParentDirectories(context.Background(), "/buckets/cam/2024/day1", "/buckets")
		unlock()
		if stub.getEntry("/buckets/cam/2024/day1") == nil {
			t.Fatalf("removed during a write of %s", written)
		}
	}

	// A write beside the folders is no obstacle, and no lock is left from above.
	unlock, _ := LockEntryPaths(f.EntryLockTable, "write", "/buckets/cam/2025")
	defer unlock()
	f.DeleteEmptyParentDirectories(context.Background(), "/buckets/cam/2024/day1", "/buckets")
	if stub.getEntry("/buckets/cam/2024/day1") != nil || stub.getEntry("/buckets/cam/2024") != nil {
		t.Fatal("the empty directories are still stored")
	}
}

// An overwrite keeps the creation time a TTL counts from.
func TestCreateEntryOverAFileKeepsItFromExpiringAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name             string
		age              time.Duration
		oldTtl, ttl      int32
		extended         map[string][]byte
		fromOtherCluster bool
		want             int32
	}{
		{name: "a file without a TTL counts it from this write", age: time.Hour, ttl: 60, want: 3660},
		{name: "also a young one", age: 30 * time.Second, ttl: 60, want: 90},
		{name: "a file with a TTL counts it from its creation", age: 30 * time.Second, oldTtl: 60, ttl: 60, want: 60},
		{name: "a write that would have expired keeps the file's TTL", age: time.Hour, oldTtl: 3660, ttl: 60, want: 3660},
		{name: "a shorter TTL that would have expired counts from this write", age: time.Hour, oldTtl: 86400, ttl: 60, want: 3660},
		{name: "no TTL", age: time.Hour},
		{name: "an S3 expiry counts from the mtime", age: time.Hour, ttl: 60, want: 60,
			extended: map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}},
		{name: "a replicated entry keeps its source's TTL", age: time.Hour, ttl: 60, want: 60, fromOtherCluster: true},
		{name: "no overflow", age: time.Hour, ttl: math.MaxInt32 - 10, want: math.MaxInt32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, store := newTestFilerWithStubStore(t)
			p := util.FullPath("/logs/current")
			putSweepTestEntry(t, store, string(p), false, tc.oldTtl, time.Now().Add(-tc.age))

			entry := &Entry{FullPath: p, Attr: Attr{Mode: 0o644, Crtime: time.Now(), Mtime: time.Now(), TtlSec: tc.ttl}, Extended: tc.extended}
			if err := f.CreateEntry(context.Background(), entry, nil, false, tc.fromOtherCluster, nil, false, f.MaxFilenameLength); err != nil {
				t.Fatal(err)
			}
			if got := store.getEntry(string(p)).TtlSec; got < tc.want || int64(got) > int64(tc.want)+2 {
				t.Fatalf("TtlSec = %d, want %d", got, tc.want)
			}
		})
	}
}
