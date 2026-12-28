package leveldb_handle

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	leveldb_errors "github.com/syndtr/goleveldb/leveldb/errors"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
)

type failingStorage struct {
	storage.Storage
	fail         atomic.Bool
	failOpen     atomic.Bool
	failSync     atomic.Bool
	probeStarted chan struct{}
	probeRelease chan struct{}
}

func (f *failingStorage) Create(fd storage.FileDesc) (storage.Writer, error) {
	if f.failOpen.Load() && fd.Type != storage.TypeTemp {
		return nil, syscall.ENOSPC
	}
	if fd.Type == storage.TypeTemp && f.probeRelease != nil {
		f.probeStarted <- struct{}{}
		<-f.probeRelease
	}
	w, err := f.Storage.Create(fd)
	if err != nil {
		return nil, err
	}
	return &failingWriter{Writer: w, s: f}, nil
}

type failingWriter struct {
	storage.Writer
	s *failingStorage
}

func (w *failingWriter) Write(p []byte) (int, error) {
	if w.s.fail.Load() {
		return 0, syscall.ENOSPC
	}
	return w.Writer.Write(p)
}

// Sync fails after the data was written, as fsync does.
func (w *failingWriter) Sync() error {
	if w.s.failSync.Load() {
		return syscall.EIO
	}
	return w.Writer.Sync()
}

func openFailing(t *testing.T) (*DB, *failingStorage) {
	t.Helper()
	interval, busy, timeout, wait := reopenInterval, busyReopenInterval, drainTimeout, reopenWait
	reopenInterval, busyReopenInterval, drainTimeout, reopenWait = 0, 0, 50*time.Millisecond, 50*time.Millisecond
	t.Cleanup(func() {
		reopenInterval, busyReopenInterval, drainTimeout, reopenWait = interval, busy, timeout, wait
	})
	st := &failingStorage{Storage: storage.NewMemStorage()}
	db, err := Open(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		closed := make(chan struct{})
		go func() { db.Close(); close(closed) }()
		select {
		case <-closed:
		case <-time.After(10 * time.Second):
			t.Error("close still running after 10s")
		}
	})
	return db, st
}

func expectValue(t *testing.T, db *DB, key, want string) {
	t.Helper()
	got, err := db.Get([]byte(key), nil)
	if err != nil || string(got) != want {
		t.Fatalf("get %s = %q, %v; want %q", key, got, err, want)
	}
}

func TestWriteRecoversOnceStorageRecovers(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}

	st.fail.Store(true)
	if err := db.Put([]byte("b"), []byte("2"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put while storage fails: %v", err)
	}
	expectValue(t, db, "a", "1")

	st.fail.Store(false)
	if err := db.Put([]byte("c"), []byte("3"), nil); err != nil {
		t.Fatalf("put after storage recovered: %v", err)
	}
	batch := new(leveldb.Batch)
	batch.Delete([]byte("c"))
	if err := db.Write(batch, nil); err != nil {
		t.Fatalf("batch after storage recovered: %v", err)
	}
	expectValue(t, db, "a", "1")
	if _, err := db.Get([]byte("c"), nil); err != leveldb.ErrNotFound {
		t.Fatalf("get deleted key: %v", err)
	}
}

// A batch larger than the write buffer that fails on storage must leave the
// database writable. goleveldb would write it as a transaction, which returns
// the error with the write lock still held, and the next write, and the Close
// of the reopen that follows, would wait for that lock forever.
func TestLargeBatchFailingOnStorageLeavesTheDatabaseWritable(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	value := make([]byte, 64*1024)
	large := new(leveldb.Batch)
	for i := 0; i*len(value) <= 2*opt.DefaultWriteBuffer; i++ {
		large.Put([]byte(fmt.Sprintf("large%03d", i)), value)
	}

	st.failOpen.Store(true)
	if err := returnsWithin(t, func() error { return db.Write(large, nil) }); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("large batch while storage fails: %v", err)
	}
	st.failOpen.Store(false)
	if err := returnsWithin(t, func() error { return db.Put([]byte("b"), []byte("2"), nil) }); err != nil {
		t.Fatalf("put after storage recovered: %v", err)
	}
	if err := returnsWithin(t, func() error { return db.Write(large, nil) }); err != nil {
		t.Fatalf("large batch after storage recovered: %v", err)
	}
	expectValue(t, db, "a", "1")
	expectValue(t, db, "b", "2")
	expectValue(t, db, "large000", string(value))
}

// A write whose journal sync fails leaves its record in the journal, but
// goleveldb has not counted its sequence numbers. A write that took them again
// would be dropped as out of sequence by the replay of the next open.
func TestWriteAfterAFailedSyncSurvivesTheNextOpen(t *testing.T) {
	db, st := openFailing(t)
	synced := &opt.WriteOptions{Sync: true}
	if err := db.Put([]byte("a"), []byte("1"), synced); err != nil {
		t.Fatal(err)
	}
	st.failSync.Store(true)
	if err := db.Put([]byte("a"), []byte("2"), synced); !errors.Is(err, syscall.EIO) {
		t.Fatalf("put while syncs fail: %v", err)
	}
	st.failSync.Store(false)
	if err := db.Delete([]byte("a"), synced); err != nil {
		t.Fatalf("delete after syncs recovered: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	reopened, err := Open(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got, err := reopened.Get([]byte("a"), nil); err != leveldb.ErrNotFound {
		t.Fatalf("deleted key after the next open: %q, %v", got, err)
	}
}

// Every write that returned success must be there after the next open, also
// when syncs fail while other writes wait for goleveldb's write lock.
func TestFailingSyncsLoseNoAcknowledgedWrite(t *testing.T) {
	db, st := openFailing(t)
	var (
		wg     sync.WaitGroup
		mu     sync.Mutex
		acked  []string
		failed atomic.Int64
		stop   atomic.Bool
	)
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			wo := &opt.WriteOptions{Sync: w%2 == 0}
			for i := 0; !stop.Load(); i++ {
				key := fmt.Sprintf("w%d-%06d", w, i)
				if err := db.Put([]byte(key), []byte(key), wo); err != nil {
					failed.Add(1)
					continue
				}
				mu.Lock()
				acked = append(acked, key)
				mu.Unlock()
			}
		}()
	}
	ackedCount := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(acked)
	}
	// Each round fails the syncs until a write has failed, then lets them
	// work until a write has succeeded.
	for round := 0; round < 20; round++ {
		failures := failed.Load()
		st.failSync.Store(true)
		failedOne := waitUntil(func() bool { return failed.Load() > failures })
		st.failSync.Store(false)
		successes := ackedCount()
		if !failedOne || !waitUntil(func() bool { return ackedCount() > successes }) {
			stop.Store(true)
			wg.Wait()
			t.Fatalf("round %d: no write failed while syncs failed, or none succeeded after", round)
		}
	}
	stop.Store(true)
	wg.Wait()
	db.Close()

	reopened, err := Open(st, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	lost := 0
	for _, key := range acked {
		if _, err := reopened.Get([]byte(key), nil); err != nil {
			if lost++; lost <= 5 {
				t.Errorf("acknowledged %s after the next open: %v", key, err)
			}
		}
	}
	if lost > 0 {
		t.Errorf("%d of %d acknowledged writes lost, %d writes failed", lost, len(acked), failed.Load())
	}
}

// A write that fills the memtable after a failed sync must not move goleveldb
// to a new journal: the failed write's record stays in the journal that the
// reopen replays.
func TestNoNewJournalAfterAFailedSync(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	journals, err := st.List(storage.TypeJournal)
	if err != nil {
		t.Fatal(err)
	}
	value := make([]byte, 64*1024)
	large := new(leveldb.Batch)
	for i := 0; i*len(value) <= 2*opt.DefaultWriteBuffer; i++ {
		large.Put([]byte(fmt.Sprintf("large%03d", i)), value)
	}

	st.failSync.Store(true)
	if err := db.Put([]byte("a"), []byte("2"), &opt.WriteOptions{Sync: true}); !errors.Is(err, syscall.EIO) {
		t.Fatalf("put while syncs fail: %v", err)
	}
	if err := db.Write(large, nil); !errors.Is(err, syscall.EIO) {
		t.Fatalf("batch that fills the memtable after the failed sync: %v", err)
	}
	if after, err := st.List(storage.TypeJournal); err != nil || len(after) != len(journals) {
		t.Fatalf("journals %v after the failed sync, %v before: %v", after, journals, err)
	}

	st.failSync.Store(false)
	if err := db.Write(large, nil); err != nil {
		t.Fatalf("batch after syncs recovered: %v", err)
	}
	expectValue(t, db, "a", "2")
	expectValue(t, db, "large000", string(value))
}

// waitUntil reports whether done turned true within 10s.
func waitUntil(done func() bool) bool {
	for deadline := time.Now().Add(10 * time.Second); !done(); time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

func returnsWithin(t *testing.T, call func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("call still running after 10s")
		return nil
	}
}

func TestStalledProbeKeepsReadsAvailable(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.probeStarted, st.probeRelease = make(chan struct{}, 1), make(chan struct{})
	st.fail.Store(true)
	put := make(chan error, 1)
	go func() { put <- db.Put([]byte("b"), []byte("2"), nil) }()
	<-st.probeStarted

	read := make(chan struct{})
	go func() {
		defer close(read)
		expectValue(t, db, "a", "1")
		db.NewIterator(nil, nil).Release()
	}()
	select {
	case <-read:
	case <-time.After(5 * time.Second):
		t.Error("reads blocked behind a stalled probe")
	}
	close(st.probeRelease)
	if err := <-put; !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put while storage fails: %v", err)
	}
	<-read
}

func TestWritesDoNotQueueBehindAStalledProbe(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.probeStarted, st.probeRelease = make(chan struct{}, 1), make(chan struct{})
	st.fail.Store(true)
	first := make(chan error, 1)
	go func() { first <- db.Put([]byte("b"), []byte("2"), nil) }()
	<-st.probeStarted

	second := make(chan error, 1)
	go func() { second <- db.Put([]byte("c"), []byte("3"), nil) }()
	select {
	case err := <-second:
		if !errors.Is(err, syscall.ENOSPC) {
			t.Errorf("put behind a stalled probe: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("put queued behind a stalled probe")
	}
	close(st.probeRelease)
	if err := <-first; !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put while storage fails: %v", err)
	}
}

func TestReopenWaitsForOpenIterator(t *testing.T) {
	db, st := openFailing(t)
	for _, k := range []string{"a", "b"} {
		if err := db.Put([]byte(k), []byte(k), nil); err != nil {
			t.Fatal(err)
		}
	}
	st.fail.Store(true)
	if err := db.Put([]byte("x"), []byte("x"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)
	busyReopenInterval = time.Hour

	iter := db.NewIterator(nil, nil)
	if !iter.Next() || string(iter.Key()) != "a" {
		t.Fatalf("first key %q", iter.Key())
	}
	if err := db.Put([]byte("y"), []byte("y"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put with an open iterator: %v", err)
	}
	if !iter.Next() || string(iter.Key()) != "b" || iter.Next() {
		t.Fatalf("iterator after a refused reopen: key %q, err %v", iter.Key(), iter.Error())
	}
	iter.Release()
	iter.Release()

	if err := db.Put([]byte("y"), []byte("y"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put right after a refused reopen: %v", err)
	}
	db.nextReopen.Store(0)
	if err := db.Put([]byte("y"), []byte("y"), nil); err != nil {
		t.Fatalf("put after the iterator was released: %v", err)
	}
	expectValue(t, db, "b", "b")
}

func TestNestedReadWaitsOutTheDrain(t *testing.T) {
	db, st := openFailing(t)
	drainTimeout = 500 * time.Millisecond
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.fail.Store(true)
	if err := db.Put([]byte("x"), []byte("x"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)
	st.probeStarted, st.probeRelease = make(chan struct{}, 1), make(chan struct{})

	iter := db.NewIterator(nil, nil)
	put := make(chan error, 1)
	go func() { put <- db.Put([]byte("y"), []byte("y"), nil) }()
	<-st.probeStarted
	close(st.probeRelease)
	for db.draining.Load() == nil {
		select {
		case err := <-put:
			t.Fatalf("put returned before its drain was seen: %v", err)
		case <-time.After(time.Millisecond):
		}
	}
	expectValue(t, db, "a", "1")
	iter.Release()
	if err := <-put; !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put with an open iterator: %v", err)
	}
}

func TestReopenIsNotStarvedByOverlappingReaders(t *testing.T) {
	db, st := openFailing(t)
	drainTimeout = 5 * time.Second
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.fail.Store(true)
	if err := db.Put([]byte("x"), []byte("x"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)

	stop := make(chan struct{})
	var readers, started sync.WaitGroup
	for i := 0; i < 4; i++ {
		readers.Add(1)
		started.Add(1)
		go func() {
			defer readers.Done()
			for first := true; ; first = false {
				select {
				case <-stop:
					return
				default:
				}
				iter := db.NewIterator(nil, nil)
				if first {
					started.Done()
				}
				time.Sleep(2 * time.Millisecond)
				iter.Release()
			}
		}()
		time.Sleep(500 * time.Microsecond)
	}
	started.Wait()
	err := db.Put([]byte("y"), []byte("y"), nil)
	close(stop)
	readers.Wait()
	if err != nil {
		t.Fatalf("put while readers overlap: %v", err)
	}
	expectValue(t, db, "y", "y")
}

func TestCloseIsNotUndoneByReopen(t *testing.T) {
	db, st := openFailing(t)
	st.fail.Store(true)
	if err := db.Put([]byte("a"), []byte("1"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)
	db.Close()
	if err := db.Put([]byte("a"), []byte("1"), nil); err != leveldb.ErrClosed {
		t.Fatalf("put after close: %v", err)
	}
	if iter := db.NewIterator(nil, nil); iter.Next() || iter.Error() != leveldb.ErrClosed {
		t.Fatalf("iterator after close: %v", iter.Error())
	}
}

func TestReopenKeepsFileDatabase(t *testing.T) {
	dir := t.TempDir()
	db, err := OpenFile(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	if !db.reopen(db.db, nil) {
		t.Fatal("reopen failed")
	}
	if err := db.Put([]byte("b"), []byte("2"), nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = OpenFile(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	expectValue(t, db, "a", "1")
	expectValue(t, db, "b", "2")
}

func TestReopenAttemptsAreRateLimited(t *testing.T) {
	db, st := openFailing(t)
	reopenInterval = time.Hour
	st.fail.Store(true)
	if err := db.Put([]byte("a"), []byte("1"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)
	if err := db.Put([]byte("a"), []byte("1"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("put within the reopen interval: %v", err)
	}
	db.nextReopen.Store(0)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatalf("put after the reopen interval: %v", err)
	}
}

func TestFailedReopenReportsErrorsUntilOpen(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.fail.Store(true)
	if err := db.Put([]byte("b"), []byte("2"), nil); err == nil {
		t.Fatal("put while storage fails succeeded")
	}
	st.fail.Store(false)
	st.failOpen.Store(true)
	if err := db.Put([]byte("b"), []byte("2"), nil); err == nil {
		t.Fatal("put with a failed reopen succeeded")
	}
	if _, err := db.Get([]byte("a"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("get with a failed reopen: %v", err)
	}
	iter := db.NewIterator(nil, nil)
	if iter.Next() || !errors.Is(iter.Error(), syscall.ENOSPC) {
		t.Fatalf("iterator with a failed reopen: %v", iter.Error())
	}
	iter.Release()

	st.failOpen.Store(false)
	expectValue(t, db, "a", "1")
	if err := db.Put([]byte("b"), []byte("2"), nil); err != nil {
		t.Fatalf("put after the reopen succeeded: %v", err)
	}
}

// damagedTableDB writes keys k0000..k1999, k1000 in several versions, into
// tables and zeroes part of the first data block of each table, as a power
// loss can leave it.
func damagedTableDB(t *testing.T) (dir string, opts *opt.Options, value string) {
	t.Helper()
	dir = t.TempDir()
	opts = &opt.Options{Filter: filter.NewBloomFilter(8)}
	value = strings.Repeat("v", 100)
	raw, err := leveldb.OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range []string{"old1", "old2"} {
		if err := raw.Put([]byte("k1000"), []byte(v), nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2000; i++ {
		if err := raw.Put([]byte(fmt.Sprintf("k%04d", i)), []byte(value), nil); err != nil {
			t.Fatal(err)
		}
	}
	// Reopening flushes the journal into one level-0 table that keeps every
	// version of k1000.
	for reopen := 0; reopen < 2; reopen++ {
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
		if raw, err = leveldb.OpenFile(dir, opts); err != nil {
			t.Fatal(err)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	tables, _ := filepath.Glob(filepath.Join(dir, "*.ldb"))
	if len(tables) == 0 {
		t.Fatal("no table files")
	}
	for _, table := range tables {
		f, err := os.OpenFile(table, os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.WriteAt(make([]byte, 64), 64)
		f.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	return dir, opts, value
}

func TestOpenRecoversDamagedTable(t *testing.T) {
	dir, opts, value := damagedTableDB(t)
	if err := os.Remove(filepath.Join(dir, "CURRENT")); err != nil {
		t.Fatal(err)
	}

	db, err := OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	expectValue(t, db, "k1000", value)
	expectValue(t, db, "k1999", value)
	if err := db.Put([]byte("after"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	expectValue(t, db, "k1999", value)
	expectValue(t, db, "after", "1")
}

func TestWriteRecoversFromCorruptedTable(t *testing.T) {
	dir, opts, value := damagedTableDB(t)
	opts.WriteBuffer = 64 * 1024
	opts.CompactionTotalSize = 64 * 1024
	db, err := OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Get([]byte("k0000"), nil); !leveldb_errors.IsCorrupted(err) {
		t.Fatalf("get from the damaged block: %v", err)
	}
	db.mu.RLock()
	damaged := db.db
	db.mu.RUnlock()

	// Overwrite the keys until a background compaction reads the damaged
	// table and goleveldb fails every later write.
	for round := 0; ; round++ {
		db.mu.RLock()
		recovered := db.db != damaged
		db.mu.RUnlock()
		if recovered {
			break
		}
		if round == 100 {
			t.Fatal("no compaction reached the damaged table")
		}
		for i := 0; i < 1000; i++ {
			if err := db.Put([]byte(fmt.Sprintf("k%04d", i)), []byte("new"), nil); err != nil {
				t.Fatalf("put after a compaction hit the damaged table: %v", err)
			}
		}
	}
	if err := db.Put([]byte("after"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	expectValue(t, db, "k0999", "new")
	expectValue(t, db, "k1000", value)
	expectValue(t, db, "k1999", value)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db, err = OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	expectValue(t, db, "after", "1")
	expectValue(t, db, "k0000", "new")
	expectValue(t, db, "k1000", value)
	expectValue(t, db, "k1999", value)
}

func TestRecoveryRepairsADatabaseClosedAsUnused(t *testing.T) {
	for name, meanwhile := range map[string]func(t *testing.T, db *DB, stor *failingStorage){
		"closed": func(t *testing.T, db *DB, stor *failingStorage) {},
		"opened by another call": func(t *testing.T, db *DB, stor *failingStorage) {
			expectNoDamage(t, db)
		},
		"repair failed once": func(t *testing.T, db *DB, stor *failingStorage) {
			stor.failOpen.Store(true)
			if _, err := db.Get([]byte("k0000"), nil); err == nil {
				t.Fatal("opened on failing storage")
			}
			stor.failOpen.Store(false)
			db.openFailedAt = time.Time{}
			expectNoDamage(t, db)
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir, opts, value := damagedTableDB(t)
			files, err := storage.OpenFile(dir, false)
			if err != nil {
				t.Fatal(err)
			}
			defer files.Close()
			stor := &failingStorage{Storage: files}
			db, err := Open(stor, opts)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			failed, err := db.acquire()
			if err != nil {
				t.Fatal(err)
			}
			cause := db.call(failed, func(db *leveldb.DB) error {
				_, err := db.Get([]byte("k0000"), nil)
				return err
			})
			if !leveldb_errors.IsCorrupted(cause) {
				t.Fatalf("get from the damaged block: %v", cause)
			}
			db.used.Store(false)
			if !db.CloseIfUnused() {
				t.Fatal("still open though unused")
			}
			meanwhile(t, db, stor)
			if !db.reopen(failed, cause) {
				t.Fatal("no retry after the recovery")
			}
			expectNoDamage(t, db)
			expectValue(t, db, "k1999", value)
			repaired := db.db
			if !db.reopen(failed, cause) || db.db != repaired {
				t.Fatal("repaired twice")
			}
		})
	}
}

func expectNoDamage(t *testing.T, db *DB) {
	t.Helper()
	if _, err := db.Get([]byte("k0000"), nil); err != nil && err != leveldb.ErrNotFound {
		t.Fatalf("get from the damaged block: %v", err)
	}
}

func TestOpenDropsUnreadableTable(t *testing.T) {
	dir := t.TempDir()
	opts := &opt.Options{Filter: filter.NewBloomFilter(8)}
	for _, key := range []string{"a", "b", "c"} {
		raw, err := leveldb.OpenFile(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := raw.Put([]byte(key), []byte(key), nil); err != nil {
			t.Fatal(err)
		}
		if err := raw.Close(); err != nil {
			t.Fatal(err)
		}
	}
	// Each reopen flushed the previous journal, so "a" and "b" have a table
	// each and "c" is still in the journal.
	tables, _ := filepath.Glob(filepath.Join(dir, "*.ldb"))
	if len(tables) != 2 {
		t.Fatalf("tables: %v", tables)
	}
	sort.Strings(tables)
	if err := os.Truncate(tables[0], 10); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "CURRENT")); err != nil {
		t.Fatal(err)
	}

	db, err := OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Get([]byte("a"), nil); err != leveldb.ErrNotFound {
		t.Fatalf("get from the unreadable table: %v", err)
	}
	expectValue(t, db, "b", "b")
	expectValue(t, db, "c", "c")
	if err := db.Put([]byte("d"), []byte("d"), nil); err != nil {
		t.Fatal(err)
	}
}

func TestStrictRecoveryDropsDamagedTable(t *testing.T) {
	dir, opts, _ := damagedTableDB(t)
	if err := os.Remove(filepath.Join(dir, "CURRENT")); err != nil {
		t.Fatal(err)
	}
	opts.Strict = opt.DefaultStrict | opt.StrictRecovery

	db, err := OpenFile(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Get([]byte("k1999"), nil); err != leveldb.ErrNotFound {
		t.Fatalf("get from the dropped table: %v", err)
	}
}

func TestRebuildLeavesTablesOfAnOpenDatabase(t *testing.T) {
	dir, opts, _ := damagedTableDB(t)
	stor, err := storage.OpenFile(dir, false)
	if err != nil {
		t.Fatal(err)
	}
	defer stor.Close()
	raw, err := leveldb.Open(stor, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	tables, _ := filepath.Glob(filepath.Join(dir, "*.ldb"))
	before, err := os.ReadFile(tables[0])
	if err != nil {
		t.Fatal(err)
	}

	if err := rebuildDamagedTables(stor, opts); err != storage.ErrLocked {
		t.Fatalf("rebuild under an open database: %v", err)
	}
	after, err := os.ReadFile(tables[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(before) {
		t.Fatal("table rewritten under an open database")
	}
}

func TestUnusedDatabaseClosesAndOpensAgain(t *testing.T) {
	db, err := OpenFile(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	if db.CloseIfUnused() {
		t.Fatal("closed right after a write")
	}
	iter := db.NewIterator(nil, nil)
	db.CloseIfUnused()
	if db.CloseIfUnused() {
		t.Fatal("closed below an open iterator")
	}
	iter.Release()
	if !db.CloseIfUnused() || db.IsOpen() {
		t.Fatal("still open though unused")
	}
	if db.CloseIfUnused() {
		t.Fatal("closed twice")
	}
	expectValue(t, db, "k", "v")
	if !db.IsOpen() {
		t.Fatal("a read left it closed")
	}

	db.CloseIfUnused()
	db.CloseIfUnused()
	db.Close()
	if _, err := db.Get([]byte("k"), nil); err != leveldb.ErrClosed {
		t.Fatalf("read after Close: %v", err)
	}
}

func TestClosingUnusedUnderCalls(t *testing.T) {
	db, err := OpenFile(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	stop := make(chan struct{})
	var closer, writers sync.WaitGroup
	closed := 0
	closer.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
				db.CloseIfUnused()
				if db.CloseIfUnused() {
					closed++
				}
			}
		}
	})
	for w := range 4 {
		writers.Go(func() {
			for i := range 200 {
				key := []byte(fmt.Sprintf("%d-%d", w, i))
				if err := db.Put(key, key, nil); err != nil {
					t.Errorf("put %s: %v", key, err)
				}
				time.Sleep(100 * time.Microsecond)
				if value, err := db.Get(key, nil); err != nil || !bytes.Equal(value, key) {
					t.Errorf("get %s: %q %v", key, value, err)
				}
			}
		})
	}
	writers.Wait()
	close(stop)
	closer.Wait()
	if closed == 0 {
		t.Fatal("never closed while in use now and then")
	}
}

func TestOpenAfterUnusedIsRetried(t *testing.T) {
	db, st := openFailing(t)
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	db.CloseIfUnused()
	if !db.CloseIfUnused() {
		t.Fatal("still open though unused")
	}
	st.failOpen.Store(true)
	if _, err := db.Get([]byte("k"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("get with a failed open: %v", err)
	}
	st.failOpen.Store(false)
	reopenInterval = time.Hour
	if _, err := db.Get([]byte("k"), nil); !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("get right after a failed open: %v", err)
	}
	reopenInterval = 0
	db.holdOffReopen(time.Hour) // the retry is no recovery
	expectValue(t, db, "k", "v")
}

func TestReopenLeavesADatabaseOpenedMeanwhile(t *testing.T) {
	db, st := openFailing(t)
	st.probeStarted, st.probeRelease = make(chan struct{}), make(chan struct{})
	failed := db.db
	reopened := make(chan bool)
	go func() { reopened <- db.reopen(failed, syscall.EIO) }()
	<-st.probeStarted
	db.used.Store(false)
	if !db.CloseIfUnused() {
		t.Fatal("still open though unused")
	}
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	current := db.db
	close(st.probeRelease)
	if !<-reopened {
		t.Fatal("no retry though the database is open")
	}
	if db.db != current {
		t.Fatal("reopen replaced a database that was open")
	}
	expectValue(t, db, "k", "v")
}

// A call that found the database closed by CloseIfUnused must not wait for mu
// while another call that opened it holds it and nests a call.
func TestOpenUnusedLetsNestedCallsRun(t *testing.T) {
	db, err := OpenFile(t.TempDir(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	db.CloseIfUnused()
	if !db.CloseIfUnused() {
		t.Fatal("still open though unused")
	}
	iter := db.NewIterator(nil, nil)
	defer iter.Release()
	late := make(chan error, 1)
	go func() { late <- db.openUnused() }()
	time.Sleep(20 * time.Millisecond)
	if err := returnsWithin(t, func() error { _, err := db.Get([]byte("k"), nil); return err }); err != nil {
		t.Fatal(err)
	}
	if err := <-late; err != nil {
		t.Fatal(err)
	}
}

// A database whose rows are also elsewhere is opened again after a full disk,
// but a repair, which drops rows, is left to its owner.
func TestUnrepairedDatabase(t *testing.T) {
	interval := reopenInterval
	reopenInterval = 0
	t.Cleanup(func() { reopenInterval = interval })
	st := &failingStorage{Storage: storage.NewMemStorage()}
	db, err := openStorage(st, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Put([]byte("a"), []byte("1"), nil); err != nil {
		t.Fatal(err)
	}
	st.fail.Store(true)
	if err := db.Put([]byte("b"), []byte("2"), nil); err == nil {
		t.Fatal("put on a full disk succeeded")
	}
	st.fail.Store(false)
	if err := db.Put([]byte("c"), []byte("3"), nil); err != nil {
		t.Fatalf("put with space again: %v", err)
	}
	expectValue(t, db, "a", "1")
	expectValue(t, db, "c", "3")

	dir, opts, _ := damagedTableDB(t)
	opts.WriteBuffer = 64 * 1024
	opts.CompactionTotalSize = 64 * 1024
	damaged, err := OpenFileUnrepaired(dir, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer damaged.Close()
	// until a compaction reads the damaged table
	for i := 0; i < 100_000 && err == nil; i++ {
		err = damaged.Put([]byte(fmt.Sprintf("k%04d", i%1000)), []byte("new"), nil)
	}
	for range 2 {
		if !leveldb_errors.IsCorrupted(err) {
			t.Fatalf("writes to a database with a damaged table: %v, want its damage reported", err)
		}
		err = damaged.Put([]byte("after"), []byte("1"), nil)
	}
}
