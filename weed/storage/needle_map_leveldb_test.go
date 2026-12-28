package storage

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/storage"
	ldb_util "github.com/syndtr/goleveldb/leveldb/util"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A mid-commit crash can leave an old .ldb (with a high watermark) beside a
// freshly swapped, shorter .idx. generateLevelDbFile must distrust the stale
// watermark and rebuild from offset 0 instead of walking past EOF and
// replaying zero entries, which would leave the needle map empty and make
// every live needle a phantom 404.
func TestGenerateLevelDbFileStaleWatermarkRebuilds(t *testing.T) {
	dir := t.TempDir()

	idxPath := filepath.Join(dir, "1.idx")
	idxFile, err := os.OpenFile(idxPath, os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		t.Fatalf("create idx: %v", err)
	}
	defer idxFile.Close()

	// A short .idx: three live needles.
	const liveCount = 3
	for i := uint64(1); i <= liveCount; i++ {
		entry := needle_map.ToBytes(types.Uint64ToNeedleId(i), types.ToOffset(int64(i*1024)), types.Size(512))
		if _, err := idxFile.Write(entry); err != nil {
			t.Fatalf("write idx entry: %v", err)
		}
	}
	if err := idxFile.Sync(); err != nil {
		t.Fatalf("sync idx: %v", err)
	}

	// Seed an .ldb whose stored watermark sits far past the short .idx, mimicking
	// the leftover db from a pre-crash, much larger index.
	dbPath := filepath.Join(dir, "1.ldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatalf("open ldb: %v", err)
	}
	if err := setWatermark(db, watermarkBatchSize); err != nil {
		t.Fatalf("set stale watermark: %v", err)
	}
	db.Close()

	if err := generateLevelDbFile(dbPath, idxFile); err != nil {
		t.Fatalf("generateLevelDbFile: %v", err)
	}

	db, err = leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatalf("reopen ldb: %v", err)
	}
	defer db.Close()
	for i := uint64(1); i <= liveCount; i++ {
		keyBytes := make([]byte, types.NeedleIdSize)
		types.NeedleIdToBytes(keyBytes, types.Uint64ToNeedleId(i))
		if _, err := db.Get(keyBytes, nil); err != nil {
			t.Fatalf("needle %d missing after rebuild (stale watermark poisoned the map): %v", i, err)
		}
	}
}

func TestGenerateLevelDbFileReplacesPreviousGeneration(t *testing.T) {
	for _, watermark := range []uint64{0, 2 * watermarkBatchSize} {
		t.Run(fmt.Sprint(watermark), func(t *testing.T) {
			dir := t.TempDir()
			indexFile, err := os.Create(filepath.Join(dir, "1.idx"))
			if err != nil {
				t.Fatal(err)
			}
			defer indexFile.Close()
			for i := uint64(1); i <= watermarkBatchSize+1; i++ {
				if _, err := indexFile.Write(needle_map.ToBytes(types.NeedleId(i), types.ToOffset(int64(i*1024)), 512)); err != nil {
					t.Fatal(err)
				}
			}
			dbPath := filepath.Join(dir, "1.ldb")
			db, err := leveldb.OpenFile(dbPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			const dropped = types.NeedleId(watermarkBatchSize + 100)
			if err := levelDbWrite(db, 1, types.ToOffset(8192), 512, false, 0); err != nil {
				t.Fatal(err)
			}
			if err := levelDbWrite(db, dropped, types.ToOffset(16384), 512, false, 0); err != nil {
				t.Fatal(err)
			}
			if err := setWatermark(db, watermark); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			if err := generateLevelDbFile(dbPath, indexFile); err != nil {
				t.Fatal(err)
			}
			db, err = leveldb.OpenFile(dbPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			m := &LevelDbNeedleMap{db: db}
			if got, ok := m.Get(1); !ok || got.Offset != types.ToOffset(1024) {
				t.Fatalf("first key retained its old offset: %v, found=%t", got, ok)
			}
			if got, ok := m.Get(dropped); ok {
				t.Fatalf("dropped key survived rebuild: %v", got)
			}
		})
	}
}

func TestGenerateLevelDbFileReplaysFromWatermark(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.Create(filepath.Join(dir, "1.idx"))
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	for i := uint64(1); i <= watermarkBatchSize+1; i++ {
		if _, err := indexFile.Write(needle_map.ToBytes(types.NeedleId(i), types.ToOffset(int64(i*1024)), 512)); err != nil {
			t.Fatal(err)
		}
	}
	dbPath := filepath.Join(dir, "1.ldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	// an offset the index does not have shows whether row 1 was replayed
	if err := levelDbWrite(db, 1, types.ToOffset(8192), 512, true, watermarkBatchSize); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := generateLevelDbFile(dbPath, indexFile); err != nil {
		t.Fatal(err)
	}
	if db, err = leveldb.OpenFile(dbPath, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := &LevelDbNeedleMap{db: db}
	if got, ok := m.Get(1); !ok || got.Offset != types.ToOffset(8192) {
		t.Fatalf("row below the watermark was replayed: %v, found=%t", got, ok)
	}
	if _, ok := m.Get(watermarkBatchSize + 1); !ok {
		t.Fatal("row past the watermark was not replayed")
	}
}

// Opening the database refreshes its LOG, so a replay cut short at any point
// leaves one that looks newer than the .idx.
func TestLevelDbNeedleMapRebuildsAfterInterruptedReplay(t *testing.T) {
	const rows = watermarkBatchSize + 10
	for name, replayed := range map[string]uint64{"from empty": 5, "before replaying": watermarkBatchSize, "from watermark": watermarkBatchSize + 5} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			indexFile, err := os.Create(filepath.Join(dir, "1.idx"))
			if err != nil {
				t.Fatal(err)
			}
			for i := uint64(1); i <= rows; i++ {
				if _, err := indexFile.Write(needle_map.ToBytes(types.NeedleId(i), types.ToOffset(int64(i*1024)), 512)); err != nil {
					t.Fatal(err)
				}
			}
			past := time.Now().Add(-time.Hour)
			if err := os.Chtimes(indexFile.Name(), past, past); err != nil {
				t.Fatal(err)
			}
			dbPath := filepath.Join(dir, "1.ldb")
			db, err := leveldb.OpenFile(dbPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			for i := uint64(1); i <= replayed; i++ {
				if err := levelDbWrite(db, types.NeedleId(i), types.ToOffset(int64(i*1024)), 512, false, 0); err != nil {
					t.Fatal(err)
				}
			}
			if replayed >= watermarkBatchSize {
				if err := setWatermark(db, watermarkBatchSize); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}

			m, err := NewLevelDbNeedleMap(dbPath, indexFile, nil, 0, needle.GetCurrentVersion())
			if err != nil {
				t.Fatal(err)
			}
			defer m.Close()
			for i := uint64(1); i <= rows; i++ {
				if _, ok := m.Get(types.NeedleId(i)); !ok {
					t.Fatalf("needle %d missing after an interrupted replay", i)
				}
			}
			if got := getWatermark(m.db); got != watermarkBatchSize {
				t.Fatalf("watermark = %d, want %d", got, watermarkBatchSize)
			}
		})
	}
}

func TestGenerateLevelDbFileKeepsDatabaseInUse(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.Create(filepath.Join(dir, "1.idx"))
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	dbPath := filepath.Join(dir, "1.ldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := generateLevelDbFile(dbPath, indexFile); err == nil {
		t.Fatal("rebuilt a database that is open elsewhere")
	}
	if _, err := os.Stat(filepath.Join(dbPath, "CURRENT")); err != nil {
		t.Fatalf("database in use was removed: %v", err)
	}
}

func TestLevelDbOffsetLoadingClearsPreviousCompaction(t *testing.T) {
	dir := t.TempDir()
	v := &Volume{dir: dir, dirIdx: dir, Id: 1, volumeInfo: &volume_server_pb.VolumeInfo{Version: uint32(needle.GetCurrentVersion())}}
	indexFile, err := os.Create(v.FileName(".cpx"))
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	if _, err := indexFile.Write(needle_map.ToBytes(1, types.ToOffset(1024), 512)); err != nil {
		t.Fatal(err)
	}
	first := &LevelDbNeedleMap{}
	if err := first.DoOffsetLoading(v, indexFile, 0); err != nil {
		t.Fatal(err)
	}
	if err := indexFile.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := indexFile.WriteAt(needle_map.ToBytes(2, types.ToOffset(2048), 512), 0); err != nil {
		t.Fatal(err)
	}
	second := &LevelDbNeedleMap{}
	if err := second.DoOffsetLoading(v, indexFile, 0); err != nil {
		t.Fatal(err)
	}
	db, err := leveldb.OpenFile(v.FileName(".cpldb"), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	m := &LevelDbNeedleMap{db: db}
	if _, ok := m.Get(1); ok {
		t.Fatal("previous compaction key survived a fresh offset load")
	}
	if _, ok := m.Get(2); !ok {
		t.Fatal("new compaction key missing")
	}
}

// The write on a watermarkBatchSize boundary is the one that must persist the
// replay watermark; the ordinary writes in between must leave it alone. Passing
// "watermark == 0" inverted that and pinned the stored watermark at 0, so every
// rebuild replayed the whole .idx. Deletes count too: tombstones are .idx
// entries and advance the watermark the same way.
func TestLevelDbNeedleMapWatermarkAdvances(t *testing.T) {
	dir := t.TempDir()

	indexFile, err := os.Create(filepath.Join(dir, "wm.idx"))
	if err != nil {
		t.Fatalf("create index file: %v", err)
	}
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "wm.ldb"), indexFile, nil, 0, needle.GetCurrentVersion())
	if err != nil {
		t.Fatalf("NewLevelDbNeedleMap: %v", err)
	}
	defer m.Close()

	for i := uint64(1); i <= watermarkBatchSize; i++ {
		if err := m.Put(types.Uint64ToNeedleId(i), types.ToOffset(int64(i*1024)), types.Size(512)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	if got := getWatermark(m.db); got != watermarkBatchSize {
		t.Errorf("after %d puts: watermark = %d, want %d", watermarkBatchSize, got, watermarkBatchSize)
	}

	for i := uint64(1); i <= watermarkBatchSize; i++ {
		if err := m.Delete(types.Uint64ToNeedleId(i), types.ToOffset(int64(i*1024))); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}
	if got, want := getWatermark(m.db), uint64(2*watermarkBatchSize); got != want {
		t.Errorf("after %d deletes: watermark = %d, want %d", watermarkBatchSize, got, want)
	}
}

func TestLevelDbNeedleMap_Concurrency(t *testing.T) {
	dir, err := os.MkdirTemp("", "test_leveldb_concurrency")
	if err != nil {
		t.Fatalf("temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	prefix := "test"
	indexFile, err := os.Create(filepath.Join(dir, prefix+".idx"))
	if err != nil {
		t.Fatalf("create index file: %v", err)
	}
	dbFileName := filepath.Join(dir, prefix+".ldb")

	// Create and initialize map
	m, err := NewLevelDbNeedleMap(dbFileName, indexFile, nil, 1, needle.GetCurrentVersion())
	if err != nil {
		t.Fatalf("NewLevelDbNeedleMap: %v", err)
	}
	defer m.Close()

	// Pre-populate some data
	key := types.NeedleId(1)
	if err := m.Put(key, types.ToOffset(100), types.Size(200)); err != nil {
		t.Fatalf("Put: %v", err)
	}

	// Force unload to start from nil state
	if err := unloadLdb(m); err != nil {
		t.Fatalf("unloadLdb: %v", err)
	}

	var wg sync.WaitGroup
	var writeLock sync.Mutex // a volume writes one needle at a time
	startCh := make(chan struct{})
	errCh := make(chan error, 100)

	// Spawn multiple goroutines to trigger the race
	// Multiple readers will see m.db == nil and try to reload concurrently
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startCh

			// Try multiple times to increase chance of collision
			for j := 0; j < 2; j++ {
				_, ok := m.Get(key)
				if !ok {
					// Get failed, possibly due to race in reload.
					// But we also put data concurrently, so maybe it's missing if deleted?
					// In this test, we only Put, never Delete. So Key 1 should be there.
					// However, if DB reload fails, Get returns false!
					errCh <- fmt.Errorf("routine %d iter %d: Get returned false", id, j)
				}

				// Also try Put concurrently
				writeLock.Lock()
				err := m.Put(types.NeedleId(2+id), types.ToOffset(100), types.Size(200))
				writeLock.Unlock()
				if err != nil {
					errCh <- fmt.Errorf("routine %d iter %d: Put failed: %v", id, j, err)
				}

				// Manually unload occasionally to reset the state
				if j%2 == 0 {
					// This might fail if locked, but that's fine
					unloadLdb(m)
				}
			}
		}(i)
	}

	close(startCh)
	wg.Wait()
	close(errCh)

	for e := range errCh {
		t.Errorf("Error encountered: %v", e)
	}
}

// A row that never reached .idx must not be counted, or the counters drift
// from what a recount of .idx gives.
func TestLevelDbNeedleMapFailedAppendNotCounted(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.Create(filepath.Join(dir, "fail.idx"))
	if err != nil {
		t.Fatalf("create index file: %v", err)
	}
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "fail.ldb"), indexFile, nil, 0, needle.GetCurrentVersion())
	if err != nil {
		t.Fatalf("NewLevelDbNeedleMap: %v", err)
	}
	defer m.Close()
	if err := m.Put(types.Uint64ToNeedleId(1), types.ToOffset(1024), types.Size(100)); err != nil {
		t.Fatalf("put: %v", err)
	}
	indexFile.Close()

	if err := m.Put(types.Uint64ToNeedleId(2), types.ToOffset(2048), types.Size(100)); err == nil {
		t.Fatalf("put on a closed .idx succeeded")
	}
	if err := m.Delete(types.Uint64ToNeedleId(1), types.ToOffset(4096)); err == nil {
		t.Fatalf("delete on a closed .idx succeeded")
	}
	if m.FileCount() != 1 || m.DeletedCount() != 0 {
		t.Fatalf("files=%d deleted=%d after failed appends, want 1 and 0", m.FileCount(), m.DeletedCount())
	}
}

func TestLevelDbNeedleMapPutTracksMaxNeedleEnd(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.Create(filepath.Join(dir, "end.idx"))
	if err != nil {
		t.Fatalf("create index file: %v", err)
	}
	version := needle.GetCurrentVersion()
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "end.ldb"), indexFile, nil, 0, version)
	if err != nil {
		t.Fatalf("NewLevelDbNeedleMap: %v", err)
	}
	defer m.Close()
	for _, off := range []int64{8 * 1024, 64 * 1024, 16 * 1024} {
		if err := m.Put(types.Uint64ToNeedleId(uint64(off)), types.ToOffset(off), types.Size(100)); err != nil {
			t.Fatalf("put: %v", err)
		}
	}
	if want := 64*1024 + needle.GetActualSize(100, version); m.MaxNeedleEnd() != want {
		t.Fatalf("MaxNeedleEnd = %d, want %d", m.MaxNeedleEnd(), want)
	}
}

func openLevelDbMapForTest(t *testing.T, dir string) *LevelDbNeedleMap {
	t.Helper()
	indexFile, err := os.OpenFile(filepath.Join(dir, "snap.idx"), os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		t.Fatalf("open index file: %v", err)
	}
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "snap.ldb"), indexFile, nil, 0, needle.GetCurrentVersion())
	if err != nil {
		t.Fatalf("NewLevelDbNeedleMap: %v", err)
	}
	return m
}

func recountForTest(t *testing.T, dir string) mapMetric {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, "snap.idx"))
	if err != nil {
		t.Fatalf("open idx: %v", err)
	}
	defer f.Close()
	mm, err := newNeedleMapMetricFromIndexFile(f, needle.GetCurrentVersion())
	if err != nil {
		t.Fatalf("recount: %v", err)
	}
	return *mm
}

func writeMixForTest(t *testing.T, m *LevelDbNeedleMap, base uint64) {
	t.Helper()
	for i := base; i < base+20; i++ {
		if err := m.Put(types.Uint64ToNeedleId(i), types.ToOffset(int64(i*1024)), types.Size(100+i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	for i := base; i < base+5; i++ {
		if err := m.Put(types.Uint64ToNeedleId(i), types.ToOffset(int64((i+1000)*1024)), types.Size(300)); err != nil {
			t.Fatalf("overwrite %d: %v", i, err)
		}
	}
	for i := base + 5; i < base+12; i++ {
		if err := m.Delete(types.Uint64ToNeedleId(i), types.ToOffset(int64((i+2000)*1024))); err != nil {
			t.Fatalf("delete %d: %v", i, err)
		}
	}
}

// A clean close leaves the counters behind; the next open must take them as
// they are instead of walking .idx, and they must equal a full recount.
func TestLevelDbNeedleMapReopenUsesSavedCounters(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	writeMixForTest(t, m, 1)
	m.Close()

	db, err := leveldb.OpenFile(filepath.Join(dir, "snap.ldb"), nil)
	if err != nil {
		t.Fatalf("open ldb: %v", err)
	}
	saved, err := db.Get(metricSnapshotKey, nil)
	if err != nil {
		t.Fatalf("close saved no counters: %v", err)
	}
	want := recountForTest(t, dir)
	// skew the saved file count so a reopen that recounts instead shows
	want.FileCounter += 1000
	util.Uint64toBytes(saved[16:], uint64(want.FileCounter))
	if err := db.Put(metricSnapshotKey, saved, nil); err != nil {
		t.Fatalf("rewrite saved counters: %v", err)
	}
	db.Close()

	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if m.mapMetric != want {
		t.Fatalf("counters after reopen = %+v, saved = %+v", m.mapMetric, want)
	}
	if _, err := m.db.Get(metricSnapshotKey, nil); err != leveldb.ErrNotFound {
		t.Fatalf("saved counters still present after open: %v", err)
	}
}

// Saved counters that cannot be dropped would still match the .idx after the
// replay that follows was cut short.
func TestLevelDbNeedleMapRefusesUndroppableCounters(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	writeMixForTest(t, m, 1)
	m.Close()

	indexFile, err := os.OpenFile(filepath.Join(dir, "snap.idx"), os.O_RDWR, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	if _, err := NewLevelDbNeedleMap(filepath.Join(dir, "snap.ldb"), indexFile, &opt.Options{ReadOnly: true}, 0, needle.GetCurrentVersion()); err == nil {
		t.Fatal("loaded an index whose saved counters could not be dropped")
	}

	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if want := recountForTest(t, dir); m.mapMetric != want {
		t.Fatalf("counters after the failed load = %+v, want %+v", m.mapMetric, want)
	}
}

// a table replaced by a compaction may still be on disk, so damage them all
func corruptLevelDbTablesForTest(t *testing.T, dbPath string) {
	t.Helper()
	tables, err := filepath.Glob(filepath.Join(dbPath, "*.ldb"))
	if err != nil || len(tables) == 0 {
		t.Fatalf("tables = %v, %v", tables, err)
	}
	for _, name := range tables {
		table, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		table[4] ^= 0xff
		if err := os.WriteFile(name, table, 0644); err != nil {
			t.Fatal(err)
		}
	}
}

// Counters that cannot be read now may be readable on the next open, so they
// have to go as well.
func TestLevelDbNeedleMapDropsUnreadableCounters(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "1.ldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put(metricSnapshotKey, make([]byte, metricSnapshotSize), nil); err != nil {
		t.Fatal(err)
	}
	if err := db.CompactRange(ldb_util.Range{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	corruptLevelDbTablesForTest(t, dbPath)

	if db, err = leveldb.OpenFile(dbPath, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Get(metricSnapshotKey, nil); err == nil || err == leveldb.ErrNotFound {
		t.Fatalf("the saved counters should be unreadable, got %v", err)
	}
	stat, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok, err := takeMetricSnapshot(db, stat); ok || err != nil {
		t.Fatalf("takeMetricSnapshot = %t, %v, want a rebuild", ok, err)
	}
	if _, err := db.Get(metricSnapshotKey, nil); err != leveldb.ErrNotFound {
		t.Fatalf("unreadable counters left behind: %v", err)
	}
}

// A replayed delete leaves what Delete does: the old offset with a negated
// size, which a readDeleted request needs.
func TestLevelDbNeedleMapReplayKeepsDeletedLocator(t *testing.T) {
	for name, before := range map[string]uint64{"from empty": 0, "from watermark": watermarkBatchSize} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			m := openLevelDbMapForTest(t, dir)
			sized, empty := types.NeedleId(before+1), types.NeedleId(before+2)
			for i := uint64(1); i <= before+1; i++ {
				if err := m.Put(types.NeedleId(i), types.ToOffset(int64(i*1024)), 100); err != nil {
					t.Fatal(err)
				}
			}
			if err := m.Put(empty, types.ToOffset(int64(empty)*1024), 0); err != nil {
				t.Fatal(err)
			}
			for _, key := range []types.NeedleId{sized, empty} {
				if err := m.Delete(key, types.ToOffset(int64(before+10)*1024)); err != nil {
					t.Fatal(err)
				}
			}
			want, ok := m.Get(sized)
			if !ok || !want.Size.IsDeleted() {
				t.Fatalf("after Delete: %v, found=%t", want, ok)
			}
			// no clean close: the next open replays
			m.db.Close()
			m.indexFile.Close()

			m = openLevelDbMapForTest(t, dir)
			defer m.Close()
			if got, ok := m.Get(sized); !ok || *got != *want {
				t.Fatalf("after the replay: %v, found=%t, want %v", got, ok, want)
			}
			if got, ok := m.Get(empty); ok && !got.Size.IsDeleted() {
				t.Fatalf("deleted empty needle is back: %v", got)
			}
		})
	}
}

// The .idx has every row, so a database the replay cannot read is rebuilt
// rather than losing rows or failing every load.
func TestGenerateLevelDbFileRebuildsUnreadableDatabase(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "1.ldb")
	db, err := leveldb.OpenFile(dbPath, nil)
	if err != nil {
		t.Fatal(err)
	}
	key, offset := types.NeedleId(1), types.ToOffset(1024)
	if err := levelDbWrite(db, key, offset, 100, false, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.CompactRange(ldb_util.Range{}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	corruptLevelDbTablesForTest(t, dbPath)
	if db, err = leveldb.OpenFile(dbPath, nil); err != nil {
		t.Fatal(err)
	}
	if err := setWatermark(db, 1); err != nil {
		t.Fatal(err)
	}
	keyBytes := make([]byte, types.NeedleIdSize)
	types.NeedleIdToBytes(keyBytes, key)
	if _, err := db.Get(keyBytes, nil); err == nil || err == leveldb.ErrNotFound {
		t.Fatalf("the row should be unreadable, got %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	indexFile, err := os.Create(filepath.Join(dir, "1.idx"))
	if err != nil {
		t.Fatal(err)
	}
	defer indexFile.Close()
	rows := append(needle_map.ToBytes(key, offset, 100), needle_map.ToBytes(key, types.ToOffset(2048), types.TombstoneFileSize)...)
	if _, err := indexFile.Write(rows); err != nil {
		t.Fatal(err)
	}
	if err := generateLevelDbFile(dbPath, indexFile); err != nil {
		t.Fatal(err)
	}

	if db, err = leveldb.OpenFile(dbPath, nil); err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	nv, ok := (&LevelDbNeedleMap{db: db}).getFromDb(key)
	if !ok || nv.Offset != offset || nv.Size != -100 {
		t.Fatalf("deleted row after the rebuild: %v, found=%t", nv, ok)
	}
}

func TestGenerateLevelDbFileDiscardsFailedRebuild(t *testing.T) {
	for _, watermark := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("watermark %d", watermark), func(t *testing.T) {
			dir := t.TempDir()
			dbPath := filepath.Join(dir, "1.ldb")
			db, err := leveldb.OpenFile(dbPath, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := setWatermark(db, watermark); err != nil {
				t.Fatal(err)
			}
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			// write-only, so reading the rows fails
			indexFile, err := os.OpenFile(filepath.Join(dir, "1.idx"), os.O_CREATE|os.O_WRONLY, 0644)
			if err != nil {
				t.Fatal(err)
			}
			defer indexFile.Close()
			if _, err := indexFile.Write(needle_map.ToBytes(1, types.ToOffset(1024), 100)); err != nil {
				t.Fatal(err)
			}

			if err := generateLevelDbFile(dbPath, indexFile); err == nil {
				t.Fatal("rebuilt from an index it cannot read")
			}
			if _, err := os.Stat(dbPath); !os.IsNotExist(err) {
				t.Fatalf("failed rebuild left behind: %v", err)
			}
		})
	}
}

// A delete that cannot read the row must not report success without a tombstone.
func TestLevelDbNeedleMapDeleteReportsReadError(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	if err := m.Put(1, types.ToOffset(1024), 100); err != nil {
		t.Fatal(err)
	}
	if err := m.db.(*reopeningLevelDb).db.CompactRange(ldb_util.Range{}); err != nil {
		t.Fatal(err)
	}
	m.Close()
	corruptLevelDbTablesForTest(t, filepath.Join(dir, "snap.ldb"))

	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if err := m.Delete(1, types.ToOffset(2048)); err == nil {
		t.Fatal("Delete succeeded on a row it cannot read")
	}
}

// A row the .idx has and the database missed must be replayed on the next open,
// even after later writes succeeded and crossed a watermark.
func TestLevelDbNeedleMapReplaysRowItFailedToStore(t *testing.T) {
	for _, crash := range []bool{false, true} {
		for _, deleted := range []bool{false, true} {
			t.Run(fmt.Sprintf("crash=%t deleted=%t", crash, deleted), func(t *testing.T) {
				dir := t.TempDir()
				m := openLevelDbMapForTest(t, dir)
				if err := m.Put(1, types.ToOffset(1024), 100); err != nil {
					t.Fatal(err)
				}
				reopen := func(opts *opt.Options) {
					t.Helper()
					if err := m.db.Close(); err != nil {
						t.Fatal(err)
					}
					var err error
					if m.db, err = leveldb.OpenFile(m.dbFileName, opts); err != nil {
						t.Fatal(err)
					}
				}
				reopen(&opt.Options{ReadOnly: true})
				var err error
				if deleted {
					err = m.Delete(1, types.ToOffset(2048))
				} else {
					err = m.Put(1, types.ToOffset(2048), 100)
				}
				if err == nil {
					t.Fatal("write to a read-only database succeeded")
				}
				reopen(nil)
				for i := uint64(2); i <= watermarkBatchSize+1; i++ {
					if err := m.Put(types.NeedleId(i), types.ToOffset(int64(i*4096)), 100); err != nil {
						t.Fatal(err)
					}
				}
				if crash {
					m.db.Close()
					m.indexFile.Close()
				} else {
					m.Close()
				}

				m = openLevelDbMapForTest(t, dir)
				defer m.Close()
				got, ok := m.Get(1)
				if deleted && ok && !got.Size.IsDeleted() {
					t.Fatalf("deleted needle is back: %v", got)
				}
				if !deleted && (!ok || got.Offset != types.ToOffset(2048)) {
					t.Fatalf("needle 1 = %v, found=%t, want the offset in the .idx", got, ok)
				}
			})
		}
	}
}

// Counters saved on close must not be trusted once .idx has changed since, and
// a crash (no close) must not leave earlier counters to be picked up.
func TestLevelDbNeedleMapSavedCountersInvalidated(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	writeMixForTest(t, m, 1)
	m.Close()

	// an offline tool appends a row after the close
	f, err := os.OpenFile(filepath.Join(dir, "snap.idx"), os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open idx: %v", err)
	}
	if _, err := f.Write(needle_map.ToBytes(types.Uint64ToNeedleId(500), types.ToOffset(500*1024), types.Size(777))); err != nil {
		t.Fatalf("append row: %v", err)
	}
	f.Close()

	want := recountForTest(t, dir)
	m = openLevelDbMapForTest(t, dir)
	if m.mapMetric != want {
		t.Fatalf("counters after offline append = %+v, recount = %+v", m.mapMetric, want)
	}

	// crash: writes land in .idx, the map is never closed
	writeMixForTest(t, m, 100)
	m.indexFile.Close()
	m.db.Close()

	want = recountForTest(t, dir)
	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if m.mapMetric != want {
		t.Fatalf("counters after crash = %+v, recount = %+v", m.mapMetric, want)
	}
}

// With leveldbTimeout the db can be unloaded before close; the counters must
// be saved at unload since the close then finds no db to write to.
func TestLevelDbNeedleMapSavedCountersAcrossUnload(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	m.ldbTimeout = 1
	m.exitChan = make(chan bool, 1)
	writeMixForTest(t, m, 1)
	if err := unloadLdb(m); err != nil {
		t.Fatalf("unloadLdb: %v", err)
	}
	m.Close()

	want := recountForTest(t, dir)
	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if m.mapMetric != want {
		t.Fatalf("counters after unload+close = %+v, recount = %+v", m.mapMetric, want)
	}
}

// Bytes a failed append left past the last whole row are not reflected in the
// counters, so the close must not save them against that size.
func TestLevelDbNeedleMapTornIdxSavesNoCounters(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	writeMixForTest(t, m, 1)
	if _, err := m.indexFile.WriteAt([]byte{1, 2, 3, 4, 5}, m.indexFileOffset); err != nil {
		t.Fatalf("write torn row: %v", err)
	}
	m.Close()

	db, err := leveldb.OpenFile(filepath.Join(dir, "snap.ldb"), nil)
	if err != nil {
		t.Fatalf("open ldb: %v", err)
	}
	defer db.Close()
	if _, err := db.Get(metricSnapshotKey, nil); err != leveldb.ErrNotFound {
		t.Fatalf("counters saved over a torn .idx: %v", err)
	}
}

// An in-place rewrite keeps the .idx size, so only its mtime shows the saved
// counters no longer describe it.
func TestLevelDbNeedleMapSavedCountersMtimeChanged(t *testing.T) {
	dir := t.TempDir()
	m := openLevelDbMapForTest(t, dir)
	writeMixForTest(t, m, 1)
	m.Close()

	db, err := leveldb.OpenFile(filepath.Join(dir, "snap.ldb"), nil)
	if err != nil {
		t.Fatalf("open ldb: %v", err)
	}
	saved, err := db.Get(metricSnapshotKey, nil)
	if err != nil {
		t.Fatalf("close saved no counters: %v", err)
	}
	skewed := util.BytesToUint64(saved[16:24]) + 1000
	util.Uint64toBytes(saved[16:], skewed)
	if err := db.Put(metricSnapshotKey, saved, nil); err != nil {
		t.Fatalf("rewrite saved counters: %v", err)
	}
	db.Close()

	idxPath := filepath.Join(dir, "snap.idx")
	st, err := os.Stat(idxPath)
	if err != nil {
		t.Fatalf("stat idx: %v", err)
	}
	later := st.ModTime().Add(time.Second)
	if err := os.Chtimes(idxPath, later, later); err != nil {
		t.Fatalf("touch idx: %v", err)
	}

	want := recountForTest(t, dir)
	m = openLevelDbMapForTest(t, dir)
	defer m.Close()
	if m.mapMetric != want {
		t.Fatalf("counters after mtime change = %+v, recount = %+v", m.mapMetric, want)
	}
}

// spaceStorage has no space for a while, as a full disk.
type spaceStorage struct {
	storage.Storage
	full, fullAfterProbe, broken atomic.Bool
}

func (s *spaceStorage) Open(fd storage.FileDesc) (storage.Reader, error) {
	if s.broken.Load() {
		return nil, syscall.EIO
	}
	return s.Storage.Open(fd)
}

func (s *spaceStorage) Create(fd storage.FileDesc) (storage.Writer, error) {
	w, err := s.Storage.Create(fd)
	return &spaceWriter{Writer: w, disk: s}, err
}

func (s *spaceStorage) Remove(fd storage.FileDesc) error {
	if fd == levelDbProbeFile && s.fullAfterProbe.Load() {
		s.full.Store(true)
	}
	return s.Storage.Remove(fd)
}

type spaceWriter struct {
	storage.Writer
	disk *spaceStorage
}

func (w *spaceWriter) Write(p []byte) (int, error) {
	if w.disk.full.Load() {
		return 0, syscall.ENOSPC
	}
	return w.Writer.Write(p)
}

// goleveldb returns the first error of its journal for every later write, until
// the database is opened again.
func TestLevelDbNeedleMapWritesAgainAfterAFullDisk(t *testing.T) {
	interval := levelDbReopenInterval
	levelDbReopenInterval = 0
	defer func() { levelDbReopenInterval = interval }()
	indexFile, err := os.CreateTemp(t.TempDir(), "*.idx")
	if err != nil {
		t.Fatal(err)
	}
	disk := &spaceStorage{Storage: storage.NewMemStorage()}
	db, err := leveldb.Open(disk, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := &LevelDbNeedleMap{db: &reopeningLevelDb{files: disk, db: db}}
	m.indexFile = indexFile
	defer m.Close()

	stored := []types.NeedleId{}
	for i, step := range []struct {
		name                 string
		full, fullAfterProbe bool
	}{
		{name: "before"},
		{name: "full", full: true},
		{name: "space that another file takes first", fullAfterProbe: true},
		{name: "still full", full: true},
		{name: "space again"},
		{name: "after"},
	} {
		disk.full.Store(step.full)
		disk.fullAfterProbe.Store(step.fullAfterProbe)
		id := types.NeedleId(i + 1)
		err := m.Put(id, types.ToOffset(int64(id)*1024), 100)
		if hasSpace := !step.full && !step.fullAfterProbe; (err == nil) != hasSpace {
			t.Fatalf("%s: put returned %v", step.name, err)
		}
		if err == nil {
			stored = append(stored, id)
		}
		for _, id := range stored {
			if _, found := m.Get(id); !found {
				t.Errorf("%s: needle %d is not found", step.name, id)
			}
		}
	}

	// it can not be opened at all for a while, and then a read is enough
	disk.full.Store(true)
	m.Put(100, types.ToOffset(1024), 100)
	disk.full.Store(false)
	disk.fullAfterProbe.Store(true)
	disk.broken.Store(true)
	if err := m.Put(101, types.ToOffset(1024), 100); err == nil {
		t.Fatal("put into a database that can not be opened succeeded")
	}
	if _, found := m.Get(stored[0]); found {
		t.Fatal("the database can still be read")
	}
	disk.broken.Store(false)
	if _, found := m.Get(stored[0]); !found {
		t.Error("the database is not opened again for a read")
	}
}

// Without space for the database, which only repeats the .idx, a volume is
// indexed in memory instead of being left out.
func TestVolumeLoadsWithoutSpaceForItsLevelDb(t *testing.T) {
	dir := t.TempDir()
	open := func() (*Volume, error) {
		return NewVolume(dir, dir, "", 1, NeedleMapLevelDb, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	}
	v, err := open()
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatal(err)
	}
	v.Close()

	defer func() { openLevelDb = openReopeningLevelDb }()
	for _, tc := range []struct {
		err   error
		loads bool
	}{{syscall.ENOSPC, true}, {syscall.EAGAIN, false}} { // EAGAIN: another process has it open
		openLevelDb = func(string, *opt.Options) (levelDbRows, error) {
			return nil, fmt.Errorf("rebuild: %w", &os.PathError{Op: "write", Err: tc.err})
		}
		v, err := open()
		if (err == nil) != tc.loads {
			t.Fatalf("%v: loading the volume returned %v", tc.err, err)
		}
		if err != nil {
			continue
		}
		if _, found := v.nm.Get(types.Uint64ToNeedleId(1)); !found {
			t.Errorf("%v: needle 1 is not in the index", tc.err)
		}
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, false, false); err != nil {
			t.Errorf("%v: write: %v", tc.err, err)
		}
		v.Close()
	}

	openLevelDb = openReopeningLevelDb
	if v, err = open(); err != nil {
		t.Fatal(err)
	}
	defer v.Close()
	check := func(when string, wantLevelDb bool) {
		t.Helper()
		if _, isLevelDb := v.nm.(*LevelDbNeedleMap); isLevelDb != wantLevelDb {
			t.Errorf("%s: index is a %T", when, v.nm)
		}
		for _, id := range []uint64{1, 2} {
			if _, found := v.nm.Get(types.Uint64ToNeedleId(id)); !found {
				t.Errorf("%s: needle %d is gone", when, id)
			}
		}
	}
	check("with space again", true)

	if err := v.CompactByIndex(nil); err != nil {
		t.Fatal(err)
	}
	openLevelDb = func(string, *opt.Options) (levelDbRows, error) { return nil, syscall.ENOSPC }
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit of a compaction: %v", err)
	}
	check("after a compaction without space", false)
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(3), true, false, false); err != nil {
		t.Errorf("write after a compaction without space: %v", err)
	}
}

// An idle index is closed, and the next access opens it again.
func TestIdleLevelDbNeedleMapIsReadWithoutSpace(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.OpenFile(filepath.Join(dir, "1.idx"), os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "1.ldb"), indexFile, nil, 1, needle.GetCurrentVersion())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	if err := m.Put(1, types.ToOffset(1024), 100); err != nil {
		t.Fatal(err)
	}
	unloadLdb(m)

	openLevelDb = func(string, *opt.Options) (levelDbRows, error) { return nil, syscall.ENOSPC }
	defer func() { openLevelDb = openReopeningLevelDb }()
	if _, found := m.Get(1); !found {
		t.Error("needle 1 is not found while there is no space")
	}
	if err := m.Put(2, types.ToOffset(2048), 100); err != nil {
		t.Errorf("put with space again: %v", err)
	}
	for id := types.NeedleId(1); id <= 2; id++ {
		if _, found := m.Get(id); !found {
			t.Errorf("needle %d is not found", id)
		}
	}
}

// If it cannot be opened for reads either, only the calls to this map fail.
func TestIdleLevelDbNeedleMapThatCannotBeOpenedWithoutSpace(t *testing.T) {
	dir := t.TempDir()
	indexFile, err := os.OpenFile(filepath.Join(dir, "1.idx"), os.O_RDWR|os.O_CREATE, 0644)
	if err != nil {
		t.Fatal(err)
	}
	m, err := NewLevelDbNeedleMap(filepath.Join(dir, "1.ldb"), indexFile, nil, 1, needle.GetCurrentVersion())
	if err != nil {
		t.Fatal(err)
	}
	defer m.Close()
	unloadLdb(m)

	openLevelDb = func(string, *opt.Options) (levelDbRows, error) { return nil, syscall.ENOSPC }
	defer func() { openLevelDb = openReopeningLevelDb }()
	current := filepath.Join(dir, "1.ldb", "CURRENT")
	if err := os.Rename(current, current+".away"); err != nil {
		t.Fatal(err)
	}
	if err := m.Put(1, types.ToOffset(1024), 100); !errors.Is(err, syscall.ENOSPC) {
		t.Errorf("put returned %v, want no space", err)
	}
	if err := os.Rename(current+".away", current); err != nil {
		t.Fatal(err)
	}
	if err := m.Put(1, types.ToOffset(1024), 100); err != nil {
		t.Errorf("put after that: %v", err)
	}
}

// Of the calls that find the database closed only one opens it.
func TestReopeningLevelDbServesEveryReadOfARace(t *testing.T) {
	disk := &spaceStorage{Storage: storage.NewMemStorage()}
	db, err := leveldb.Open(disk, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Put([]byte("k"), []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	db.Close()
	d := &reopeningLevelDb{files: disk, db: db, unusable: true}
	defer d.Close()
	var reads sync.WaitGroup
	for range 20 {
		reads.Add(1)
		go func() {
			defer reads.Done()
			if value, err := d.Get([]byte("k"), nil); err != nil || string(value) != "v" {
				t.Errorf("read %q: %v", value, err)
			}
		}()
	}
	reads.Wait()
}
