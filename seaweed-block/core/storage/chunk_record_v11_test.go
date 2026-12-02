package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// withV11Format makes every attach of one test run at format level 1 (the
// v1.1 store format; this package's tests run serially).
func withV11Format(t *testing.T) {
	t.Helper()
	prev := chunkFormatLevelTestFloor
	chunkFormatLevelTestFloor = 1
	t.Cleanup(func() { chunkFormatLevelTestFloor = prev })
}

// v10Only runs a test on the v1.0 store format (.chunkpresence), whatever
// format the run selected: what it asserts is v1.0's.
func v10Only(t *testing.T) {
	t.Helper()
	prev := chunkFormatLevelTestFloor
	chunkFormatLevelTestFloor = 0
	t.Cleanup(func() { chunkFormatLevelTestFloor = prev })
}

// v11Store is a mapped store, recovered, with extent draining held: what a
// provider has before it attaches a chunk layer.
func v11Store(t *testing.T) (*WALStore, string) {
	t.Helper()
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	return s, path
}

func v11Attach(t *testing.T, s *WALStore, f *fakeChunkRemote) *chunkLayerImpl {
	t.Helper()
	cfg := ctConfig(1)
	cfg.Bitmap = nil
	return mustAttach(t, s, f, cfg).(*chunkLayerImpl)
}

// The first attach on the v1.1 format upgrades the store once: the store is
// marked at the layer's epoch, the record is complete (its header written),
// .chunkpresence is gone, and the record's pages are written (page I/O on).
// A store without the format build keeps the v1.0 path: no marker, no record.
func TestV11AttachUpgradesTheStoreOnce(t *testing.T) {
	withoutUpgradePass(t) // the upgrade's own state, or a measurement the pass only slows
	t.Run("v1.0 build", func(t *testing.T) {
		v10Only(t)
		s, path := v11Store(t)
		l := v11Attach(t, s, newFakeChunkRemote())
		if marked, _ := s.ChunkStateMarker(); marked || l.shadow.v11 {
			t.Fatalf("a build without the v1.1 format: marked %v, v11 %v", marked, l.shadow.v11)
		}
		if _, err := os.Stat(chunkRecordDir(path)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a build without the v1.1 format wrote a record: %v", err)
		}
	})
	t.Run("v1.1 build", func(t *testing.T) {
		withV11Format(t)
		s, path := v11Store(t)
		writeSynced(t, s, 5, 5)
		l := v11Attach(t, s, newFakeChunkRemote())
		marked, epoch := s.ChunkStateMarker()
		if !marked || epoch != 1 || !l.shadow.v11 {
			t.Fatalf("upgrade: marked %v epoch %d v11 %v", marked, epoch, l.shadow.v11)
		}
		h, err := readChunkRecordHeader(chunkRecordDir(path))
		if err != nil || h.Epoch != 1 || h.Chunks != l.numChunks {
			t.Fatalf("record header: %+v %v", h, err)
		}
		if _, err := os.Stat(l.presencePath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf(".chunkpresence after the upgrade: %v", err)
		}
		if k := shadowKind(l, 5/ctChunkBlocks); k != chunkkernel.Unknown {
			t.Fatalf("the written chunk: %s, want U", k)
		}
		pages, bad, err := readChunkRecordPages(chunkRecordDir(path), l.numChunks)
		if err != nil || len(bad) != 0 || len(pages) != int(chunkRecordSegments(l.numChunks)) {
			t.Fatalf("pages: %d, bad %v, %v", len(pages), bad, err)
		}
	})
}

// A marked store opens from its record. A write after the record's last
// page write, lost with a crash before any page write, is not lost to the
// record: the chunk's store position is above its page's, so it reopens
// Changed (U) and the next cut publishes it. Mutant (no Changed at open):
// the chunk reopens HP and the cut misses it.
func TestV11ReopenJudgesAWriteAfterThePageAsChanged(t *testing.T) {
	withV11Format(t)
	s, path := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	const idx = 2
	if k := shadowKind(l, idx); k != chunkkernel.HashPublished {
		t.Fatalf("setup: chunk %d is %s after the cut and flush, want HP", idx, k)
	}
	writeSynced(t, s, idx*ctChunkBlocks, idx*ctChunkBlocks) // no page write follows
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	l2 := v11Attach(t, r, f)
	if !l2.shadow.v11 {
		t.Fatal("the reopened layer did not open from its record")
	}
	if k := shadowKind(l2, idx); k != chunkkernel.Unknown {
		t.Fatalf("written after the last page: reopened %s, want U", k)
	}
	if k := shadowKind(l2, idx+1); k != chunkkernel.HashPublished {
		t.Fatalf("an unwritten chunk reopened %s, want HP", k)
	}
	res, err := l2.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if got := blockOf(f.imageOf(t, res.Head), idx*ctChunkBlocks); !bytesEqual(got, blk(byte(idx*ctChunkBlocks))) {
		t.Fatal("the cut after the reopen lost the write")
	}
}

func bytesEqual(a, b []byte) bool { return string(a) == string(b) }



// Stop-time red at the 1 TiB shape (262,144 chunks): on the v1.1 format a
// clean stop's chunk-layer work is the record's dirty pages, never the
// volume. After a cut and a flush, one write dirties one page; Close then
// writes that one page (and the header) and no .chunkpresence. On the v1.0
// format the same stop rewrites .chunkpresence whole.
func TestV11CleanStopWritesOnlyTheDirtyPages(t *testing.T) {
	if testing.Short() {
		t.Skip("262,144 chunks")
	}
	withV11Format(t)
	const n, bs = 262144, 512
	path := filepath.Join(t.TempDir(), "big")
	s, err := createMappedWALStoreV3ForTest(path, n, bs, v3TestWAL, WModeStrict, 1)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { _ = s.Close() })
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(1)
	cfg.Bitmap, cfg.ChunkBlocks = nil, 1
	l := mustAttach(t, s, newFakeChunkRemote(), cfg).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(123456, make([]byte, bs)); err != nil {
		t.Fatal(err)
	}
	var pages []uint64
	l.shadow.rec.testBeforePageWrite = func(seg uint64) { pages = append(pages, seg) }
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	if want := uint64(123456 / chunkRecordSegment); len(pages) != 1 || pages[0] != want {
		t.Fatalf("a clean stop wrote pages %v, want only [%d] (the one changed)", pages, want)
	}
	if _, err := os.Stat(l.presencePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a v1.1 stop wrote .chunkpresence: %v", err)
	}
}

// v11Reopen crashes the store and attaches again on the same path.
func v11Reopen(t *testing.T, s *WALStore, path string, f *fakeChunkRemote) *chunkLayerImpl {
	t.Helper()
	crashStore(t, s)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	return v11Attach(t, r, f)
}

// A crash at each step of the upgrade is recovered by the next attach:
//   - stale pages left before the store was marked are rewritten (an
//     unmarked store discards its pages);
//   - a marked store whose record header was never written is completed
//     again, with the same states;
//   - a .chunkpresence left after the record completed is removed, and its
//     content is not read (the record holds presence).
func TestV11UpgradeRecoversFromACrashAtEachStep(t *testing.T) {
	withoutUpgradePass(t) // the upgrade's own state, or a measurement the pass only slows
	t.Run("stale pages before the marker", func(t *testing.T) {
		withV11Format(t)
		s, path := v11Store(t)
		dir := chunkRecordDir(path)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		stale := &chunkRecordPage{Segment: 0, ValidThrough: 999, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(16, 0))}
		for i := range stale.Entries {
			stale.Entries[i].State = 5 // HP: would hide a write if trusted
		}
		if err := writeChunkRecordPage(dir, stale); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, 5, 5)
		l := v11Attach(t, s, newFakeChunkRemote())
		if k := shadowKind(l, 5/ctChunkBlocks); k != chunkkernel.Unknown {
			t.Fatalf("a stale page was trusted: %s, want U", k)
		}
	})
	t.Run("marked, no header", func(t *testing.T) {
		withV11Format(t)
		s, path := v11Store(t)
		writeSynced(t, s, 5, 5)
		f := newFakeChunkRemote()
		v11Attach(t, s, f)
		if err := os.Remove(filepath.Join(chunkRecordDir(path), chunkRecordHeaderName)); err != nil {
			t.Fatal(err)
		}
		l := v11Reopen(t, s, path, f)
		if _, err := readChunkRecordHeader(chunkRecordDir(path)); err != nil {
			t.Fatalf("the record was not completed again: %v", err)
		}
		if k := shadowKind(l, 5/ctChunkBlocks); k != chunkkernel.Unknown {
			t.Fatalf("after completing again: %s, want U", k)
		}
	})
	t.Run("presence left after completion", func(t *testing.T) {
		withV11Format(t)
		s, path := v11Store(t)
		f := newFakeChunkRemote()
		l := v11Attach(t, s, f)
		if err := os.WriteFile(l.presencePath(), []byte("absent 3\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		l2 := v11Reopen(t, s, path, f)
		if _, err := os.Stat(l2.presencePath()); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a leftover .chunkpresence was not removed: %v", err)
		}
		l2.stMu.Lock()
		absent := l2.absent[3]
		l2.stMu.Unlock()
		if absent || shadowKind(l2, 3) == chunkkernel.Absent {
			t.Fatal("a leftover .chunkpresence was read on a marked store")
		}
	})
}

// A damaged page is rebuilt from the store's per-block bits: a chunk whose
// blocks are all local reopens U, never the damaged page's word for it.
func TestV11DamagedPageIsRebuiltFromTheStoreBits(t *testing.T) {
	withV11Format(t)
	withoutUpgradePass(t) // the rebuild's own state (the pass after it: TestV11UpgradePassRewindsBelowItsCursorAfterARebuiltPage)
	s, path := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(chunkRecordDir(path), chunkRecordPageName(0)), []byte("damaged"), 0o644); err != nil {
		t.Fatal(err)
	}
	l2 := v11Reopen(t, s, path, f)
	for c := uint64(0); c < l2.numChunks; c++ {
		if k := shadowKind(l2, c); k != chunkkernel.Unknown {
			t.Fatalf("chunk %d on the damaged page: %s, want U (rebuilt: every block local)", c, k)
		}
	}
	if _, err := l2.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
}

// pageState reads a chunk's state from its page on disk.
func pageState(t *testing.T, path string, chunks, c uint64) chunkkernel.Kind {
	t.Helper()
	pages, _, err := readChunkRecordPages(chunkRecordDir(path), chunks)
	if err != nil {
		t.Fatal(err)
	}
	k, err := chunkRecordKind(pages[c/chunkRecordSegment].Entries[c%chunkRecordSegment].State)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

// v11LazyVolume is a fresh-from-HEAD v1.1 volume no read has filled.
func v11LazyVolume(t *testing.T) (*WALStore, string, *chunkLayerImpl, *fakeChunkRemote) {
	t.Helper()
	withV11Format(t)
	s, path := v11Store(t)
	src := make([]byte, int(s.NumBlocks())*ctBlockSize)
	for lba := 0; lba < int(s.NumBlocks()); lba++ {
		copy(src[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, src, 10, 1)
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.Bitmap, cfg.FreshFromHead = nil, true
	return s, path, mustAttach(t, s, f, cfg).(*chunkLayerImpl), f
}

// A fill's whole-local claim waits for the store: its page keeps the state
// before the fill (A) until the store's bits durably say every block is
// local, and every fill of a round is marked with one publication. A crash
// before the mark reopens the chunk A (a refetch), never HP over bits that
// do not say local. Counting red: N fills, one MarkChunksLocal call.
func TestV11FillsAreMarkedInOneBatchBeforeTheirPagesClaimThem(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	var calls, marked int
	prev := markChunksLocal
	markChunksLocal = func(s *WALStore, chunks []uint64) error { calls++; marked += len(chunks); return prev(s, chunks) }
	t.Cleanup(func() { markChunksLocal = prev })
	const filled = 3
	for c := uint64(0); c < filled; c++ {
		if _, err := s.Read(uint32(c * ctChunkBlocks)); err != nil {
			t.Fatal(err)
		}
		if k := shadowKind(l, c); k != chunkkernel.HashPublished {
			t.Fatalf("filled chunk %d: %s, want HP", c, k)
		}
	}
	if err := l.shadow.rec.Flush(); err != nil { // a page write before the mark
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, 0); k != chunkkernel.Absent {
		t.Fatalf("page of an unmarked fill: %s, want A (the state before the fill)", k)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if calls != 1 || marked != filled {
		t.Fatalf("%d fills: %d publications marking %d chunks, want 1 and %d", filled, calls, marked, filled)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, 0); k != chunkkernel.HashPublished {
		t.Fatalf("page after the mark: %s, want HP", k)
	}
	if cov, _, err := s.Coverage(0); err != nil || cov != CoverageAll {
		t.Fatalf("store bits after the mark: %v %v, want all", cov, err)
	}
	// A fill the crash catches before its mark reopens A.
	if _, err := s.Read(uint32(filled * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, filled); k != chunkkernel.Absent {
		t.Fatalf("a fill a crash caught before its mark reopened %s, want A", k)
	}
	if k := shadowKind(l2, 0); k != chunkkernel.HashPublished {
		t.Fatalf("a marked fill reopened %s, want HP", k)
	}
}

// On the v1.1 format an evict survives a restart: its absent page is
// written, then the store's bits clear; the chunk reopens A and a read
// fetches it again. (On v1.0, TestChunkLayer_C9_EvictionSurvivesRestart.)
func TestV11EvictSurvivesARestart(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if err := l.EvictChunk(idx); err != nil {
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Absent {
		t.Fatalf("page after the evict: %s, want A", k)
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageNone {
		t.Fatalf("store bits after the evict: %v %v, want none", cov, err)
	}
	gets := f.stats().gets
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.Absent {
		t.Fatalf("evicted chunk reopened %s, want A", k)
	}
	if _, err := l2.s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	if f.stats().gets == gets {
		t.Fatal("a read of the evicted chunk after the restart did not fetch it")
	}
}
