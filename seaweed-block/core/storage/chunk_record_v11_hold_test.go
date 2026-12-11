package storage

import (
	"bytes"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// A partial fill (P to U) holds its chunk like a whole fill: the page does
// not claim the chunk local until one mark round makes every block durable
// in the store's bits. Mutant (holds only on Fill to HP): the page says U
// while the bits say some.
func TestV11PartialFillWaitsForTheDurableMark(t *testing.T) {
	withoutUpgradePass(t) // the upgrade's own state, or a measurement the pass only slows
	s, path, l, f := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Write(uint32(idx*ctChunkBlocks), makeBlock(ctBlockSize, 0x77)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Partial {
		t.Fatalf("setup: %s, want P", k)
	}
	if _, err := s.Read(uint32(idx*ctChunkBlocks + 1)); err != nil { // fetches the rest
		t.Fatal(err)
	}
	if k := shadowKind(l, idx); k != chunkkernel.Unknown {
		t.Fatalf("after the partial fill: %s, want U", k)
	}
	if err := l.shadow.rec.Flush(); err != nil { // a page write before the mark
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Partial {
		t.Fatalf("page of an unmarked partial fill: %s, want P", k)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageAll {
		t.Fatalf("store bits after the mark: %v %v, want all", cov, err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Unknown {
		t.Fatalf("page after the mark: %s, want U", k)
	}
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.Unknown {
		t.Fatalf("reopened %s, want U", k)
	}
}

// A write after a held fill keeps the hold: the filled blocks are still not
// durable in the store's bits, so the page stays conservative (P) until the
// mark round, and the mark covers the whole chunk. Mutant (a write ends the
// hold): the page says U while the bits say some.
func TestV11WriteAfterAHeldFillKeepsTheHold(t *testing.T) {
	s, path, l, _ := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	if len(l.shadow.rec.Unmarked()) != 1 {
		t.Fatal("setup: the fill is not held")
	}
	if _, err := s.Write(uint32(idx*ctChunkBlocks), makeBlock(ctBlockSize, 0x77)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Partial {
		t.Fatalf("page of a held fill written since: %s, want P", k)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageAll {
		t.Fatalf("store bits after the mark: %v %v, want all", cov, err)
	}
}

// An evict retried after its absent page failed still needs that page: the
// record already says A in memory (the first attempt changed it), so the
// retry's kernel step is ignored, but the page holding the chunk is written
// before the bits clear. While the fault lasts no attempt clears; once it
// lifts the page is durable before the clear, and a restart reads A.
func TestV11EvictRetryStillWritesItsAbsentPage(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	if err := l.markFills(l.shadow); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	fault := errors.New("page write refused")
	l.shadow.rec.testPageWriteErr = func(uint64) error { return fault }
	for attempt := 1; attempt <= 2; attempt++ {
		if err := l.EvictChunk(idx); err == nil {
			t.Fatalf("attempt %d: an evict whose absent page failed reported success", attempt)
		}
		if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageAll {
			t.Fatalf("attempt %d: store bits %v %v, want all (no clear without the page)", attempt, cov, err)
		}
	}
	var cleared bool
	l.shadow.rec.testPageWriteErr = nil
	l.shadow.rec.testBeforePageWrite = func(uint64) {
		if cov, _, err := s.Coverage(idx); err == nil && cov == CoverageNone {
			cleared = true // the bits cleared before the page: wrong order
		}
	}
	if err := l.EvictChunk(idx); err != nil {
		t.Fatal(err)
	}
	l.shadow.rec.testBeforePageWrite = nil
	if cleared {
		t.Fatal("the store's bits cleared before the absent page was written")
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Absent {
		t.Fatalf("page after the retried evict: %s, want A", k)
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageNone {
		t.Fatalf("store bits after the retried evict: %v %v, want none", cov, err)
	}
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.Absent {
		t.Fatalf("reopened %s, want A", k)
	}
}

// A page never shows a write the WAL can still lose. A never-fetched chunk
// gets every block written without a sync (A to P to U in the record); the
// pages are written; a crash drops the unsynced writes. The first reopen
// reads HEAD's bytes for the chunk, never the local extent: the page was
// written only after the WAL was synced through what it shows (here: the
// writes became durable, and are read back), or it still shows the chunk
// absent. Mutant (a page stamped low over unsynced content): the reopen
// trusts U and serves bytes that were never fetched.
func TestV11APageNeverShowsAWriteTheWALCanLose(t *testing.T) {
	s, path, l, f := v11LazyVolume(t)
	const idx = 3
	want := make([][]byte, ctChunkBlocks)
	var first uint64
	for i := uint32(0); i < ctChunkBlocks; i++ {
		data := makeBlock(ctBlockSize, byte(0x90+i))
		lsn, err := s.Write(idx*ctChunkBlocks+i, data) // not synced
		if err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			first = lsn
		}
		want[i] = data
	}
	if k := shadowKind(l, idx); k != chunkkernel.Unknown {
		t.Fatalf("setup: %s, want U (every block written)", k)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	synced := syncedPos(s)
	crashStore(t, s)
	if synced < first {
		// The writes are still not durable: a crash may lose them. Tear the
		// first, which drops it and every write after it.
		damageRecord(t, path, first)
	}
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	v11Attach(t, r, f)
	for i := uint32(0); i < ctChunkBlocks; i++ {
		got, err := r.Read(idx*ctChunkBlocks + i)
		if err != nil {
			t.Fatal(err)
		}
		lba := idx*ctChunkBlocks + i
		headBlock := makeBlock(ctBlockSize, byte(0x40+lba)) // v11LazyVolume's HEAD image
		switch {
		case bytes.Equal(got, want[i]): // the page made the WAL durable first: the write survived
		case bytes.Equal(got, headBlock): // the write was lost: HEAD's bytes, fetched
		default:
			t.Fatalf("block %d on the first reopen: neither the guest's write nor HEAD's bytes (synced through %d before the crash)", lba, synced)
		}
	}
}
