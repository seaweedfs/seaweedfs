package storage

import (
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// No page and no header claims a position above the durable WAL, and a
// crash that reuses a lost suffix's LSNs is not hidden by a stale page:
//  1. a write is appended without a sync and the pages are written: they are
//     valid through the synced position, not the write's;
//  2. a crash tears the unsynced record, and the reopen drops it;
//  3. a write to the same chunk takes the reused LSN, is synced, and a crash
//     comes before the page is rewritten;
//  4. the reopen judges the chunk Changed (U), never clean.
//
// Mutant (a page stamped with the applied position): step 1 fails.
func TestV11NoPageClaimsMoreThanTheDurableWAL(t *testing.T) {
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
	durable := syncedPos(s)
	lost, err := s.Write(idx*ctChunkBlocks, makeBlock(ctBlockSize, 0x71)) // appended, not synced
	if err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	pages, _, err := readChunkRecordPages(chunkRecordDir(path), l.numChunks)
	if err != nil {
		t.Fatal(err)
	}
	for seg, p := range pages {
		if p.ValidThrough > durable {
			t.Fatalf("page %d valid through %d, the WAL durable through %d (write %d not synced)", seg, p.ValidThrough, durable, lost)
		}
	}
	if h, err := readChunkRecordHeader(chunkRecordDir(path)); err != nil || h.G > durable {
		t.Fatalf("header G %d (err %v), the WAL durable through %d", h.G, err, durable)
	}
	crashStore(t, s)
	damageRecord(t, path, lost)
	r := reopenRecovered(t, path)
	r.HoldExtentDrainUntilChunkLayer()
	v11Attach(t, r, f)
	if _, err := r.Write(idx*ctChunkBlocks, makeBlock(ctBlockSize, 0x72)); err != nil { // the reused LSN
		t.Fatal(err)
	}
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	l2 := v11Reopen(t, r, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.Unknown {
		t.Fatalf("a chunk written at a reused LSN reopened %s, want U", k)
	}
}

// A store that closes while the upgrade has released the attach barrier is
// not attached: the attach returns an error, publishes no hooks and starts
// no page writer.
func TestV11CloseDuringTheUpgradeRefusesTheAttach(t *testing.T) {
	withV11Format(t)
	s, _ := v11Store(t)
	parked, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	testAfterChunkRecordUpgrade = func() {
		if first.CompareAndSwap(false, true) {
			close(parked)
			<-release
		}
	}
	t.Cleanup(func() { testAfterChunkRecordUpgrade = nil })
	type result struct {
		l   chunkLayer
		err error
	}
	done := make(chan result, 1)
	go func() {
		cfg := ctConfig(1)
		cfg.Bitmap = nil
		l, err := attachChunkLayer(s, newFakeChunkRemote(), cfg)
		done <- result{l, err}
	}()
	select {
	case <-parked:
	case <-time.After(ctLocalBound):
		t.Fatal("setup: the upgrade never reached the store's barrier")
	}
	// The upgrade is done and the barrier still released: Close runs to the
	// end (it shuts attachment for good and closes the store).
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	select {
	case <-closed:
	case <-time.After(ctLocalBound):
		close(release)
		t.Fatal("Close did not complete while the attach was parked")
	}
	close(release)
	var r result
	select {
	case r = <-done:
	case <-time.After(ctLocalBound):
		t.Fatal("the attach did not return")
	}
	if r.err == nil || r.l != nil {
		t.Fatalf("attach during Close: layer %v err %v; want an error and no layer", r.l, r.err)
	}
	if s.chunk.Load() != nil {
		t.Fatal("hooks were published on a closed store")
	}
}

// An evict whose absent page is not written does not clear the store's
// bits: the evict fails, the chunk's bits still say local, its page on disk
// keeps the filled state, and a restart reads it back as before.
func TestV11EvictWithoutItsAbsentPageClearsNothing(t *testing.T) {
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
	l.shadow.rec.testPageWriteErr = func(uint64) error { return errors.New("page write refused") }
	if err := l.EvictChunk(idx); err == nil {
		t.Fatal("an evict whose absent page failed reported success")
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageAll {
		t.Fatalf("store bits after a failed evict: %v %v, want all (unchanged)", cov, err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.HashPublished {
		t.Fatalf("page after a failed evict: %s, want HP (unchanged)", k)
	}
	l.shadow.rec.testPageWriteErr = nil
	l2 := v11Reopen(t, s, path, f)
	if k := shadowKind(l2, idx); k != chunkkernel.HashPublished {
		t.Fatalf("after a failed evict the chunk reopened %s, want HP", k)
	}
}

// A batch of fill marks taken before an evict cannot land after the evict's
// clear: the evict waits for the batch (markMu), then writes its absent
// page and clears the bits; the chunk ends absent with no local bits.
func TestV11ParkedFillBatchCannotOverwriteAnEvict(t *testing.T) {
	s, path, l, _ := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	prev := markChunksLocal
	markChunksLocal = func(s *WALStore, chunks []uint64) error { close(entered); <-release; return prev(s, chunks) }
	t.Cleanup(func() { markChunksLocal = prev })
	marked := make(chan error, 1)
	go func() { marked <- l.markFills(l.shadow) }()
	<-entered
	evicted := make(chan error, 1)
	go func() { evicted <- l.EvictChunk(idx) }()
	select {
	case err := <-evicted:
		close(release)
		t.Fatalf("the evict ran inside a parked fill batch: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	if err := <-marked; err != nil {
		t.Fatal(err)
	}
	if err := <-evicted; err != nil {
		t.Fatal(err)
	}
	if cov, _, err := s.Coverage(idx); err != nil || cov != CoverageNone {
		t.Fatalf("store bits after the batch and the evict: %v %v, want none", cov, err)
	}
	if k := pageState(t, path, l.numChunks, idx); k != chunkkernel.Absent {
		t.Fatalf("page after the batch and the evict: %s, want A", k)
	}
}

// On a marked store a leftover .chunkpresence is not read, even malformed:
// the attach opens from the record and removes the file.
func TestV11MalformedLeftoverPresenceDoesNotRefuseTheAttach(t *testing.T) {
	withV11Format(t)
	s, path := v11Store(t)
	f := newFakeChunkRemote()
	l := v11Attach(t, s, f)
	if err := os.WriteFile(l.presencePath(), []byte("not a presence line\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	l2 := v11Reopen(t, s, path, f)
	if _, err := os.Stat(l2.presencePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the leftover file was not removed: %v", err)
	}
}

// A clean stop whose final page write fails reports it, at the layer and at
// the store, to the first and to every later Close.
func TestV11FinalPageFailureIsTheCloseResult(t *testing.T) {
	withV11Format(t)
	s, _ := v11Store(t)
	l := v11Attach(t, s, newFakeChunkRemote())
	if _, err := l.Cut(ctTimeout(t)); err != nil { // every chunk HP: the write below changes a page
		t.Fatal(err)
	}
	writeSynced(t, s, 5, 5)
	l.shadow.rec.testPageWriteErr = func(uint64) error { return errors.New("page write refused") }
	err := s.Close()
	if err == nil {
		t.Fatal("a clean stop whose final page failed reported success")
	}
	if again := s.Close(); again == nil || again.Error() != err.Error() {
		t.Fatalf("a later Close: %v; want the first result %v", again, err)
	}
	if again := l.Close(); again == nil {
		t.Fatal("a later layer Close reported success")
	}
}
