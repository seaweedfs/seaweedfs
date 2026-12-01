package storage

import (
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// No page and no header claims a position the WAL could still lose: a page
// is stamped with the position its content includes, and the WAL is synced
// through that position before the page is written. A write appended
// without a sync and then shown by a page is durable by the time the page
// is; a crash can drop no LSN a page claims, so none is reused under it.
// Mutant (no sync before the page): the page claims a position past the
// durable WAL.
func TestV11NoPageClaimsMoreThanTheDurableWAL(t *testing.T) {
	withV11Format(t)
	s, path := v11Store(t)
	l := v11Attach(t, s, newFakeChunkRemote())
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	const idx = 2
	lsn, err := s.Write(idx*ctChunkBlocks, makeBlock(ctBlockSize, 0x71)) // appended, not synced
	if err != nil {
		t.Fatal(err)
	}
	if err := l.shadow.rec.Flush(); err != nil {
		t.Fatal(err)
	}
	durable := syncedPos(s)
	pages, _, err := readChunkRecordPages(chunkRecordDir(path), l.numChunks)
	if err != nil {
		t.Fatal(err)
	}
	seg := uint64(idx) / chunkRecordSegment
	if p := pages[seg]; p.ValidThrough < lsn {
		t.Fatalf("setup: the page showing write %d is valid only through %d", lsn, p.ValidThrough)
	}
	for seg, p := range pages {
		if p.ValidThrough > durable {
			t.Fatalf("page %d valid through %d, the WAL durable through %d", seg, p.ValidThrough, durable)
		}
	}
	if h, err := readChunkRecordHeader(chunkRecordDir(path)); err != nil || h.G > durable {
		t.Fatalf("header G %d (err %v), the WAL durable through %d", h.G, err, durable)
	}
}

// A store that closes while the upgrade has released the attach barrier is
// not attached: the attach returns an error, publishes no hooks and starts
// no page writer.
func TestV11CloseDuringTheUpgradeRefusesTheAttach(t *testing.T) {
	if !inBoundedChild(t) { // the body runs in a bounded child: a deadlock is a prompt failure
		if err := runBoundedChild(t.Name(), boundedChildBound); err != nil {
			t.Fatal(err)
		}
		return
	}
	withV11Format(t)
	s, _ := v11Store(t)
	parked, release := make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	var releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	testAfterChunkRecordUpgrade = func() {
		if first.CompareAndSwap(false, true) {
			close(parked)
			<-release
		}
	}
	type result struct {
		l   chunkLayer
		err error
	}
	done := make(chan result, 1)
	attached := make(chan struct{})
	t.Cleanup(func() { // registered before launch: release, join, then restore the hook
		letGo()
		select {
		case <-attached:
		case <-time.After(ctLocalBound):
			t.Error("the attach did not return")
		}
		testAfterChunkRecordUpgrade = nil
	})
	go func() {
		defer close(attached)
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
	closed, closeDone := make(chan error, 1), make(chan struct{})
	t.Cleanup(func() { // registered before launch: the Close worker is joined on every path
		select {
		case <-closeDone:
		case <-time.After(ctLocalBound):
			t.Error("the Close worker did not return")
		}
	})
	go func() { defer close(closeDone); closed <- s.Close() }()
	select {
	case <-closed:
	case <-time.After(ctLocalBound):
		t.Fatal("Close did not complete while the attach was parked")
	}
	letGo()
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
// page and clears the bits; the chunk ends absent with no local bits. Every
// wait is bounded, and the workers are released and joined on every path.
func TestV11ParkedFillBatchCannotOverwriteAnEvict(t *testing.T) {
	if !inBoundedChild(t) { // the body runs in a bounded child: a deadlock is a prompt failure
		if err := runBoundedChild(t.Name(), boundedChildBound); err != nil {
			t.Fatal(err)
		}
		return
	}
	s, path, l, _ := v11LazyVolume(t)
	const idx = 2
	if _, err := s.Read(uint32(idx * ctChunkBlocks)); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	letGo := func() { releaseOnce.Do(func() { close(release) }) }
	prev := markChunksLocal
	markChunksLocal = func(s *WALStore, chunks []uint64) error {
		enterOnce.Do(func() { close(entered) })
		<-release
		return prev(s, chunks)
	}
	marked, evicted := make(chan error, 1), make(chan error, 1)
	var workers sync.WaitGroup
	t.Cleanup(func() { // registered before launch: release, join, then restore the hook
		letGo()
		joined := make(chan struct{})
		go func() { workers.Wait(); close(joined) }()
		select {
		case <-joined:
		case <-time.After(ctLocalBound):
			t.Error("the mark or evict worker did not return")
		}
		markChunksLocal = prev
	})
	recv := func(what string, ch <-chan error) error {
		t.Helper()
		select {
		case err := <-ch:
			return err
		case <-time.After(ctLocalBound):
			t.Fatalf("%s did not return", what)
			return nil
		}
	}
	workers.Add(1)
	go func() { defer workers.Done(); marked <- l.markFills(l.shadow) }()
	select {
	case <-entered:
	case <-time.After(ctLocalBound):
		t.Fatal("setup: the fill batch never reached the store")
	}
	workers.Add(1)
	go func() { defer workers.Done(); evicted <- l.EvictChunk(idx) }()
	select {
	case err := <-evicted:
		t.Fatalf("the evict ran inside a parked fill batch: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	letGo()
	if err := recv("the fill batch", marked); err != nil {
		t.Fatal(err)
	}
	if err := recv("the evict", evicted); err != nil {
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
