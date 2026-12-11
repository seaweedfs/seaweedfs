package storage

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// waitBudget is how long a test may wait on one event: at most 10 s, and
// never past the test's own deadline less a reserve for the cleanup.
func waitBudget(t *testing.T) time.Duration {
	budget := 10 * time.Second
	if dl, ok := t.Deadline(); ok {
		if left := time.Until(dl) - 5*time.Second; left < budget {
			budget = max(left, 100*time.Millisecond)
		}
	}
	return budget
}

// tryJoin waits for one value within the budget; false on a timeout.
func tryJoin[T any](t *testing.T, ch <-chan T) (T, bool) {
	select {
	case v := <-ch:
		return v, true
	case <-time.After(waitBudget(t)):
	}
	var zero T
	return zero, false
}

// waitFor bounds a test's wait on a channel and fails the test on a timeout.
func waitFor[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	v, ok := tryJoin(t, ch)
	if !ok {
		t.Fatalf("timed out waiting for %s", what)
	}
	return v
}

// joinAll is a cleanup's join: it attempts every pending join, then reports
// each that timed out.
func joinAll(t *testing.T, joins map[string]func() bool) {
	t.Helper()
	var missed []string
	for what, join := range joins {
		if !join() {
			missed = append(missed, what)
		}
	}
	if len(missed) != 0 {
		t.Errorf("cleanup: timed out joining %v", missed)
	}
}

func newTestRuntime(t *testing.T, chunks uint64, pos *uint64) *chunkRecordRuntime {
	t.Helper()
	kinds := make([]chunkkernel.Kind, chunks)
	for i := range kinds {
		kinds[i] = chunkkernel.Absent
	}
	r, err := newChunkRecordRuntime(filepath.Join(t.TempDir(), "rec"), chunks, 7, func() uint64 { return *pos },
		kinds, make([][32]byte, chunks), make([]uint64, chunkRecordSegments(chunks)), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// A chunk's state changes only through the kernel: the runtime's result is
// the kernel's, and a refused edge changes nothing.
func TestRecordRuntimeAppliesTheKernel(t *testing.T) {
	pos := uint64(5)
	r := newTestRuntime(t, 4, &pos)
	steps := []struct {
		ev  chunkkernel.Event
		arg string
	}{{chunkkernel.Write, "some"}, {chunkkernel.Write, "all"}, {chunkkernel.Hash, "-"}, {chunkkernel.Commit, "-"}}
	for _, st := range steps {
		before := r.Kind(0)
		want, _, kerr := chunkkernel.Step(chunkkernel.State{Kind: before}, st.ev, chunkkernel.Arg{Value: st.arg})
		_, err := r.Apply(0, st.ev, chunkkernel.Arg{Value: st.arg}, &[32]byte{9})
		if (err == nil) != (kerr == nil) {
			t.Fatalf("%s %s on %s: runtime %v, kernel %v", st.ev, st.arg, before, err, kerr)
		}
		if kerr != nil {
			t.Fatalf("%s %s on %s: the control steps must be legal: %v", st.ev, st.arg, before, kerr)
		}
		if r.Kind(0) != want.State.Kind {
			t.Fatalf("%s %s on %s: runtime %s, kernel %s", st.ev, st.arg, before, r.Kind(0), want.State.Kind)
		}
	}
	r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	ver, changed, hash := r.dirtyVer[0], r.changes[0], r.hashes[1]
	var defect *chunkkernel.CallerDefect
	eff, err := r.Apply(1, chunkkernel.Hash, chunkkernel.Arg{Value: "-"}, &[32]byte{5})
	if !errors.As(err, &defect) || eff != chunkkernel.None {
		t.Fatalf("hash on a partial chunk answered %s %v, want the kernel's refusal", eff, err)
	}
	if r.Kind(1) != chunkkernel.Partial || r.dirtyVer[0] != ver || r.changes[0] != changed || r.hashes[1] != hash {
		t.Fatalf("a refused event changed the record: %s ver %d->%d changed %d->%d", r.Kind(1), ver, r.dirtyVer[0], changed, r.changes[0])
	}
}

// An evict writes its chunk's page before Apply returns.
func TestRecordRuntimeEvictWritesThePageFirst(t *testing.T) {
	pos := uint64(3)
	r := newTestRuntime(t, 4, &pos)
	if _, err := r.Apply(2, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &[32]byte{1}); err != nil {
		t.Fatal(err)
	}
	if r.Kind(2) != chunkkernel.HashPublished {
		t.Fatalf("fill gives %s; the evict control needs a published hash", r.Kind(2))
	}
	eff, err := r.Apply(2, chunkkernel.Evict, chunkkernel.Arg{Value: "-"}, nil)
	if err != nil || eff != chunkkernel.PageBeforeBytes {
		t.Fatalf("evict: %s %v", eff, err)
	}
	b, err := os.ReadFile(filepath.Join(r.dir, chunkRecordPageName(0)))
	if err != nil {
		t.Fatalf("the evict returned before its page was written: %v", err)
	}
	p, err := decodeChunkRecordPage(b, 0)
	if err != nil {
		t.Fatal(err)
	}
	if k, _ := chunkRecordKind(p.Entries[2].State); k != chunkkernel.Absent {
		t.Fatalf("page says %s after the evict, want A", k)
	}
}

// Each page has its own trigger: due after its own maxEntries changes, or
// maxAge after its first unwritten change.
func TestRecordRuntimeSchedulePerPage(t *testing.T) {
	pos := uint64(1)
	r := newTestRuntime(t, 25000, &pos)
	r.maxEntries, r.maxAge = 3, time.Hour
	for c := uint64(0); c < 2; c++ {
		r.Apply(c, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	}
	r.Apply(15000, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	if due := r.Due(time.Now()); len(due) != 0 {
		t.Fatalf("due %v before any page's count", due)
	}
	r.Apply(2, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	if due := r.Due(time.Now()); len(due) != 1 || due[0] != 0 {
		t.Fatalf("due %v, want page 0 alone", due)
	}
	if err := r.WriteDue(time.Now()); err != nil {
		t.Fatal(err)
	}
	if due := r.Due(time.Now()); len(due) != 0 {
		t.Fatalf("due %v after writing the due page", due)
	}
	if due := r.Due(time.Now().Add(2 * time.Hour)); len(due) != 1 || due[0] != 1 {
		t.Fatalf("due %v after maxAge, want page 1", due)
	}
}

// Flush writes the dirty pages, then the header at the applied position; a
// restart loads the same states and hashes.
func TestRecordRuntimeFlushIsLoadedBack(t *testing.T) {
	pos := uint64(40)
	r := newTestRuntime(t, 25000, &pos)
	r.Apply(5, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil)
	r.Apply(5, chunkkernel.Hash, chunkkernel.Arg{Value: "-"}, &[32]byte{7})
	r.Apply(15000, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(r.dir, 25000, true, 7, pos)
	if err != nil || !got.Complete || got.Header.G != pos {
		t.Fatalf("flushed record: %+v %v", got, err)
	}
	if _, ok := got.Pages[2]; ok {
		t.Fatal("a clean page was written")
	}
	k5, _ := chunkRecordKind(got.Pages[0].Entries[5].State)
	k15, _ := chunkRecordKind(got.Pages[1].Entries[5000].State)
	if k5 != r.Kind(5) || k15 != chunkkernel.Partial || got.Pages[0].Entries[5].Hash != [32]byte{7} {
		t.Fatalf("loaded %s/%s hash %x", k5, k15, got.Pages[0].Entries[5].Hash[:1])
	}
}

// WriteThrough writes only the dirty pages below end.
func TestRecordRuntimeWriteThrough(t *testing.T) {
	pos := uint64(2)
	r := newTestRuntime(t, 25000, &pos)
	r.Apply(5, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	r.Apply(15000, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	if err := r.WriteThrough(10); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(r.dir, chunkRecordPageName(0))); err != nil {
		t.Fatalf("page 0 not written: %v", err)
	}
	if _, err := os.Stat(filepath.Join(r.dir, chunkRecordPageName(1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("page 1 written by a write-through below chunk 10: %v", err)
	}
	if _, err := os.Stat(filepath.Join(r.dir, chunkRecordHeaderName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a write-through wrote the header")
	}
}

// A write that leaves the state as it was dirties nothing: its effect is
// derived again at open from the store's positions. 1,000 writes to one
// unknown chunk write no page.
func TestRecordRuntimeAnUnchangedStateWritesNothing(t *testing.T) {
	pos := uint64(10)
	r := newTestRuntime(t, 4, &pos)
	r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil) // U
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	page := filepath.Join(r.dir, chunkRecordPageName(0))
	before, err := os.Stat(page)
	if err != nil {
		t.Fatal(err)
	}
	_ = os.SameFile(before, before)
	for i := 0; i < 1000; i++ {
		pos++
		r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil) // U stays U
	}
	if due := r.Due(time.Now().Add(2 * time.Hour)); len(due) != 0 {
		t.Fatalf("writes that keep the state made pages due: %v", due)
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(page)
	if err != nil {
		t.Fatal(err)
	}
	if !os.SameFile(before, after) || !after.ModTime().Equal(before.ModTime()) {
		t.Fatal("a page was rewritten for writes that kept its states")
	}
}

// Under steady writes the header still moves: a page dirtied again after its
// snapshot leaves G at the position it went dirty from, and the header is
// written with it; nothing is due right after.
func TestRecordRuntimeHeaderMovesUnderWrites(t *testing.T) {
	pos := uint64(10)
	r := newTestRuntime(t, 4, &pos)
	r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	once := true
	r.testBeforePageWrite = func(uint64) {
		if once {
			once = false
			pos = 20
			r.Apply(2, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil) // after the snapshot
		}
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	h, err := readChunkRecordHeader(r.dir)
	if err != nil {
		t.Fatalf("no header under writes: %v", err)
	}
	if h.G != 10 {
		t.Fatalf("header G %d, want 10 (the page went dirty again from its snapshot at 10)", h.G)
	}
	if due := r.Due(time.Now()); len(due) != 0 {
		t.Fatalf("due %v right after a flush", due)
	}
}

// An evict while a flush holds its snapshot of the same page waits for it,
// then writes its own: the page on disk shows the evicted state.
func TestRecordRuntimeEvictDuringAFlushLandsLast(t *testing.T) {
	pos := uint64(10)
	r := newTestRuntime(t, 4, &pos)
	r.Apply(3, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &[32]byte{4}) // HP
	parked, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	first := true
	r.testBeforePageWrite = func(uint64) {
		if first {
			first = false
			close(parked)
			<-resume
		}
	}
	flushed, evicted := make(chan error, 1), make(chan error, 1)
	go func() { flushed <- r.Flush() }()
	evictStarted, flushJoined, evictJoined := false, false, false
	t.Cleanup(func() { // release, then attempt every pending join before reporting
		release.Do(func() { close(resume) })
		joins := map[string]func() bool{}
		if !flushJoined {
			joins["the flush"] = func() bool { _, ok := tryJoin(t, flushed); return ok }
		}
		if evictStarted && !evictJoined {
			joins["the evict"] = func() bool { _, ok := tryJoin(t, evicted); return ok }
		}
		joinAll(t, joins)
	})
	waitFor(t, parked, "the flush's snapshot")
	evictStarted = true
	go func() {
		_, err := r.Apply(3, chunkkernel.Evict, chunkkernel.Arg{Value: "-"}, nil)
		evicted <- err
	}()
	select {
	case err := <-evicted:
		evictJoined = true
		t.Fatalf("the evict wrote its page (%v) while the flush held an older snapshot", err)
	case <-time.After(200 * time.Millisecond):
	}
	release.Do(func() { close(resume) })
	errF := waitFor(t, flushed, "the flush")
	flushJoined = true
	errE := waitFor(t, evicted, "the evict")
	evictJoined = true
	if errF != nil || errE != nil {
		t.Fatal(errF, errE)
	}
	b, err := os.ReadFile(filepath.Join(r.dir, chunkRecordPageName(0)))
	if err != nil {
		t.Fatal(err)
	}
	p, err := decodeChunkRecordPage(b, 0)
	if err != nil {
		t.Fatal(err)
	}
	if k, _ := chunkRecordKind(p.Entries[3].State); k != chunkkernel.Absent {
		t.Fatalf("the page on disk says %s after the evict, want A", k)
	}
}

// At the 1 TiB shape (262,144 chunks, 27 pages) one change on every page
// writes no page until a page reaches its own count or age.
func TestRecordRuntimePageWritesFollowChangesNotSize(t *testing.T) {
	pos := uint64(1)
	const chunks = 262144
	r := newTestRuntime(t, chunks, &pos)
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		r.Apply(seg*chunkRecordSegment, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil)
	}
	if err := r.WriteDue(time.Now()); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(r.dir)
	for _, e := range ents {
		if e.Name() != chunkRecordHeaderName {
			t.Fatalf("page %s written before its own count or age", e.Name())
		}
	}
}

// Two page writers of one segment publish in snapshot order: a writer parked
// with an older snapshot never lands after a newer one.
func TestRecordRuntimePageWritersPublishInOrder(t *testing.T) {
	pos := uint64(10)
	r := newTestRuntime(t, 4, &pos)
	r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "some"}, nil) // chunk 1 P
	parked, resume := make(chan struct{}), make(chan struct{})
	var release sync.Once
	first := true
	r.testBeforePageWrite = func(uint64) {
		if first {
			first = false
			close(parked)
			<-resume
		}
	}
	aDone, bDone := make(chan error, 1), make(chan error, 1)
	go func() { aDone <- r.WriteThrough(4) }()
	bStarted, aJoined, bJoined := false, false, false
	t.Cleanup(func() { // release, then attempt every pending join before reporting
		release.Do(func() { close(resume) })
		joins := map[string]func() bool{}
		if !aJoined {
			joins["the first writer"] = func() bool { _, ok := tryJoin(t, aDone); return ok }
		}
		if bStarted && !bJoined {
			joins["the second writer"] = func() bool { _, ok := tryJoin(t, bDone); return ok }
		}
		joinAll(t, joins)
	})
	waitFor(t, parked, "the first writer's snapshot")
	r.Apply(2, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil) // chunk 2 U, after the snapshot
	bStarted = true
	go func() { bDone <- r.Flush() }()
	select {
	case err := <-bDone:
		bJoined = true
		t.Fatalf("the second writer published (%v) while the first held an older snapshot", err)
	case <-time.After(200 * time.Millisecond):
	}
	release.Do(func() { close(resume) })
	errA := waitFor(t, aDone, "the first writer")
	aJoined = true
	errB := waitFor(t, bDone, "the second writer")
	bJoined = true
	if errA != nil || errB != nil {
		t.Fatal(errA, errB)
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(r.dir, 4, true, 7, pos)
	if err != nil || !got.Complete {
		t.Fatalf("%+v %v", got, err)
	}
	if k, _ := chunkRecordKind(got.Pages[0].Entries[2].State); k != chunkkernel.Unknown {
		t.Fatalf("the page on disk says chunk 2 is %s: an older snapshot landed after the newer one", k)
	}
}

// Ignored events keep the hash; a transition to a known hash needs its hash;
// a commit needs the captured hash to still be the chunk's.
func TestRecordRuntimeHashEvidence(t *testing.T) {
	pos := uint64(10)
	r := newTestRuntime(t, 4, &pos)
	h1, h2 := [32]byte{1}, [32]byte{2}
	if _, err := r.Apply(0, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &h1); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Apply(0, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &h2); err != nil { // ignored on HP
		t.Fatal(err)
	}
	if r.hashes[0] != h1 {
		t.Fatal("an ignored fill replaced the hash")
	}
	if _, err := r.Apply(3, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, nil); !errors.Is(err, ErrChunkRecordNoHash) || r.Kind(3) != chunkkernel.Absent {
		t.Fatalf("a fill without a hash: %v, state %s", err, r.Kind(3))
	}
	r.Apply(1, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil) // U
	if _, err := r.Apply(1, chunkkernel.Hash, chunkkernel.Arg{Value: "-"}, nil); err == nil {
		t.Fatal("a hash event without a hash made the hash known")
	}
	if r.Kind(1) != chunkkernel.Unknown {
		t.Fatalf("a refused hash changed the state to %s", r.Kind(1))
	}
	// A stale commit: hash h1 captured by a cut; then a write and a new hash
	// h2; the late commit for h1 must not mark h2 published.
	r.Apply(2, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil)
	r.Apply(2, chunkkernel.Hash, chunkkernel.Arg{Value: "-"}, &h1) // HU h1, captured
	r.Apply(2, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil)
	r.Apply(2, chunkkernel.Hash, chunkkernel.Arg{Value: "-"}, &h2) // HU h2
	if _, err := r.Apply(2, chunkkernel.Commit, chunkkernel.Arg{Value: "-"}, &h1); err == nil {
		t.Fatal("a commit of a stale captured hash was taken")
	}
	if r.Kind(2) != chunkkernel.HashUnpublished || r.hashes[2] != h2 {
		t.Fatalf("a stale commit changed chunk 2 to %s / %x", r.Kind(2), r.hashes[2][:1])
	}
	if _, err := r.Apply(2, chunkkernel.Commit, chunkkernel.Arg{Value: "-"}, &h2); err != nil || r.Kind(2) != chunkkernel.HashPublished {
		t.Fatalf("the matching commit: %s %v", r.Kind(2), err)
	}
}

// The runtime owns its state: the caller's slices are copied.
func TestRecordRuntimeCopiesItsInputs(t *testing.T) {
	kinds := []chunkkernel.Kind{chunkkernel.Absent, chunkkernel.Absent}
	r, err := newChunkRecordRuntime(t.TempDir(), 2, 7, func() uint64 { return 1 }, kinds, make([][32]byte, 2), make([]uint64, 1), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	kinds[0] = chunkkernel.HashPublished
	if r.Kind(0) != chunkkernel.Absent {
		t.Fatal("the caller's slice changed the runtime's state without the kernel")
	}
}

// A page whose chunks were judged changed at open is not current on disk: G
// does not pass it until it is written again.
func TestRecordRuntimeAPageChangedAtOpenHoldsG(t *testing.T) {
	pos := uint64(20)
	kinds := []chunkkernel.Kind{chunkkernel.Unknown, chunkkernel.Absent} // disk said HP for chunk 0
	r, err := newChunkRecordRuntime(filepath.Join(t.TempDir(), "rec"), 2, 7, func() uint64 { return pos },
		kinds, make([][32]byte, 2), []uint64{10}, 10, []bool{true})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.WriteDue(time.Now()); err != nil {
		t.Fatal(err)
	}
	if h, err := readChunkRecordHeader(r.dir); err == nil && h.G > 10 {
		t.Fatalf("header G %d passed a page changed at open and not yet written (valid through 10)", h.G)
	}
	if due := r.Due(time.Now().Add(2 * time.Minute)); len(due) != 1 {
		t.Fatalf("the page changed at open is not due by its age: %v", due)
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	got, err := loadChunkRecord(r.dir, 2, true, 7, pos)
	if err != nil || !got.Complete || got.Header.G != 20 {
		t.Fatalf("after the page is written: %+v %v", got, err)
	}
	if k, _ := chunkRecordKind(got.Pages[0].Entries[0].State); k != chunkkernel.Unknown {
		t.Fatalf("the rewritten page says %s, want U", k)
	}
}
