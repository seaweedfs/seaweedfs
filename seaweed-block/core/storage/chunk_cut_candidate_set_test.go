package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// The guest pause does O(1) work: a cut's first barrier after writes to many
// chunks does no per-candidate operation between the barrier's lock and its
// release (counted, not timed), at 32 blocks and at the 1 TiB shape with
// 256 changed chunks. The candidates are judged, versioned and based after
// the pause, under the copy window.
func TestTheFirstCutAfterWritesDoesNoPerCandidateWorkInThePause(t *testing.T) {
	t.Run("small", func(t *testing.T) {
		s, _ := newChunkTestStore(t)
		f := newFakeChunkRemote()
		l := mustAttach(t, s, f, ctConfig(1)).(*chunkLayerImpl)
		w := newWriteLog()
		for lba := uint32(0); lba < ctNumBlocks; lba++ {
			w.write(t, s, lba, byte(lba+1))
		}
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.CandidateChunks == 0 || r.Stats.PauseCandidateOps != 0 {
			t.Fatalf("first cut over %d candidates: %d per-candidate operations in the pause, want 0", r.Stats.CandidateChunks, r.Stats.PauseCandidateOps)
		}
	})
	t.Run("one-TiB-shape", func(t *testing.T) {
		const n, changed = 262144, 256
		s, l := freshShape(t, n)
		for i := 0; i < changed; i++ {
			if _, err := s.Write(uint32(i*997%n), []byte(fmt.Sprintf("%-512d", i))); err != nil {
				t.Fatal(err)
			}
		}
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.CandidateChunks < changed || r.Stats.PauseCandidateOps != 0 {
			t.Fatalf("first cut over %d candidates of %d chunks: %d per-candidate operations in the pause, want 0", r.Stats.CandidateChunks, n, r.Stats.PauseCandidateOps)
		}
	})
}

// A layer's first cut finds its touched sets ready: the barrier only swaps
// them; no set is allocated in the pause (size-dependent work).
func TestAColdFirstCutAllocatesNoSetInThePause(t *testing.T) {
	const n = 262144
	s, l := freshShape(t, n)
	if _, err := s.Write(3, []byte(fmt.Sprintf("%-512s", "cold"))); err != nil {
		t.Fatal(err)
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.PauseCandidateOps != 0 {
		t.Fatalf("a layer's first cut over %d chunks did %d size-dependent operations in the pause, want 0", n, r.Stats.PauseCandidateOps)
	}
}

// A recovery that lands between a cut's pre-barrier work and its barrier
// moves every clean fill's version: the cut still judges those fills (their
// proofs are gone), after the pause, and the pause does no per-fill work.
func TestARecoveryJustBeforeTheBarrierIsJudgedAfterThePause(t *testing.T) {
	_, l, _ := filledFreshVolume(t)
	l.stMu.Lock()
	fills := len(l.filledClean)
	l.stMu.Unlock()
	if fills == 0 {
		t.Fatal("setup: no clean fills")
	}
	l.testBeforeBarrierLockHook = func() { l.noteAllMutated() }
	r, err := l.Cut(ctTimeout(t))
	l.testBeforeBarrierLockHook = nil
	if err != nil {
		t.Fatal(err)
	}
	if r.Stats.PauseCandidateOps != 0 {
		t.Fatalf("a recovery just before the barrier cost %d per-fill operations in the pause, want 0", r.Stats.PauseCandidateOps)
	}
	if r.Stats.CandidateChunks < fills {
		t.Fatalf("the cut after the recovery judged %d candidates, want all %d clean fills (their proofs are gone)", r.Stats.CandidateChunks, fills)
	}
}

// A reader of the candidates (status, pre-copy, the shadow) running beside
// cuts and recoveries never charges its work to a cut's pause nor touches the
// capture's pause accounting: run with -race, the schedule (a reader that
// can consume a recovery's request while a cut enters its barrier) has no
// race, and every cut's pause does no per-candidate work.
func TestAReaderBesideCutsAndRecoveriesIsNotChargedToThePause(t *testing.T) {
	_, l, _ := filledFreshVolume(t)
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
			}
			_ = l.captureCandidates() // the readers' path: peekTouched, resolveTouchFilled
		}
	}()
	defer func() {
		close(stop)
		select {
		case <-done:
		case <-time.After(ctLocalBound):
			t.Error("the reader did not stop")
		}
	}()
	for i := 0; i < 20; i++ {
		l.noteAllMutated() // a recovery the reader may consume first
		if i%2 == 1 {
			l.testBeforeBarrierLockHook = func() { l.noteAllMutated() } // or one just before the barrier
		}
		r, err := l.Cut(ctTimeout(t))
		l.testBeforeBarrierLockHook = nil
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.PauseCandidateOps != 0 {
			t.Fatalf("cut %d: %d per-candidate operations charged to the pause beside a reader", i, r.Stats.PauseCandidateOps)
		}
	}
}

// A fill whose fetch outlives a same-open recovery installs HEAD's bytes but
// no clean mark (the recovery moved the chunk's version), so the chunk is a
// candidate again, as the full scan says; the absent-to-present install
// touches it. (The package's candidate oracle checks the cut's barrier too.)
func TestAFillThatOutlivesARecoveryMakesItsChunkACandidate(t *testing.T) {
	s, l, remote, _ := hydrationFixture(t, 2, 64)
	// The engine's predicate is what is checked here. The chunk record names
	// such a chunk HashPublished (the fill verified HEAD's hash), so the
	// engine's conservative candidate is an extra to the record's shadow, as
	// it was with the full scan: the shadow is off for this schedule.
	l.shadow = nil
	entered, release := holdGets(t, remote)
	defer release()
	read := make(chan error, 1)
	go func() {
		_, err := s.Read(0)
		read <- err
	}()
	select {
	case <-entered:
	case <-time.After(ctLocalBound):
		t.Fatal("the read miss never reached the remote")
	}
	if l.captureCandidates()[0] {
		t.Fatal("setup: the absent chunk is already a candidate")
	}
	l.noteAllMutated() // a same-open recovery, while the fetch is held
	release()
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(ctLocalBound):
		t.Fatal("the read did not complete")
	}
	l.stMu.Lock()
	absent, marked := l.absent[0], l.filledClean[0] != (filledMark{})
	l.stMu.Unlock()
	if absent || marked {
		t.Fatalf("setup: after the fill, absent=%v clean-marked=%v; want present without a mark", absent, marked)
	}
	if !l.captureCandidates()[0] {
		t.Fatal("a chunk filled across a recovery, present without a clean mark, is not a candidate")
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
}

// freshShape attaches a lazy fresh-from-HEAD layer over n one-block chunks
// (512-byte blocks), every chunk named by HEAD and absent locally, as the
// SPACE test builds the 1 TiB shape (n = 262,144).
func freshShape(t *testing.T, n int) (*WALStore, *chunkLayerImpl) {
	t.Helper()
	const bs = 512
	f := newFakeChunkRemote()
	head := chunkHead{Epoch: 1, Holder: "seed", RemoteLSN: 10, Chunks: make(map[uint64]chunkRef, n)}
	for i := 0; i < n; i++ {
		data := make([]byte, bs)
		binary.LittleEndian.PutUint64(data, uint64(i)+1)
		key := fmt.Sprintf("seed/%d", i)
		f.objs[key] = data
		f.everStored[key] = true
		head.Chunks[uint64(i)] = chunkRef{Key: key, SHA256: sha256.Sum256(data), Encoding: "full"}
	}
	f.mu.Lock()
	f.installLocked(head)
	f.mu.Unlock()
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), uint32(n), bs, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeBounded(t, s) })
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "host-a", Bitmap: newFakeBitmap(), ReadMissTimeout: ctLocalBound, FreshFromHead: true}
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	// Publishing a write to an absent chunk of a fresh-from-HEAD layer makes
	// the chunk record refuse its Commit (U/Commit), with or without the
	// candidate set; that record question is apart from what these tests
	// count, so the shadow is off for this shape.
	l.shadow = nil
	return s, l
}

// visitBound is the candidate step's allowance for a cut with changed chunks
// at n chunks: the changed chunks plus one summary word per 4,096 chunks,
// and a small constant.
func visitBound(changed, n int) int64 { return int64(changed + n/4096 + 16) }

// An idle cut's candidate step does work flat in S: at the 1 TiB shape it
// visits no more chunk indices than at 4,096 chunks (counted, not timed).
func TestIdleCutCandidateWorkIsFlatInS(t *testing.T) {
	for _, n := range []int{4096, 262144} {
		t.Run(fmt.Sprintf("chunks-%d", n), func(t *testing.T) {
			s, l := freshShape(t, n)
			if _, err := s.Write(0, make([]byte, 512)); err != nil {
				t.Fatal(err)
			}
			if _, err := l.Cut(ctTimeout(t)); err != nil {
				t.Fatal(err)
			}
			r, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			if got, max := r.Stats.CandidateVisits, visitBound(0, n); got > max {
				t.Fatalf("an idle cut over %d chunks visited %d chunk indices in its candidate step, want <= %d", n, got, max)
			}
		})
	}
}

// A cut with one changed chunk at the 1 TiB shape scans no chunk map: its
// candidate step visits the changed chunk and the summary words only.
func TestOneChangedChunkCutVisitsNoFullScan(t *testing.T) {
	const n = 262144
	s, l := freshShape(t, n)
	if _, err := s.Write(0, make([]byte, 512)); err != nil {
		t.Fatal(err)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(7*1, []byte(fmt.Sprintf("%-512s", "changed"))); err != nil {
		t.Fatal(err)
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if got, max := r.Stats.CandidateVisits, visitBound(1, n); got > max {
		t.Fatalf("a one-chunk cut over %d chunks visited %d chunk indices, want <= %d", n, got, max)
	}
}

// The cut syncs the store before its barrier, outside the guest pause, so
// the pause's own sync has only what came after; the pre-sync's time is
// reported apart from the pause.
func TestCutSyncsBeforeItsBarrier(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	l := mustAttach(t, s, f, ctConfig(1)).(*chunkLayerImpl)
	w := newWriteLog()
	for lba := uint32(0); lba < ctNumBlocks; lba++ {
		w.write(t, s, lba, byte(lba+1))
	}
	before := s.syncs.Load()
	var atLock uint64
	l.testBeforeBarrierLockHook = func() { atLock = s.syncs.Load() }
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if after := s.syncs.Load(); after <= atLock {
		t.Fatalf("the counter missed the pause's own sync (%d then %d): the measure is wrong", atLock, after)
	}
	if atLock <= before {
		t.Fatalf("no store sync between the cut's start and its barrier (sync count %d then %d): the pause syncs the whole fill", before, atLock)
	}
}

// A cut whose commit outcome is unknown (and did not land) loses no chunk:
// its captured chunks, and a write made after it, are all published by the
// next cut, and no other chunk changes.
func TestUnknownCommitOutcomeLosesNoChunk(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	l := mustAttach(t, s, f, ctConfig(1)).(*chunkLayerImpl)
	w := newWriteLog()
	for lba := uint32(0); lba < ctNumBlocks; lba++ {
		w.write(t, s, lba, byte(lba+1))
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	base := f.imageOf(t, f.stats().head) // the remote's full image, any format
	w.write(t, s, 0*ctChunkBlocks, 0xa0) // chunk 0
	w.write(t, s, 2*ctChunkBlocks, 0xa2) // chunk 2
	f.mu.Lock()
	f.casModes = []fakeCASMode{casUnknownNotApplied}
	f.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
		t.Fatalf("the injected cut answered %v, want its outcome unknown", err)
	}
	last5 := w.write(t, s, 5*ctChunkBlocks, 0xa5) // chunk 5, after the cut
	var err error
	var last chunkCutResult
	for i := 0; i < 3; i++ { // the next cuts settle the unknown outcome and publish
		if last, err = l.Cut(ctTimeout(t)); err == nil && !last.Noop {
			break
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	img := f.imageOf(t, f.stats().head)
	chunkBytes := ctChunkBlocks * ctBlockSize
	for idx := 0; idx < ctNumBlocks/ctChunkBlocks; idx++ {
		at := idx * chunkBytes
		changed := !bytes.Equal(img[at:at+chunkBytes], base[at:at+chunkBytes])
		want := idx == 0 || idx == 2 || idx == 5
		if changed != want {
			t.Fatalf("chunk %d changed=%v after the unknown outcome and the next cut, want %v", idx, changed, want)
		}
	}
	// Byte for byte: the remote is exactly the written image (the baseline
	// with the three writes), not merely different in the right chunks.
	if want := w.imageAt(last5); !bytes.Equal(img, want) {
		for at := 0; at < len(want); at += ctBlockSize {
			if !bytes.Equal(img[at:at+ctBlockSize], want[at:at+ctBlockSize]) {
				t.Fatalf("the remote image differs from the written one at block %d", at/ctBlockSize)
			}
		}
	}
}

// The candidate set's OR keeps the summary, so a set ORed back is listed in
// full; each lists exactly the set bits.
func TestCandidateSetOrBackKeepsTheSummary(t *testing.T) {
	const n = 64 * 64 * 3
	taken, live := newCandidateSet(n), newCandidateSet(n)
	want := []uint64{1, 64*64 + 5, n - 1}
	for _, c := range want {
		taken.set(c)
	}
	live.set(7)
	live.or(taken)
	var got []uint64
	live.each(func(c uint64) { got = append(got, c) })
	exp := []uint64{1, 7, 64*64 + 5, n - 1}
	if fmt.Sprint(got) != fmt.Sprint(exp) || live.Len() != len(exp) {
		t.Fatalf("after OR-back the set lists %v (len %d), want %v", got, live.Len(), exp)
	}
	live.clear()
	got = nil
	live.each(func(c uint64) { got = append(got, c) })
	if len(got) != 0 || live.Len() != 0 {
		t.Fatalf("a cleared set lists %v", got)
	}
}

// localOracle records the candidate oracle's findings for this test (and
// still forwards them to the package's recorder), restoring it at cleanup.
func localOracle(t *testing.T) func() []string {
	var mu sync.Mutex
	var findings []string
	saved := candidateOracle
	candidateOracle = func(msg string) {
		mu.Lock()
		findings = append(findings, msg)
		mu.Unlock()
		if saved != nil {
			saved(msg)
		}
	}
	t.Cleanup(func() { candidateOracle = saved })
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), findings...)
	}
}

// pausedReader starts a reader (captureCandidates, the readers' path) whose
// resolve pauses after listing the fills; release lets it touch and clear,
// and join waits for it. Its cleanup is registered after the hook's and the
// caller's oracle, so on every exit the reader is released and joined
// before they are reset and the store closes. Callers run in a bounded
// child, which bounds the join.
func pausedReader(t *testing.T, l *chunkLayerImpl) (listed <-chan struct{}, release, join func()) {
	ls, rel, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var first atomic.Bool
	l.testResolveFilled = func() {
		if first.CompareAndSwap(false, true) { // only the reader pauses; a cut's own resolve runs through
			close(ls)
			<-rel
		}
	}
	t.Cleanup(func() { l.testResolveFilled = nil })
	var once sync.Once
	release = func() { once.Do(func() { close(rel) }) }
	join = func() { release(); <-done }
	t.Cleanup(join)
	go func() {
		defer close(done)
		_ = l.captureCandidates()
	}()
	return ls, release, join
}

// A reader that has listed the clean fills of a recovery's request but not
// yet touched them must not hide the request from a cut that runs in that
// window: the reader clears the request only after its touches are in the
// set, and the cut takes the request before the set, so the cut sees one or
// the other. (A reader that cleared the request first left the cut with
// neither: the full-scan oracle finds the fills missing.)
func TestAReaderMidResolveDoesNotHideARecoveryFromACut(t *testing.T) {
	if !inBoundedChild(t) {
		if err := runBoundedChild(t.Name(), boundedChildBound); err != nil {
			t.Fatal(err)
		}
		return
	}
	_, l, _ := filledFreshVolume(t)
	// A first cut consumes the once-per-layer seed (which touches every
	// UNKNOWN chunk) and empties the touched set: from here only the
	// recovery's request can make the clean fills candidates again.
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if got := l.captureCandidates(); len(got) != 0 {
		t.Fatalf("setup: %d candidates before the recovery, want none", len(got))
	}
	findings := localOracle(t)
	l.noteAllMutated() // a recovery: every clean fill must become a candidate
	listed, release, join := pausedReader(t, l)
	select {
	case <-listed:
	case <-time.After(ctLocalBound):
		t.Fatal("the reader did not reach its resolve") // the cleanup releases and joins it
	}
	_, err := l.Cut(ctTimeout(t))
	release()
	join()
	if err != nil {
		t.Fatal(err)
	}
	if f := findings(); len(f) != 0 {
		t.Fatalf("a cut during a reader's resolve missed %d candidates; first: %s", len(f), f[0])
	}
}

// A newer recovery request published while an older reader is between
// listing and clearing stays pending: the reader clears only its own
// generation (compare-and-swap), so the newer request still reaches the
// next cut. (An unconditional clear would drop it.)
func TestANewerRecoveryRequestOutlivesAnOlderReader(t *testing.T) {
	if !inBoundedChild(t) {
		if err := runBoundedChild(t.Name(), boundedChildBound); err != nil {
			t.Fatal(err)
		}
		return
	}
	_, l, _ := filledFreshVolume(t)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // consume the seed, empty the set
		t.Fatal(err)
	}
	findings := localOracle(t)
	l.noteAllMutated() // request A
	listed, _, join := pausedReader(t, l)
	select {
	case <-listed:
	case <-time.After(ctLocalBound):
		t.Fatal("the reader did not reach its resolve")
	}
	l.noteAllMutated() // request B, while A's reader holds A's generation
	b := l.touchFilled.Load()
	join() // A's reader touches and clears only its own generation
	if got := l.touchFilled.Load(); got != b {
		t.Fatalf("the newer request: pending generation %d after the older reader, want %d (still pending)", got, b)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if got := l.touchFilled.Load(); got != 0 {
		t.Fatalf("the cut left request generation %d pending", got)
	}
	if f := findings(); len(f) != 0 {
		t.Fatalf("the cut after the newer request missed %d candidates; first: %s", len(f), f[0])
	}
}

// A reader that resolves a recovery's request completely while the barrier
// is between its two takes (the request, then the touched set) must not
// hide it: the barrier takes the request first, so a reader resolving after
// that finds nothing to clear. (Taking the set first would leave the cut an
// empty set and, once the reader cleared the request, no request either.)
func TestAReaderResolvingInsideTheBarrierDoesNotHideARecovery(t *testing.T) {
	_, l, _ := filledFreshVolume(t)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // consume the seed, empty the set
		t.Fatal(err)
	}
	var mu sync.Mutex
	var findings []string
	saved := candidateOracle
	candidateOracle = func(msg string) {
		mu.Lock()
		findings = append(findings, msg)
		mu.Unlock()
		if saved != nil {
			saved(msg)
		}
	}
	t.Cleanup(func() { candidateOracle = saved })
	l.testBeforeBarrierLockHook = func() { l.noteAllMutated() } // a recovery after prepareTouched
	l.testBetweenTakes = func() { l.resolveTouchFilled(false) } // a reader, inside the barrier
	t.Cleanup(func() { l.testBeforeBarrierLockHook, l.testBetweenTakes = nil, nil })
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(findings) != 0 {
		t.Fatalf("a reader resolving inside the barrier hid %d candidates; first: %s", len(findings), findings[0])
	}
}

// The reader's listing (the set's non-empty words copied under the lock,
// their chunks listed after it) is the set's own walk, in chunk order.
func TestCandidateSetCopiedWordsListTheMembers(t *testing.T) {
	const chunks = 70000
	s := newCandidateSet(chunks)
	for _, c := range []uint64{0, 1, 63, 64, 4095, 4096, 4097, 65535, 69999} {
		s.set(c)
	}
	var want []uint64
	s.each(func(c uint64) { want = append(want, c) })
	words := s.nonEmptyWords()
	s.set(100) // a change after the copy is not in the reader's listing
	got := chunksOfWords(words)
	if len(got) != len(want) {
		t.Fatalf("listed %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("listed %v, want %v", got, want)
		}
	}
}

// A cut that took a recovery's request and then aborts (its copy window
// cannot install) reissues the request under a fresh generation, so the
// next cut still covers the clean fills it owed.
func TestACutThatAbortsAfterTakingTheRequestReissuesIt(t *testing.T) {
	_, l, _ := filledFreshVolume(t)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // consume the seed, empty the set
		t.Fatal(err)
	}
	findings := localOracle(t)
	l.testBeforeBarrierLockHook = func() { l.noteAllMutated() } // after prepareTouched: the barrier takes it
	var taken uint64
	l.testBetweenTakes = func() {
		taken = l.touchFilledSeq.Load() // the generation the barrier just took
		l.cowMu.Lock()
		l.cowTransitions++ // the copy window cannot install: the cut aborts
		l.cowMu.Unlock()
	}
	t.Cleanup(func() { l.testBeforeBarrierLockHook, l.testBetweenTakes = nil, nil })
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errCutCOWAborted) {
		t.Fatalf("a cut whose window cannot install: %v", err)
	}
	l.testBeforeBarrierLockHook, l.testBetweenTakes = nil, nil
	l.cowMu.Lock()
	l.cowTransitions--
	l.cowMu.Unlock()
	if got := l.touchFilled.Load(); got == 0 || got == taken {
		t.Fatalf("after the aborted cut the request is %d (taken %d): want a fresh pending generation", got, taken)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if f := findings(); len(f) != 0 {
		t.Fatalf("the cut after an aborted one missed %d candidates; first: %s", len(f), f[0])
	}
	if got := l.touchFilled.Load(); got != 0 {
		t.Fatalf("the next cut left request generation %d pending", got)
	}
}

// The live touched set exists once the layer attaches, before any write,
// on both store formats: a first map entry change only sets a bit (never
// allocates the bitmap under the store's lock). On v1.0 the record shadow's
// attach already seeds it; v1.1's record open does not, so it is allocated
// explicitly before the hooks are published.
func TestTheTouchedSetExistsAtAttach(t *testing.T) {
	for _, format := range []string{"v1.0", "v1.1"} {
		t.Run(format, func(t *testing.T) {
			if format == "v1.1" {
				withV11Format(t)
			} else {
				v10Only(t)
			}
			s, _ := newChunkTestStore(t)
			// attachChunkLayer itself, not mustAttach: its reconcile wait reads
			// Stats, whose candidate listing would seed the set.
			layer, err := attachChunkLayer(s, newFakeChunkRemote(), ctConfig(1))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { // bounded, as mustAttach's
				done := make(chan struct{})
				go func() { _ = layer.Close(); close(done) }()
				select {
				case <-done:
				case <-time.After(ctLocalBound):
					t.Errorf("chunk layer Close did not return within %v", ctLocalBound)
				}
			})
			l := layer.(*chunkLayerImpl)
			l.unkMu.Lock()
			allocated := l.touched != nil
			l.unkMu.Unlock()
			if !allocated {
				t.Fatal("no touched set after attach: the first write would allocate it under the store lock")
			}
		})
	}
}

// The status's DirtyChunks is the exact union of the live candidates and a
// cut's in-flight ones while its upload runs (a chunk in both counts once,
// one only in flight still counts), and the in-flight part leaves the count
// once that cut's HEAD installs.
func TestStatsCountsACutsCandidatesUntilItsHeadInstalls(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	layer := mustAttach(t, s, f, ctConfig(1))
	l := layer.(*chunkLayerImpl)
	w := newWriteLog()
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed, and an empty touched set
		t.Fatal(err)
	}
	w.write(t, s, 2*ctChunkBlocks, 0x22) // chunk 2: in flight only, once flushed
	w.write(t, s, 3*ctChunkBlocks, 0x33) // chunk 3: in flight, and written again below
	entered, release := holdPuts(t, f)
	t.Cleanup(release)
	done := startCapture(t, layer)
	waitKey(t, entered, "chunk upload")
	w.write(t, s, 3*ctChunkBlocks+1, 0x3b) // chunk 3 again: live and in flight
	w.write(t, s, 4*ctChunkBlocks, 0x44)   // chunk 4: live only
	mustSyncFlush(t, s)                    // chunk 2's write leaves the dirty map
	during := l.Stats().DirtyChunks
	release()
	if err := waitErr(t, done, "capture"); err != nil {
		t.Fatal(err)
	}
	after := l.Stats().DirtyChunks
	if during != 3 {
		t.Fatalf("during the cut's upload: %d dirty chunks, want 3 (chunk 2 in flight, 3 in both, 4 live)", during)
	}
	if after != 2 {
		t.Fatalf("after the cut's HEAD installed: %d dirty chunks, want 2 (chunks 3 and 4, written since)", after)
	}
}

// A pre-copy cut keeps its frontend drained through the candidate step, so
// every walk it makes there is pause work, charged exactly once: over the
// same drained cut with nothing to walk, k dirty chunks add 2k (the
// dirty-set visit and the judging of each), and a BASE's whole-volume pass
// over N chunks adds 2N (the pass and the judging of each). A walk charged
// before it ran, or charged twice, misses the exact delta.
func TestADrainedCutChargesItsWholeVolumeWalkToThePause(t *testing.T) {
	s, _ := newChunkTestStore(t)
	l := mustAttach(t, s, newFakeChunkRemote(), ctConfig(1)).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil { // the seed, and an empty touched set
		t.Fatal(err)
	}
	l.precopyPrepare = func(context.Context) (func(), error) { return func() {}, nil } // drained to the freeze
	t.Cleanup(func() { l.precopyPrepare = nil })
	cut := func(what string) int64 {
		t.Helper()
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return r.Stats.PauseCandidateOps
	}
	plain := cut("a drained cut with nothing to walk")
	const k = 3
	l.stMu.Lock()
	for i := uint64(0); i < k; i++ {
		l.dirty[i] = true
	}
	l.stMu.Unlock()
	if got, want := cut("k dirty chunks")-plain, int64(2*k); got != want {
		t.Fatalf("a drained cut over %d dirty chunks charged %d more pause operations, want %d", k, got, want)
	}
	l.stMu.Lock()
	l.allDirty = true // as after a BASE: every chunk is walked
	l.stMu.Unlock()
	if got, want := cut("a whole-volume pass")-plain, 2*int64(l.numChunks); got != want {
		t.Fatalf("a drained cut's whole-volume pass charged %d more pause operations, want %d (the pass and the judging, %d chunks each)", got, want, l.numChunks)
	}
	if got := cut("nothing to walk again"); got != plain {
		t.Fatalf("a drained cut with nothing to walk after them charged %d, want %d (nothing carried over)", got, plain)
	}
}
