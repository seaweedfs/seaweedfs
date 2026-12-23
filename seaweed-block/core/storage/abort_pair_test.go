package storage

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// failAfterBarrier makes the attempt's post-barrier upload fail: chunk 2 is
// written again after staging (so the barrier captures it from the WAL and
// uploads it), and Put fails from the barrier on. It returns a func that
// clears the fault and a counter of barriers taken.
func failAfterBarrier(t *testing.T, s *WALStore, f *fakeChunkRemote, l *chunkLayerImpl, w *writeLog) (clear func(), barriers *atomic.Int32) {
	t.Helper()
	barriers = new(atomic.Int32)
	armed := atomic.Bool{}
	armed.Store(true)
	l.testAfterStageHook = func(round int) {
		if round == 0 && armed.Load() {
			w.write(t, s, 9, 0x99) // chunk 2 again, after it was staged
		}
	}
	l.testAfterBarrierSyncHook = func(uint64) {
		barriers.Add(1)
		if armed.Load() {
			f.mu.Lock()
			f.failPut = errors.New("store away")
			f.mu.Unlock()
		}
	}
	return func() {
		armed.Store(false)
		f.mu.Lock()
		f.failPut = nil
		f.mu.Unlock()
	}, barriers
}

func opsFrom(f *fakeChunkRemote, from int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.ops[from:]...)
}

func opCount(f *fakeChunkRemote) int { f.mu.Lock(); defer f.mu.Unlock(); return len(f.ops) }

func indexOfPrefix(ops []string, prefix string) int {
	for i, op := range ops {
		if strings.HasPrefix(op, prefix) {
			return i
		}
	}
	return -1
}

// A failed attempt ends in the abort; the next cut opens a new session under
// the next generation (abort, then begin) and uploads everything again: no
// staged entry crosses an abort (the chunks the failed attempt staged are
// recaptured and put again), and the committed image reads right.
func TestAbortPair_AFailedAttemptAbortsAndTheNextUploadsEverythingAgain(t *testing.T) {
	s, f, l, w := precopyLayer(t, 2, 3) // 3 candidates, staged before the barrier
	clear, _ := failAfterBarrier(t, s, f, l, w)
	start := opCount(f)
	if _, err := l.Cut(failingCtx(t)); err == nil {
		t.Fatal("the first attempt committed; want its post-barrier upload to fail")
	}
	clear()
	failed := opsFrom(f, start)
	b := indexOfPrefix(failed, "begin:s")
	if b < 0 {
		t.Fatalf("the failed attempt's ops %v began no session", failed)
	}
	session := strings.TrimPrefix(failed[b], "begin:")
	mark, putsBefore := opCount(f), putCount(f)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	ops := opsFrom(f, start)
	abort := indexOfPrefix(ops, "abort:"+session)
	next := -1
	if abort >= 0 {
		if i := indexOfPrefix(ops[abort:], "begin:s"); i >= 0 {
			next = abort + i
		}
	}
	retry := opsFrom(f, mark)
	if abort < 0 || next < 0 || indexOfPrefix(retry, "begin:replay") >= 0 && indexOfPrefix(retry, "begin:replay") < indexOfPrefix(retry, "begin:s") {
		t.Fatalf("ops %v; want abort:%s, then a new begin, and no replay of the failed attempt's session", ops, session)
	}
	if puts := putCount(f) - putsBefore; puts < 3 {
		t.Fatalf("the next cut put %d chunks; want all 3 again (nothing reused across the abort)", puts)
	}
	assertEveryHeadIsPrefixImage(t, f, w)
	assertNoSessionOpen(t, f)
}

// Stage chunk i, write i again, barrier, commit: the store's committed
// image has the NEW bytes for i, and the object the committed root names
// for i has the hash of the new bytes.
func TestAbortPair_AChunkWrittenAgainAfterStagingCommitsItsNewBytes(t *testing.T) {
	s, f, l, w := precopyLayer(t, 2, 3)
	l.testAfterStageHook = func(round int) {
		if round == 0 {
			w.write(t, s, 9, 0x5a) // chunk 2, already staged
		}
	}
	r, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	img := f.imageOf(t, r.Head)
	if got, want := img[9*ctBlockSize], byte(0x5a); got != want {
		t.Fatalf("block 9 in the committed image: %#x; want the new bytes %#x", got, want)
	}
	assertEveryHeadIsPrefixImage(t, f, w) // every chunk's object hashes to its committed bytes
}

// 'Nothing dirty' means nothing written since the last COMMITTED barrier:
// write, a cut fails and aborts, no further write, the next timer cut takes
// a barrier, commits and clears the unprotected window; the same after a
// restart between the failure and the tick.
func TestAbortPair_NothingDirtyMeansSinceTheLastCommittedBarrier(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(map[bool]string{false: "same process", true: "after a restart"}[restart], func(t *testing.T) {
			s, path, crash := crashableStore(t)
			f, l, w := precopyLayerOn(t, s, 2, 3)
			clear, barriers := failAfterBarrier(t, s, f, l, w)
			if _, err := l.Cut(failingCtx(t)); err == nil {
				t.Fatal("the first attempt committed; want it to fail")
			}
			clear()
			if restart {
				crash() // no clean stop: the restart settles what the failure left
				s2, _ := reopen(t, path)
				l = mustAttach(t, s2, f, ctConfig(1)).(*chunkLayerImpl)
				l.testAfterBarrierSyncHook = func(uint64) { barriers.Add(1) }
			}
			before, seq := barriers.Load(), l.Stats().CutSeq
			if _, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonPeriodic)); err != nil {
				t.Fatal(err)
			}
			st := l.Stats()
			if barriers.Load() == before || st.CutSeq != seq+1 || st.UnprotectedBytes != 0 || st.UnprotectedSinceNs == 0 {
				t.Fatalf("timer cut after a failed attempt: barriers %d->%d, cut seq %d->%d, unprotected %d bytes since %d; want a barrier and a commit that clears the window",
					before, barriers.Load(), seq, st.CutSeq, st.UnprotectedBytes, st.UnprotectedSinceNs)
			}
			assertEveryHeadIsPrefixImage(t, f, w)
		})
	}
}

// The idle timer cut: nothing written since the last committed barrier
// (H == P) and nothing pending: it takes no barrier and writes nothing (no
// begin, no upload, no record write). An explicit cut is not idle-skipped
// (it is the holder's authority read) and leaves no session open.
func TestAbortPair_TheIdleTimerCutTakesNoBarrierAndWritesNothing(t *testing.T) {
	s, f, l, w := precopyLayer(t, 0, 0)
	w.write(t, s, 1, 0x11)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	var barriers atomic.Int32
	l.testAfterBarrierSyncHook = func(uint64) { barriers.Add(1) }
	mark := opCount(f)
	r, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonPeriodic))
	if err != nil || !r.Noop {
		t.Fatalf("idle timer cut: %+v, %v; want a no-op", r, err)
	}
	for _, op := range opsFrom(f, mark) {
		if strings.HasPrefix(op, "begin") || strings.HasPrefix(op, "put") || strings.HasPrefix(op, "cas") {
			t.Fatalf("the idle timer cut wrote %v; want nothing", opsFrom(f, mark))
		}
	}
	if n := barriers.Load(); n != 0 {
		t.Fatalf("the idle timer cut took %d barriers; want none", n)
	}
	if _, err := l.Cut(ctTimeout(t)); err != nil { // a command cut still runs (and is a no-op)
		t.Fatal(err)
	}
	if barriers.Load() == 0 || f.openSession() != "" {
		t.Fatalf("an explicit cut: barriers %d, session %q open; want it run and its session ended", barriers.Load(), f.openSession())
	}
}

// The staging yield gives the slot only if another staging round is needed:
// two quiet volumes sharing one slot, each with a waiter on every turn (the
// budget always asks to yield), both advance P with no new writes, without
// anything reused across an abort.
func TestAbortPair_QuietVolumesUnderAlwaysYieldBothAdvance(t *testing.T) {
	type vol struct {
		f *fakeChunkRemote
		l *chunkLayerImpl
		w *writeLog
	}
	var vols []vol
	for i := 0; i < 2; i++ {
		_, f, l, w := precopyLayer(t, 2, 6)
		l.cfg.Budget = &testCutBudget{yield: true}
		vols = append(vols, vol{f, l, w})
	}
	done := make([]bool, len(vols))
	for turn := 0; turn < 8 && !(done[0] && done[1]); turn++ {
		for i, v := range vols {
			if done[i] {
				continue
			}
			_, err := v.l.Cut(context.Background())
			switch {
			case err == nil:
				done[i] = true
			case errors.Is(err, ErrCutYielded):
			default:
				t.Fatalf("volume %d turn %d: %v", i, turn, err)
			}
		}
	}
	for i, v := range vols {
		if !done[i] || v.l.Stats().UnprotectedBytes != 0 {
			t.Fatalf("volume %d did not advance P under a waiter on every turn (unprotected %d bytes)", i, v.l.Stats().UnprotectedBytes)
		}
		assertEveryHeadIsPrefixImage(t, v.f, v.w)
	}
}

func putCount(f *fakeChunkRemote) int { f.mu.Lock(); defer f.mu.Unlock(); return f.putCalls }

// failingCtx bounds an attempt that is meant to fail (its upload retries
// until the context ends).
func failingCtx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return c
}

// precopyLayerOn is precopyLayer on a given store.
func precopyLayerOn(t *testing.T, s *WALStore, bound, n int) (*fakeChunkRemote, *chunkLayerImpl, *writeLog) {
	t.Helper()
	f := newFakeChunkRemote()
	cfg := ctConfig(1)
	cfg.FreshFromHead = true
	cfg.BarrierBound = bound
	cfg.COWSpillLimit = 2 * int64(bound) * ctChunkBytes
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	w := newWriteLog()
	for c := 0; c < n; c++ {
		w.write(t, s, uint32(c*ctChunkBlocks+1), byte(0x10+c))
	}
	return f, l, w
}

func abortCount(f *fakeChunkRemote) int { f.mu.Lock(); defer f.mu.Unlock(); return f.aborts }

// lazyAbortRemote ends a session the way the layout remote does: Abort only
// marks it owed; the record write happens at the next root read (or begin).
type lazyAbortRemote struct {
	*fakeChunkRemote
	owed, failRoot atomic.Bool
}

func (r *lazyAbortRemote) Abort() { r.owed.Store(true) }

func (r *lazyAbortRemote) Begin(ctx context.Context) (string, error) {
	if r.owed.Swap(false) {
		r.fakeChunkRemote.Abort()
	}
	return r.fakeChunkRemote.Begin(ctx)
}

func (r *lazyAbortRemote) GetHeadRoot(ctx context.Context) (ChunkHead, error) {
	if r.failRoot.Load() {
		return ChunkHead{}, errors.New("record store away")
	}
	if r.owed.Swap(false) {
		r.fakeChunkRemote.Abort()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return ChunkHead{Gen: r.head.Gen, Epoch: r.head.Epoch, Holder: r.head.Holder}, nil
}

// A no-op found only by the compare (every chunk marked, as after a BASE
// install, with nothing written since the last committed barrier: the cut
// begins, compares and finds nothing to change) answers success only once
// its session is ended on the record; when that end cannot be confirmed the
// cut is an error, the end stays owed, and the next cut ends it and succeeds.
func TestAbortPair_ANoOpFoundByTheCompareEndsItsSessionBeforeItAnswers(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	r := &lazyAbortRemote{fakeChunkRemote: f}
	cfg := ctConfig(1)
	cfg.FreshFromHead = true
	l := mustAttach(t, s, r, cfg).(*chunkLayerImpl)
	defer l.Close()
	w := newWriteLog()
	w.write(t, s, 1, 0x51)
	if _, err := l.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	// Marking every chunk by hand is outside the record's model of a
	// mutation: the record shadow is off for this layer, as in the other
	// tests that set the engine's marks directly.
	l.shadow = nil
	markAll := func() { // as a BASE install does: every chunk is compared
		l.stMu.Lock()
		l.allDirty = true
		l.stMu.Unlock()
	}
	markAll()
	r.failRoot.Store(true)
	mark := opCount(f)
	if res, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonCommand)); err == nil {
		t.Fatalf("a no-op whose session end is unconfirmed answered success (noop=%v, ops %v); want an error", res.Noop, opsFrom(f, mark))
	}
	if !r.owed.Load() {
		t.Fatal("the unconfirmed end is no longer owed")
	}
	r.failRoot.Store(false)
	for i, what := range []string{"the cut after the unconfirmed end", "a second compare"} {
		if i > 0 {
			markAll()
		}
		mark = opCount(f)
		res, err := l.Cut(WithCutReason(ctTimeout(t), CutReasonCommand))
		if err != nil || !res.Noop {
			t.Fatalf("%s: noop=%v err=%v; want a no-op success", what, res.Noop, err)
		}
		// The record, not the flag: the cut's exit marks an end owed again
		// with nothing open (the next begin reads and writes nothing).
		ops := opsFrom(f, mark)
		b := indexOfPrefix(ops, "begin:")
		if sess := f.openSession(); sess != "" || b < 0 || indexOfPrefix(ops, "abort:"+strings.TrimPrefix(ops[b], "begin:")) < b {
			t.Fatalf("%s answered with session %q open on the record (ops %v); want it begun and ended", what, sess, ops)
		}
	}
}
