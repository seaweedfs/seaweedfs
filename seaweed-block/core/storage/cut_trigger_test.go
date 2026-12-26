package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// triggerLayer is a fresh copy seeded at P = 10 over a remote whose HEAD is
// at 10, attached with one block per chunk.
func triggerLayer(t *testing.T) (*WALStore, *chunkLayerImpl) {
	t.Helper()
	s, l, _ := triggerLayerRemote(t)
	return s, l
}

func triggerLayerRemote(t *testing.T) (*WALStore, *chunkLayerImpl, *fakeChunkRemote) {
	t.Helper()
	f := newFakeChunkRemote()
	f.mu.Lock()
	f.installLocked(chunkHead{Epoch: 1, Holder: "seed", RemoteLSN: 10, Chunks: map[uint64]chunkRef{}})
	f.mu.Unlock()
	s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "vol.bin"), 64, 4096, WALStoreOptions{ChunkBlocks: 1})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s) })
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := chunkLayerConfig{ChunkBlocks: 1, Epoch: 2, Holder: "me", Bitmap: newFakeBitmap(), ReadMissTimeout: ctLocalBound, FreshFromHead: true}
	return s, mustAttach(t, s, f, cfg).(*chunkLayerImpl), f
}

// Test 2b: a fresh copy seeded at P: the first guest write gives distance 1
// (H = P + 1), and the status's unprotected bytes are one block.
func TestCutTrigger_AFreshCopySeededAtPHasDistanceOneAfterItsFirstWrite(t *testing.T) {
	s, l := triggerLayer(t)
	if h, p := l.HeadLSN(), l.RemoteLSN(); h != 10 || p != 10 {
		t.Fatalf("seeded copy: H %d, P %d; want both 10", h, p)
	}
	if _, err := s.Write(3, bytes.Repeat([]byte{1}, 4096)); err != nil {
		t.Fatal(err)
	}
	if h, p := l.HeadLSN(), l.RemoteLSN(); h != 11 || p != 10 {
		t.Fatalf("after the first write: H %d, P %d; want 11 and 10", h, p)
	}
	if st := l.Stats(); st.UnprotectedBytes != 4096 || st.WrittenBytesTotal != 4096 || st.UnprotectedSinceNs != 0 {
		t.Fatalf("status: unprotected %d, written %d, since %d; want 4096, 4096, 0 (unknown: no completed cut)", st.UnprotectedBytes, st.WrittenBytesTotal, st.UnprotectedSinceNs)
	}
}

// Test 6: an aborted cut is counted under its cause, classified from its
// error by the one classifier; a spill write error counts as other.
func TestCutTrigger_AbortCausesAreClassifiedFromTheError(t *testing.T) {
	for _, c := range []struct {
		err          error
		cause, class string
		save         bool
	}{
		{errors.Join(errCutCOWAborted, errCutCOWCapacity), "cow_capacity", "save_budget", true},
		{errors.Join(errCutCOWAborted, errCutNoRoom), "no_room_to_cut", "save_budget", true},
		{errors.Join(errCutCOWAborted, errCutFreeUnreadable), "free_space_unreadable", "save_budget", true},
		{errors.Join(errCutCOWAborted, errCutSaverCapacity), "saver_capacity", "saver_slot", true},
		{errors.Join(errCutCOWAborted, errCutBudgetRevoked), "budget_revoked", "budget_revoked", true},
		{errors.Join(errCutCOWAborted, errCutUpload), "upload", "other", false},
		{errors.Join(errCutCOWAborted, fmt.Errorf("short COW side write: 1/4096")), "other", "other", false},
		{errors.Join(errCutCOWAborted, fmt.Errorf("%w: %w", errCutUpload, context.Canceled), errCutBudgetRevoked), "budget_revoked", "budget_revoked", true},
		{context.DeadlineExceeded, "", "", false},
	} {
		if got := CutAbortCause(c.err); got != c.cause {
			t.Fatalf("%v: cause %q; want %q", c.err, got, c.cause)
		}
		if got := CutAbortClass(CutAbortCause(c.err)); got != c.class {
			t.Fatalf("%v: class %q; want %q", c.err, got, c.class)
		}
		if got := CutHasSaveCause(c.err); got != c.save {
			t.Fatalf("%v: save cause %t; want %t", c.err, got, c.save)
		}
	}
	l := &chunkLayerImpl{blockSize: 4096, chunkBlocks: 16}
	l.noteCutWorkLocked(0, 0, time.Now(), errors.Join(errCutCOWAborted, fmt.Errorf("short COW side write")), false)
	l.noteCutWorkLocked(0, 0, time.Now(), errors.Join(errCutCOWAborted, errCutBudgetRevoked), false)
	if c := l.stats.CutsAbortedByClass; c["other"] != 1 || c["budget_revoked"] != 1 || len(c) != 2 {
		t.Fatalf("aborted by class %v; want other 1, budget_revoked 1", c)
	}
}

// Test 9: the aborted totals count the logical payload the attempt uploaded
// (a PUT that succeeded before the abort included: the work counter, not
// UploadedBytes) and the chunks its window saved; a completed attempt adds
// to the uploaded total only.
func TestCutTrigger_AbortedTotalsCountWorkBeforeTheAbort(t *testing.T) {
	l := &chunkLayerImpl{blockSize: 4096, chunkBlocks: 16}
	const chunk = 4096 * 16
	l.noteCutWorkLocked(3, 2, time.Now(), errors.Join(errCutCOWAborted, errCutCOWCapacity), false)
	if l.stats.AbortedUploadedBytes != 3*chunk || l.stats.AbortedSavedBytes != 2*chunk || l.stats.UploadedBytesTotal != 3*chunk {
		t.Fatalf("after an abort: uploaded %d saved %d total %d; want %d %d %d", l.stats.AbortedUploadedBytes, l.stats.AbortedSavedBytes, l.stats.UploadedBytesTotal, 3*chunk, 2*chunk, 3*chunk)
	}
	start := time.Now()
	l.noteCutWorkLocked(5, 9, start, nil, true)
	if l.stats.AbortedUploadedBytes != 3*chunk || l.stats.AbortedSavedBytes != 2*chunk || l.stats.UploadedBytesTotal != 8*chunk || !l.unprotectedSince.Equal(start) {
		t.Fatalf("after a completed cut: %+v since %v", l.stats, l.unprotectedSince)
	}
}

// Test 9b: cuts started by reason count a level and a periodic cut apart
// (an untagged one is a command), and uploaded-per-written moves with them.
func TestCutTrigger_CutsStartedByReasonAndUploadedPerWritten(t *testing.T) {
	s, l := triggerLayer(t)
	write := func(lba uint32, b byte) {
		t.Helper()
		if _, err := s.Write(lba, bytes.Repeat([]byte{b}, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	ctx := context.Background()
	write(1, 1)
	if _, err := l.Cut(WithCutReason(ctx, CutReasonLevel)); err != nil {
		t.Fatal(err)
	}
	first := l.Stats()
	write(2, 2)
	write(3, 3)
	if _, err := l.Cut(WithCutReason(ctx, CutReasonPeriodic)); err != nil {
		t.Fatal(err)
	}
	write(4, 4)
	if _, err := l.Cut(ctx); err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	if c := st.CutsStarted; c[CutReasonLevel] != 1 || c[CutReasonPeriodic] != 1 || c[CutReasonCommand] != 1 {
		t.Fatalf("cuts started by reason %v; want level 1, periodic 1, command 1", c)
	}
	if first.UploadedPerWritten <= 0 || st.UploadedBytesTotal <= first.UploadedBytesTotal || st.WrittenBytesTotal != 4*4096 {
		t.Fatalf("uploaded per written %v -> %v (uploaded %d -> %d, written %d); want it to move with the cuts", first.UploadedPerWritten, st.UploadedPerWritten, first.UploadedBytesTotal, st.UploadedBytesTotal, st.WrittenBytesTotal)
	}
	if st.UnprotectedBytes != 0 || st.UnprotectedSinceNs == 0 {
		t.Fatalf("after the last cut: unprotected %d, since %d; want 0 and known", st.UnprotectedBytes, st.UnprotectedSinceNs)
	}
}

// A cut's content is fixed at its BARRIER, not at its trigger: a write
// between the trigger (the cut's start) and the barrier is inside the cut,
// and UnprotectedSince is the barrier's time. An aborted cut protects
// nothing: UnprotectedSince stays the last committed cut's barrier.
func TestCutTrigger_UnprotectedSinceIsTheCommittedCutsBarrier(t *testing.T) {
	s, l, f := triggerLayerRemote(t)
	blk := func(b byte) []byte { return bytes.Repeat([]byte{b}, 4096) }
	if _, err := s.Write(1, blk(1)); err != nil {
		t.Fatal(err)
	}
	var inTheWindow uint64
	var t1, wrote, t2 time.Time
	l.testAfterAdmitHook = func() { // after the trigger, before the barrier
		wrote = time.Now()
		lsn, err := s.Write(2, blk(2))
		if err != nil {
			t.Errorf("write between trigger and barrier: %v", err)
			return
		}
		inTheWindow = lsn
	}
	l.testAfterBarrierSyncHook = func(uint64) { t2 = time.Now() }
	t1 = time.Now()
	res, err := l.Cut(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	st := l.Stats()
	since := time.Unix(0, st.UnprotectedSinceNs)
	if res.H < inTheWindow || l.RemoteLSN() < inTheWindow {
		t.Fatalf("the write at LSN %d between trigger and barrier is not inside the cut (H %d, P %d)", inTheWindow, res.H, l.RemoteLSN())
	}
	if !since.After(wrote) || since.After(t2) || !since.After(t1) {
		t.Fatalf("UnprotectedSince %v; want the barrier: after the trigger %v and the write %v, at or before the post-barrier hook %v", since, t1, wrote, t2)
	}
	if st.UnprotectedBytes != 0 {
		t.Fatalf("unprotected %d after the commit; want 0", st.UnprotectedBytes)
	}
	// The same, aborted after its barrier: UnprotectedSince is unmoved.
	l.testAfterAdmitHook = func() {
		if _, err := s.Write(3, blk(3)); err != nil {
			t.Errorf("write: %v", err)
		}
	}
	l.testAfterBarrierSyncHook = func(uint64) {
		f.mu.Lock()
		f.failPut = errors.New("test: the store refuses every upload")
		f.mu.Unlock()
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if _, err := l.Cut(ctx); err == nil {
		t.Fatal("the cut with every upload refused committed")
	}
	if got := l.Stats(); got.UnprotectedSinceNs != st.UnprotectedSinceNs || got.UnprotectedBytes != 4096 {
		t.Fatalf("after the aborted cut: since %d (was %d), unprotected %d; want unmoved and one block", got.UnprotectedSinceNs, st.UnprotectedSinceNs, got.UnprotectedBytes)
	}
}
