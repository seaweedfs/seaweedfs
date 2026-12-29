package storage

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
)

func TestManualCutForeignHeadFenceTerminatesSettlement(t *testing.T) {
	_, f, l, _ := precopyLayer(t, 1024, 1)
	reads := 0
	f.mu.Lock()
	f.casModes = []fakeCASMode{casUnknownNotApplied}
	f.afterCAS = func(f *fakeChunkRemote) {
		f.onGetHead = func(f *fakeChunkRemote) {
			reads++
			if reads == 1 {
				f.failGet = errors.New("lost read-back")
				return
			}
			f.failGet = nil
			if reads == 2 {
				f.head.Gen++
				f.head.Epoch++
				f.head.Holder = "foreign-holder"
			}
		}
	}
	f.mu.Unlock()
	// The independent deadline bounds a broken worker whose foreign reads
	// keep renewing its window; the fixed worker must finish before it fires.
	root, stop := context.WithTimeout(ctTimeout(t), 500*time.Millisecond)
	defer stop()
	ctx, cancel := WithCutProgressWindow(root, time.Second)
	defer cancel()
	work, err := AdmitManualChunkCut(ctx, l, "foreign-fence")
	if err != nil {
		t.Fatal(err)
	}
	_, err = work(ctx)
	if !errors.Is(err, ErrChunkLayerFenced) || errors.Is(err, ErrChunkCASOutcomeUnknown) || root.Err() != nil || reads != 2 {
		t.Fatalf("fence did not terminate: err=%v root=%v reads=%d", err, root.Err(), reads)
	}
	if sequence := CutProgressSequence(ctx); sequence != 2 { // its one chunk compared, then uploaded
		t.Fatalf("foreign HEAD renewed own progress: sequence=%d, want 2 own steps", sequence)
	}
	if !l.capMu.TryLock() {
		t.Fatal("fenced worker retained capture")
	}
	l.capMu.Unlock()
}

func TestManualCutInheritedPublicationCannotReplaceItsOwnBarrier(t *testing.T) {
	s, f, l, writes := precopyLayer(t, 1024, 1)
	f.mu.Lock()
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("lost old publication read-back") }
	f.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, ErrChunkCASOutcomeUnknown) {
		t.Fatalf("prepare inherited pending proposal: %v", err)
	}
	writes.write(t, s, 2, 0x77)
	want := s.NextLSN() - 1
	barriers := 0
	var barrierSequence uint64
	ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
	defer cancel()
	l.testBeforeBarrierLockHook = func() {
		barriers++
		barrierSequence = CutProgressSequence(ctx)
	}
	f.mu.Lock()
	f.onGetHead = func(f *fakeChunkRemote) {
		// Recovery inside capture fails once; the wrapper's read then lands.
		f.onGetHead = func(f *fakeChunkRemote) { f.failGet = nil }
	}
	f.mu.Unlock()
	work, err := AdmitManualChunkCut(ctx, l, "new-cut")
	if err != nil {
		t.Fatal(err)
	}
	r, err := work(ctx)
	if err != nil || r.H != want || barriers != 1 {
		t.Fatalf("inherited proposal substituted for new cut: H=%d want=%d barriers=%d err=%v", r.H, want, barriers, err)
	}
	if barrierSequence != 1 {
		t.Fatalf("inherited settlement must complete before the own barrier: sequence=%d", barrierSequence)
	}
	assertEveryHeadIsPrefixImage(t, f, writes)
}

// Each phase completes inside W, but the own upload finishes past the original
// admission window. Only the completed inherited step can keep that cut alive.
func TestManualCutInheritedSettlementRenewsBeforeOwnWorkExceedsTheWindow(t *testing.T) {
	for _, retry := range []bool{false, true} {
		t.Run(fmt.Sprintf("retry=%t", retry), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, f, l, writes := precopyLayer(t, 1024, 1)
				f.mu.Lock()
				f.casModes = []fakeCASMode{casAppliedLost}
				f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("lost inherited read-back") }
				f.mu.Unlock()
				if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, ErrChunkCASOutcomeUnknown) {
					t.Fatal(err)
				}
				writes.write(t, s, 2, 0x77)
				reads := 0
				f.mu.Lock()
				f.onGetHead = func(f *fakeChunkRemote) {
					reads++
					if retry && reads == 1 {
						return
					}
					f.onGetHead = nil
					time.Sleep(600 * time.Millisecond)
					f.failGet = nil
				}
				gate, entered := make(chan struct{}), make(chan string, 1)
				f.putGate, f.putEntered = gate, entered
				f.mu.Unlock()
				ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
				joined := make(chan struct{})
				go func() {
					defer close(joined)
					defer close(gate)
					select {
					case <-entered:
					case <-ctx.Done():
						return
					}
					select {
					case <-time.After(600 * time.Millisecond):
					case <-ctx.Done():
					}
				}()
				defer func() {
					cancel()
					select {
					case <-joined:
					case <-time.After(5 * time.Second):
						t.Error("upload gate helper did not join")
					}
				}()
				var barrierSequence uint64
				l.testBeforeBarrierLockHook = func() { barrierSequence = CutProgressSequence(ctx) }
				work, err := AdmitManualChunkCut(ctx, l, "phased-inherited")
				if err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				result, err := work(ctx)
				if err != nil || ctx.Err() != nil || result.H != s.NextLSN()-1 || barrierSequence != 1 || time.Since(start) <= time.Second || CutProgressSequence(ctx) < 2 {
					t.Fatalf("completed inherited phase did not renew own work: H=%d err=%v cause=%v elapsed=%s barrier_sequence=%d sequence=%d", result.H, err, context.Cause(ctx), time.Since(start), barrierSequence, CutProgressSequence(ctx))
				}
			})
		})
	}
}

func TestManualCutPendingProposalsHaveDistinctInvocationTags(t *testing.T) {
	s, f, l, writes := precopyLayer(t, 1024, 1)
	f.mu.Lock()
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("lost old answer") }
	f.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, ErrChunkCASOutcomeUnknown) {
		t.Fatal(err)
	}
	l.stMu.Lock()
	inherited := l.pendingInvocation
	l.stMu.Unlock()
	if inherited == nil {
		t.Fatal("inherited proposal has no invocation tag")
	}
	writes.write(t, s, 2, 0x77)
	f.mu.Lock()
	f.failGet = nil
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("lost own answer") }
	f.mu.Unlock()
	ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
	defer cancel()
	work, err := AdmitManualChunkCut(ctx, l, "new-pending")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := work(ctx); !errors.Is(err, ErrChunkCASOutcomeUnknown) {
		t.Fatalf("own pending: %v", err)
	}
	l.stMu.Lock()
	own, pending := l.pendingInvocation, l.pending
	l.stMu.Unlock()
	if pending == nil || own == nil || own == inherited {
		t.Fatal("new pending proposal retained the inherited invocation tag")
	}
}

func TestManualCutSettlesLostPublicationWithoutUploadingAgain(t *testing.T) {
	for _, mode := range []fakeCASMode{casAppliedLost, casUnknownNotApplied} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			_, f, l, _ := precopyLayer(t, 1024, 1)
			before := f.stats()
			f.mu.Lock()
			f.casModes = []fakeCASMode{mode}
			f.afterCAS = func(f *fakeChunkRemote) {
				f.failGet = errors.New("lost read-back")
				f.onGetHead = func(f *fakeChunkRemote) {
					// Fail the capture's first read-back, then let its worker settle.
					f.onGetHead = func(f *fakeChunkRemote) { f.failGet = nil }
				}
			}
			f.mu.Unlock()
			ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
			defer cancel()
			work, err := AdmitManualChunkCut(ctx, l, "settle")
			if err != nil {
				t.Fatal(err)
			}
			r, err := work(ctx)
			if err != nil {
				t.Fatalf("lost publication was not settled: %v", err)
			}
			after := f.stats()
			if r.H == 0 || r.Head.Gen != after.head.Gen || after.puts-before.puts != 1 {
				t.Fatalf("result=%+v puts=%d", r, after.puts-before.puts)
			}
			if CutProgressSequence(ctx) < 2 {
				t.Fatalf("settlement read-back did not raise own progress: %d", CutProgressSequence(ctx))
			}
			wantCAS := 1
			if mode == casUnknownNotApplied {
				wantCAS = 2
			}
			if after.cas-before.cas != wantCAS {
				t.Fatalf("CAS calls=%d, want %d", after.cas-before.cas, wantCAS)
			}
		})
	}
}

func TestManualCutUnansweredSettlementIsUnknownNeverStalled(t *testing.T) {
	_, f, l, _ := precopyLayer(t, 1024, 1)
	f.mu.Lock()
	f.casModes = []fakeCASMode{casAppliedLost}
	f.afterCAS = func(f *fakeChunkRemote) { f.failGet = errors.New("read-back unavailable") }
	f.mu.Unlock()
	ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
	defer cancel()
	work, err := AdmitManualChunkCut(ctx, l, "unanswered")
	if err != nil {
		t.Fatal(err)
	}
	_, err = work(ctx)
	if !errors.Is(err, ErrChunkCASOutcomeUnknown) || errors.Is(err, ErrCutStalled) || ctx.Err() == nil {
		t.Fatalf("unsettled publication: %v, context=%v; want unknown only after window", err, ctx.Err())
	}
	if mapped := CutWindowError(ctx, err); errors.Is(mapped, ErrCutStalled) {
		t.Fatalf("outer worker turned uncertain publication into failure: %v", mapped)
	}
}
