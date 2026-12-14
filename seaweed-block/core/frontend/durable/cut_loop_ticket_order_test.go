package durable

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/hostlimit"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// recordingBudget is a real limiter that records each ticket's due time, and
// can fail ticket creation.
type recordingBudget struct {
	*hostlimit.Limiter
	mu   sync.Mutex
	dues []int64
	fail error
}

func (b *recordingBudget) TakeTicket(due int64) (*hostlimit.Ticket, error) {
	b.mu.Lock()
	fail := b.fail
	b.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	t, err := b.Limiter.TakeTicket(due)
	if err == nil {
		b.mu.Lock()
		b.dues = append(b.dues, due)
		b.mu.Unlock()
	}
	return t, err
}

func (b *recordingBudget) taken() []int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int64(nil), b.dues...)
}

// admittingLayer admits each cut through the budget (the limiter consumes
// its ticket), stages a chunk and then fails, as a cut that fails after
// staging does; admissions counts the admissions it made.
type admittingLayer struct {
	storage.ChunkLayer // unused methods panic
	budget             storage.Budget
	cuts, admissions   atomic.Int32
	staged             atomic.Uint64
}

func (l *admittingLayer) Fenced() bool { return false }
func (l *admittingLayer) Stats() storage.ChunkLayerStats {
	return storage.ChunkLayerStats{StagedChunks: l.staged.Load()}
}
func (l *admittingLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	l.cuts.Add(1)
	id, err := l.budget.Admit(ctx, 1, nil)
	if err != nil {
		return storage.ChunkCutResult{}, err
	}
	l.admissions.Add(1)
	l.budget.Release(id)
	l.staged.Add(1)
	return storage.ChunkCutResult{}, errors.New("test: the cut failed after staging")
}

// startLoop runs the cut loop and registers its end: cancel, then a bounded
// join, on every path of the test.
func startLoop(t *testing.T, p *DurableProvider, layer storage.ChunkLayer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go p.chunkLoop(ctx, "v1", layer, done, &cutWaitSlot{}, nil)
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the cut loop did not end within 5 s of its cancel")
		}
	})
}

func newRecordingBudget(t *testing.T) *recordingBudget {
	t.Helper()
	lim, err := hostlimit.New(hostlimit.DefaultConfig(t.TempDir()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(lim.Close)
	return &recordingBudget{Limiter: lim}
}

// A cut admitted on its ticket that then fails is retried on a fresh ticket
// at the back of the queue (the host's now), never again at its old due
// time, which would put it ahead of every cut that waited meanwhile.
func TestChunkLoop_AConsumedAttemptRetriesAtTheBack(t *testing.T) {
	b := newRecordingBudget(t)
	layer := &admittingLayer{budget: b}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Millisecond, ChunkBudget: b}}
	startLoop(t, p, layer)
	for deadline := time.Now().Add(5 * time.Second); len(b.taken()) < 2; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the loop took %d tickets, want a retry's second one", len(b.taken()))
		}
	}
	dues := b.taken()
	if dues[1] <= dues[0] {
		t.Fatalf("the retry's ticket is due at %d, not after its first one at %d: it re-entered at its old place", dues[1], dues[0])
	}
}

// A timer cut that cannot take a ticket does not cut un-ticketed (it would
// pass every earlier ticket): it waits and tries again at the next poll.
func TestChunkLoop_NoTicketNoCut(t *testing.T) {
	b := newRecordingBudget(t)
	b.fail = errors.New("test: the tickets directory is unavailable")
	layer := &admittingLayer{budget: b}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Millisecond, ChunkBudget: b}}
	startLoop(t, p, layer)
	time.Sleep(300 * time.Millisecond)
	if n := layer.cuts.Load(); n != 0 {
		t.Fatalf("the loop cut %d times without a ticket", n)
	}
}

// scriptLayer: its first cut is admitted (consuming the ticket) and fails
// after staging; its second is refused as a wait (not the head) and then the
// layer reconciles briefly, which drops the held ticket; every later cut is
// admitted and succeeds.
type scriptLayer struct {
	storage.ChunkLayer // unused methods panic
	budget             storage.Budget
	cuts               atomic.Int32
	staged             atomic.Uint64
	mu                 sync.Mutex
	reconcileUntil     time.Time
}

func (l *scriptLayer) Fenced() bool { return false }
func (l *scriptLayer) Stats() storage.ChunkLayerStats {
	l.mu.Lock()
	rec := time.Now().Before(l.reconcileUntil)
	l.mu.Unlock()
	return storage.ChunkLayerStats{StagedChunks: l.staged.Load(), Reconciling: rec}
}
func (l *scriptLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	switch l.cuts.Add(1) {
	case 1:
		id, err := l.budget.Admit(ctx, 1, nil)
		if err != nil {
			return storage.ChunkCutResult{}, err
		}
		l.budget.Release(id)
		l.staged.Add(1)
		return storage.ChunkCutResult{}, errors.New("test: the cut failed after staging")
	case 2:
		l.mu.Lock()
		l.reconcileUntil = time.Now().Add(300 * time.Millisecond)
		l.mu.Unlock()
		return storage.ChunkCutResult{}, fmt.Errorf("%w: budget admission: %w", storage.ErrChunkCaptureRefused, hostlimit.ErrNotHead)
	}
	id, err := l.budget.Admit(ctx, 1, nil)
	if err != nil {
		return storage.ChunkCutResult{}, err
	}
	l.budget.Release(id)
	return storage.ChunkCutResult{}, nil
}

// Once a cut was admitted and failed, every later ticket of that turn is at
// the back: a wait that keeps the ticket, then a drop (here a reconcile) and
// a new ticket, never brings back the schedule's old due time, which would
// pass every cut that queued meanwhile.
func TestChunkLoop_ARequeuedTurnStaysAtTheBackAcrossAWaitAndADrop(t *testing.T) {
	b := newRecordingBudget(t)
	layer := &scriptLayer{budget: b}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Millisecond, ChunkBudget: b}}
	startLoop(t, p, layer)
	for deadline := time.Now().Add(5 * time.Second); len(b.taken()) < 3; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the loop took %d tickets, want 3 (first, the retry's, and one after the drop)", len(b.taken()))
		}
	}
	dues := b.taken()
	if dues[1] <= dues[0] || dues[2] < dues[1] {
		t.Fatalf("ticket dues %d, %d, %d: after the first admission each new ticket must be at the back", dues[0], dues[1], dues[2])
	}
}
