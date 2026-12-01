package durable

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// slotYieldingLayer admits each cut through the budget (consuming its ticket);
// its first two attempts yield their slot, every later one succeeds. It
// reports nothing staged, so nothing but the yield rule can excuse a backoff.
type slotYieldingLayer struct {
	storage.ChunkLayer // unused methods panic
	budget             storage.Budget
	cuts               atomic.Int32
	mu                 sync.Mutex
	at                 []time.Time
}

func (l *slotYieldingLayer) Fenced() bool                   { return false }
func (l *slotYieldingLayer) Stats() storage.ChunkLayerStats { return storage.ChunkLayerStats{} }
func (l *slotYieldingLayer) Cut(ctx context.Context) (storage.ChunkCutResult, error) {
	l.mu.Lock()
	l.at = append(l.at, time.Now())
	l.mu.Unlock()
	n := l.cuts.Add(1)
	id, err := l.budget.Admit(ctx, 1, nil)
	if err != nil {
		return storage.ChunkCutResult{}, err
	}
	l.budget.Release(id)
	if n <= 2 {
		return storage.ChunkCutResult{}, storage.ErrCutYielded
	}
	return storage.ChunkCutResult{}, nil
}

// A yielded attempt is not a failure: no backoff, it tries again at the next
// poll (on a ticket at the back, as any admitted attempt that did not
// succeed), and status counts it apart.
func TestChunkLoop_AYieldIsRetriedAtOnceAndCountedApart(t *testing.T) {
	b := newRecordingBudget(t)
	layer := &slotYieldingLayer{budget: b}
	wait := &cutWaitSlot{}
	p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: time.Millisecond, ChunkBudget: b}}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go p.chunkLoop(ctx, "v1", layer, done, wait, nil)
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("the cut loop did not end within 5 s of its cancel")
		}
	})
	for deadline := time.Now().Add(5 * time.Second); layer.cuts.Load() < 3; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the loop made %d attempts in 5 s, want 3", layer.cuts.Load())
		}
	}
	layer.mu.Lock()
	at := append([]time.Time(nil), layer.at...)
	layer.mu.Unlock()
	for i := 1; i < 3; i++ {
		if gap := at[i].Sub(at[i-1]); gap >= 500*time.Millisecond {
			t.Fatalf("attempt %d came %s after a yield: a yield was backed off as a failure", i+1, gap.Round(time.Millisecond))
		}
	}
	if got := wait.status(0).CutYields; got != 2 {
		t.Fatalf("status counts %d yields, want 2", got)
	}
}
