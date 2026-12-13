package replication

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// A burst larger than a small queue, to a peer whose worker keeps making
// progress, waits for slots instead of invalidating the peer: every write is
// queued and shipped, and the peer is not invalidated.
func TestPeerQueueBurstWaitsForAProgressingPeer(t *testing.T) {
	var shipped atomic.Int32
	var invalidated atomic.Value
	q := newPeerWorkQueueWithOps("r2", 2, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			time.Sleep(20 * time.Millisecond) // slow, but progressing
			shipped.Add(1)
			return true, nil
		},
		invalidate: func(reason string) { invalidated.Store(reason) },
	})
	defer q.closeAndWait()
	const n = 10
	results := make(chan peerWorkResult, n)
	for i := 1; i <= n; i++ {
		if _, err := q.enqueueWrite(LocalWrite{LBA: uint32(i), LSN: uint64(i)}, results); err != nil {
			t.Fatalf("write %d of a burst of %d to a depth-2 queue: %v; want it queued once a slot frees", i, n, err)
		}
	}
	for i := 0; i < n; i++ {
		select {
		case r := <-results:
			if r.err != nil {
				t.Fatalf("a queued write failed: %v", r.err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("only %d of %d writes completed", i, n)
		}
	}
	if r, _ := invalidated.Load().(string); r != "" {
		t.Fatalf("the progressing peer was invalidated: %s", r)
	}
	if got := shipped.Load(); got != n {
		t.Fatalf("shipped %d writes; want %d", got, n)
	}
}

// A peer whose worker makes no progress is still invalidated: an enqueue to
// its full queue fails with ErrPeerQueueSaturated (after the no-progress
// window, at most) and the peer is invalidated.
func TestPeerQueueNoProgressPeerIsStillInvalidated(t *testing.T) {
	if testing.Short() {
		t.Skip("waits up to the no-progress window")
	}
	var invalidated atomic.Value
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			<-ctx.Done() // stuck until the queue closes
			return false, ctx.Err()
		},
		invalidate: func(reason string) { invalidated.Store(reason) },
	})
	defer q.closeAndWait()
	results := make(chan peerWorkResult, 3)
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 3 && err == nil; i++ { // the worker takes 1, the buffer holds 2, 3 finds it full
			_, err = q.enqueueWrite(LocalWrite{LBA: uint32(i), LSN: uint64(i)}, results)
		}
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the enqueue to a stuck peer's full queue never returned")
	}
	if !errors.Is(err, ErrPeerQueueSaturated) {
		t.Fatalf("enqueue to a stuck peer's full queue: %v; want ErrPeerQueueSaturated", err)
	}
	if r, _ := invalidated.Load().(string); r == "" {
		t.Fatal("the stuck peer was not invalidated")
	}
}

// An enqueue waiting on a full queue when the queue closes returns the closed
// error; nothing is sent on a closed channel and every queued job completes.
func TestPeerQueueCloseDuringABlockedEnqueue(t *testing.T) {
	gate, shipping := make(chan struct{}), make(chan struct{}, 4)
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			shipping <- struct{}{}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: func(string) {},
	})
	results := make(chan peerWorkResult, 3)
	if _, err := q.enqueueWrite(LocalWrite{LBA: 1, LSN: 1}, results); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	select { // the worker holds write 1
	case <-shipping:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never took write 1")
	}
	if _, err := q.enqueueWrite(LocalWrite{LBA: 2, LSN: 2}, results); err != nil { // fills the buffer
		t.Fatalf("write 2: %v", err)
	}
	var wg sync.WaitGroup
	var blockedErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, blockedErr = q.enqueueWrite(LocalWrite{LBA: 3, LSN: 3}, results) // the queue is full: waits
	}()
	time.Sleep(100 * time.Millisecond) // the third enqueue is waiting
	q.closeAndWait()
	wg.Wait()
	if !errors.Is(blockedErr, ErrPeerQueueClosed) {
		t.Fatalf("an enqueue waiting when the queue closed returned %v; want ErrPeerQueueClosed", blockedErr)
	}
	for i := 0; i < 2; i++ {
		select {
		case r := <-results:
			if r.err == nil {
				t.Fatalf("a job completed without error after the close: %+v", r)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("only %d of the 2 queued jobs completed after the close", i)
		}
	}
	close(gate)
}
