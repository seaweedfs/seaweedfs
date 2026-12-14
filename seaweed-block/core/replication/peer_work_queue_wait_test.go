package replication

import (
	"context"
	"errors"
	"fmt"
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
		if _, err := q.enqueueWrite(context.Background(), LocalWrite{LBA: uint32(i), LSN: uint64(i)}, results); err != nil {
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
			_, err = q.enqueueWrite(context.Background(), LocalWrite{LBA: uint32(i), LSN: uint64(i)}, results)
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
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LBA: 1, LSN: 1}, results); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	select { // the worker holds write 1
	case <-shipping:
	case <-time.After(5 * time.Second):
		t.Fatal("the worker never took write 1")
	}
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LBA: 2, LSN: 2}, results); err != nil { // fills the buffer
		t.Fatalf("write 2: %v", err)
	}
	var wg sync.WaitGroup
	var blockedErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, blockedErr = q.enqueueWrite(context.Background(), LocalWrite{LBA: 3, LSN: 3}, results) // the queue is full: waits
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

// While the drainer waits for a slot on a full peer queue it holds no volume
// lock: UpdateReplicaSet (a same-generation replay, which takes v.mu) and a
// status read complete during the wait, and a Sync started during the wait
// completes, as does every write, once the worker frees slots.
func TestAWriteWaitingForASlotHoldsNoVolumeLock(t *testing.T) {
	addr, _ := replicaHarness(t, "slot-wait")
	v := volumeHarness(t, "slot-wait")
	target := targetFor("slow", addr, 1, 1)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{target}); err != nil {
		t.Fatal(err)
	}
	step := make(chan struct{})
	shipping := make(chan struct{}, 8)
	v.mu.Lock()
	oldQueue := v.peerQueues["slow"]
	peer := v.peers["slow"]
	v.mu.Unlock()
	oldQueue.closeAndWait()
	q := newPeerWorkQueueWithOps("slow", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			shipping <- struct{}{}
			select {
			case <-step:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		barrier:    func(ctx context.Context, target uint64) (uint64, error) { return target, nil },
		invalidate: peer.Invalidate,
	})
	v.mu.Lock()
	v.peerQueues["slow"] = q
	v.mu.Unlock()
	t.Cleanup(func() { q.closeAndWait() })

	write := func(lsn uint64) *orderedLocalWrite {
		w, err := v.enqueueLocalWrite(LocalWrite{LBA: uint32(lsn), LSN: lsn, Data: make([]byte, 4096)})
		if err != nil {
			t.Fatal(err)
		}
		return w
	}
	w1 := write(1)
	<-shipping // the worker holds write 1
	w2 := write(2)
	w3 := write(3) // the buffer holds write 2: the drainer waits for a slot
	deadline := time.Now().Add(5 * time.Second)
	for {
		v.orderMu.Lock()
		waiting := v.inflightLSN == 3
		v.orderMu.Unlock()
		if waiting && !q.hasRoom() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the drainer never reached write 3 with the queue full")
		}
		time.Sleep(5 * time.Millisecond)
	}

	within := func(name string, f func() error) {
		t.Helper()
		done := make(chan error, 1)
		go func() { done <- f() }()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("%s while a write waits for a slot: %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not complete while a write waits for a slot (a volume lock is held)", name)
		}
	}
	within("UpdateReplicaSet", func() error { return v.UpdateReplicaSet(1, []ReplicaTarget{target}) })
	within("a status read", func() error { _ = v.Stats(); _ = v.PeerStatuses(); return nil })
	syncDone := make(chan error, 1)
	go func() { syncDone <- v.Sync(context.Background(), 2) }()
	select {
	case r := <-w3.result:
		t.Fatalf("write 3 completed (%v) while its queue was full", r)
	default:
	}

	close(step) // the worker ships everything from now on
	for i, w := range []*orderedLocalWrite{w1, w2, w3} {
		select {
		case err := <-w.result:
			if err != nil {
				t.Fatalf("write %d: %v", i+1, err)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("write %d did not complete after the worker progressed", i+1)
		}
	}
	select {
	case err := <-syncDone:
		if err != nil {
			t.Fatalf("Sync started during the wait: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Sync started during the wait did not complete")
	}
}

// Two enqueues waiting on one full queue both get a slot when the worker
// frees two in a row: no waiter is left waiting, with a slot free, until its
// no-progress window. Both waiters have found the queue full and not yet
// begun to wait (held at a test hook) when the worker finishes a held job and
// dequeues a fast one and then a slow one: two slots freed back to back.
// Both waiters must then enqueue well within the window.
func TestPeerQueueTwoWaitersBothGetFreedSlots(t *testing.T) {
	gate, slow, shipping := make(chan struct{}), make(chan struct{}), make(chan struct{}, 8)
	q := newPeerWorkQueueWithOps("r2", 2, peerWorkQueueOps{
		ship: func(ctx context.Context, w LocalWrite) (bool, error) {
			shipping <- struct{}{}
			var wait chan struct{}
			switch w.LSN {
			case 1:
				wait = gate
			case 2:
				return true, nil // fast
			default:
				wait = slow
			}
			select {
			case <-wait:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: func(string) {},
	})
	defer q.closeAndWait()
	defer close(slow)
	held, release := make(chan struct{}, 2), make(chan struct{})
	var once sync.Once
	q.testBeforeSlotWait = func() {
		held <- struct{}{}
		<-release
	}
	results := make(chan peerWorkResult, 8)
	enq := func(lsn uint64) error {
		_, err := q.enqueueWrite(context.Background(), LocalWrite{LBA: uint32(lsn), LSN: lsn}, results)
		return err
	}
	if err := enq(1); err != nil {
		t.Fatal(err)
	}
	<-shipping // the worker holds write 1
	if err := enq(2); err != nil {
		t.Fatal(err)
	}
	if err := enq(3); err != nil { // the buffer (depth 2) is full
		t.Fatal(err)
	}
	waited := make(chan time.Duration, 2)
	for _, lsn := range []uint64{4, 5} {
		go func(lsn uint64) {
			start := time.Now()
			if err := enq(lsn); err != nil {
				t.Errorf("waiter %d: %v", lsn, err)
			}
			waited <- time.Since(start)
		}(lsn)
	}
	for i := 0; i < 2; i++ { // both waiters found the queue full
		<-held
	}
	close(gate) // write 1 ends; 2 and 3 are dequeued back to back
	for i := 0; i < 2; i++ {
		<-shipping // the worker shipped 2 and holds 3: two slots are free
	}
	once.Do(func() { close(release) })
	for i := 0; i < 2; i++ {
		select {
		case <-waited:
		case <-time.After(time.Second):
			t.Fatal("a waiter was still waiting 1 s after two slots were freed")
		}
	}
}

// A Sync whose caller gives up while it waits for a slot on a full peer
// queue returns the caller's error at once, and the peer is not degraded:
// the queue stays open and the peer healthy.
func TestASyncCancelledWhileWaitingForASlotLeavesThePeer(t *testing.T) {
	addr, _ := replicaHarness(t, "sync-cancel")
	v := volumeHarness(t, "sync-cancel")
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("slow", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	gate, shipping := make(chan struct{}), make(chan struct{}, 8)
	v.mu.Lock()
	oldQueue := v.peerQueues["slow"]
	peer := v.peers["slow"]
	v.mu.Unlock()
	oldQueue.closeAndWait()
	q := newPeerWorkQueueWithOps("slow", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			shipping <- struct{}{}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		barrier:    func(ctx context.Context, target uint64) (uint64, error) { return target, nil },
		invalidate: peer.Invalidate,
	})
	v.mu.Lock()
	v.peerQueues["slow"] = q
	v.mu.Unlock()
	t.Cleanup(func() { close(gate); q.closeAndWait() })
	if _, err := v.enqueueLocalWrite(LocalWrite{LBA: 1, LSN: 1, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	<-shipping // the worker holds write 1
	if _, err := v.enqueueLocalWrite(LocalWrite{LBA: 2, LSN: 2, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	if err := v.waitUntilShipped(context.Background(), 2); err != nil { // write 2 fills the queue
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- v.Sync(ctx, 2) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Sync cancelled while waiting for a slot: %v; want the caller's deadline", err)
		}
	case <-time.After(25*time.Millisecond + 200*time.Millisecond):
		t.Fatalf("Sync was still waiting for a slot %v after its caller's deadline", time.Since(start)-25*time.Millisecond)
	}
	if q.isTerminal() {
		t.Fatal("the caller's cancellation degraded the peer queue")
	}
	if s := peer.State(); s != ReplicaHealthy {
		t.Fatalf("the caller's cancellation left the peer %s; want healthy", s)
	}
}

// The no-progress window renews at each dequeue for every waiter: two
// waiters on a full depth-1 queue; at 60% of the window the worker dequeues
// once and one waiter refills the queue. The other must still be waiting
// (the queue open) at 130% of the window, and saturates only a full window
// after that dequeue.
func TestPeerQueueWindowRenewsAtADequeueForEveryWaiter(t *testing.T) {
	const window = 400 * time.Millisecond
	gate1, gate2, shipping := make(chan struct{}), make(chan struct{}), make(chan struct{}, 8)
	var invalidated atomic.Value
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, w LocalWrite) (bool, error) {
			shipping <- struct{}{}
			wait := gate2
			if w.LSN == 1 {
				wait = gate1
			}
			select {
			case <-wait:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: func(reason string) { invalidated.Store(reason) },
	})
	q.noProgress = window
	defer q.closeAndWait()
	defer close(gate2)
	results := make(chan peerWorkResult, 8)
	enq := func(lsn uint64) error {
		_, err := q.enqueueWrite(context.Background(), LocalWrite{LBA: uint32(lsn), LSN: lsn}, results)
		return err
	}
	if err := enq(1); err != nil {
		t.Fatal(err)
	}
	<-shipping                     // the worker holds write 1
	if err := enq(2); err != nil { // the buffer (depth 1) is full
		t.Fatal(err)
	}
	// The saturation's decision is timed by its own hook (its first one);
	// the last progress is bounded from below by the moment write 1 is let
	// go, before which the worker cannot take write 2 (a hook after the take
	// could run late, after the take already counted as progress).
	var saturatedAt atomic.Int64
	q.testSaturating = func() { saturatedAt.CompareAndSwap(0, time.Now().UnixNano()) }
	bothWaiting := make(chan struct{})
	var waits atomic.Int32
	q.testBeforeSlotWait = func() {
		if waits.Add(1) == 2 {
			close(bothWaiting)
		}
	}
	errs := make(chan error, 2)
	for _, lsn := range []uint64{3, 4} {
		go func(lsn uint64) { errs <- enq(lsn) }(lsn)
	}
	select { // both waiters are waiting before the slot frees
	case <-bothWaiting:
	case <-time.After(5 * time.Second):
		t.Fatal("the two waiters never both waited")
	}
	time.Sleep(window * 6 / 10)
	releasedAt := time.Now() // no progress can come before this
	close(gate1)             // write 1 ends; write 2 is dequeued (one slot); a waiter refills it
	<-shipping               // the worker holds write 2
	select {
	case err := <-errs: // the waiter that took the freed slot
		if err != nil {
			t.Fatalf("the waiter that took the freed slot: %v", err)
		}
	case <-time.After(window):
		t.Fatal("no waiter took the slot freed at 60% of the window")
	}
	select {
	case err := <-errs: // no progress since the dequeue: it saturates a window after it
		if !errors.Is(err, ErrPeerQueueSaturated) {
			t.Fatalf("the second waiter: %v; want ErrPeerQueueSaturated", err)
		}
	case <-time.After(3 * window):
		t.Fatal("the second waiter never saturated with no progress")
	}
	gap := time.Duration(saturatedAt.Load() - releasedAt.UnixNano())
	if saturatedAt.Load() == 0 || gap < window {
		r, _ := invalidated.Load().(string)
		t.Fatalf("saturated %v after write 1 was let go (the last progress came no earlier); want at least a whole window (%v): %s", gap, window, r)
	}
}

// A waiter whose caller has given up never saturates the queue, even when
// its no-progress window has also run out: it ends with the caller's error,
// and the queue stays open. (Both are ready at once on every iteration.)
func TestPeerQueueCancelledWaiterNeverSaturates(t *testing.T) {
	for iter := 0; iter < 50; iter++ {
		gate, shipping := make(chan struct{}), make(chan struct{}, 4)
		var invalidated atomic.Value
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
			invalidate: func(reason string) { invalidated.Store(reason) },
		})
		q.noProgress = time.Nanosecond                                 // the window is over as soon as the wait begins
		q.testBeforeSlotWait = func() { time.Sleep(time.Millisecond) } // ... and its timer has fired
		results := make(chan peerWorkResult, 4)
		if _, _, err := q.tryEnqueue(peerWork{kind: peerWorkWrite, write: LocalWrite{LSN: 1}, result: results}); err != nil {
			t.Fatal(err)
		}
		<-shipping // the worker took write 1 and published the dequeue
		if _, full, err := q.tryEnqueue(peerWork{kind: peerWorkWrite, write: LocalWrite{LSN: 2}, result: results}); err != nil || full {
			t.Fatalf("write 2: full=%v err=%v", full, err) // it fills the buffer
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := q.waitForSlot(ctx)
		terminal := q.isTerminal()
		if !errors.Is(err, context.Canceled) || terminal {
			r, _ := invalidated.Load().(string)
			close(gate)
			q.closeAndWait()
			t.Fatalf("iteration %d: a cancelled waiter with its window also over returned %v (queue terminal %v, invalidated %q); want context.Canceled and the queue open", iter, err, terminal, r)
		}
		close(gate)
		q.closeAndWait()
	}
}

// A dequeue the worker has made but not yet published still counts as
// progress: the worker takes a job (freeing a slot), a sender refills that
// slot, and a waiter's window runs out before the worker publishes the
// dequeue. The queue must not saturate.
func TestPeerQueueRefillBeforeTheDequeueIsPublishedIsProgress(t *testing.T) {
	gate, shipping := make(chan struct{}), make(chan struct{}, 8)
	var invalidated atomic.Value
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, w LocalWrite) (bool, error) {
			shipping <- struct{}{}
			if w.LSN != 1 {
				return true, nil
			}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: func(reason string) { invalidated.Store(reason) },
	})
	q.noProgress = 100 * time.Millisecond
	defer q.closeAndWait()
	results := make(chan peerWorkResult, 8)
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 1}, results); err != nil {
		t.Fatal(err)
	}
	<-shipping                                                                                   // the worker holds write 1
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 2}, results); err != nil { // the buffer (depth 1) is full
		t.Fatal(err)
	}
	took, publish := make(chan struct{}), make(chan struct{})
	var once, published sync.Once
	releaseWorker := func() { published.Do(func() { close(publish) }) }
	defer releaseWorker() // before the deferred close joins the worker, also when an assertion fails
	q.testAfterDequeue = func() {
		once.Do(func() {
			close(took)
			<-publish
		})
	}
	waiting, secondWait := make(chan struct{}), make(chan struct{})
	var waits atomic.Int32
	q.testBeforeSlotWait = func() {
		switch waits.Add(1) {
		case 1:
			close(waiting)
		case 2:
			close(secondWait) // its first timeout ran and left the queue open
		}
	}
	waited := make(chan error, 1)
	go func() {
		_, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 4}, results)
		waited <- err
	}()
	<-waiting   // the waiter found the queue full and waits
	close(gate) // write 1 ends; the worker takes write 2 and stops before publishing
	<-took
	if _, full, err := q.tryEnqueue(peerWork{kind: peerWorkWrite, write: LocalWrite{LSN: 3}, result: results}); err != nil || full {
		t.Fatalf("refilling the slot the worker freed: full=%v err=%v", full, err)
	}
	// Publication stays blocked until the waiter reaches its second slot wait:
	// that proves its first window ran out (before the dequeue was published)
	// without saturating the queue, which a saturating timeout never reaches.
	select {
	case <-secondWait:
	case <-time.After(5 * time.Second):
		releaseWorker()
		t.Fatalf("the waiter never reached a second slot wait (%d waits): its first window never ran out, so nothing was checked", waits.Load())
	}
	terminal := q.isTerminal()
	releaseWorker()
	if terminal {
		r, _ := invalidated.Load().(string)
		t.Fatalf("the queue saturated although the worker had taken a job (not yet published): %s", r)
	}
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("the waiter: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter never got a slot after the worker progressed")
	}
}

// A worker busy on one long job that keeps shipping (frames sent inside the
// job, reported by the progress op) is a worker that can step: a waiter on
// the full queue must not saturate it, although no job is dequeued for
// longer than the window.
func TestPeerQueueALongShippingJobIsProgress(t *testing.T) {
	const window = 150 * time.Millisecond
	var frames atomic.Uint64
	done, shipping := make(chan struct{}), make(chan struct{}, 4)
	var invalidated atomic.Value
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, w LocalWrite) (bool, error) {
			shipping <- struct{}{}
			if w.LSN != 1 {
				return true, nil
			}
			for { // one write ships a backlog frame by frame, for 3 windows
				select {
				case <-done:
					return true, nil
				case <-ctx.Done():
					return false, ctx.Err()
				case <-time.After(10 * time.Millisecond):
					frames.Add(1)
				}
			}
		},
		progress:   frames.Load,
		invalidate: func(reason string) { invalidated.Store(reason) },
	})
	q.noProgress = window
	defer q.closeAndWait()
	results := make(chan peerWorkResult, 4)
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 1}, results); err != nil {
		t.Fatal(err)
	}
	<-shipping                                                                                   // the worker is in the long job
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 2}, results); err != nil { // the buffer is full
		t.Fatal(err)
	}
	thirdWait := make(chan struct{})
	var waits atomic.Int32
	q.testBeforeSlotWait = func() {
		if waits.Add(1) == 3 {
			close(thirdWait) // two windows ran out with the job still shipping
		}
	}
	waited := make(chan error, 1)
	go func() {
		_, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 3}, results)
		waited <- err
	}()
	// The job keeps shipping until the waiter reaches its third slot wait: two
	// of its windows ran out with no job dequeued and neither saturated the
	// queue (a saturating timeout never waits again).
	select {
	case <-thirdWait:
	case <-time.After(5 * time.Second):
	}
	terminal := q.isTerminal()
	close(done)
	if terminal || waits.Load() < 3 {
		r, _ := invalidated.Load().(string)
		t.Fatalf("a worker shipping one long job (%d frames) was saturated or the waiter stopped waiting (%d waits): %s", frames.Load(), waits.Load(), r)
	}
	select {
	case err := <-waited:
		if err != nil {
			t.Fatalf("the waiter: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter never got a slot after the long job ended")
	}
}

// Saturation is one step for the volume: a saturated queue is never
// replaced (and so never takes steady writes again) while its peer still
// counts as healthy. The test holds saturation between its first state
// change and its second while a Sync runs: the Sync must not replace the
// saturated queue.
func TestASaturatedQueueIsNotReplacedBeforeItsPeerIsInvalidated(t *testing.T) {
	addr, _ := replicaHarness(t, "sat-replace")
	v := volumeHarness(t, "sat-replace")
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("slow", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	gate, shipping := make(chan struct{}), make(chan struct{}, 8)
	v.mu.Lock()
	oldQueue := v.peerQueues["slow"]
	peer := v.peers["slow"]
	v.mu.Unlock()
	oldQueue.closeAndWait()
	q := newPeerWorkQueueWithOps("slow", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			shipping <- struct{}{}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		barrier:    func(ctx context.Context, target uint64) (uint64, error) { return target, nil },
		invalidate: peer.Invalidate,
	})
	q.noProgress = 50 * time.Millisecond
	held, release := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	releaseHook := func() { released.Do(func() { close(release) }) }
	defer releaseHook() // also when an assertion fails
	q.testSaturating = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	var orderErr atomic.Value
	q.testSaturated = func() { // between the two steps: the peer invalidated, the queue still open
		q.mu.Lock()
		closed := q.closed
		q.mu.Unlock()
		if s := peer.State(); s == ReplicaHealthy || closed {
			orderErr.Store(fmt.Sprintf("at the step between: peer %s, queue closed %v; want the peer invalidated and the queue open", s, closed))
		}
	}
	v.mu.Lock()
	v.peerQueues["slow"] = q
	v.mu.Unlock()
	t.Cleanup(func() { close(gate) })
	if _, err := v.enqueueLocalWrite(LocalWrite{LBA: 1, LSN: 1, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	<-shipping // the worker holds write 1
	if _, err := v.enqueueLocalWrite(LocalWrite{LBA: 2, LSN: 2, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err)
	}
	if _, err := v.enqueueLocalWrite(LocalWrite{LBA: 3, LSN: 3, Data: make([]byte, 4096)}); err != nil {
		t.Fatal(err) // the drainer waits on the full queue and saturates it after the window
	}
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the queue never began to saturate")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	syncDone := make(chan struct{})
	var syncErr error
	refusedBefore := v.queueFull.Load()
	go func() { defer close(syncDone); syncErr = v.Sync(ctx, 2) }()
	// While the saturation is still held, the Sync runs its enqueue (it finds
	// the queue saturating) and returns: only then is the identity read.
	select {
	case <-syncDone:
	case <-time.After(3 * time.Second):
		t.Fatal("the Sync did not return while the saturation was held")
	}
	v.mu.Lock()
	current := v.peerQueues["slow"]
	v.mu.Unlock()
	state := peer.State()
	refused := v.queueFull.Load() - refusedBefore
	releaseHook()
	// The witness that the Sync ran its enqueue during the saturation: the
	// queue refused it (counted once), and the Sync did not end on its context.
	if refused == 0 || errors.Is(syncErr, context.Canceled) || errors.Is(syncErr, context.DeadlineExceeded) {
		t.Fatalf("the Sync did not reach its enqueue during the saturation (refusals counted %d, err %v)", refused, syncErr)
	}
	if current != q {
		t.Fatalf("the saturated queue was replaced while its peer was %s (before the invalidation)", state)
	}
	for end := time.Now().Add(2 * time.Second); !q.isTerminal() && time.Now().Before(end); {
		time.Sleep(time.Millisecond) // the saturation finishes (and has passed its step between)
	}
	if e, _ := orderErr.Load().(string); e != "" {
		t.Fatal(e)
	}
}

// While saturation runs (decided, the peer being invalidated, the queue not
// yet terminal), the queue takes no new job, although the worker frees a
// slot: an enqueue gets the saturation error, as after the close.
func TestASaturatingQueueTakesNoNewJob(t *testing.T) {
	gate, shipping := make(chan struct{}), make(chan struct{}, 8)
	q := newPeerWorkQueueWithOps("r2", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, w LocalWrite) (bool, error) {
			shipping <- struct{}{}
			if w.LSN != 1 {
				return true, nil
			}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: func(string) {},
	})
	q.noProgress = 50 * time.Millisecond
	held, release := make(chan struct{}), make(chan struct{})
	var once, released sync.Once
	releaseHook := func() { released.Do(func() { close(release) }) }
	defer q.closeAndWait()
	defer releaseHook()
	q.testSaturating = func() {
		once.Do(func() {
			close(held)
			<-release
		})
	}
	results := make(chan peerWorkResult, 8)
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 1}, results); err != nil {
		t.Fatal(err)
	}
	<-shipping                                                             // the worker holds write 1
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 2}, results); err != nil { // the buffer is full
		t.Fatal(err)
	}
	go func() { _, _ = q.enqueueWrite(context.Background(), LocalWrite{LSN: 3}, results) }() // waits, then saturates after the window
	select {
	case <-held:
	case <-time.After(5 * time.Second):
		t.Fatal("the queue never began to saturate")
	}
	close(gate) // write 1 ends; the worker takes write 2: a slot is free while saturation runs
	<-shipping
	for q.takenAndBuffered() > 0 { // until the buffer is empty
		time.Sleep(time.Millisecond)
	}
	_, full, err := q.tryEnqueue(peerWork{kind: peerWorkWrite, write: LocalWrite{LSN: 4}, result: results})
	releaseHook()
	if full || !errors.Is(err, ErrPeerQueueSaturated) {
		t.Fatalf("an enqueue while the queue saturates: full=%v err=%v; want ErrPeerQueueSaturated (the queue takes no new job)", full, err)
	}
}

// takenAndBuffered is the number of jobs waiting in the buffer (tests).
func (q *peerWorkQueue) takenAndBuffered() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.jobs)
}

// A heal that lands between the invalidation and the close (the peer back
// in sync while the queue is not yet terminal, so its reopen finds nothing
// to replace) still reopens admission: once the queue turns terminal with a
// healthy peer, it is replaced without waiting for another write.
func TestAHealDuringSaturationReopensTheQueue(t *testing.T) {
	addr, _ := replicaHarness(t, "sat-heal")
	v := volumeHarness(t, "sat-heal")
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("slow", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	gate, shipping := make(chan struct{}), make(chan struct{}, 8)
	v.mu.Lock()
	oldQueue := v.peerQueues["slow"]
	peer := v.peers["slow"]
	v.mu.Unlock()
	oldQueue.closeAndWait()
	q := newPeerWorkQueueWithOps("slow", 1, peerWorkQueueOps{
		ship: func(ctx context.Context, _ LocalWrite) (bool, error) {
			shipping <- struct{}{}
			select {
			case <-gate:
				return true, nil
			case <-ctx.Done():
				return false, ctx.Err()
			}
		},
		invalidate: peer.Invalidate,
		reopen:     peer.reopenIfHealthy,
	})
	q.noProgress = 50 * time.Millisecond
	var orderErr atomic.Value
	q.testSaturated = func() {
		// Between the two steps: the peer already invalidated, the queue not
		// yet terminal (the order that makes saturation one step).
		q.mu.Lock()
		closed := q.closed
		q.mu.Unlock()
		if s := peer.State(); s == ReplicaHealthy || closed {
			orderErr.Store(fmt.Sprintf("at the step between: peer %s, queue closed %v; want the peer invalidated and the queue open", s, closed))
		}
		peer.setState(ReplicaHealthy, nil) // the heal, before the close
	}
	v.mu.Lock()
	v.peerQueues["slow"] = q
	v.mu.Unlock()
	t.Cleanup(func() { close(gate) })
	results := make(chan peerWorkResult, 8)
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 1}, results); err != nil {
		t.Fatal(err)
	}
	<-shipping                                                             // the worker holds write 1
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 2}, results); err != nil { // the buffer is full
		t.Fatal(err)
	}
	if _, err := q.enqueueWrite(context.Background(), LocalWrite{LSN: 3}, results); !errors.Is(err, ErrPeerQueueSaturated) {
		t.Fatalf("the enqueue that saturates: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		v.mu.Lock()
		current := v.peerQueues["slow"]
		v.mu.Unlock()
		if current != q {
			if e, _ := orderErr.Load().(string); e != "" {
				t.Fatal(e)
			}
			return // reopened
		}
		if time.Now().After(deadline) {
			e, _ := orderErr.Load().(string)
			t.Fatalf("the queue saturated with a peer that healed meanwhile (now %s) was not reopened; %s", peer.State(), e)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
