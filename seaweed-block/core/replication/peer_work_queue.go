package replication

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/transport"
)

var (
	ErrPeerQueueSaturated    = errors.New("replication: peer work queue saturated")
	ErrPeerQueueClosed       = errors.New("replication: peer work queue closed")
	ErrBarrierBelowTargetLSN = errors.New("replication: barrier acknowledgement below target LSN")
	// ErrPeerNotInSync: a peer that is not healthy (degraded, catching up,
	// or holding a divergent tail) never counts toward a sync, whatever
	// length its barrier reports.
	ErrPeerNotInSync = errors.New("replication: peer is not in sync")
)

// peerQueueNoProgress is how long an enqueue to a full peer queue waits
// with no progress before the peer is invalidated (ErrPeerQueueSaturated).
// It is a no-progress window: a job the worker takes, or a frame written on
// the wire to the peer (one job can ship many frames, each with its own
// write deadline), renews it. So a slow peer that keeps shipping is never
// invalidated by a burst, and a worker that neither takes a job nor writes a
// frame for the whole window is.
const peerQueueNoProgress = 10 * time.Second

// barrierBatchBytes bounds the writes that a barrier lets go first to be one
// with the barriers behind them (runBarriers).
const barrierBatchBytes = 256 << 10

type peerWorkKind uint8

const (
	peerWorkWrite peerWorkKind = iota + 1
	peerWorkBarrier
	// peerWorkLearnStore asks the peer for its store (a barrier at LSN 0
	// that never degrades it). It runs on the queue's one worker, so it
	// never overlaps a ship or a data barrier on the peer's connection.
	peerWorkLearnStore
	peerWorkExchange
)

type peerWorkResult struct {
	peerID   string
	eligible bool
	ackLSN   uint64
	err      error
	ack      transport.BarrierAck
}

type peerWork struct {
	kind      peerWorkKind
	write     LocalWrite
	targetLSN uint64
	result    chan<- peerWorkResult
	ctx       context.Context
	exchange  func(context.Context) (transport.BarrierAck, error)
}

type peerWorkQueueOps struct {
	ship       func(context.Context, LocalWrite) (bool, error)
	barrier    func(context.Context, uint64) (uint64, error)
	learnStore func() bool
	invalidate func(string)
	// progress (optional) is a monotone count of the peer's shipping
	// progress inside jobs (frames sent): a long job that keeps sending is
	// a worker that can step.
	progress func() uint64
	// reopen (optional) asks the owner to reopen admission if the peer is
	// healthy again (see saturate).
	reopen func()
}

// peerWorkQueue is one lineage-scoped, bounded FIFO. Writes and barriers share
// the same worker so a barrier can never overtake an earlier write; barriers
// queued together go to the peer as one (runBarriers).
type peerWorkQueue struct {
	peerID string
	ops    peerWorkQueueOps

	ctx      context.Context
	cancel   context.CancelFunc
	jobs     chan peerWork
	done     chan struct{}
	stop     chan struct{}
	stopping bool
	// slotFreed is closed, and replaced, under mu each time the worker takes
	// a job off jobs: a broadcast to every enqueue waiting on a full queue
	// (the drainer, Sync and ShipEntry can all wait on one queue).
	slotFreed chan struct{}
	// sent counts every job sent on jobs; every send happens under mu, so
	// sent - len(jobs) is, under mu, exactly the jobs the worker has taken
	// off jobs (published or not): the queue's progress.
	sent        uint64
	barriers    int   // the barriers in jobs, under mu
	saturating  bool  // saturate decided and is invalidating the peer, under mu
	saturateErr error // the saturation error, set with saturating
	noProgress  time.Duration
	// testBeforeSlotWait (tests) runs in waitForSlot after the queue was
	// found full and the window's timer started, before the wait.
	testBeforeSlotWait func()
	// testAfterDequeue (tests) runs in the worker after it took a job off
	// jobs, before it publishes the dequeue.
	testAfterDequeue func()
	// testSaturating (tests) runs in saturate after it decided to
	// saturate, between the queue's first state change and the second.
	testSaturating func()
	// testSaturated (tests) runs in saturate after the peer was invalidated,
	// before the queue turns terminal.
	testSaturated func()

	mu          sync.Mutex
	closed      bool
	terminalErr error
}

func newPeerWorkQueue(peer *ReplicaPeer, depth int) *peerWorkQueue {
	return newPeerWorkQueueWithOps(peer.Target().ReplicaID, depth, peerWorkQueueOps{
		ship: func(ctx context.Context, write LocalWrite) (bool, error) {
			eligible := peer.countsTowardAcks()
			err := peer.shipEntry(ctx, transport.RecoveryLineage{}, write.LBA, write.LSN, write.Data)
			return eligible, err
		},
		barrier: func(ctx context.Context, targetLSN uint64) (uint64, error) {
			// As for writes (eligible above): only a healthy peer counts.
			if s := peer.State(); s != ReplicaHealthy {
				return 0, fmt.Errorf("%w: peer %s is %s", ErrPeerNotInSync, peer.Target().ReplicaID, s)
			}
			ack, err := peer.syncBarrier(ctx, targetLSN)
			if err != nil {
				return 0, err
			}
			if ack.AchievedLSN < targetLSN {
				err := fmt.Errorf("%w: peer %s achieved %d, required %d",
					ErrBarrierBelowTargetLSN, peer.Target().ReplicaID, ack.AchievedLSN, targetLSN)
				peer.Invalidate(err.Error())
				return ack.AchievedLSN, err
			}
			// The barrier taught the peer's store; it counts only while that
			// is the store the master recorded for it.
			if !peer.countsTowardAcks() {
				return ack.AchievedLSN, fmt.Errorf("%w: peer %s store is not the one the master recorded", ErrPeerNotInSync, peer.Target().ReplicaID)
			}
			return ack.AchievedLSN, nil
		},
		learnStore: peer.learnStore,
		invalidate: peer.Invalidate,
		progress:   peer.emittedFramesProgress(),
		reopen:     peer.reopenIfHealthy,
	})
}

func newPeerWorkQueueWithOps(peerID string, depth int, ops peerWorkQueueOps) *peerWorkQueue {
	if depth < 1 {
		depth = 1
	}
	ctx, cancel := context.WithCancel(context.Background())
	q := &peerWorkQueue{
		peerID:    peerID,
		ops:       ops,
		ctx:       ctx,
		cancel:    cancel,
		jobs:      make(chan peerWork, depth),
		done:      make(chan struct{}),
		stop:      make(chan struct{}),
		slotFreed: make(chan struct{}),

		noProgress: peerQueueNoProgress,
	}
	go q.run()
	return q
}

// enqueueWrite queues a write; a wait for a slot ends with ctx's error when
// ctx ends (the peer is not degraded).
func (q *peerWorkQueue) enqueueWrite(ctx context.Context, write LocalWrite, result chan<- peerWorkResult) (int, error) {
	return q.enqueue(ctx, peerWork{kind: peerWorkWrite, write: write, result: result})
}

func (q *peerWorkQueue) enqueueBarrier(targetLSN uint64, result chan<- peerWorkResult) (int, error) {
	return q.enqueue(context.Background(), peerWork{kind: peerWorkBarrier, targetLSN: targetLSN, result: result})
}

// tryLearnStore queues a store-learning job when there is room, and reports
// whether it did. Unlike a write it never saturates the queue (that would
// degrade the peer): when the queue is full the caller tries again later.
func (q *peerWorkQueue) tryLearnStore(result chan<- peerWorkResult) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.saturating {
		return false
	}
	select {
	case q.jobs <- peerWork{kind: peerWorkLearnStore, result: result}:
		q.sent++
		return true
	default:
		return false
	}
}

// enqueue queues work, waiting (no lock held) for a slot while the queue is
// full; see waitForSlot. A caller holding a volume lock uses tryEnqueue.
func (q *peerWorkQueue) enqueue(ctx context.Context, work peerWork) (int, error) {
	for {
		depth, full, err := q.tryEnqueue(work)
		if !full {
			return depth, err
		}
		if err := q.waitForSlot(ctx); err != nil {
			return 0, err
		}
	}
}

// tryEnqueue queues work if there is a slot, without waiting: full reports a
// full queue (nothing queued, no error). The send happens under q.mu with
// closed checked, so a job never lands after the worker drained and exited.
func (q *peerWorkQueue) tryEnqueue(work peerWork) (depth int, full bool, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return 0, false, q.closedErrorLocked()
	}
	if q.saturating { // saturation is one step: no new job once decided
		return 0, false, q.saturateErr
	}
	select {
	case q.jobs <- work:
		q.sent++
		if work.kind == peerWorkBarrier {
			q.barriers++
		}
		return len(q.jobs), false, nil
	default:
		return 0, true, nil
	}
}

// takenLocked is the number of jobs the worker has taken off jobs; q.mu held.
func (q *peerWorkQueue) takenLocked() uint64 { return q.sent - uint64(len(q.jobs)) }

// progressLocked is the queue's progress mark: the jobs the worker has
// taken, plus the frames the peer's shipping sent inside them (a long job
// that keeps sending is a worker that can step); q.mu held.
func (q *peerWorkQueue) progressLocked() uint64 {
	p := q.takenLocked()
	if q.ops.progress != nil {
		p += q.ops.progress()
	}
	return p
}

// hasRoom reports whether an enqueue would not wait: a free slot, or a
// terminal queue (whose enqueue returns its error at once).
func (q *peerWorkQueue) hasRoom() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed || q.saturating || len(q.jobs) < cap(q.jobs)
}

// waitForSlot waits, holding no lock, until the queue has room (nil), ctx
// ends (ctx's error; the peer is not degraded), the queue closes (its
// terminal error), or the worker frees no slot for the whole no-progress
// window: then the queue saturates (ErrPeerQueueSaturated, the peer
// invalidated). The room check, the slotFreed snapshot and the dequeue
// count are taken together under mu, so any dequeue after a full check wakes
// this waiter (and every other), and saturate refuses if one happened; a
// caller that finds the queue full again waits a fresh window, so the window
// renews at each dequeue.
func (q *peerWorkQueue) waitForSlot(ctx context.Context) error {
	q.mu.Lock()
	if q.saturating {
		err := q.saturateErr
		q.mu.Unlock()
		return err
	}
	if q.closed || len(q.jobs) < cap(q.jobs) {
		q.mu.Unlock()
		return nil
	}
	freed, seen := q.slotFreed, q.progressLocked()
	q.mu.Unlock()
	t := time.NewTimer(q.noProgress)
	defer t.Stop()
	if q.testBeforeSlotWait != nil {
		q.testBeforeSlotWait()
	}
	select {
	case <-freed:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-q.stop:
		return q.closedError()
	case <-q.ctx.Done():
		return q.closedError()
	case <-t.C:
		return q.saturate(ctx, seen)
	}
}

// saturate makes a full queue terminal with ErrPeerQueueSaturated and
// invalidates the peer, if the queue made no progress since the waiter saw
// mark seen (progressLocked) and the waiter's caller has not given up: a
// cancelled caller ends with ctx's error and never saturates; a queue that
// progressed or has room by then, or is already terminal or saturating, is
// left as it is. For the volume it is one step: the peer is invalidated
// before the queue turns terminal, so a terminal saturated queue never has
// a healthy peer (replaceTerminalPeerQueueLocked replaces only that).
func (q *peerWorkQueue) saturate(ctx context.Context, seen uint64) error {
	q.mu.Lock()
	if err := ctx.Err(); err != nil {
		q.mu.Unlock()
		return err
	}
	if q.closed {
		err := q.closedErrorLocked()
		q.mu.Unlock()
		return err
	}
	if q.saturating {
		err := q.saturateErr
		q.mu.Unlock()
		return err
	}
	err := fmt.Errorf("%w: peer %s depth %d", ErrPeerQueueSaturated, q.peerID, cap(q.jobs))
	if q.progressLocked() != seen || len(q.jobs) < cap(q.jobs) {
		q.mu.Unlock()
		return nil
	}
	q.saturating, q.saturateErr = true, err
	q.mu.Unlock()
	if q.testSaturating != nil {
		q.testSaturating()
	}
	if q.ops.invalidate != nil {
		q.ops.invalidate(err.Error()) // the peer first
	}
	if q.testSaturated != nil {
		q.testSaturated()
	}
	q.mu.Lock()
	if !q.closed {
		q.closed = true
		q.terminalErr = err
		q.cancel()
	}
	err = q.closedErrorLocked()
	q.mu.Unlock()
	// A heal between the invalidation and the close found the queue not yet
	// terminal and reopened nothing: reopen now if the peer is healthy (a
	// no-op while it is still invalidated).
	if q.ops.reopen != nil {
		q.ops.reopen()
	}
	return err
}

func (q *peerWorkQueue) closeAndWait() {
	q.mu.Lock()
	if !q.stopping {
		q.stopping = true
		close(q.stop)
	}
	if !q.closed {
		q.closed = true
		q.terminalErr = fmt.Errorf("%w: peer %s", ErrPeerQueueClosed, q.peerID)
		q.cancel()
	}
	q.mu.Unlock()
	<-q.done
}

// exchange admits a reconciliation even after steady-work saturation: healing
// must use the same worker before the volume can reopen steady admission.
// It waits for capacity rather than saturating the steady-write queue.
func (q *peerWorkQueue) exchange(ctx context.Context, fn func(context.Context) (transport.BarrierAck, error)) (transport.BarrierAck, error) {
	result := make(chan peerWorkResult, 1)
	work := peerWork{kind: peerWorkExchange, ctx: ctx, exchange: fn, result: result}
	for queued := false; !queued; { // the send under mu, as every send (see sent)
		q.mu.Lock()
		if q.stopping {
			q.mu.Unlock()
			return transport.BarrierAck{}, q.closedError()
		}
		select {
		case q.jobs <- work:
			q.sent++
			queued = true
		default:
		}
		freed := q.slotFreed
		q.mu.Unlock()
		if queued {
			break
		}
		select {
		case <-ctx.Done():
			return transport.BarrierAck{}, ctx.Err()
		case <-q.stop:
			return transport.BarrierAck{}, q.closedError()
		case <-freed:
		}
	}
	select {
	case <-ctx.Done():
		return transport.BarrierAck{}, ctx.Err()
	case <-q.done:
		return transport.BarrierAck{}, q.closedError()
	case r := <-result:
		return r.ack, r.err
	}
}

func (q *peerWorkQueue) isTerminal() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closed
}

func (q *peerWorkQueue) run() {
	defer close(q.done)
	defer q.failPending()
	for {
		select {
		case <-q.stop:
			return
		default:
		}

		select {
		case <-q.stop:
			return
		case work := <-q.jobs:
			if behind := q.took(work); work.kind == peerWorkBarrier {
				q.runBarriers(work, behind)
			} else {
				q.runOne(work)
			}
		}
	}
}

// took publishes that the worker has taken work off jobs, and returns the
// number of barriers still in there.
func (q *peerWorkQueue) took(work peerWork) int {
	if q.testAfterDequeue != nil {
		q.testAfterDequeue()
	}
	q.mu.Lock() // a slot freed: wake every enqueue waiting on it
	defer q.mu.Unlock()
	close(q.slotFreed)
	q.slotFreed = make(chan struct{})
	if work.kind == peerWorkBarrier {
		q.barriers--
	}
	return q.barriers
}

// runBarriers runs first, and with it the barriers that were behind it in the
// queue when the worker took it: the writes between them go out first, in
// their order, and one barrier at the highest target answers for all, so the
// peer syncs once. Nothing is waited for: with no barrier behind it, first runs
// at once, whatever writes follow. The batch ends early after barrierBatchBytes
// of writes, a write that fails, or a job of another kind, which runs after it.
func (q *peerWorkQueue) runBarriers(first peerWork, behind int) {
	batch, target := []peerWork{first}, first.targetLSN
	var other *peerWork
	for size := 0; behind > 0 && size < barrierBatchBytes && other == nil && q.ctx.Err() == nil; {
		work := <-q.jobs // behind > 0: there is one, and only the worker takes
		q.took(work)
		switch work.kind {
		case peerWorkWrite:
			size += len(work.write.Data)
			if q.runOne(work) != nil {
				behind = 0
			}
		case peerWorkBarrier:
			behind--
			batch = append(batch, work)
			target = max(target, work.targetLSN)
		default:
			other = &work
		}
	}
	result := q.perform(peerWork{kind: peerWorkBarrier, targetLSN: target})
	for _, work := range batch {
		q.complete(work, result)
	}
	if other != nil {
		q.runOne(*other)
	}
}

// runOne performs work and completes it.
func (q *peerWorkQueue) runOne(work peerWork) error {
	result := q.perform(work)
	q.complete(work, result)
	return result.err
}

// perform does work, unless the queue is stopped, or terminal: then only an
// exchange still runs.
func (q *peerWorkQueue) perform(work peerWork) peerWorkResult {
	result := peerWorkResult{peerID: q.peerID}
	select {
	case <-q.stop:
		result.err = q.closedError()
		return result
	default:
	}
	if err := q.ctx.Err(); err != nil && work.kind != peerWorkExchange {
		result.err = q.closedError()
		return result
	}
	switch work.kind {
	case peerWorkExchange:
		if err := work.ctx.Err(); err != nil {
			result.err = err
		} else {
			result.ack, result.err = work.exchange(work.ctx)
		}
	case peerWorkWrite:
		result.eligible, result.err = q.ops.ship(q.ctx, work.write)
	case peerWorkBarrier:
		result.ackLSN, result.err = q.ops.barrier(q.ctx, work.targetLSN)
	case peerWorkLearnStore:
		if q.ops.learnStore != nil {
			result.eligible = q.ops.learnStore() // eligible: the store is now known
		}
	default:
		result.err = fmt.Errorf("replication: peer %s unknown queue work kind %d", q.peerID, work.kind)
	}
	return result
}

func (q *peerWorkQueue) failPending() {
	err := q.closedError()
	for {
		select {
		case work := <-q.jobs:
			q.complete(work, peerWorkResult{peerID: q.peerID, err: err})
		default:
			return
		}
	}
}

func (q *peerWorkQueue) complete(work peerWork, result peerWorkResult) {
	if work.result != nil {
		work.result <- result
	}
}

func (q *peerWorkQueue) closedError() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.closedErrorLocked()
}

func (q *peerWorkQueue) closedErrorLocked() error {
	if q.terminalErr != nil {
		return q.terminalErr
	}
	return fmt.Errorf("%w: peer %s", ErrPeerQueueClosed, q.peerID)
}
