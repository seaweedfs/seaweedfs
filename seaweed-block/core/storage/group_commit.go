package storage

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

var ErrGroupCommitShutdown = errors.New("storage: group committer shut down")

// GroupCommitter batches concurrent SyncCache requests into a single
// fsync. This amortizes the cost of fsync across many writers and is
// the difference between "fsync per write" and "fsync per millisecond
// regardless of write rate".
//
// Lifetime: NewGroupCommitter() → Run() in a goroutine →
// SyncCache() from any number of writers → Stop() shuts the loop down
// and fails any waiters that arrive after.
type commitWaiter struct {
	done   chan error
	queued time.Time
}

type GroupCommitter struct {
	waitLatency iolatency.Histogram
	syncFunc    func() error
	maxDelay    time.Duration
	maxBatch    int

	mu       sync.Mutex
	pending  []commitWaiter
	stopped  bool
	notifyCh chan struct{}
	stopCh   chan struct{}
	done     chan struct{}
	stopOnce sync.Once

	syncCount atomic.Uint64
}

// GroupCommitterConfig is the constructor arg for NewGroupCommitter.
type GroupCommitterConfig struct {
	SyncFunc func() error  // required: the actual fsync (or analogue)
	MaxDelay time.Duration // upper bound on per-batch waiting; default 1ms
	MaxBatch int           // flush immediately if this many waiters accumulate; default 64
}

func NewGroupCommitter(cfg GroupCommitterConfig) *GroupCommitter {
	if cfg.MaxDelay == 0 {
		cfg.MaxDelay = 1 * time.Millisecond
	}
	if cfg.MaxBatch == 0 {
		cfg.MaxBatch = 64
	}
	return &GroupCommitter{
		syncFunc: cfg.SyncFunc,
		maxDelay: cfg.MaxDelay,
		maxBatch: cfg.MaxBatch,
		notifyCh: make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
	}
}

// run drives the batching loop. Call this once in a goroutine.
func (gc *GroupCommitter) Run() {
	defer close(gc.done)
	var lastSyncCompleted time.Time
	// Callers that the last sync answered, or that queued during it, tend to
	// sync again at once. The first one back must not take a sync alone while
	// the others wait for the one after it, so until returnBy a batch waits
	// for all of them. Who comes later than that is not waited for.
	var expected int
	var returnBy time.Time
	for {
		select {
		case <-gc.stopCh:
			gc.markStoppedAndDrain()
			return
		case <-gc.notifyCh:
		}

		// Collect more waiters, capped by maxBatch and maxDelay.
		deadline := time.NewTimer(gc.maxDelay)
	collect:
		for {
			gc.mu.Lock()
			n := len(gc.pending)
			// Requests already waiting when the previous sync completed have
			// had an I/O interval to accumulate; do not delay that batch again.
			followup := n > 0 && !lastSyncCompleted.IsZero() && gc.pending[0].queued.Before(lastSyncCompleted)
			gc.mu.Unlock()
			if n >= gc.maxBatch || (expected > 1 && n >= expected) {
				break
			}
			// A lone caller has nobody to batch with. Followers arriving during
			// this physical sync remain queued for the next batch.
			if n == 1 || followup {
				left := time.Until(returnBy)
				if n >= expected || left <= 0 {
					break
				}
				deadline.Reset(left)
			}
			select {
			case <-deadline.C:
				break collect
			case <-gc.stopCh:
				deadline.Stop()
				gc.markStoppedAndDrain()
				return
			case <-gc.notifyCh:
				// keep collecting
			}
		}
		deadline.Stop()

		gc.mu.Lock()
		batch := gc.pending
		gc.pending = nil
		gc.mu.Unlock()

		if len(batch) == 0 {
			continue
		}

		started := time.Now()
		for _, w := range batch {
			gc.waitLatency.Observe(started.Sub(w.queued))
		}
		err := gc.fsyncSafe()
		lastSyncCompleted = time.Now()
		gc.mu.Lock()
		expected = len(batch) + len(gc.pending)
		gc.mu.Unlock()
		returnBy = lastSyncCompleted.Add(min(gc.maxDelay, lastSyncCompleted.Sub(started)/4))
		gc.syncCount.Add(1)
		for _, ch := range batch {
			ch.done <- err
		}
	}
}

// fsyncSafe runs syncFunc with panic recovery so a misbehaving sync
// doesn't take the whole loop down silently.
func (gc *GroupCommitter) fsyncSafe() (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = errors.New("storage: group committer syncFunc panic")
		}
	}()
	return gc.syncFunc()
}

func (gc *GroupCommitter) markStoppedAndDrain() {
	gc.mu.Lock()
	gc.stopped = true
	pending := gc.pending
	gc.pending = nil
	gc.mu.Unlock()
	for _, ch := range pending {
		ch.done <- ErrGroupCommitShutdown
	}
}

// SyncCache requests an fsync. Blocks until the next batch flushes
// (or the committer shuts down). Returns the result of the fsync.
func (gc *GroupCommitter) SyncCache() error {
	ch := make(chan error, 1)
	gc.mu.Lock()
	if gc.stopped {
		gc.mu.Unlock()
		return ErrGroupCommitShutdown
	}
	gc.pending = append(gc.pending, commitWaiter{done: ch, queued: time.Now()})
	gc.mu.Unlock()

	// Nudge the run loop. notifyCh has buffer 1; a stale notification is harmless.
	select {
	case gc.notifyCh <- struct{}{}:
	default:
	}
	return <-ch
}

// Stop shuts down the committer. Idempotent. Pending waiters receive
// ErrGroupCommitShutdown.
func (gc *GroupCommitter) Stop() {
	gc.stopOnce.Do(func() {
		close(gc.stopCh)
		<-gc.done
	})
}

// SyncCount returns the number of fsync operations performed. Useful
// for tests asserting on batching behavior.
func (gc *GroupCommitter) SyncCount() uint64 { return gc.syncCount.Load() }
