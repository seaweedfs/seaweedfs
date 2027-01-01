package replication

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// batchQueue is a peer queue whose worker is held in its first job, so that
// what a test queues meanwhile is there when the worker comes back.
type batchQueue struct {
	*peerWorkQueue
	ctx     context.Context
	results chan peerWorkResult // of every job after the first
	queued  int
	held    *waits.Gate

	mu         sync.Mutex
	order      []string
	shipErr    map[uint64]error
	barrierErr map[uint64]error
	onShip     func(lsn uint64)
}

func (b *batchQueue) did(format string, args ...any) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.order = append(b.order, fmt.Sprintf(format, args...))
}

func newBatchQueue(t *testing.T) *batchQueue {
	t.Helper()
	ctx, cancel := waits.Deadline(t, context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	b := &batchQueue{ctx: ctx, results: make(chan peerWorkResult, 64), held: waits.NewGate(t),
		shipErr: map[uint64]error{}, barrierErr: map[uint64]error{}}
	b.peerWorkQueue = newPeerWorkQueueWithOps("r1", 64, peerWorkQueueOps{
		ship: func(_ context.Context, w LocalWrite) (bool, error) {
			b.did("w%d", w.LSN)
			if b.onShip != nil {
				b.onShip(w.LSN)
			}
			return true, b.shipErr[w.LSN]
		},
		barrier: func(_ context.Context, target uint64) (uint64, error) {
			b.did("b%d", target)
			return target, b.barrierErr[target]
		},
		learnStore: func() bool { b.did("learn"); return true },
	})
	t.Cleanup(b.closeAndWait)
	t.Cleanup(b.held.Release)
	hold := func(context.Context) (transport.BarrierAck, error) {
		b.held.Arrive()
		return transport.BarrierAck{}, nil
	}
	go func() { _, _ = b.exchange(ctx, hold) }()
	if err := b.held.Arrived(ctx, "the worker in its first job"); err != nil {
		t.Fatal(err)
	}
	return b
}

func (b *batchQueue) write(t *testing.T, lsn uint64, size int) {
	t.Helper()
	if _, err := b.enqueueWrite(b.ctx, LocalWrite{LSN: lsn, Data: make([]byte, size)}, b.results); err != nil {
		t.Fatal(err)
	}
	b.queued++
}

func (b *batchQueue) barrier(t *testing.T, target uint64, result chan<- peerWorkResult) {
	t.Helper()
	if _, err := b.enqueueBarrier(target, result); err != nil {
		t.Fatal(err)
	}
	if result == b.results {
		b.queued++
	}
}

// finish lets the worker go on, takes one result per job on b.results and
// returns the errors among them and what the peer was asked, in order.
func (b *batchQueue) finish(t *testing.T) (errs []error, order []string) {
	t.Helper()
	b.held.Release()
	for i := 0; i < b.queued; i++ {
		r, err := waits.Recv(b.ctx, "a result", b.results)
		if err != nil {
			t.Fatal(err)
		}
		if r.err != nil {
			errs = append(errs, r.err)
		}
	}
	b.closeAndWait() // nothing is performed or answered after this
	if n := len(b.results); n != 0 {
		t.Fatalf("%d results more than jobs", n)
	}
	return errs, b.order
}

func wantOrder(t *testing.T, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("the peer was asked %v, want %v", got, want)
	}
}

// The barriers that are in the queue together are one barrier, after every
// write before the last of them. Syncs run at once, so their targets need not
// be in order: the highest counts, for all.
func TestBarriersQueuedTogetherReachThePeerAsOne(t *testing.T) {
	b := newBatchQueue(t)
	b.write(t, 1, 4096)
	b.barrier(t, 1, b.results)
	b.write(t, 2, 4096)
	b.write(t, 3, 4096)
	b.barrier(t, 3, b.results)
	b.barrier(t, 2, b.results)
	b.write(t, 4, 4096)
	errs, order := b.finish(t)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	wantOrder(t, order, "w1", "w2", "w3", "b3", "w4")
}

// A barrier with no other behind it does not wait for the writes that follow.
func TestALoneBarrierRunsBeforeTheWritesBehindIt(t *testing.T) {
	b := newBatchQueue(t)
	b.write(t, 1, 4096)
	b.barrier(t, 1, b.results)
	b.write(t, 2, 4096)
	b.write(t, 3, 4096)
	_, order := b.finish(t)
	wantOrder(t, order, "w1", "b1", "w2", "w3")
}

// A barrier that arrives while a batch is being sent is not of that batch: a
// stream of them cannot hold up the first.
func TestABarrierThatComesDuringABatchIsNotOfIt(t *testing.T) {
	b := newBatchQueue(t)
	b.onShip = func(lsn uint64) {
		if lsn == 2 {
			_, _ = b.enqueueWrite(b.ctx, LocalWrite{LSN: 3}, b.results)
			_, _ = b.enqueueBarrier(3, b.results)
		}
	}
	b.barrier(t, 1, b.results)
	b.write(t, 2, 4096)
	b.barrier(t, 2, b.results)
	b.queued += 2 // the two of onShip
	errs, order := b.finish(t)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	wantOrder(t, order, "w2", "b2", "w3", "b3")
}

// The writes that a barrier lets go first are bounded.
func TestABarrierBatchIsBounded(t *testing.T) {
	b := newBatchQueue(t)
	b.barrier(t, 1, b.results)
	for lsn := uint64(2); lsn <= 4; lsn++ {
		b.write(t, lsn, 128<<10)
	}
	b.barrier(t, 4, b.results)
	errs, order := b.finish(t)
	if len(errs) != 0 {
		t.Fatal(errs)
	}
	wantOrder(t, order, "w2", "w3", "b1", "w4", "b4")
}

// When the barrier fails, every sync that it stood for fails, each once.
func TestAFailedBarrierFailsEveryBarrierOfItsBatch(t *testing.T) {
	b := newBatchQueue(t)
	failed := errors.New("no answer")
	b.barrierErr[3] = failed
	for lsn := uint64(1); lsn <= 3; lsn++ {
		b.barrier(t, lsn, b.results)
	}
	errs, order := b.finish(t)
	wantOrder(t, order, "b3")
	if len(errs) != 3 {
		t.Fatalf("%d of 3 syncs failed: %v", len(errs), errs)
	}
	for _, err := range errs {
		if !errors.Is(err, failed) {
			t.Fatal(err)
		}
	}
}

// A write that fails ends the batch: the barriers behind it ask for themselves.
func TestAFailedWriteEndsTheBatch(t *testing.T) {
	b := newBatchQueue(t)
	b.shipErr[2] = errors.New("not sent")
	b.barrier(t, 1, b.results)
	b.write(t, 2, 4096)
	b.write(t, 3, 4096)
	b.barrier(t, 3, b.results)
	_, order := b.finish(t)
	wantOrder(t, order, "w2", "b1", "w3", "b3")
}

// A job of another kind keeps its place among the barriers.
func TestABatchEndsAtAnotherKindOfJob(t *testing.T) {
	b := newBatchQueue(t)
	b.barrier(t, 1, b.results)
	b.write(t, 2, 4096)
	if !b.tryLearnStore(b.results) {
		t.Fatal("no room")
	}
	b.queued++
	b.barrier(t, 2, b.results)
	_, order := b.finish(t)
	wantOrder(t, order, "w2", "b1", "learn", "b2")
}

// A queue that closes while a batch is being sent (its peer is replaced) fails
// every sync of it, each once, and asks the peer nothing more.
func TestAQueueClosedDuringABatchFailsEveryBarrierOnce(t *testing.T) {
	b := newBatchQueue(t)
	shipping := waits.NewGate(t)
	b.onShip = func(uint64) { shipping.Arrive() }
	barriers := make(chan peerWorkResult, 8)
	b.barrier(t, 1, barriers)
	b.barrier(t, 1, barriers)
	b.write(t, 2, 4096)
	b.barrier(t, 2, barriers)
	b.held.Release()
	if err := shipping.Arrived(b.ctx, "the write of the batch"); err != nil {
		t.Fatal(err)
	}
	closed := make(chan struct{})
	go func() { defer close(closed); b.closeAndWait() }()
	if err := waits.Closed(b.ctx, "the close to begin", b.peerWorkQueue.ctx.Done()); err != nil {
		t.Fatal(err)
	}
	shipping.Release()
	if err := waits.Closed(b.ctx, "the close", closed); err != nil {
		t.Fatal(err)
	}
	wantOrder(t, b.order, "w2")
	if len(barriers) != 3 {
		t.Fatalf("%d results for 3 syncs", len(barriers))
	}
	for i := 0; i < 3; i++ {
		if r := <-barriers; !errors.Is(r.err, ErrPeerQueueClosed) {
			t.Fatalf("a sync of a closed queue: %v", r.err)
		}
	}
}

// batchVolume is a volume with entries 1 to 3 written and its one peer's
// queue replaced by a batchQueue.
func batchVolume(t *testing.T) (*ReplicationVolume, *batchQueue, string) {
	t.Helper()
	addr, _ := replicaHarness(t, "batch")
	v := volumeHarness(t, "batch")
	v.SetDurabilityMode(DurabilitySyncAll)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r1", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	for lsn := uint64(1); lsn <= 3; lsn++ {
		if err := v.OnLocalWrite(t.Context(), LocalWrite{LSN: lsn, Data: make([]byte, 4096)}); err != nil {
			t.Fatal(err)
		}
	}
	b := newBatchQueue(t)
	v.mu.Lock()
	v.closePeerQueueLocked("r1")
	v.peerQueues["r1"] = b.peerWorkQueue
	v.mu.Unlock()
	return v, b, addr
}

// sync starts a Sync and returns once its barrier is in the queue, the n-th.
func (b *batchQueue) sync(t *testing.T, v *ReplicationVolume, ctx context.Context, target uint64, n int) chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- v.Sync(ctx, target) }()
	if err := waits.Poll(b.ctx, "the barrier in the queue", time.Millisecond, func(context.Context) (bool, error) {
		return len(b.jobs) == n, nil
	}); err != nil {
		t.Fatal(err)
	}
	return done
}

// Each sync of a batch has its own caller: one that gives up gets its own
// error, at once, and the others their answer.
func TestACancelledSyncLeavesTheOthersOfItsBatch(t *testing.T) {
	v, b, _ := batchVolume(t)
	ctx, cancel := context.WithCancel(b.ctx)
	gone := b.sync(t, v, ctx, 1, 1)
	stays := b.sync(t, v, b.ctx, 3, 2)
	cancel()
	if err, late := waits.Recv(b.ctx, "the cancelled sync", gone); late != nil || !errors.Is(err, context.Canceled) {
		t.Fatal(err, late)
	}
	b.held.Release()
	if err, late := waits.Recv(b.ctx, "the other sync", stays); late != nil || err != nil {
		t.Fatal(err, late)
	}
	b.closeAndWait()
	wantOrder(t, b.order, "b3")
}

// The barrier of a batch reaches the entry with which the epoch began, as each
// sync's own does, and its answer releases the hold of the checkpoint.
func TestABatchReachesTheEpochStart(t *testing.T) {
	v, b, _ := batchVolume(t)
	v.mu.Lock()
	v.epochStartLSN = 2
	v.mu.Unlock()
	first, second := b.sync(t, v, b.ctx, 1, 1), b.sync(t, v, b.ctx, 1, 2)
	b.held.Release()
	for _, done := range []chan error{first, second} {
		if err, late := waits.Recv(b.ctx, "a sync", done); late != nil || err != nil {
			t.Fatal(err, late)
		}
	}
	b.closeAndWait()
	wantOrder(t, b.order, "b2")
	v.mu.Lock()
	defer v.mu.Unlock()
	if !v.epochStartAcked {
		t.Fatal("the epoch start is not acknowledged")
	}
}

// A new assignment while syncs wait together: each fails once, and none of
// them counts for the new set of replicas.
func TestANewAssignmentFailsEverySyncOfABatch(t *testing.T) {
	v, b, addr := batchVolume(t)
	v.mu.Lock()
	v.epochStartLSN = 2
	v.mu.Unlock()
	first, second := b.sync(t, v, b.ctx, 3, 1), b.sync(t, v, b.ctx, 3, 2)
	updated := make(chan error, 1)
	go func() { updated <- v.UpdateReplicaSet(2, []ReplicaTarget{targetFor("r1", addr, 2, 1)}) }()
	if err := waits.Closed(b.ctx, "the old queue to close", b.peerWorkQueue.ctx.Done()); err != nil {
		t.Fatal(err)
	}
	b.held.Release()
	for _, done := range []chan error{first, second} {
		if err, late := waits.Recv(b.ctx, "a sync", done); late != nil || !errors.Is(err, ErrPeerQueueClosed) {
			t.Fatal(err, late)
		}
	}
	if err, late := waits.Recv(b.ctx, "the new assignment", updated); late != nil || err != nil {
		t.Fatal(err, late)
	}
	wantOrder(t, b.order)
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.epochStartAcked {
		t.Fatal("a sync to the old set acknowledged the epoch start")
	}
}

// What a sync acknowledges is on the replica, whoever else syncs meanwhile.
func TestSyncsAtOnceAreEachOnTheReplica(t *testing.T) {
	const streams, rounds = 16, 20
	addr, replica := replicaHarness(t, "at-once")
	primary := storage.NewBlockStore(64, 4096)
	v := NewReplicationVolume("at-once", primary)
	t.Cleanup(func() { _ = v.Close() })
	v.SetDurabilityMode(DurabilitySyncAll)
	if err := v.UpdateReplicaSet(1, []ReplicaTarget{targetFor("r1", addr, 1, 1)}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 30*time.Second)
	defer cancel()
	errs := make(chan error, streams)
	for s := uint32(0); s < streams; s++ {
		go func() {
			errs <- func() error {
				data := make([]byte, 4096)
				for i := 0; i < rounds; i++ {
					data[0] = byte(i)
					lsn, err := primary.Write(s, data)
					if err != nil {
						return err
					}
					if err := v.OnLocalWrite(ctx, LocalWrite{LBA: s, LSN: lsn, Data: data}); err != nil {
						return err
					}
					if err := v.Sync(ctx, lsn); err != nil {
						return err
					}
					if synced, _, _ := replica.Boundaries(); synced < lsn {
						return fmt.Errorf("sync of entry %d returned, the replica has synced %d", lsn, synced)
					}
				}
				return nil
			}()
		}()
	}
	for s := 0; s < streams; s++ {
		if err, late := waits.Recv(ctx, "a stream", errs); late != nil || err != nil {
			t.Fatal(err, late)
		}
	}
}
