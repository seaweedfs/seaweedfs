package durable

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// sendingFailLayer: every cut issues one object PUT, then ends with err
// (a failure, or a yield that discards what it sent).
type sendingFailLayer struct {
	storage.ChunkLayer
	err   error
	puts  atomic.Uint64
	mu    sync.Mutex
	times []time.Time
}

func (l *sendingFailLayer) Fenced() bool { return false }
func (l *sendingFailLayer) Stats() storage.ChunkLayerStats {
	return storage.ChunkLayerStats{PutsIssued: l.puts.Load()}
}
func (l *sendingFailLayer) Cut(context.Context) (storage.ChunkCutResult, error) {
	l.puts.Add(1)
	l.mu.Lock()
	l.times = append(l.times, time.Now())
	l.mu.Unlock()
	return storage.ChunkCutResult{}, l.err
}

// THE BOUND IS PER VOLUME: the cut loop and the snapshot schedule of one
// volume, both automatic, every attempt ending without success after
// sending: a failure, or a stage that yields its slot after sending (its
// work discarded). One 'not before' per volume, set by either loop's
// non-success with sends and read by both: at most one sending attempt per
// T across the two loops (T = 1 min; 5.5 min: the snapshot's first attempt
// at 0, then one per minute).
func TestTwoLoopsOfAVolumeSendAtMostOncePerT(t *testing.T) {
	for _, end := range []error{storage.ErrCutUpload, storage.ErrCutYielded} {
		t.Run(end.Error(), func(t *testing.T) { twoLoopsSendAtMostOncePerT(t, end) })
	}
}

func twoLoopsSendAtMostOncePerT(t *testing.T, end error) {
	synctest.Test(t, func(t *testing.T) {
		const T = time.Minute
		layer := &sendingFailLayer{err: end}
		p := &DurableProvider{cfg: ProviderConfig{ChunkCaptureInterval: T}}
		p.cfg.ChunkScheduledSnapshot = func(ctx context.Context, _ string, _ time.Time, _ func(context.Context) (storage.ChunkHead, error)) error {
			_, err := layer.Cut(ctx)
			return err
		}
		ctx, cancel := context.WithCancel(context.Background())
		cutDone, snapDone := make(chan struct{}), make(chan struct{})
		slot := &snapshotSlot{s: newSnapshotSchedule("v", time.Minute, time.Now())}
		slot.s.next = time.Now()
		go p.chunkLoop(ctx, "v", layer, cutDone, nil, nil)
		go func() {
			defer close(snapDone)
			p.chunkSnapshotLoop(ctx, "v", layer, func() bool { return true }, slot, nil)
		}()
		bubbleTimePasses(t, "5.5 min of the two loops", 5*T+30*time.Second)
		synctest.Wait()
		cancel()
		<-cutDone
		<-snapDone
		layer.mu.Lock()
		ts := append([]time.Time(nil), layer.times...)
		layer.mu.Unlock()
		sort.Slice(ts, func(i, j int) bool { return ts[i].Before(ts[j]) })
		if len(ts) == 0 || len(ts) > 6 {
			t.Fatalf("%d sending attempts in 5.5 min across the two loops; want 1 to 6 (one per T)", len(ts))
		}
		for i := 1; i < len(ts); i++ {
			if gap := ts[i].Sub(ts[i-1]); gap < T {
				t.Fatalf("sending attempts %d and %d of the volume %s apart (all: %v); want at least T = %s", i-1, i, gap, ts, T)
			}
		}
		t.Logf("%d sending attempts in 5.5 min, T = %s", len(ts), T)
	})
}

// sendsRemote creates objects of its own (as a record store's segments and
// roots): ObjectSendsIssued is its count.
type sendsRemote struct {
	storage.ChunkRemote
	n uint64
}

func (r sendsRemote) ObjectSendsIssued() uint64 { return r.n }

// The provider's remote wrappers forward the remote's own object creates
// to the layer (its send evidence): a wrapper that hid them would let a
// snapshot's lost root reply look like no send. The bound wrapper of a
// record-named volume reaches it through the close-bound one.
func TestTheRemoteWrappersForwardTheRemotesOwnSends(t *testing.T) {
	inner := &closeBoundRemote{ChunkRemote: sendsRemote{n: 7}}
	for _, r := range []storage.ChunkRemote{inner, &layoutBoundRemote{closeBoundRemote: inner}} {
		s, ok := r.(storage.ChunkObjectSends)
		if !ok || s.ObjectSendsIssued() != 7 {
			t.Fatalf("%T: forwards the remote's own sends %t (%v); want 7", r, ok, s)
		}
	}
	if n := (&closeBoundRemote{ChunkRemote: sendingNothing{}}).ObjectSendsIssued(); n != 0 {
		t.Fatalf("a remote that creates no objects of its own forwarded %d; want 0", n)
	}
}

type sendingNothing struct{ storage.ChunkRemote }

// bubbleTimePasses lets d of a synctest bubble's time pass: it waits for a
// context that ends after d, bounded by one that ends a minute later (the
// bubble's clock: t.Deadline is not readable inside a bubble). The clock
// moves only when every goroutine is blocked, so the loops under test run
// through exactly d of their time.
func bubbleTimePasses(t *testing.T, what string, d time.Duration) {
	t.Helper()
	passed, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	ctx, stop := context.WithTimeout(context.Background(), d+time.Minute)
	defer stop()
	if err := waits.Closed(ctx, what, passed.Done()); err != nil {
		t.Fatal(err)
	}
}
