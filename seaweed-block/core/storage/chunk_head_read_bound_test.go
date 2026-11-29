package storage

import (
	"context"
	"errors"
	"testing"
	"time"
)

// readRemote records the context its GetHead got; bounds says whether it
// declares that it bounds its own HEAD step.
type readRemote struct {
	chunkRemote
	bounds   bool
	deadline bool
	at       time.Time
	err      error
	fetch    AttachFetch
	perFetch bool
}

func (r *readRemote) BoundsHeadStep() bool { return r.bounds }

func (r *readRemote) GetHead(ctx context.Context) (chunkHead, error) {
	r.at, r.deadline = ctx.Deadline()
	r.err = ctx.Err()
	r.fetch, r.perFetch = AttachFetchFrom(ctx)
	return chunkHead{}, nil
}

// A whole-manifest HEAD read from a remote that bounds its own step is read
// fetch by fetch: each fetch bounded by the HEAD operation limit, the read as
// a whole only by the caller (its segment count grows with the volume). Any
// other remote's read is bounded as one call, as before.
func TestAWholeHeadReadIsBoundedPerFetchWhenTheRemoteBoundsItsStep(t *testing.T) {
	stepped := &readRemote{bounds: true}
	if _, err := readChunkHead(context.Background(), stepped); err != nil {
		t.Fatal(err)
	}
	if stepped.deadline || !stepped.perFetch || stepped.fetch.Bound != chunkHeadOperationTimeout {
		t.Fatalf("a remote that bounds its step: deadline=%v per-fetch=%v bound=%v; want no deadline and a per-fetch bound of %v",
			stepped.deadline, stepped.perFetch, stepped.fetch.Bound, chunkHeadOperationTimeout)
	}
	plain := &readRemote{bounds: false}
	if _, err := readChunkHead(context.Background(), plain); err != nil {
		t.Fatal(err)
	}
	if !plain.deadline || plain.perFetch {
		t.Fatalf("a remote that does not bound its step: deadline=%v per-fetch=%v; want the whole read bounded", plain.deadline, plain.perFetch)
	}
}

// A caller's deadline and cancellation reach a stepped whole read: the
// per-fetch bound is added, the caller's context is kept.
func TestAWholeHeadReadKeepsTheCallersDeadlineAndCancellation(t *testing.T) {
	want := time.Now().Add(time.Hour)
	ctx, cancel := context.WithDeadline(context.Background(), want)
	defer cancel()
	stepped := &readRemote{bounds: true}
	if _, err := readChunkHead(ctx, stepped); err != nil {
		t.Fatal(err)
	}
	if !stepped.deadline || !stepped.at.Equal(want) || !stepped.perFetch {
		t.Fatalf("caller deadline: got deadline=%v at=%v per-fetch=%v; want the caller's %v with the per-fetch bound", stepped.deadline, stepped.at, stepped.perFetch, want)
	}
	gone, stop := context.WithCancel(context.Background())
	stop()
	if _, err := readChunkHead(gone, stepped); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(stepped.err, context.Canceled) {
		t.Fatalf("caller cancellation: the read's context reports %v; want context.Canceled", stepped.err)
	}
}

// gatedRootRemote reads HEAD's whole identity alone and runs during while it
// does, so a test can observe the cut while the read is in progress.
type gatedRootRemote struct {
	*fakeChunkRemote
	during func()
}

func (r *gatedRootRemote) GetHeadRoot(ctx context.Context) (ChunkHead, error) {
	if r.during != nil {
		r.during()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.head
	return ChunkHead{Gen: h.Gen, Epoch: h.Epoch, Holder: h.Holder, RemoteLSN: h.RemoteLSN, State: h.State, DetachedBy: h.DetachedBy}, nil
}

// A no-op cut's identity read is the cut's settle phase and its time counts
// as HEAD read-back, as the whole read it replaces did.
func TestANoOpCutsRootReadIsTheSettlePhaseAndCountsItsTime(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	r := &gatedRootRemote{fakeChunkRemote: f}
	layer := mustAttach(t, s, r, ctConfig(1))
	if _, err := s.Write(0, makeBlock(4096, 0x42)); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	impl := layer.(*chunkLayerImpl)
	const pause = 20 * time.Millisecond
	phase := ""
	r.during = func() {
		if c := impl.Stats().CurrentCut; c != nil {
			phase = c.Phase
		}
		time.Sleep(pause)
	}
	res, err := layer.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if !res.Noop {
		t.Fatalf("setup: the second cut was not a no-op: %+v", res)
	}
	if phase != "settle" {
		t.Fatalf("phase during the no-op cut's identity read: %q; want settle", phase)
	}
	if got := time.Duration(res.Stats.HeadReadbackNs); got < pause {
		t.Fatalf("HEAD read-back time %v; want at least the %v the identity read took", got, pause)
	}
}
