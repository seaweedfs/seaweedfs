package durable_test

import (
	"context"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// heldCASRemote holds the first record commit after it is armed until
// released, ignoring the caller's cancellation (a worker past its cancel).
type heldCASRemote struct {
	*chunkstore.LayoutRemote
	armed   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (r *heldCASRemote) hold() {
	if r.armed.CompareAndSwap(true, false) {
		close(r.entered)
		<-r.release
	}
}

func (r *heldCASRemote) CASHead(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead) (uint64, error) {
	r.hold()
	return r.LayoutRemote.CASHead(ctx, expected, next)
}

func (r *heldCASRemote) CASHeadDelta(ctx context.Context, expected storage.ChunkHeadVersion, next storage.ChunkHead, changes map[uint64]*storage.ChunkRef) (uint64, error) {
	r.hold()
	return r.LayoutRemote.CASHeadDelta(ctx, expected, next, changes)
}

// stacksWith reports whether any goroutine's stack contains every part.
func stacksWith(parts ...string) bool {
	buf := make([]byte, 1<<22)
	buf = buf[:runtime.Stack(buf, true)]
	for _, g := range strings.Split(string(buf), "\n\n") {
		all := true
		for _, p := range parts {
			all = all && strings.Contains(g, p)
		}
		if all {
			return true
		}
	}
	return false
}

// The join is the serialisation: a loop worker held past its cancellation
// (its cut's record commit at the store, never cancelled mid-flight) keeps
// the detach in stopChunkLoop; the layer's Detach is not entered until that
// worker has returned. Removing the join is red: the detach enters
// chunkLayerImpl.Detach (or returns) while the worker is still held.
func TestBlock12DetachWaitsForAHeldLoopWorkerBeforeTheLayersDetach(t *testing.T) {
	fixture := testutil.NewLayoutFixture(t, "v1", pcBlocks, pcChunkBlocks)
	remote := &heldCASRemote{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(remote.release) }) }
	cfg := durable.ProviderConfig{
		Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096,
		NumBlocks: pcBlocks, ChunkBlocks: pcChunkBlocks,
		ChunkCaptureInterval: time.Second,
	}
	fixture.Configure(&cfg)
	cfg.ChunkLayoutRemoteFor = func(_ string, me layout.HolderID) (storage.ChunkRemote, error) {
		inner, err := chunkstore.NewLayoutRemote(fixture.Catalog, fixture.Ref, me)
		if err != nil {
			return nil, err
		}
		remote.LayoutRemote = inner
		return remote, nil
	}
	p, err := durable.NewDurableProvider(cfg, v1View())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	t.Cleanup(release) // runs before the provider's close
	s := openRecovered(t, p)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	remote.armed.Store(true)
	if _, err := s.Write(1, block(0x01)); err != nil {
		t.Fatal(err)
	}
	if err := waits.Closed(ctx, "the loop's cut held at its record commit", remote.entered); err != nil {
		release()
		t.Fatal(err)
	}
	if !stacksWith("durable.(*DurableProvider).chunkLoop(") {
		release()
		t.Fatal("the held commit is not the cut loop's: nothing to pin")
	}
	type detachResult struct {
		head storage.ChunkHead
		err  error
	}
	detached := make(chan detachResult, 1)
	go func() {
		r, _, err := p.DetachVolume(ctx, "v1")
		detached <- detachResult{r.Head, err}
	}()
	inLayerDetach := func() bool { return stacksWith("storage.(*chunkLayerImpl).Detach(") }
	if err := waits.Poll(ctx, "the detach waiting for the held loop worker in its join", 5*time.Millisecond, func(context.Context) (bool, error) {
		if inLayerDetach() {
			return true, nil
		}
		select {
		case r := <-detached:
			detached <- r
			return true, nil
		default:
		}
		return stacksWith("DetachVolume", "stopChunkLoop"), nil
	}); err != nil {
		release()
		t.Fatal(err)
	}
	for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); {
		if inLayerDetach() {
			release()
			t.Fatal("the layer's Detach was entered while the loop's worker was still held")
		}
		select {
		case r := <-detached:
			release()
			t.Fatalf("the detach returned (%v %v) while the loop's worker was still held", r.head.State, r.err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	release()
	select {
	case r := <-detached:
		if r.err != nil || r.head.State != storage.ChunkHeadDetached {
			t.Fatalf("the detach after the worker returned: %v %v", r.head.State, r.err)
		}
	case <-ctx.Done():
		t.Fatal("the detach did not return after the loop's worker was released")
	}
}
