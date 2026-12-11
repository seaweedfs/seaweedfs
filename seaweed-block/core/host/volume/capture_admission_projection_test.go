package volume

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
)

// gatedProjector is the replica adapter seen from the view: its projection
// blocks while the gate is closed, as the adapter's does while another
// goroutine holds the adapter's lock. It signals each read's start
// (entered) and counts the reads in progress.
type gatedProjector struct {
	mu      sync.Mutex
	gate    chan struct{}
	healthy bool
	entered chan struct{}
	active  atomic.Int64
}

func newGatedProjector() *gatedProjector {
	g := &gatedProjector{gate: make(chan struct{}), healthy: true, entered: make(chan struct{}, 256)}
	close(g.gate)
	return g
}

func (g *gatedProjector) hold() {
	g.mu.Lock()
	g.gate = make(chan struct{})
	g.mu.Unlock()
}

func (g *gatedProjector) release() {
	g.mu.Lock()
	select {
	case <-g.gate:
	default:
		close(g.gate)
	}
	g.mu.Unlock()
}

func (g *gatedProjector) setHealthy(h bool) {
	g.mu.Lock()
	g.healthy = h
	g.mu.Unlock()
}

func (g *gatedProjector) Projection() engine.ReplicaProjection {
	g.active.Add(1)
	defer g.active.Add(-1)
	g.mu.Lock()
	gate, healthy := g.gate, g.healthy
	g.mu.Unlock()
	select {
	case g.entered <- struct{}{}:
	default:
	}
	<-gate
	mode := engine.ModeHealthy
	if !healthy {
		mode = engine.ModeDegraded
	}
	return engine.ReplicaProjection{Mode: mode, Epoch: 3, EndpointVersion: 1}
}

// drainEntered empties the read-start signals seen so far.
func (g *gatedProjector) drainEntered() {
	for {
		select {
		case <-g.entered:
		default:
			return
		}
	}
}

// awaitEntered waits for a projection read to start, at most d; on expiry it
// releases the gate and fails.
func (g *gatedProjector) awaitEntered(t *testing.T, d time.Duration, what string) {
	t.Helper()
	select {
	case <-g.entered:
	case <-time.After(d):
		g.release()
		t.Fatalf("%s never read the projection", what)
	}
}

// awaitDrained waits until no projection read is in progress, at most d.
func (g *gatedProjector) awaitDrained(t *testing.T, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	for g.active.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("%d projection reads still in progress after the release", g.active.Load())
		}
		time.Sleep(time.Millisecond)
	}
}

// gatedFixture is a walstore-chunk volume v1 under the real provider, whose
// view is the host's real AdapterProjectionView over a gated projector, with
// one block written; ctl cuts it. It owns the provider's one Close: a test
// that closes calls closeAsync, and the fixture's cleanup releases the gate,
// then joins that original Close (or starts it) within 20 s and fail-stops
// the bounded child if it survives, before any resource is removed.
type gatedFixture struct {
	proj     *gatedProjector
	dp       *durable.DurableProvider
	ctl      ChunkControl
	closed   chan struct{} // closed when the original Close returns; nil until started
	closeErr error         // the original Close's result, set before closed closes
}

// closeAsync starts the provider's one Close (once) and returns the channel
// closed when that original Close returns; closeErr is then its result.
func (f *gatedFixture) closeAsync() chan struct{} {
	if f.closed == nil {
		f.closed = make(chan struct{})
		go func(done chan struct{}) {
			f.closeErr = f.dp.Close()
			close(done)
		}(f.closed)
	}
	return f.closed
}

func gatedVolume(t *testing.T) *gatedFixture {
	t.Helper()
	ctx := context.Background()
	fixture := testutil.NewLayoutFixture(t, "v1", 256, 16)
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
	fixture.Configure(&cfg)
	proj := newGatedProjector()
	dp, err := durable.NewDurableProvider(cfg, NewAdapterProjectionView(proj, "v1", "r1", nil))
	if err != nil {
		t.Fatal(err)
	}
	f := &gatedFixture{proj: proj, dp: dp}
	t.Cleanup(func() {
		proj.release()
		select {
		case <-f.closeAsync():
		case <-time.After(20 * time.Second):
			failStop(t, "the provider's original Close survived 20 s after the release")
		}
		t.Log("cleanup: the original Close joined")
	})
	s, err := dp.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dp.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	f.ctl = NewChunkControl(dp, fixture.Catalog, fixture.Ref)
	return f
}

// cutAsync starts a cut of v1 under a cancellable context. Its cleanup
// (run before the fixture's) cancels it, releases the gate and joins the
// cut's worker within 20 s, fail-stopping the bounded child if it survives.
func cutAsync(t *testing.T, f *gatedFixture) (chan error, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	fin := make(chan struct{})
	t.Cleanup(func() {
		cancel()
		f.proj.release()
		select {
		case <-fin:
		case <-time.After(20 * time.Second):
			failStop(t, "a cut's worker survived its cancellation and the release")
		}
	})
	go func() {
		defer close(fin)
		_, err := f.ctl.Cut(ctx, "v1", 0)
		done <- err
	}()
	return done, cancel
}

// joinCut waits for a cut's result at most d. On expiry it releases the gate
// and cancels the cut: a cut that then ends fails the test (the capture was
// held behind the projection), and one that survives d more fail-stops the
// bounded child.
func joinCut(t *testing.T, proj *gatedProjector, done chan error, cancel context.CancelFunc, d time.Duration, what string) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(d):
	}
	proj.release()
	cancel()
	select {
	case <-done:
		t.Fatalf("%s: still waiting after %v (the capture stayed held behind the projection); it ended only after the release", what, d)
	case <-time.After(d):
		failStop(t, "%s: still waiting after %v, and after the release and its cancellation", what, d)
	}
	return nil
}

// A cut whose capture admission is waiting on the projection (the adapter's
// lock held elsewhere) ends when the cut is cancelled, with the
// cancellation, instead of holding the capture until the lock frees; the
// next cut, with the lock free, publishes. Control: the admission still
// refuses a primary that is not healthy.
func TestACutWaitingOnTheProjectionEndsWhenCancelled(t *testing.T) {
	if !inChild(t) {
		return
	}
	f := gatedVolume(t)
	f.proj.drainEntered()
	f.proj.hold()
	done, cancel := cutAsync(t, f)
	f.proj.awaitEntered(t, 3*time.Second, "the cut's admission")
	cancel()
	if err := joinCut(t, f.proj, done, cancel, 3*time.Second, "cancelled cut"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled cut: %v; want context.Canceled", err)
	}
	f.proj.release()
	f.proj.awaitDrained(t, 3*time.Second)
	done, cancel = cutAsync(t, f)
	if err := joinCut(t, f.proj, done, cancel, 30*time.Second, "next cut"); err != nil {
		t.Fatalf("the next cut, with the lock free: %v", err)
	}
	f.proj.setHealthy(false)
	done, cancel = cutAsync(t, f)
	if err := joinCut(t, f.proj, done, cancel, 30*time.Second, "unhealthy cut"); !errors.Is(err, durable.ErrChunkNotPrimary) {
		t.Fatalf("a cut on a primary that is not healthy: %v; want ErrChunkNotPrimary", err)
	}
}

// Close returns, without error, while a capture admission's projection read
// is blocked on the adapter's lock: shutdown never waits on that lock. The
// test's own watchdog (20 s) bounds the original Close, independent of its
// own bound; the fixture joins that same Close, and the read ends after the
// release.
func TestCloseReturnsWhileTheProjectionIsHeld(t *testing.T) {
	if !inChild(t) {
		return
	}
	f := gatedVolume(t)
	f.proj.drainEntered()
	f.proj.hold()
	done, cancel := cutAsync(t, f)
	f.proj.awaitEntered(t, 3*time.Second, "the cut's admission")
	cancel()
	joinCut(t, f.proj, done, cancel, 3*time.Second, "cancelled cut")
	select {
	case <-f.closeAsync():
		if f.closeErr != nil {
			t.Fatalf("Close: %v", f.closeErr)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Close waited on the blocked projection read past its bound")
	}
	if f.proj.active.Load() != 1 {
		t.Fatalf("%d reads in progress after Close; want the one blocked read", f.proj.active.Load())
	}
	f.proj.release()
	f.proj.awaitDrained(t, 3*time.Second)
}

// The failure paths' control: a test that fails early, with a cut blocked
// on the held projection, still cancels and joins that cut and then joins
// the provider's original Close in its cleanup, with no fail-stop.
func TestCaptureAdmissionCleanupOnAnEarlyFailure(t *testing.T) {
	if os.Getenv("HOST_INJECT") == "early" {
		if inBoundedChild(t) {
			f := gatedVolume(t)
			f.proj.drainEntered()
			f.proj.hold()
			cutAsync(t, f)
			f.proj.awaitEntered(t, 3*time.Second, "the cut's admission")
			t.Fatal("injected early failure")
		}
		return
	}
	out, err := runBoundedChild(t.Name(), boundedChildBound, "HOST_INJECT=early")
	if err == nil || !strings.Contains(out, "injected early failure") {
		t.Fatalf("early failure: %v\n%s", err, out)
	}
	if !strings.Contains(out, "cleanup: the original Close joined") || strings.Contains(out, "FAIL-STOP") {
		t.Fatalf("early failure: want the cut and the original Close joined, no fail-stop:\n%s", out)
	}
}
