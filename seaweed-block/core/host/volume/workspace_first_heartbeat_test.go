package volume

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
)

// orderServer is a master's two holder-facing services on one listener: it
// records the order in which a holder's heartbeats and lease renewals
// arrive, and holds the FIRST heartbeat open until released (a slow first
// report, as after a master restart or a congested link). entered closes
// when that first heartbeat is inside the handler: from then on the
// heartbeat is in flight and not yet answered.
type orderServer struct {
	control.UnimplementedObservationServiceServer
	control.UnimplementedWorkspaceServiceServer
	mu        sync.Mutex
	events    []string
	heartbeat int
	entered   chan struct{}
	release   chan struct{}
}

func newOrderServer() *orderServer {
	return &orderServer{entered: make(chan struct{}), release: make(chan struct{})}
}

func (s *orderServer) record(e string) {
	s.mu.Lock()
	s.events = append(s.events, e)
	s.mu.Unlock()
}

func (s *orderServer) ReportHeartbeat(ctx context.Context, r *control.HeartbeatReport) (*control.HeartbeatAck, error) {
	s.mu.Lock()
	s.heartbeat++
	first := s.heartbeat == 1
	s.mu.Unlock()
	if first {
		close(s.entered)
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	incarnation := ""
	if slots := r.GetSlots(); len(slots) > 0 {
		incarnation = slots[0].GetIncarnation()
	}
	s.record("heartbeat incarnation=" + incarnation)
	return &control.HeartbeatAck{}, nil
}

func (s *orderServer) RenewWorkspaceLease(_ context.Context, id *control.WorkspaceIdentity) (*control.WorkspaceLeaseFact, error) {
	s.record("renewal")
	ttl := 5 * time.Second
	return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: id.ReplicaId, Epoch: id.Epoch, ValidForNs: int64(ttl), ExpiresAtNs: time.Now().Add(ttl).UnixNano()}, nil
}

func (s *orderServer) snapshot() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.events...)
}

func (s *orderServer) renewed() bool {
	for _, e := range s.snapshot() {
		if e == "renewal" {
			return true
		}
	}
	return false
}

// firstHeartbeatRig starts an already-assigned holder (epoch 3, so the lease
// runtime may start at once) against s: its heartbeat loop and its lease
// runtime. started is when the lease runtime was started; done closes when it
// returns (any number of readers). Cleanup cancels the runtime and joins it
// within a bound, before the host and the server close; a failed join stops
// the test binary (joinOrFailStop), so nothing is torn down under it.
func firstHeartbeatRig(t *testing.T, s *orderServer) (h *Host, started time.Time, done <-chan struct{}) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterObservationServiceServer(srv, s)
	control.RegisterWorkspaceServiceServer(srv, s)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	h = workspaceRuntimeHost(t, ln.Addr().String(), true) // its cleanup closes the host (joins the heartbeat loop)
	ctx, cancel := context.WithCancel(context.Background())
	ch := make(chan struct{})
	h.Start()
	started = time.Now()
	go func() {
		defer close(ch)
		_ = h.RunWorkspaceLease(ctx, func(context.Context, *control.WorkspaceIdentity) (uint64, error) { return 0, nil })
	}()
	t.Cleanup(func() {
		cancel()
		joinOrFailStop(ch, 10*time.Second)
	})
	return h, started, ch
}

// joinOrFailStop waits for done within bound. On timeout it ends the test
// binary at once (os.Exit, no unwinding): a panic would still run the
// cleanups after it (testing runs the rest when one panics), which close the
// host and the server and restore shared settings under a lease runtime
// that is still running.
func joinOrFailStop(done <-chan struct{}, bound time.Duration) {
	select {
	case <-done:
	case <-time.After(bound):
		fmt.Fprintln(os.Stderr, "the lease runtime did not return within "+bound.String()+" of its cancellation; refusing teardown under a live worker")
		os.Exit(3)
	}
}

// The rig's join fail-stops before teardown. A child test binary registers a
// teardown cleanup (it writes a marker file) and, after it, the join: with a
// worker that never returns the child exits with status 3 and the marker is
// absent (no teardown ran); with a worker that returned it passes and the
// marker is present.
func TestAFailedRuntimeJoinFailStopsBeforeTeardown(t *testing.T) {
	if marker := os.Getenv("JOIN_FAILSTOP_MARKER"); marker != "" {
		t.Cleanup(func() { _ = os.WriteFile(marker, []byte("teardown ran"), 0o644) }) // the later teardown
		done := make(chan struct{})
		if os.Getenv("JOIN_FAILSTOP_JOINED") == "true" {
			close(done)
		}
		t.Cleanup(func() { joinOrFailStop(done, 50*time.Millisecond) }) // runs first
		return
	}
	for _, joined := range []bool{false, true} {
		marker := filepath.Join(t.TempDir(), "teardown-ran")
		// The child is bounded: a join that hangs is killed at the deadline
		// and fails here as a timeout, never as the expected exit 3.
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1", "-test.timeout=20s")
		cmd.WaitDelay = 5 * time.Second
		cmd.Env = append(os.Environ(), "JOIN_FAILSTOP_MARKER="+marker, "JOIN_FAILSTOP_JOINED="+strconv.FormatBool(joined))
		out, err := cmd.CombinedOutput() // returns only after the child is reaped (killed at the deadline if need be)
		timedOut := ctx.Err() != nil
		cancel()
		if timedOut {
			t.Fatalf("joined=%v: the child did not finish within 30s (killed): %v\n%s", joined, err, out)
		}
		_, statErr := os.Stat(marker)
		var exit *exec.ExitError
		switch {
		case joined && (err != nil || statErr != nil):
			t.Fatalf("a returned worker: child %v, teardown marker %v\n%s", err, statErr, out)
		case !joined && !(errors.As(err, &exit) && exit.ExitCode() == 3):
			t.Fatalf("a worker that never returned: child %v, want exit status 3\n%s", err, out)
		case !joined && statErr == nil:
			t.Fatalf("a worker that never returned: the later teardown ran\n%s", out)
		case !joined && !strings.Contains(string(out), "refusing teardown under a live worker"):
			t.Fatalf("a worker that never returned: no cause in the output\n%s", out)
		}
	}
}

// Identity check (1) of the v1.1.2 bound: a v1.1 holder's first lease
// renewal on start follows its first ANSWERED heartbeat, which names its
// incarnation. Until then the master holds only its predecessor's report for
// the volume, and a renewal would be judged on that report. The window is
// witnessed open: the first heartbeat is inside the master's handler, held
// there, while the lease runtime has every chance to renew; once it is
// answered, a renewal follows.
func TestAHolderRenewsOnlyAfterItsFirstHeartbeatWithItsIncarnation(t *testing.T) {
	s := newOrderServer()
	h, _, _ := firstHeartbeatRig(t, s)
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the holder's first heartbeat never reached the master")
	}
	// The heartbeat is in flight and unanswered: the window is open.
	time.Sleep(500 * time.Millisecond)
	if s.renewed() {
		t.Fatalf("the holder renewed its lease while its first heartbeat was in flight: %v", s.snapshot())
	}
	close(s.release)
	runtimeAwait(t, "a renewal after the first heartbeat", s.renewed)
	events := s.snapshot()
	if len(events) == 0 || events[0] == "renewal" {
		t.Fatalf("first event %v, want the first heartbeat", events)
	}
	if events[0] != "heartbeat incarnation="+h.incarnation || h.incarnation == "" {
		t.Fatalf("the first heartbeat %q does not name this process's incarnation %q", events[0], h.incarnation)
	}
}

// A holder whose first heartbeat is never answered does not renew and does
// not serve: the lease runtime waits the configured bound (one lease
// validity; shortened here), no less and not much more, then installs its
// guard fenced and returns. The wait is measured from its own start (a test
// hook), to its return; the tolerance covers the runtime's 50 ms poll and
// the fenced guard's install and drain.
func TestAHolderWhoseHeartbeatIsNeverAnsweredFencesRatherThanServes(t *testing.T) {
	const bound, tolerance = 300 * time.Millisecond, 500 * time.Millisecond
	previous, previousHook := firstHeartbeatWait, firstHeartbeatWaitStarted
	waitStarted := make(chan time.Time, 1)
	firstHeartbeatWait = bound
	firstHeartbeatWaitStarted = func(at time.Time) {
		select {
		case waitStarted <- at:
		default:
		}
	}
	t.Cleanup(func() { firstHeartbeatWait, firstHeartbeatWaitStarted = previous, previousHook })
	s := newOrderServer() // never released
	h, _, done := firstHeartbeatRig(t, s)
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the holder's first heartbeat never reached the master")
	}
	var start time.Time
	select {
	case start = <-waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime never started waiting for the first answered heartbeat")
	}
	select { // suite protection only; the bound is checked below
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime kept waiting past the bound instead of fencing")
	}
	switch waited := time.Since(start); {
	case waited < bound:
		t.Fatalf("the lease runtime fenced after %s, before its %s bound", waited, bound)
	case waited > bound+tolerance:
		t.Fatalf("the lease runtime fenced after %s, past its %s bound plus %s", waited, bound, tolerance)
	}
	if s.renewed() {
		t.Fatalf("a holder with no answered heartbeat renewed: %v", s.snapshot())
	}
	guard := h.view.workspaceGuard.Load()
	if guard == nil || !strings.Contains(guard.FenceCause(), "no heartbeat of this process answered within "+bound.String()) {
		t.Fatalf("the guard was not installed fenced with the unanswered-heartbeat cause and its bound: %v", guard)
	}
	if h.ProjectionView().Projection().Healthy {
		t.Fatal("a holder with no answered heartbeat serves")
	}
}
