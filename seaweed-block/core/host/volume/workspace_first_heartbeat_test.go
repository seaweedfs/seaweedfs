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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
// not serve, and keeps waiting: no guard is installed, so nothing fences it
// for good. Past the bound (one lease validity; shortened here), no sooner
// and not much later, /status names the wait first_heartbeat_unanswered.
// The wait is measured from its own start (a test hook); the tolerance covers
// the runtime's 50 ms poll.
func TestAHolderWhoseHeartbeatIsNeverAnsweredWaitsUnservedWithATypedReason(t *testing.T) {
	const bound, tolerance = 300 * time.Millisecond, 500 * time.Millisecond
	previous, previousHook := firstHeartbeatWait, firstHeartbeatWaitStarted
	waitStarted := make(chan time.Time, 1)
	firstHeartbeatWaitStarted = func(at time.Time) {
		select {
		case waitStarted <- at:
		default:
		}
	}
	t.Cleanup(func() { firstHeartbeatWait, firstHeartbeatWaitStarted = previous, previousHook })
	// The master replies, refusing every heartbeat (an ingest error), until told.
	s := &refusingServer{refuse: 1 << 30, code: codes.Internal}
	h, done := refusingRigDone(t, s, bound)
	var start time.Time
	select {
	case start = <-waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime never started waiting for the first answered heartbeat")
	}
	overdue := func() bool {
		w := h.MasterWaitStatus()
		return w != nil && w.Reason == "first_heartbeat_unanswered"
	}
	for !overdue() {
		if time.Since(start) > bound+tolerance {
			t.Fatalf("no first_heartbeat_unanswered wait reason %s after the wait began (bound %s): %+v", time.Since(start), bound, h.MasterWaitStatus())
		}
		time.Sleep(time.Millisecond)
	}
	if waited := time.Since(start); waited < bound {
		t.Fatalf("the wait was reported overdue after %s, before its %s bound", waited, bound)
	}
	if w := h.MasterWaitStatus(); !w.Since.Equal(start) {
		t.Fatalf("the overdue wait reports since %s, want the wait's start %s", w.Since, start)
	}
	time.Sleep(2 * bound) // well past the bound: still waiting, nothing installed
	select {
	case <-done:
		t.Fatal("the lease runtime returned instead of waiting for the first answered heartbeat")
	default:
	}
	if g := h.view.workspaceGuard.Load(); g != nil {
		t.Fatalf("a guard was installed before the first heartbeat was answered: %v", g.FenceCause())
	}
	if s.renewed() {
		t.Fatal("a holder with no answered heartbeat renewed")
	}
	if h.ProjectionView().Projection().Healthy {
		t.Fatal("a holder with no answered heartbeat serves")
	}
	s.answerFromNow() // answered late: the guard is installed and renews, without a restart
	runtimeAwait(t, "a renewal after the late answer", s.renewed)
	if overdue() {
		t.Fatal("the wait reason stays first_heartbeat_unanswered after the answer")
	}
}

// refusingServer is a master that refuses a holder's first refuse heartbeats
// with code (default Unavailable: its store slow or failing over; Internal:
// an ingest error, which is a reply) and answers the later ones. A renewal is granted, or refused as moved when moved is set
// (the assignment moved while the heartbeats were refused), or refused with
// renewErr when set.
type refusingServer struct {
	control.UnimplementedObservationServiceServer
	control.UnimplementedWorkspaceServiceServer
	refuse   int
	code     codes.Code
	// waitStarted receives when the lease runtime began waiting for the first
	// answered heartbeat (the rig's firstHeartbeatWaitStarted hook).
	waitStarted chan time.Time
	moved    bool
	renewErr error
	mu       sync.Mutex
	beats    int
	answered time.Time
	renewals int
}

func (s *refusingServer) ReportHeartbeat(context.Context, *control.HeartbeatReport) (*control.HeartbeatAck, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.beats++
	if s.beats <= s.refuse {
		code := s.code
		if code == codes.OK {
			code = codes.Unavailable
		}
		return nil, status.Error(code, "master refuses the heartbeat")
	}
	if s.answered.IsZero() {
		s.answered = time.Now()
	}
	return &control.HeartbeatAck{}, nil
}

func (s *refusingServer) RenewWorkspaceLease(_ context.Context, id *control.WorkspaceIdentity) (*control.WorkspaceLeaseFact, error) {
	s.mu.Lock()
	s.renewals++
	moved, renewErr := s.moved, s.renewErr
	s.mu.Unlock()
	if renewErr != nil {
		return nil, renewErr
	}
	if moved {
		st, err := status.New(codes.FailedPrecondition, "workspace moved to holder node-b at epoch 4").WithDetails(&control.WorkspaceLeaseRefusal{Kind: control.WorkspaceLeaseRefusal_MOVED})
		if err != nil {
			return nil, err
		}
		return nil, st.Err()
	}
	ttl := 5 * time.Second
	return &control.WorkspaceLeaseFact{VolumeId: id.VolumeId, ReplicaId: id.ReplicaId, Epoch: id.Epoch, ValidForNs: int64(ttl), ExpiresAtNs: time.Now().Add(ttl).UnixNano()}, nil
}

// answerFromNow makes the master answer every later heartbeat.
func (s *refusingServer) answerFromNow() {
	s.mu.Lock()
	s.refuse = s.beats
	s.mu.Unlock()
}

func (s *refusingServer) renewed() bool { _, n := s.state(); return n > 0 }

func (s *refusingServer) state() (answered time.Time, renewals int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.answered, s.renewals
}

// refuseThenAnswer waits (bounded) for the lease runtime to report the start
// of its first-heartbeat wait, then lets s refuse every heartbeat until three
// bounds past that start, checking that the holder neither renews nor serves
// (the projection is read before the server state, which cannot change:
// nothing is answered yet), then makes s answer from now on. The answer comes
// after the runtime's own bound, whenever the runtime started.
func refuseThenAnswer(t *testing.T, h *Host, s *refusingServer, bound time.Duration) {
	t.Helper()
	var start time.Time
	select {
	case start = <-s.waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime never started waiting for the first answered heartbeat")
	}
	for end := start.Add(3 * bound); time.Now().Before(end); time.Sleep(time.Millisecond) {
		healthy := h.ProjectionView().Projection().Healthy
		if answered, renewals := s.state(); !answered.IsZero() || renewals > 0 || healthy {
			t.Fatalf("before any answer: answered=%v renewals=%d healthy=%v", !answered.IsZero(), renewals, healthy)
		}
	}
	s.answerFromNow()
}

// refusingRig starts an assigned holder (epoch 3) with a 20 ms heartbeat
// against s, its first-heartbeat bound shortened to bound, and its lease
// runtime. Cleanup cancels the runtime and joins it before teardown.
func refusingRig(t *testing.T, s *refusingServer, bound time.Duration) *Host {
	t.Helper()
	h, _ := refusingRigDone(t, s, bound)
	return h
}

// refusingRigDone is refusingRig, also returning the lease runtime's done.
func refusingRigDone(t *testing.T, s *refusingServer, bound time.Duration) (*Host, <-chan struct{}) {
	t.Helper()
	previous := firstHeartbeatWait
	firstHeartbeatWait = bound
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterObservationServiceServer(srv, s)
	control.RegisterWorkspaceServiceServer(srv, s)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)
	t.Cleanup(func() { firstHeartbeatWait = previous })
	// Record the runtime's wait start for refuseThenAnswer, after any hook the
	// test installed (both are told).
	s.waitStarted = make(chan time.Time, 1)
	previousHook := firstHeartbeatWaitStarted
	firstHeartbeatWaitStarted = func(at time.Time) {
		if previousHook != nil {
			previousHook(at)
		}
		select {
		case s.waitStarted <- at:
		default:
		}
	}
	t.Cleanup(func() { firstHeartbeatWaitStarted = previousHook })
	h := workspaceRuntimeHostEvery(t, ln.Addr().String(), true, 20*time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	h.Start()
	go func() {
		defer close(done)
		_ = h.RunWorkspaceLease(ctx, func(context.Context, *control.WorkspaceIdentity) (uint64, error) { return 0, nil })
	}()
	t.Cleanup(func() {
		cancel()
		joinOrFailStop(done, 10*time.Second)
	})
	return h, done
}

// A holder whose first heartbeats are refused for longer than the bound (the
// master's store failing over) neither renews nor serves while they are
// refused, and serves once this process's own heartbeat is answered and a
// renewal is granted: no restart. (v1.1.2 rc: the guard was installed fenced
// at the bound, for good.)
func TestAHolderWhoseFirstHeartbeatsAreRefusedPastTheBoundServesOnceAnswered(t *testing.T) {
	const bound = 100 * time.Millisecond
	s := &refusingServer{refuse: 1 << 30} // Unavailable until told
	h := refusingRig(t, s, bound)
	refuseThenAnswer(t, h, s, bound)
	runtimeAwait(t, "serving after the first answered heartbeat and a granted renewal", func() bool {
		return h.ProjectionView().Projection().Healthy
	})
	if _, renewals := s.state(); renewals == 0 {
		t.Fatal("the holder serves without a granted renewal")
	}
	if g := h.view.workspaceGuard.Load(); g == nil || g.FenceCause() != "" {
		t.Fatalf("the serving holder's guard is missing or fenced: %v", g)
	}
}

// Twin: the assignment moves while the first heartbeats are refused. The
// late answer leads to a renewal, which the master refuses as moved: the
// holder never serves.
func TestAHolderWhoseAssignmentMovedWhileItsFirstHeartbeatsWereRefusedNeverServes(t *testing.T) {
	const bound = 100 * time.Millisecond
	s := &refusingServer{refuse: 1 << 30, moved: true}
	h := refusingRig(t, s, bound)
	refuseThenAnswer(t, h, s, bound)
	runtimeAwait(t, "a renewal after the late answer", func() bool { _, n := s.state(); return n > 0 })
	end := time.Now().Add(time.Second)
	for time.Now().Before(end) {
		if h.ProjectionView().Projection().Healthy {
			t.Fatal("a holder whose assignment moved serves after its late first heartbeat answer")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Once this process's first heartbeat is answered, the wait is no longer
// named first_heartbeat_unanswered, also while the renewal that follows is
// refused (a busy store, not a final refusal). The renewal counter shows the
// renewal reached the master; the check is only that the old reason is gone.
func TestAnAnsweredFirstHeartbeatEndsTheUnansweredWaitReason(t *testing.T) {
	const bound = 100 * time.Millisecond
	s := &refusingServer{refuse: 1 << 30, code: codes.Internal, renewErr: status.Error(codes.Aborted, "master store busy")}
	h := refusingRig(t, s, bound)
	runtimeAwait(t, "first_heartbeat_unanswered while the heartbeats are refused past the bound", func() bool {
		w := h.MasterWaitStatus()
		return w != nil && w.Reason == "first_heartbeat_unanswered"
	})
	s.answerFromNow() // only after the reason was seen
	runtimeAwait(t, "a renewal after the late answer", func() bool { _, n := s.state(); return n > 0 })
	if w := h.MasterWaitStatus(); w == nil || w.Reason == "first_heartbeat_unanswered" {
		t.Fatalf("after the answer the wait reason is %+v, want it no longer first_heartbeat_unanswered", w)
	}
	if h.ProjectionView().Projection().Healthy {
		t.Fatal("a holder whose renewal was refused serves")
	}
}
