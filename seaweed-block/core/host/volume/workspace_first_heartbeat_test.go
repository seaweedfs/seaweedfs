package volume

import (
	"context"
	"net"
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
// within a bound, before the host and the server close.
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
		select {
		case <-ch:
		case <-time.After(10 * time.Second):
			t.Error("the lease runtime did not return within 10s of its cancellation")
		}
	})
	return h, started, ch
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
// validity; shortened here), no less, then installs its guard fenced and
// returns.
func TestAHolderWhoseHeartbeatIsNeverAnsweredFencesRatherThanServes(t *testing.T) {
	const bound = 300 * time.Millisecond
	previous := firstHeartbeatWait
	firstHeartbeatWait = bound
	t.Cleanup(func() { firstHeartbeatWait = previous })
	s := newOrderServer() // never released
	h, started, done := firstHeartbeatRig(t, s)
	select {
	case <-s.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the holder's first heartbeat never reached the master")
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime kept waiting past the bound instead of fencing")
	}
	if waited := time.Since(started); waited < bound {
		t.Fatalf("the lease runtime fenced after %s, before its %s bound", waited, bound)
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
