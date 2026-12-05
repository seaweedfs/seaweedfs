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
// report, as after a master restart or a congested link).
type orderServer struct {
	control.UnimplementedObservationServiceServer
	control.UnimplementedWorkspaceServiceServer
	mu        sync.Mutex
	events    []string
	heartbeat int
	release   chan struct{}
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

// Identity check (1) of the v1.1.2 bound: a v1.1 holder's first lease
// renewal on start follows its first heartbeat, which names its incarnation.
// Until then the master holds only its predecessor's report for the volume,
// and a renewal would be judged on that report. The first heartbeat is held
// open; no renewal may arrive before it, and one follows once it is answered.
func TestAHolderRenewsOnlyAfterItsFirstHeartbeatWithItsIncarnation(t *testing.T) {
	s := &orderServer{release: make(chan struct{})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterObservationServiceServer(srv, s)
	control.RegisterWorkspaceServiceServer(srv, s)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	// An already-assigned volume (epoch 3): the lease runtime may start at once.
	h := workspaceRuntimeHost(t, ln.Addr().String(), true)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h.Start()
	go func() {
		_ = h.RunWorkspaceLease(ctx, func(context.Context, *control.WorkspaceIdentity) (uint64, error) { return 0, nil })
	}()

	// Give the lease runtime every chance to renew while the first heartbeat
	// is still held.
	time.Sleep(500 * time.Millisecond)
	for _, e := range s.snapshot() {
		if e == "renewal" {
			t.Fatalf("the holder renewed its lease before its first heartbeat was answered: %v", s.snapshot())
		}
	}
	close(s.release)
	runtimeAwait(t, "a renewal after the first heartbeat", func() bool {
		for _, e := range s.snapshot() {
			if e == "renewal" {
				return true
			}
		}
		return false
	})
	events := s.snapshot()
	if len(events) == 0 || events[0] == "renewal" {
		t.Fatalf("first event %v, want the first heartbeat", events)
	}
	if events[0] != "heartbeat incarnation="+h.incarnation || h.incarnation == "" {
		t.Fatalf("the first heartbeat %q does not name this process's incarnation %q", events[0], h.incarnation)
	}
}

// A holder whose first heartbeat is never answered does not renew and does
// not serve: once the wait passes one lease validity, the lease runtime
// installs its guard fenced (the safe direction) and returns.
func TestAHolderWhoseHeartbeatIsNeverAnsweredFencesRatherThanServes(t *testing.T) {
	previous := firstHeartbeatWait
	firstHeartbeatWait = 300 * time.Millisecond
	t.Cleanup(func() { firstHeartbeatWait = previous })
	s := &orderServer{release: make(chan struct{})} // never released
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterObservationServiceServer(srv, s)
	control.RegisterWorkspaceServiceServer(srv, s)
	go srv.Serve(ln)
	t.Cleanup(srv.Stop)

	h := workspaceRuntimeHost(t, ln.Addr().String(), true)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	h.Start()
	done := make(chan error, 1)
	go func() {
		done <- h.RunWorkspaceLease(ctx, func(context.Context, *control.WorkspaceIdentity) (uint64, error) { return 0, nil })
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the lease runtime kept waiting past the bound instead of fencing")
	}
	for _, e := range s.snapshot() {
		if e == "renewal" {
			t.Fatalf("a holder with no answered heartbeat renewed: %v", s.snapshot())
		}
	}
	guard := h.view.workspaceGuard.Load()
	if guard == nil || !strings.Contains(guard.FenceCause(), "no heartbeat of this process answered") {
		t.Fatalf("the guard was not installed fenced with the unanswered-heartbeat cause: %v", guard)
	}
	if h.ProjectionView().Projection().Healthy {
		t.Fatal("a holder with no answered heartbeat serves")
	}
}
