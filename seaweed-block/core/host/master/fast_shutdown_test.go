package master

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type keyT struct{}

type fakeServerStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s fakeServerStream) Context() context.Context { return s.ctx }

// A stream handler's context ends with the host's and still ends with the
// client's, and keeps the client's values (the caller's identity).
func TestStreamContextEndsWithTheHost(t *testing.T) {
	run := func(host, client context.Context) <-chan any {
		got, running := make(chan any, 1), make(chan struct{})
		go func() {
			_ = endWithHost(host)(nil, fakeServerStream{ctx: client}, &grpc.StreamServerInfo{}, func(_ any, ss grpc.ServerStream) error {
				close(running)
				<-ss.Context().Done()
				got <- ss.Context().Value(keyT{})
				return nil
			})
		}()
		select {
		case <-running:
		case <-time.After(5 * time.Second):
			t.Fatal("the handler never ran")
		}
		return got
	}
	wait := func(what string, got <-chan any) {
		t.Helper()
		select {
		case v := <-got:
			if v != "node-a" {
				t.Fatalf("%s: the handler's context lost the caller's value: %v", what, v)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("%s: the handler's context did not end", what)
		}
	}
	host, endHost := context.WithCancel(context.Background())
	client, endClient := context.WithCancel(context.WithValue(context.Background(), keyT{}, "node-a"))
	byClient := run(host, client)
	endClient()
	wait("client gone", byClient)
	byHost := run(host, context.WithValue(context.Background(), keyT{}, "node-a"))
	endHost()
	wait("host closed", byHost)
}

// A stream opened after the host ended is refused as unavailable: ending it
// cleanly would have the holder resubscribe at once, in a loop, until
// GracefulStop closes the listener.
func TestStreamOpenedAfterTheHostEndsIsRefused(t *testing.T) {
	host, endHost := context.WithCancel(context.Background())
	endHost()
	called := false
	err := endWithHost(host)(nil, fakeServerStream{ctx: context.Background()}, &grpc.StreamServerInfo{}, func(any, grpc.ServerStream) error {
		called = true
		return nil
	})
	if called || status.Code(err) != codes.Unavailable {
		t.Fatalf("stream opened after the host ended: handler ran=%v, err=%v; want refused as Unavailable", called, err)
	}
}

// A holder's long-lived streams end cleanly (end of stream, so the holder
// resubscribes without back-off) when the master closes, so Close does not wait
// its whole deadline for them; a unary call in flight at Close still completes
// with its own result.
func TestCloseEndsHolderStreamsAndLetsUnaryCallsFinish(t *testing.T) {
	var hold atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	releaseHeld := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseHeld)
	holdHeartbeat := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == control.ObservationService_ReportHeartbeat_FullMethodName && hold.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		return handler(ctx, req)
	})
	admitted := make(chan struct{}, 8)
	countStreams := grpc.ChainStreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		select {
		case admitted <- struct{}{}:
		default:
		}
		return handler(srv, ss)
	})
	r := startIsolationRig(t, false, t.TempDir(), t.TempDir(), &masterStore, holdHeartbeat, countStreams)
	r.createVolume(t, "w1")
	if _, err := r.m.Lifecycle().Placements.ApplyPlan(lifecycle.PlacementPlan{VolumeID: "w1", DesiredRF: 1,
		Candidates: []lifecycle.PlacementCandidate{{VolumeID: "w1", ServerID: "node-a", ReplicaID: "r1", Source: lifecycle.PlacementSourceExistingReplica}}}); err != nil {
		t.Fatal(err)
	}
	beat := &control.HeartbeatReport{ReadsLevel: 1, ServerId: "node-a", SentAt: timestamppb.Now(), Reachable: true, Eligible: true,
		Slots: []*control.HeartbeatSlot{{VolumeId: "w1", ReplicaId: "r1", DataAddr: "127.0.0.1:19121", CtrlAddr: "127.0.0.1:19122"}}}
	if _, err := r.obs.ReportHeartbeat(r.ctx, beat); err != nil {
		t.Fatal(err)
	}
	if _, err := r.m.RunLifecycleProductTick(); err != nil {
		t.Fatal(err)
	}
	waitAuthorityLine(t, r.m.Publisher(), "w1")

	conn := r.dialFrom(t, "127.0.0.1")
	asn := control.NewAssignmentServiceClient(conn)
	assignments, err := asn.SubscribeAssignments(r.ctx, &control.SubscribeRequest{VolumeId: "w1", ReplicaId: "r1", ServerId: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := assignments.Recv(); err != nil {
		t.Fatalf("assignment stream: %v", err)
	}
	rounds, err := asn.SubscribeProbeRounds(r.ctx, &control.ProbeRoundSubscription{ServerId: "node-a"})
	if err != nil {
		t.Fatal(err)
	}
	events, err := control.NewClusterEvidenceServiceClient(conn).WatchClusterEvents(r.ctx, &control.WatchClusterEventsRequest{})
	if err != nil {
		t.Fatal(err)
	}
	streams := map[string]func() error{
		"assignments":    func() error { _, err := assignments.Recv(); return err },
		"probe rounds":   func() error { _, err := rounds.Recv(); return err },
		"cluster events": func() error { _, err := events.Recv(); return err },
	}
	type end struct {
		name string
		err  error
	}
	ended := make(chan end, len(streams))
	for name, recv := range streams {
		go func() {
			for {
				if err := recv(); err != nil {
					ended <- end{name, err}
					return
				}
			}
		}()
	}

	for range streams {
		select {
		case <-admitted:
		case <-time.After(5 * time.Second):
			t.Fatal("the master never admitted a holder stream")
		}
	}

	hold.Store(true)
	unary := make(chan error, 1)
	go func() {
		_, err := r.obs.ReportHeartbeat(r.ctx, beat)
		unary <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat never reached the server")
	}

	r.closed = true
	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	start := time.Now()
	closed := make(chan error, 1)
	go func() { closed <- r.m.Close(closeCtx) }()
	select {
	case err := <-closed:
		t.Fatalf("Close returned (%v) with a unary call still in flight", err)
	case <-time.After(100 * time.Millisecond):
	}
	releaseHeld()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return")
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("Close took %v with holder streams open, want under 500ms", took)
	}
	select {
	case err := <-unary:
		if err != nil {
			t.Fatalf("the heartbeat in flight at Close: %v, want its own result", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the heartbeat in flight at Close never returned")
	}
	for range streams {
		select {
		case e := <-ended:
			if !errors.Is(e.err, io.EOF) {
				t.Errorf("%s stream ended with %v, want a clean end of stream", e.name, e.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("a stream did not end")
		}
	}
}
