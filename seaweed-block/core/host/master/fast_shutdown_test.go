package master

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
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
		got := make(chan any, 1)
		go func() {
			_ = endWithHost(host)(nil, fakeServerStream{ctx: client}, &grpc.StreamServerInfo{}, func(_ any, ss grpc.ServerStream) error {
				<-ss.Context().Done()
				got <- ss.Context().Value(keyT{})
				return nil
			})
		}()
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

// A holder's long-lived streams end when the master closes, so Close does not
// wait its whole deadline for them; a unary call in flight at Close still
// completes with its own result.
func TestCloseEndsHolderStreamsAndLetsUnaryCallsFinish(t *testing.T) {
	var hold atomic.Bool
	entered, release := make(chan struct{}), make(chan struct{})
	holdHeartbeat := grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod == control.ObservationService_ReportHeartbeat_FullMethodName && hold.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		return handler(ctx, req)
	})
	r := startIsolationRig(t, false, t.TempDir(), t.TempDir(), &masterStore, holdHeartbeat)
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
	var ended sync.WaitGroup
	for name, recv := range streams {
		ended.Add(1)
		go func() {
			defer ended.Done()
			for {
				if err := recv(); err != nil {
					t.Logf("%s stream ended: %v", name, err)
					return
				}
			}
		}()
	}

	hold.Store(true)
	unary := make(chan error, 1)
	go func() {
		_, err := r.obs.ReportHeartbeat(r.ctx, beat)
		unary <- err
	}()
	<-entered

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
	close(release)
	if err := <-closed; err != nil {
		t.Fatalf("close: %v", err)
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("Close took %v with holder streams open, want under 500ms", took)
	}
	if err := <-unary; err != nil {
		t.Fatalf("the heartbeat in flight at Close: %v, want its own result", err)
	}
	ended.Wait()
}
