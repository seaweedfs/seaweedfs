package wdclient

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A filer connects to the master before its gRPC port serves so it can query
// masters during startup; the registration send that adds it to the master's
// filer list must wait until it is actually serving.
func TestAnnounceGateDelaysRegistration(t *testing.T) {
	srv := &fakeKeepConnectedServer{requests: make(chan *master_pb.KeepConnectedRequest, 4)}
	addr := startFakeMasterServer(t, srv)
	mc := NewMasterClient(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"", "filer", "filer1:18888", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": addr}),
	)
	gate := make(chan struct{})
	mc.SetAnnounceCh(gate)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go mc.KeepConnectedToMaster(ctx)

	// WaitUntilConnected returns once the stream is established, before any
	// registration: queries (e.g. loading a chunked filer.conf during
	// startup) must not block behind the gate. Bound the wait so a
	// regression fails fast instead of hanging the test run.
	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
	defer waitCancel()
	mc.WaitUntilConnected(waitCtx)
	if err := waitCtx.Err(); err != nil {
		t.Fatalf("master stream not established within 3s: %v", err)
	}
	got := make(chan pb.ServerAddress, 1)
	go func() { got <- mc.GetMaster(ctx) }()
	select {
	case m := <-got:
		if m != addr {
			t.Fatalf("GetMaster = %q, want %q", m, addr)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("GetMaster blocked behind the announce gate")
	}

	// Registration must not have been sent yet.
	select {
	case req := <-srv.requests:
		t.Fatalf("client registered before the gate opened: %+v", req)
	default:
	}

	close(gate)
	req := nextRequest(t, srv.requests)
	if req.ClientAddress != "filer1:18888" {
		t.Fatalf("registration ClientAddress = %q, want filer1:18888", req.ClientAddress)
	}
}

// fakeFollowerServer answers once release is closed. With no leader set it
// answers as the leader and keeps the stream open.
type fakeFollowerServer struct {
	master_pb.UnimplementedSeaweedServer
	leader     pb.ServerAddress
	registered chan struct{}
	release    chan struct{}
}

func (s *fakeFollowerServer) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	select {
	case s.registered <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Leader: string(s.leader)}}); err != nil || s.leader != "" {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// A client without an announce gate, or one that already announced (e.g.
// reconnecting after a failover), must not hand out a follower it is still
// waiting on: leader-only calls sent there fail with "Not current leader".
func TestGetMasterWaitsForLeaderAnswer(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clientType string
		announced  bool
	}{
		{"no announce gate", "shell", false},
		{"announce gate open", "filer", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// distinct http ports, since masters compare by their http address
			leader := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, &fakeKeepConnectedServer{requests: make(chan *master_pb.KeepConnectedRequest, 4)})), ":0.", ":1.", 1))
			follower := &fakeFollowerServer{leader: leader, registered: make(chan struct{}, 1), release: make(chan struct{})}
			followerAddr := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, follower)), ":0.", ":2.", 1))
			mc := NewMasterClient(
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				"", tc.clientType, "", "", "",
				*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": followerAddr}),
			)
			if tc.announced {
				gate := make(chan struct{})
				close(gate)
				mc.SetAnnounceCh(gate)
			}
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			go mc.KeepConnectedToMaster(ctx)

			select {
			case <-follower.registered:
			case <-time.After(5 * time.Second):
				t.Fatal("follower received no KeepConnected registration")
			}
			waitCtx, waitCancel := context.WithTimeout(ctx, 500*time.Millisecond)
			defer waitCancel()
			if m := mc.GetMaster(waitCtx); m != "" {
				t.Fatalf("GetMaster = %q before any master answered", m)
			}

			close(follower.release)
			waitCtx, waitCancel = context.WithTimeout(ctx, 5*time.Second)
			defer waitCancel()
			if m := mc.GetMaster(waitCtx); m != leader {
				t.Fatalf("GetMaster = %q, want leader %q", m, leader)
			}
		})
	}
}

// A filer that reached a follower behind its announce gate must stop handing
// it out once the follower redirects, until the leader answers.
func TestGetMasterDropsRedirectingFollower(t *testing.T) {
	leaderSrv := &fakeFollowerServer{registered: make(chan struct{}, 1), release: make(chan struct{})}
	leader := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, leaderSrv)), ":0.", ":1.", 1))
	follower := &fakeFollowerServer{leader: leader, registered: make(chan struct{}, 1), release: make(chan struct{})}
	close(follower.release)
	followerAddr := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, follower)), ":0.", ":2.", 1))
	mc := NewMasterClient(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"", "filer", "filer1:18888", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": followerAddr}),
	)
	gate := make(chan struct{})
	mc.SetAnnounceCh(gate)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go mc.KeepConnectedToMaster(ctx)

	waitCtx, waitCancel := context.WithTimeout(ctx, 3*time.Second)
	defer waitCancel()
	if m := mc.GetMaster(waitCtx); m != followerAddr {
		t.Fatalf("GetMaster behind the gate = %q, want %q", m, followerAddr)
	}

	close(gate)
	select {
	case <-leaderSrv.registered:
	case <-time.After(5 * time.Second):
		t.Fatal("leader received no KeepConnected registration")
	}
	waitCtx, waitCancel = context.WithTimeout(ctx, 500*time.Millisecond)
	defer waitCancel()
	if m := mc.GetMaster(waitCtx); m != "" {
		t.Fatalf("GetMaster = %q after the follower redirected, before the leader answered", m)
	}

	close(leaderSrv.release)
	waitCtx, waitCancel = context.WithTimeout(ctx, 5*time.Second)
	defer waitCancel()
	if m := mc.GetMaster(waitCtx); m != leader {
		t.Fatalf("GetMaster = %q, want leader %q", m, leader)
	}
}

// Canceling the client while it waits on the hinted leader keeps an address,
// so unary queries after the cancel do not block forever.
func TestGetMasterAfterCancelDuringRedirect(t *testing.T) {
	leaderSrv := &fakeFollowerServer{registered: make(chan struct{}, 1), release: make(chan struct{})}
	leader := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, leaderSrv)), ":0.", ":1.", 1))
	follower := &fakeFollowerServer{leader: leader, registered: make(chan struct{}, 1), release: make(chan struct{})}
	close(follower.release)
	followerAddr := pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, follower)), ":0.", ":2.", 1))
	mc := NewMasterClient(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		"", "filer", "filer1:18888", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": followerAddr}),
	)
	gate := make(chan struct{})
	mc.SetAnnounceCh(gate)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	done := make(chan struct{})
	go func() {
		mc.KeepConnectedToMaster(ctx)
		close(done)
	}()

	waitCtx, waitCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer waitCancel()
	if m := mc.GetMaster(waitCtx); m != followerAddr {
		t.Fatalf("GetMaster behind the gate = %q, want %q", m, followerAddr)
	}
	close(gate)
	select {
	case <-leaderSrv.registered:
	case <-time.After(5 * time.Second):
		t.Fatal("leader received no KeepConnected registration")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("KeepConnectedToMaster did not stop after cancel")
	}
	waitCtx, waitCancel = context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer waitCancel()
	if m := mc.GetMaster(waitCtx); m != followerAddr {
		t.Fatalf("GetMaster after cancel = %q, want %q", m, followerAddr)
	}
}

// namingServer answers which master leads.
type namingServer struct {
	*fakeKeepConnectedServer
	leader atomic.Value
}

func (s *namingServer) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	leader, _ := s.leader.Load().(string)
	return &master_pb.GetMasterConfigurationResponse{Leader: leader}, nil
}

// A filer asks the leader for what it needs before it announces itself, so it
// must get there behind the gate, also when the leader changes.
func TestGetMasterFollowsTheLeaderBehindTheGate(t *testing.T) {
	var servers []*namingServer
	var addresses []pb.ServerAddress
	for i := range 2 {
		srv := &namingServer{fakeKeepConnectedServer: &fakeKeepConnectedServer{requests: make(chan *master_pb.KeepConnectedRequest, 4)}}
		addresses = append(addresses, pb.ServerAddress(strings.Replace(string(startFakeMasterServer(t, srv)), ":0.", fmt.Sprintf(":%d.", i+1), 1)))
		servers = append(servers, srv)
	}
	leads := func(i int) {
		for _, srv := range servers {
			srv.leader.Store(string(addresses[i]))
		}
	}
	leads(1)
	mc := NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "filer", "filer1:18888", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": addresses[0]}))
	gate := make(chan struct{})
	mc.SetAnnounceCh(gate)
	go mc.KeepConnectedToMaster(t.Context())
	for _, i := range []int{1, 0} {
		leads(i)
		deadline := time.Now().Add(10 * time.Second)
		for mc.getCurrentMaster() != addresses[i] {
			if time.Now().After(deadline) {
				t.Fatalf("GetMaster = %q, want leader %q", mc.getCurrentMaster(), addresses[i])
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	close(gate)
	nextRequest(t, servers[0].requests)
	if len(servers[1].requests) > 0 {
		t.Fatal("registered at a follower")
	}
}
