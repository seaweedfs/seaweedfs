package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestLookupRaftLeaderMasterDoesNotUpdateCurrentMaster(t *testing.T) {
	follower := startFakeMasterServerForLeaderLookup(t, &fakeLeaderConfigServer{
		leader: "leader.example.com:9333.19333",
	})
	heartbeatPeer := pb.ServerAddress("10.0.0.1:9333")
	vs := &VolumeServer{
		SeedMasterNodes: []pb.ServerAddress{follower},
		grpcDialOption:  grpc.WithTransportCredentials(insecure.NewCredentials()),
		store:           &storage.Store{Ip: "127.0.0.1", Port: 8080},
	}
	vs.setCurrentMaster(heartbeatPeer)

	leader, err := vs.lookupRaftLeaderMaster(context.Background())
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if got, want := leader.ToHttpAddress(), "leader.example.com:9333"; got != want {
		t.Fatalf("leader = %q, want %q", got, want)
	}
	if got := vs.getCurrentMaster(); got != heartbeatPeer {
		t.Fatalf("currentMaster = %v, want unchanged %v", got, heartbeatPeer)
	}
}

type fakeLeaderConfigServer struct {
	master_pb.UnimplementedSeaweedServer
	leader string
}

func (s *fakeLeaderConfigServer) GetMasterConfiguration(_ context.Context, _ *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{Leader: s.leader}, nil
}

func startFakeMasterServerForLeaderLookup(t *testing.T, srv master_pb.SeaweedServer) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, srv)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.GracefulStop)

	return fakeMasterAddress(lis.Addr())
}

// fakeMasterAddress names a fake master by its listener port. The port doubles
// as the HTTP port so that ServerAddress.Equals, which compares HTTP
// addresses, tells two fake masters apart. It drops any cached gRPC channel to
// the port, which an earlier test may have left failed.
func fakeMasterAddress(addr net.Addr) pb.ServerAddress {
	_, port, _ := net.SplitHostPort(addr.String())
	address := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%s.%s", port, port))
	pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	return address
}

// fakeHeartbeatMaster answers SendHeartbeat the way a master does: a follower
// names the leader on every heartbeat, the leader answers the first one with
// its volume options and never names itself.
type fakeHeartbeatMaster struct {
	master_pb.UnimplementedSeaweedServer
	leader     string        // set on a follower
	release    chan struct{} // a follower waits on it before answering
	leads      chan struct{} // a follower leads until it is closed
	heartbeats chan *master_pb.Heartbeat
}

func (m *fakeHeartbeatMaster) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	answered := false
	for {
		hb, err := stream.Recv()
		if err != nil {
			return err
		}
		if m.heartbeats != nil {
			m.heartbeats <- hb
		}
		leading := m.leader == ""
		if m.leads != nil {
			select {
			case <-m.leads:
			default:
				leading = true
			}
		}
		if !leading {
			if m.release != nil {
				<-m.release
			}
			if err := stream.Send(&master_pb.HeartbeatResponse{Leader: m.leader}); err != nil {
				return err
			}
			continue
		}
		if !answered {
			answered = true
			if err := stream.Send(&master_pb.HeartbeatResponse{VolumeSizeLimit: 1 << 30}); err != nil {
				return err
			}
		}
	}
}

func newHeartbeatTestVolumeServer(t *testing.T) *VolumeServer {
	t.Helper()
	store := storage.NewStore(nil, "127.0.0.1", 8080, 18080, "http://127.0.0.1:8080", "store-id",
		[]string{t.TempDir()},
		[]int32{0},
		[]util.MinFreeSpace{{}},
		"",
		storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType},
		nil,
		3,
		stats.DefaultDiskIOProbeConfig(),
	)
	t.Cleanup(store.Close)
	vs := &VolumeServer{
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		store:          store,
		stopChan:       make(chan bool),
		isHeartbeating: true,
	}
	store.MasterFn = vs.getCurrentMaster
	return vs
}

func waitForCurrentMaster(t *testing.T, vs *VolumeServer, want pb.ServerAddress) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !vs.getCurrentMaster().Equals(want) {
		if time.Now().After(deadline) {
			t.Fatalf("currentMaster = %q, want %q", vs.getCurrentMaster(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// heartbeatRun is one doHeartbeatWithRetry call running in the background.
type heartbeatRun struct {
	done   chan heartbeatResult // receives the call's result once
	exited chan struct{}
	stop   func()
}

type heartbeatResult struct {
	newLeader pb.ServerAddress
	err       error
}

// startHeartbeat runs doHeartbeatWithRetry against master until it returns or
// is stopped. Its cleanup stops the heartbeat and waits for it, and runs before
// the cleanups registered earlier, so a failed assertion cannot leave the stream
// open for the fake master's GracefulStop to wait on.
func startHeartbeat(t *testing.T, vs *VolumeServer, master pb.ServerAddress) *heartbeatRun {
	t.Helper()
	return startHeartbeatWithPulse(t, vs, master, time.Hour)
}

// startHeartbeatWithPulse is startHeartbeat with the volume server's pulse.
func startHeartbeatWithPulse(t *testing.T, vs *VolumeServer, master pb.ServerAddress, pulse time.Duration) *heartbeatRun {
	t.Helper()
	var stopOnce sync.Once
	run := &heartbeatRun{
		done:   make(chan heartbeatResult, 1),
		exited: make(chan struct{}),
		stop:   func() { stopOnce.Do(func() { close(vs.stopChan) }) },
	}
	go func() {
		defer close(run.exited)
		newLeader, err := vs.doHeartbeatWithRetry(master, vs.grpcDialOption, pulse, 0)
		run.done <- heartbeatResult{newLeader, err}
	}()
	t.Cleanup(func() {
		run.stop()
		select {
		case <-run.exited:
		case <-time.After(5 * time.Second):
			t.Error("heartbeat did not stop")
		}
	})
	return run
}

// A follower must never become the master lookups go to: until it names the
// leader the previous one stays, and then the named leader takes over before
// the heartbeat loop has reconnected.
func TestHeartbeatToFollowerPublishesNamedLeaderOnly(t *testing.T) {
	const leader = pb.ServerAddress("leader.example.com:9333.19333")
	follower := &fakeHeartbeatMaster{
		leader:     string(leader),
		release:    make(chan struct{}),
		heartbeats: make(chan *master_pb.Heartbeat, 8),
	}
	followerAddr := startFakeMasterServerForLeaderLookup(t, follower)
	// cleanups run last-in first-out, so a failed assertion still lets the
	// follower answer before its server stops gracefully
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(follower.release) }) }
	t.Cleanup(release)

	vs := newHeartbeatTestVolumeServer(t)
	previous := pb.ServerAddress("previous.example.com:9333.19333")
	vs.setCurrentMaster(previous)
	run := startHeartbeat(t, vs, followerAddr)

	select {
	case <-follower.heartbeats:
	case <-time.After(5 * time.Second):
		t.Fatal("follower got no heartbeat")
	}
	if got := vs.getCurrentMaster(); got != previous {
		t.Fatalf("currentMaster = %q while connected to follower %q, want unchanged %q", string(got), string(followerAddr), string(previous))
	}
	if got := vs.store.MasterFn(); got != previous {
		t.Fatalf("store master = %q, want %q", got, previous)
	}
	release()

	select {
	case r := <-run.done:
		if r.err != nil {
			t.Fatalf("heartbeat: %v", r.err)
		}
		if r.newLeader != leader {
			t.Fatalf("newLeader = %q, want %q", r.newLeader, leader)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not return after the follower named the leader")
	}
	if got := vs.getCurrentMaster(); got != leader {
		t.Fatalf("currentMaster = %q, want named leader %q", got, leader)
	}
}

// The leader's first answer confirms it, and the size limit that answer carries
// makes the receiver ask for a fresh heartbeat, which the send loop delivers.
func TestHeartbeatToLeaderPublishesItAndResendsFromSendLoop(t *testing.T) {
	leader := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
	leaderAddr := startFakeMasterServerForLeaderLookup(t, leader)

	vs := newHeartbeatTestVolumeServer(t)
	run := startHeartbeat(t, vs, leaderAddr)

	waitForCurrentMaster(t, vs, leaderAddr)
	if got := vs.store.MasterFn(); got != leaderAddr {
		t.Fatalf("store master = %q, want %q", got, leaderAddr)
	}

	// the initial volume and ec heartbeats, then the resend
	for i := 0; i < 3; i++ {
		select {
		case <-leader.heartbeats:
		case <-time.After(5 * time.Second):
			t.Fatalf("leader got %d heartbeats, want 3", i)
		}
	}

	run.stop()
	select {
	case r := <-run.done:
		if r.err != nil {
			t.Fatalf("heartbeat: %v", r.err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("heartbeat did not stop")
	}
}

// Additions and removals are queued separately, so a volume can be removed while
// its announcement waits. The master must not hear of it as new after that, nor
// of a quarantined volume, which the full heartbeat leaves out.
func TestHeartbeatDoesNotAnnounceARemovedOrQuarantinedVolume(t *testing.T) {
	const removed, kept, quarantined = needle.VolumeId(71), needle.VolumeId(72), needle.VolumeId(74)
	leader := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
	leaderAddr := startFakeMasterServerForLeaderLookup(t, leader)

	vs := newHeartbeatTestVolumeServer(t)
	vs.store.Locations[0].MaxVolumeCount = 10
	vs.store.Locations[0].AvailableSpace.Store(^uint64(0))
	for _, vid := range []needle.VolumeId{removed, quarantined, kept} {
		if err := vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0,
			needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatalf("add volume %d: %v", vid, err)
		}
	}
	if err := vs.store.DeleteVolume(removed, false, false, false); err != nil {
		t.Fatalf("delete volume %d: %v", removed, err)
	}
	vs.store.GetVolume(quarantined).MarkUnavailable("failed recovery")
	startHeartbeat(t, vs, leaderAddr)

	var sawKept, sawRemoval bool
	for !sawKept || !sawRemoval {
		select {
		case hb := <-leader.heartbeats:
			for _, v := range hb.NewVolumes {
				if v.Id == uint32(removed) || v.Id == uint32(quarantined) {
					t.Fatalf("volume %d was announced", v.Id)
				}
				sawKept = sawKept || v.Id == uint32(kept)
			}
			for _, v := range hb.DeletedVolumes {
				sawRemoval = sawRemoval || v.Id == uint32(removed)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("heard of kept volume: %v, of the removal: %v", sawKept, sawRemoval)
		}
	}
}

// With both queued, the order they are picked in is random, so several servers
// are tried.
func TestHeartbeatSendsARemovalBeforeTheReplacement(t *testing.T) {
	const replaced = needle.VolumeId(73)
	for i := 0; i < 10; i++ {
		leader := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
		leaderAddr := startFakeMasterServerForLeaderLookup(t, leader)

		vs := newHeartbeatTestVolumeServer(t)
		vs.store.Locations[0].MaxVolumeCount = 10
		vs.store.Locations[0].AvailableSpace.Store(^uint64(0))
		addVolume := func() {
			if err := vs.store.AddVolume(replaced, "", storage.NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
				t.Fatalf("add volume %d: %v", replaced, err)
			}
		}
		addVolume()
		if err := vs.store.DeleteVolume(replaced, false, false, false); err != nil {
			t.Fatalf("delete volume %d: %v", replaced, err)
		}
		addVolume()
		startHeartbeat(t, vs, leaderAddr)

		var sawRemoval, sawReplacement bool
		for !sawReplacement {
			select {
			case hb := <-leader.heartbeats:
				sawRemoval = sawRemoval || len(hb.DeletedVolumes) > 0
				sawReplacement = len(hb.NewVolumes) > 0
			case <-time.After(5 * time.Second):
				t.Fatalf("replacement volume %d was not announced", replaced)
			}
		}
		if !sawRemoval {
			t.Fatalf("replacement volume %d was announced before the removal", replaced)
		}
	}
}

// duplicateUUIDMaster answers every heartbeat the way a leader holding a stale
// registration does: a duplicate-uuid response and nothing else.
type duplicateUUIDMaster struct {
	master_pb.UnimplementedSeaweedServer
}

func (m *duplicateUUIDMaster) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		if err := stream.Send(&master_pb.HeartbeatResponse{DuplicatedUuids: []string{"uuid-1"}}); err != nil {
			return err
		}
	}
}

// A leader that rejects the registration over duplicate uuids still answers
// lookups, so it is published before the retry error goes out.
func TestHeartbeatPublishesLeaderBeforeDuplicateUuidError(t *testing.T) {
	masterAddr := startFakeMasterServerForLeaderLookup(t, &duplicateUUIDMaster{})
	vs := newHeartbeatTestVolumeServer(t)
	vs.setCurrentMaster("previous.example.com:9333.19333")

	_, err := vs.doHeartbeatWithRetry(masterAddr, vs.grpcDialOption, time.Hour, 0)
	if err == nil || !strings.Contains(err.Error(), "duplicate UUIDs") {
		t.Fatalf("err = %v, want duplicate UUIDs", err)
	}
	if got := vs.getCurrentMaster(); got != masterAddr {
		t.Fatalf("currentMaster = %q, want the answering leader %q", got, masterAddr)
	}
}

// After the heartbeat loses its master, lookups move to the leader the other
// masters report instead of dialing the lost one until a new stream answers.
func TestRefreshLeaderFromPeersPublishesReportedLeader(t *testing.T) {
	const leader = pb.ServerAddress("leader.example.com:9333.19333")
	peer := startFakeMasterServerForLeaderLookup(t, &fakeLeaderConfigServer{leader: string(leader)})
	vs := &VolumeServer{
		SeedMasterNodes: []pb.ServerAddress{peer},
		grpcDialOption:  grpc.WithTransportCredentials(insecure.NewCredentials()),
		store:           &storage.Store{Ip: "127.0.0.1", Port: 8080},
	}
	vs.store.MasterFn = vs.getCurrentMaster
	vs.setCurrentMaster("lost.example.com:9333.19333")

	if got := vs.refreshLeaderFromPeers("lost.example.com:9333.19333", 5*time.Second); got != leader {
		t.Fatalf("refresh returned %q, want reported leader %q", string(got), string(leader))
	}
	if got := vs.getCurrentMaster(); got != leader {
		t.Fatalf("currentMaster = %q, want reported leader %q", string(got), string(leader))
	}
	if got := vs.store.MasterFn(); got != leader {
		t.Fatalf("store master = %q, want %q", string(got), string(leader))
	}
}

// Mid-election no master names a leader. The lost master is dead or now a
// follower that would answer lookups from its own cache, so none is published.
func TestRefreshLeaderFromPeersClearsLeaderWithoutAnswer(t *testing.T) {
	peer := startFakeMasterServerForLeaderLookup(t, &fakeLeaderConfigServer{})
	vs := &VolumeServer{
		SeedMasterNodes: []pb.ServerAddress{peer},
		grpcDialOption:  grpc.WithTransportCredentials(insecure.NewCredentials()),
		store:           &storage.Store{Ip: "127.0.0.1", Port: 8080},
	}
	vs.store.MasterFn = vs.getCurrentMaster
	vs.setCurrentMaster("lost.example.com:9333.19333")

	if got := vs.refreshLeaderFromPeers("lost.example.com:9333.19333", 5*time.Second); got != "" {
		t.Fatalf("refresh returned %q, want none", string(got))
	}
	if got := vs.getCurrentMaster(); got != "" {
		t.Fatalf("currentMaster = %q, want none", string(got))
	}
	if got := vs.store.MasterFn(); got != "" {
		t.Fatalf("store master = %q, want none", string(got))
	}
}

// startUnresponsiveMaster listens without ever answering, the way a master
// behind a partition or on a powered-off host looks to a dialer: no refusal,
// just a connection that never becomes usable.
func startUnresponsiveMaster(t *testing.T) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	return fakeMasterAddress(lis.Addr())
}

// An unreachable lost master listed first must not use up the refresh before
// a live peer is asked who leads now.
func TestRefreshLeaderFromPeersAsksLostMasterLast(t *testing.T) {
	const leader = pb.ServerAddress("leader.example.com:9333.19333")
	lost := startUnresponsiveMaster(t)
	peer := startFakeMasterServerForLeaderLookup(t, &fakeLeaderConfigServer{leader: string(leader)})
	vs := &VolumeServer{
		SeedMasterNodes: []pb.ServerAddress{lost, peer},
		grpcDialOption:  grpc.WithTransportCredentials(insecure.NewCredentials()),
		store:           &storage.Store{Ip: "127.0.0.1", Port: 8080},
	}
	vs.setCurrentMaster(lost)

	if got := vs.refreshLeaderFromPeers(lost, 2*time.Second); got != leader {
		t.Fatalf("refresh returned %q, want %q from the live peer", string(got), string(leader))
	}
	if got := vs.getCurrentMaster(); got != leader {
		t.Fatalf("currentMaster = %q, want %q", string(got), string(leader))
	}
}

func TestMastersAskingLast(t *testing.T) {
	a, b, c := pb.ServerAddress("a:9333"), pb.ServerAddress("b:9333"), pb.ServerAddress("c:9333")
	got := mastersAskingLast([]pb.ServerAddress{a, b, c}, "a:9333.19333")
	want := []pb.ServerAddress{b, c, a}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	if got := mastersAskingLast([]pb.ServerAddress{a, b}, ""); fmt.Sprint(got) != fmt.Sprint([]pb.ServerAddress{a, b}) {
		t.Fatalf("no lost master: got %v", got)
	}
}

// switchableFollower names whichever master it currently believes leads, on
// heartbeat streams and in its configuration alike.
type switchableFollower struct {
	master_pb.UnimplementedSeaweedServer
	mu     sync.Mutex
	leader pb.ServerAddress
}

func (f *switchableFollower) setLeader(leader pb.ServerAddress) {
	f.mu.Lock()
	f.leader = leader
	f.mu.Unlock()
}

func (f *switchableFollower) currentLeader() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return string(f.leader)
}

func (f *switchableFollower) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		if err := stream.Send(&master_pb.HeartbeatResponse{Leader: f.currentLeader()}); err != nil {
			return err
		}
	}
}

func (f *switchableFollower) GetMasterConfiguration(_ context.Context, _ *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{Leader: f.currentLeader()}, nil
}

// When the leader's stream breaks and the leader stays unreachable, the next
// stream goes to the leader the other masters name, not to the next seed. The
// seeds are ordered so that the next seed is the lost leader itself, which is
// how a volume server that reached the old leader through a redirect finds
// its seed list after the failure.
func TestHeartbeatAfterLosingLeaderDialsTheNewLeader(t *testing.T) {
	oldLeader := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
	oldLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	oldServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(oldServer, oldLeader)
	go func() { _ = oldServer.Serve(oldLis) }()
	t.Cleanup(oldServer.Stop)
	oldAddr := fakeMasterAddress(oldLis.Addr())

	newLeader := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
	newAddr := startFakeMasterServerForLeaderLookup(t, newLeader)
	follower := &switchableFollower{leader: oldAddr}
	followerAddr := startFakeMasterServerForLeaderLookup(t, follower)

	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{followerAddr, newAddr, oldAddr}
	vs.pulsePeriod = time.Second
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		vs.heartbeat()
	}()
	t.Cleanup(func() {
		vs.StopHeartbeat()
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			t.Error("heartbeat loop did not stop")
		}
	})

	select {
	case <-oldLeader.heartbeats:
	case <-time.After(10 * time.Second):
		t.Fatal("old leader got no heartbeat")
	}

	// The old leader becomes unreachable: its streams break, and its port
	// accepts connections that never answer.
	follower.setLeader(newAddr)
	oldServer.Stop()
	blackHole, err := net.Listen("tcp", oldLis.Addr().String())
	if err != nil {
		t.Fatalf("reopen %s: %v", oldLis.Addr(), err)
	}
	t.Cleanup(func() { _ = blackHole.Close() })

	// A dial to the unreachable old leader alone would take the gRPC connect
	// timeout (20s).
	select {
	case <-newLeader.heartbeats:
	case <-time.After(10 * time.Second):
		t.Fatalf("new leader got no heartbeat within 10s of losing the old one; currentMaster = %q", vs.getCurrentMaster())
	}
}

// With a single seed the hint budget is one try per pass. A seed stuck on a
// stale name spends it every pass, so its answer must not drop the live name
// that answer-chain reached before it was tried.
func TestHeartbeatKeepsUntriedHintOverStaleSeedAnswer(t *testing.T) {
	live := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 8)}
	liveAddr := startFakeMasterServerForLeaderLookup(t, live)
	redirects := &fakeHeartbeatMaster{leader: string(liveAddr)}
	redirectAddr := startFakeMasterServerForLeaderLookup(t, redirects)
	stale := &fakeHeartbeatMaster{leader: string(redirectAddr)}
	staleAddr := startFakeMasterServerForLeaderLookup(t, stale)

	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{staleAddr}
	vs.pulsePeriod = time.Second
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		vs.heartbeat()
	}()
	t.Cleanup(func() {
		vs.StopHeartbeat()
		select {
		case <-exited:
		case <-time.After(10 * time.Second):
			t.Error("heartbeat loop did not stop")
		}
	})

	select {
	case <-live.heartbeats:
	case <-time.After(15 * time.Second):
		t.Fatalf("live leader got no heartbeat; currentMaster = %q", vs.getCurrentMaster())
	}
}

// droppingLeader confirms each heartbeat stream and then ends it, the way a
// master that is killed right after registering a volume server looks.
type droppingLeader struct {
	master_pb.UnimplementedSeaweedServer
}

func (m *droppingLeader) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.HeartbeatResponse{VolumeSizeLimit: 1 << 30}); err != nil {
		return err
	}
	return fmt.Errorf("master stopped")
}

func timeHeartbeatOnce(vs *VolumeServer, target pb.ServerAddress) time.Duration {
	start := time.Now()
	vs.heartbeatOnce(target, vs.grpcDialOption, 0)
	return time.Since(start)
}

// A registered server whose master just dropped the stream redials after about
// a second, since a restarting master is usually back by then, even though no
// peer names a leader.
func TestHeartbeatOnceRedialsPromptlyAfterLosingRegisteredStream(t *testing.T) {
	addr := startFakeMasterServerForLeaderLookup(t, &droppingLeader{})
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{addr}
	vs.pulsePeriod = 3 * time.Second

	if elapsed := timeHeartbeatOnce(vs, addr); elapsed < 900*time.Millisecond || elapsed >= 2*time.Second {
		t.Fatalf("redial after losing a registered stream took %v, want about 1s", elapsed)
	}
	if !vs.confirmedLeaderOnce.Load() {
		t.Fatal("the dropping leader never confirmed the stream")
	}
}

// Once the loss is a pulse old, a master that is still down is redialed at the
// pulse pace again.
func TestHeartbeatOnceKeepsPulseBackoffOnceLossIsOld(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	down := fakeMasterAddress(lis.Addr())
	lis.Close()
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{down}
	vs.pulsePeriod = 3 * time.Second
	vs.confirmedLeaderOnce.Store(true)
	vs.leaderLostAt.Store(time.Now().Add(-vs.pulsePeriod).UnixNano())

	if elapsed := timeHeartbeatOnce(vs, down); elapsed < 2500*time.Millisecond {
		t.Fatalf("redial of a master lost a pulse ago took %v, want the %v pulse", elapsed, vs.pulsePeriod)
	}
}

// pulsingHeartbeatMaster leads. It answers the first heartbeat with its volume
// options and its pulse period, then pulses the stream every period: pulses
// times, or for as long as the stream lasts when pulses is negative. After that
// it keeps reading heartbeats and sends nothing, as a stopped process does. A
// zero period is an older master, which answers only when something changes;
// mute leaves even the first heartbeat unanswered.
type pulsingHeartbeatMaster struct {
	master_pb.UnimplementedSeaweedServer
	period  time.Duration
	pulses  int
	mute    bool
	streams atomic.Int32
}

func (m *pulsingHeartbeatMaster) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	m.streams.Add(1)
	if _, err := stream.Recv(); err != nil {
		return err
	}
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				return
			}
		}
	}()
	if m.mute {
		<-stream.Context().Done()
		return nil
	}
	answer := func() *master_pb.HeartbeatResponse {
		return &master_pb.HeartbeatResponse{VolumeSizeLimit: 1 << 30, PulsePeriodMs: uint32(m.period / time.Millisecond)}
	}
	if err := stream.Send(answer()); err != nil {
		return err
	}
	for sent := 0; m.period > 0 && (m.pulses < 0 || sent < m.pulses); sent++ {
		select {
		case <-time.After(m.period):
		case <-stream.Context().Done():
			return nil
		}
		if err := stream.Send(answer()); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func waitForHeartbeatEnd(t *testing.T, run *heartbeatRun, within time.Duration) heartbeatResult {
	t.Helper()
	select {
	case r := <-run.done:
		return r
	case <-time.After(within):
		t.Fatalf("the heartbeat stream was still open after %v", within)
		return heartbeatResult{}
	}
}

func requireHeartbeatStaysOpen(t *testing.T, run *heartbeatRun, within time.Duration, why string) {
	t.Helper()
	select {
	case r := <-run.done:
		t.Fatalf("%s: the stream ended: %v", why, r.err)
	case <-time.After(within):
	}
}

// A master that pulses and then stops, without closing the connection (a
// stopped process, a hung host), is left once three of its pulse periods pass
// in silence. The stream used to stay open until gRPC keepalive gave up on the
// connection, more than a minute later, while the master that replaced it had
// no volume server to assign writes to.
func TestHeartbeatLeavesAMasterThatStopsPulsing(t *testing.T) {
	master := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 3})
	vs := newHeartbeatTestVolumeServer(t)
	run := startHeartbeatWithPulse(t, vs, master, 100*time.Millisecond)

	r := waitForHeartbeatEnd(t, run, 5*time.Second)
	if !errors.Is(r.err, errMasterSilent) {
		t.Fatalf("the stream ended with %v, want a silent master", r.err)
	}
}

// A master that keeps pulsing keeps the volume server, however long the volume
// server's own heartbeats go unanswered.
func TestHeartbeatKeepsAMasterThatPulses(t *testing.T) {
	master := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{period: 500 * time.Millisecond, pulses: -1})
	vs := newHeartbeatTestVolumeServer(t)
	run := startHeartbeatWithPulse(t, vs, master, 100*time.Millisecond)

	waitForCurrentMaster(t, vs, master)
	requireHeartbeatStaysOpen(t, run, 3*time.Second, "a master that pulses was left")
}

// An older master answers the first heartbeat and then only when something
// changes, so its silence says nothing.
func TestHeartbeatKeepsAMasterThatDoesNotPulse(t *testing.T) {
	master := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{})
	vs := newHeartbeatTestVolumeServer(t)
	run := startHeartbeatWithPulse(t, vs, master, 100*time.Millisecond)

	waitForCurrentMaster(t, vs, master)
	requireHeartbeatStaysOpen(t, run, time.Second, "a master that does not pulse was left")
}

// Any master answers the first heartbeat at once: one that takes the stream
// and never answers, a master stopped just after it came up, is left once
// three of the volume server's pulses pass.
func TestHeartbeatLeavesAMasterThatNeverAnswers(t *testing.T) {
	master := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{mute: true})
	vs := newHeartbeatTestVolumeServer(t)
	run := startHeartbeatWithPulse(t, vs, master, 100*time.Millisecond)

	r := waitForHeartbeatEnd(t, run, 5*time.Second)
	if !errors.Is(r.err, errMasterSilent) {
		t.Fatalf("the stream ended with %v, want a silent master", r.err)
	}
}

// namingFollower is a follower that names leader, on the heartbeat stream and
// to configuration lookups alike.
type namingFollower struct {
	master_pb.UnimplementedSeaweedServer
	leader atomic.Value // pb.ServerAddress
	// When set, a lookup signals entered and is answered once release is
	// closed.
	entered chan struct{}
	release chan struct{}
}

func (f *namingFollower) name(leader pb.ServerAddress) { f.leader.Store(leader) }

func (f *namingFollower) named() string {
	leader, _ := f.leader.Load().(pb.ServerAddress)
	return string(leader)
}

func (f *namingFollower) GetMasterConfiguration(ctx context.Context, _ *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	if f.entered != nil {
		select {
		case f.entered <- struct{}{}:
		default:
		}
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &master_pb.GetMasterConfigurationResponse{Leader: f.named()}, nil
}

// gatedFollower names leader and holds each lookup until released.
func gatedFollower(leader pb.ServerAddress) *namingFollower {
	f := &namingFollower{entered: make(chan struct{}, 1), release: make(chan struct{})}
	f.name(leader)
	return f
}

// releaseOnceSkipIsOver waits for the lookup to reach f, checks that the skip
// lasting until skipUntil is still on, and lets f answer once it is over: the
// skip runs out during the lookup.
func releaseOnceSkipIsOver(t *testing.T, f *namingFollower, skipUntil time.Time) {
	t.Helper()
	select {
	case <-f.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("test setup: the lookup did not reach the follower")
	}
	if !time.Now().Before(skipUntil) {
		t.Fatal("test setup: the skip ran out before the lookup began")
	}
	time.Sleep(time.Until(skipUntil))
	close(f.release)
}

func (f *namingFollower) SendHeartbeat(stream master_pb.Seaweed_SendHeartbeatServer) error {
	for {
		if _, err := stream.Recv(); err != nil {
			return err
		}
		if err := stream.Send(&master_pb.HeartbeatResponse{Leader: f.named()}); err != nil {
			return err
		}
	}
}

// A follower that has not seen the election yet still names the master this
// server just left because it stopped answering, and dialing that master
// again would only wait out another timeout. Until the skip is over the server
// asks the other masters instead, and goes to the leader they name.
func TestHeartbeatAsksAroundAMasterThatJustWentSilent(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = 3 * time.Second
	defer func() { silentMasterSkip = saved }()

	silent := &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	successor := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: -1})
	follower := &namingFollower{}
	follower.name(silentAddr)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, startFakeMasterServerForLeaderLookup(t, follower)}
	vs.pulsePeriod = 200 * time.Millisecond

	for range 2 {
		if named, _ := vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0); named != "" {
			t.Fatalf("named %q while the follower still names the silent master, want none", named)
		}
	}
	if n := silent.streams.Load(); n != 1 {
		t.Fatalf("the master that went silent was dialed %d times while a follower still named it, want once", n)
	}

	follower.name(successor)
	if named, _ := vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0); !named.Equals(successor) {
		t.Fatalf("named %q once the follower named the successor, want %q", named, successor)
	}
	if n := silent.streams.Load(); n != 1 {
		t.Fatalf("the master that went silent was dialed %d times, want once", n)
	}
	if got := vs.getCurrentMaster(); !got.Equals(successor) {
		t.Fatalf("currentMaster = %q, want the successor %q", got, successor)
	}

	time.Sleep(time.Until(vs.silentMasters[silentAddr.ToHttpAddress()]))
	vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0)
	if n := silent.streams.Load(); n != 2 {
		t.Fatalf("the master that went silent was dialed %d times once the skip was over, want twice", n)
	}
}

// With no other master to ask, a master that went silent is dialed again.
func TestHeartbeatRedialsAnOnlyMasterThatWentSilent(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	silent := &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr}
	vs.pulsePeriod = 200 * time.Millisecond

	for range 2 {
		vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0)
	}
	if n := silent.streams.Load(); n != 2 {
		t.Fatalf("the only master was dialed %d times after it went silent, want again", n)
	}
}

// A follower that still names the master this server just left for silence
// does not keep it from a follower that already names the new leader.
func TestHeartbeatAsksPastAFollowerThatStillNamesTheSilentMaster(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	silent := &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	successor := startFakeMasterServerForLeaderLookup(t, &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: -1})
	stale, knowing := &namingFollower{}, &namingFollower{}
	stale.name(silentAddr)
	knowing.name(successor)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, startFakeMasterServerForLeaderLookup(t, stale), startFakeMasterServerForLeaderLookup(t, knowing)}
	vs.pulsePeriod = 5 * time.Second

	if named, _ := vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0); !named.Equals(successor) {
		t.Fatalf("leaving the silent master named %q, want the successor %q the second follower names", named, successor)
	}
	if named, _ := vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0); !named.Equals(successor) {
		t.Fatalf("asking about the silent master named %q, want the successor %q", named, successor)
	}
	if n := silent.streams.Load(); n != 1 {
		t.Fatalf("the master that went silent was dialed %d times, want once", n)
	}
}

// selfNamingMaster pulses its heartbeat streams like pulsingHeartbeatMaster and
// still answers configuration lookups as the leader, as one does that only
// this server lost.
type selfNamingMaster struct {
	pulsingHeartbeatMaster
	self    pb.ServerAddress
	lookups atomic.Int32
}

func (m *selfNamingMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	m.lookups.Add(1)
	return &master_pb.GetMasterConfigurationResponse{Leader: string(m.self)}, nil
}

// While other masters are configured, the lookup after leaving a silent master
// does not ask that master, and so does not publish it for lookups to go to.
func TestHeartbeatDoesNotPublishTheSilentMaster(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	silent := &selfNamingMaster{pulsingHeartbeatMaster: pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	silent.self = silentAddr
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, startFakeMasterServerForLeaderLookup(t, &namingFollower{})}
	vs.pulsePeriod = 200 * time.Millisecond

	vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0)
	if got := vs.getCurrentMaster(); got.Equals(silentAddr) {
		t.Fatalf("currentMaster = %q, the master the server just left for silence", got)
	}
}

// Lookups stop going to the master a stream just left for silence as soon as
// its skip starts, not only once the other masters have answered, which can
// take a whole pulse.
func TestHeartbeatStopsPublishingTheSilentMasterAsItsSkipStarts(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	silent := &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, startUnresponsiveMaster(t)}
	vs.pulsePeriod = 2 * time.Second

	done := make(chan struct{})
	go func() {
		defer close(done)
		vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0)
	}()
	defer func() { <-done }()
	waitForCurrentMaster(t, vs, silentAddr)
	for deadline := time.Now().Add(1500 * time.Millisecond); vs.getCurrentMaster().Equals(silentAddr); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the master left for silence stayed published while the other masters were asked")
		}
	}
	select {
	case <-done:
		t.Fatal("test setup: the lookup among the other masters ended before the check")
	default:
	}
}

// Each master left for silence keeps its own skip: when a second one goes
// silent, a follower that still names the first does not lead back to it.
// With every master left for silence, none is skipped.
func TestHeartbeatKeepsSkippingASilentMasterWhenAnotherGoesSilent(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	first := pb.ServerAddress("first.example.com:9333.19333")
	second := pb.ServerAddress("second.example.com:9333.19333")
	stale := &namingFollower{}
	stale.name(first)
	successor := pb.ServerAddress("successor.example.com:9333.19333")
	knowing := &namingFollower{}
	knowing.name(successor)
	staleAddr := startFakeMasterServerForLeaderLookup(t, stale)
	knowingAddr := startFakeMasterServerForLeaderLookup(t, knowing)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{first, second, staleAddr, knowingAddr}
	vs.pulsePeriod = time.Second

	vs.leftSilentMaster(first)
	vs.leftSilentMaster(second)
	if !vs.skipsSilentMaster(first) {
		t.Fatal("the first master left for silence is no longer skipped once a second one went silent")
	}
	if named := vs.askAboutSilentMaster(); !named.Equals(successor) {
		t.Fatalf("with two masters left for silence, the lookup named %q, want the successor %q", named, successor)
	}

	vs.leftSilentMaster(staleAddr)
	vs.leftSilentMaster(knowingAddr)
	for _, m := range vs.SeedMasterNodes {
		if vs.skipsSilentMaster(m) {
			t.Fatalf("with every master left for silence, %s is still skipped", m)
		}
	}
}

// A skip that runs out while a lookup waits no longer holds back an answer
// naming that master: answers are checked against the skips as they come.
func TestHeartbeatAcceptsAnAnswerNamingAMasterWhoseSkipRanOutDuringTheLookup(t *testing.T) {
	recovered := pb.ServerAddress("recovered.example.com:9333.19333")
	slow := gatedFollower(recovered)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{recovered, startFakeMasterServerForLeaderLookup(t, slow)}
	vs.pulsePeriod = 5 * time.Second
	skipUntil := time.Now().Add(time.Second)
	vs.silentMasters = map[string]time.Time{recovered.ToHttpAddress(): skipUntil}

	named := make(chan pb.ServerAddress, 1)
	go func() { named <- vs.askAboutSilentMaster() }()
	releaseOnceSkipIsOver(t, slow, skipUntil)
	if got := <-named; !got.Equals(recovered) {
		t.Fatalf("the lookup named %q, want %q, whose skip ran out while the answer was on its way", got, recovered)
	}
}

// With every master skipped none is and all are asked, but a skip that runs
// out during the lookup makes the others skipped again: an answer naming one
// of them is passed over, not published.
func TestHeartbeatPassesOverAMasterSkippedAgainDuringTheLookup(t *testing.T) {
	down := downMaster(t)
	slow := gatedFollower(down)
	slowAddr := startFakeMasterServerForLeaderLookup(t, slow)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{slowAddr, down}
	vs.pulsePeriod = 5 * time.Second
	slowSkipUntil := time.Now().Add(time.Second)
	vs.silentMasters = map[string]time.Time{
		slowAddr.ToHttpAddress(): slowSkipUntil,
		down.ToHttpAddress():     time.Now().Add(time.Hour),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		vs.heartbeatOnce(down, vs.grpcDialOption, 0)
	}()
	releaseOnceSkipIsOver(t, slow, slowSkipUntil)
	<-done
	if got := vs.getCurrentMaster(); got.Equals(down) {
		t.Fatalf("currentMaster = %q, still skipped once the other master's skip ran out during the lookup", got)
	}
}

// With every master skipped none is, and the lookup after a stream went
// silent asks them all, the silent one too; that master still stops being
// published as soon as the stream is left, not once the lookup is over.
func TestHeartbeatStopsPublishingTheSilentMasterWithEveryMasterSkipped(t *testing.T) {
	saved := silentMasterSkip
	silentMasterSkip = time.Hour
	defer func() { silentMasterSkip = saved }()

	silent := &pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: 2}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	unresponsive := startUnresponsiveMaster(t)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, unresponsive}
	vs.pulsePeriod = 2 * time.Second
	vs.silentMasters = map[string]time.Time{unresponsive.ToHttpAddress(): time.Now().Add(time.Hour)}

	done := make(chan struct{})
	go func() {
		defer close(done)
		vs.heartbeatOnce(silentAddr, vs.grpcDialOption, 0)
	}()
	defer func() { <-done }()
	waitForCurrentMaster(t, vs, silentAddr)
	for deadline := time.Now().Add(time.Second); vs.getCurrentMaster().Equals(silentAddr); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the master left for silence stayed published while every master was asked")
		}
	}
	select {
	case <-done:
		t.Fatal("test setup: the lookup ended before the check")
	default:
	}
}

// A master asked because every master was skipped, and skipped again once
// another master's skip runs out during the lookup, is not asked any more: it
// would only use up the time left.
func TestHeartbeatDoesNotAskAMasterSkippedAgainDuringTheLookup(t *testing.T) {
	unresponsive := startUnresponsiveMaster(t)
	slow := gatedFollower(unresponsive)
	slowAddr := startFakeMasterServerForLeaderLookup(t, slow)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{slowAddr, unresponsive}
	slowSkipUntil := time.Now().Add(time.Second)
	vs.silentMasters = map[string]time.Time{
		slowAddr.ToHttpAddress():     slowSkipUntil,
		unresponsive.ToHttpAddress(): time.Now().Add(time.Hour),
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		vs.leaderOtherThan("", 10*time.Second)
	}()
	releaseOnceSkipIsOver(t, slow, slowSkipUntil)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("the lookup went on to ask the master skipped again during it")
	}
}

// downMaster returns the address of a master whose port refuses connections.
func downMaster(t *testing.T) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	down := fakeMasterAddress(lis.Addr())
	lis.Close()
	return down
}

// skipSilentMaster has vs skip silent as if a stream to it had just gone
// silent.
func skipSilentMaster(vs *VolumeServer, silent pb.ServerAddress) {
	vs.silentMasters = map[string]time.Time{silent.ToHttpAddress(): time.Now().Add(time.Hour)}
}

// While a master is skipped for silence, the lookup after another master
// fails does not ask it or publish it either.
func TestHeartbeatAsksAroundTheSilentMasterWhenAnotherMasterFails(t *testing.T) {
	silent := &selfNamingMaster{pulsingHeartbeatMaster: pulsingHeartbeatMaster{period: 100 * time.Millisecond, pulses: -1}}
	silentAddr := startFakeMasterServerForLeaderLookup(t, silent)
	silent.self = silentAddr
	successor := pb.ServerAddress("successor.example.com:9333.19333")
	knowing := &namingFollower{}
	knowing.name(successor)
	failing := downMaster(t)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, failing, startFakeMasterServerForLeaderLookup(t, knowing)}
	vs.pulsePeriod = 5 * time.Second
	skipSilentMaster(vs, silentAddr)

	if named, _ := vs.heartbeatOnce(failing, vs.grpcDialOption, 0); !named.Equals(successor) {
		t.Fatalf("the lookup after the failed master named %q, want the successor %q", named, successor)
	}
	if n := silent.lookups.Load(); n != 0 {
		t.Fatalf("the master skipped for silence was asked %d times who leads", n)
	}
	if got := vs.getCurrentMaster(); !got.Equals(successor) {
		t.Fatalf("currentMaster = %q, want the successor %q", got, successor)
	}
}

// A follower that still names the master skipped for silence redirects the
// loop to it, which then asks about it, but lookups are not sent there.
func TestHeartbeatDoesNotPublishARedirectToTheSilentMaster(t *testing.T) {
	silentAddr := downMaster(t)
	follower := &namingFollower{}
	follower.name(silentAddr)
	followerAddr := startFakeMasterServerForLeaderLookup(t, follower)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, followerAddr}
	vs.pulsePeriod = 200 * time.Millisecond
	skipSilentMaster(vs, silentAddr)

	if named, _ := vs.heartbeatOnce(followerAddr, vs.grpcDialOption, 0); !named.Equals(silentAddr) {
		t.Fatalf("the follower's redirect named %q, want %q", named, silentAddr)
	}
	if got := vs.getCurrentMaster(); got.Equals(silentAddr) {
		t.Fatalf("currentMaster = %q, the master skipped for silence", got)
	}
}

// A master that takes the lookup and never answers uses up only its share of
// the time, so the master after it, which names the new leader, is asked too.
func TestHeartbeatAsksPastAMasterThatNeverAnswersTheLookup(t *testing.T) {
	silentAddr := downMaster(t)
	successor := pb.ServerAddress("successor.example.com:9333.19333")
	knowing := &namingFollower{}
	knowing.name(successor)
	vs := newHeartbeatTestVolumeServer(t)
	vs.SeedMasterNodes = []pb.ServerAddress{silentAddr, startUnresponsiveMaster(t), startFakeMasterServerForLeaderLookup(t, knowing)}
	vs.pulsePeriod = time.Second
	skipSilentMaster(vs, silentAddr)

	if named := vs.askAboutSilentMaster(); !named.Equals(successor) {
		t.Fatalf("asking about the silent master named %q, want the successor %q the last master names", named, successor)
	}
}

func TestCollectKeptAliveSendsUntilCollected(t *testing.T) {
	want := &master_pb.Heartbeat{Ip: "10.0.0.1"}
	release := make(chan struct{})
	sent := 0
	got, err := collectKeptAlive(time.Millisecond, time.Minute, nil, func() error {
		if sent++; sent == 3 {
			close(release)
		}
		return nil
	}, func() *master_pb.Heartbeat {
		<-release
		return want
	})
	if err != nil || got != want || sent < 3 {
		t.Fatalf("got %v, %v after %d keepalives", got, err, sent)
	}
}

func TestCollectKeptAliveGoesSilentPastTheLimit(t *testing.T) {
	release := make(chan struct{})
	const limit = 50 * time.Millisecond
	var last time.Time
	start := time.Now()
	time.AfterFunc(6*limit, func() { close(release) })
	if _, err := collectKeptAlive(time.Millisecond, limit, nil, func() error {
		last = time.Now()
		return nil
	}, func() *master_pb.Heartbeat {
		<-release
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if last.IsZero() || last.Sub(start) > 4*limit {
		t.Fatalf("last keepalive %v after the start, limit %v", last.Sub(start), limit)
	}
}

func TestCollectKeptAliveStopsOnceTheStreamFails(t *testing.T) {
	broken := errors.New("stream closed")
	release := make(chan struct{})
	sent := 0
	_, err := collectKeptAlive(time.Millisecond, time.Minute, nil, func() error {
		sent++
		time.AfterFunc(20*time.Millisecond, func() { close(release) })
		return broken
	}, func() *master_pb.Heartbeat {
		<-release
		return nil
	})
	if !errors.Is(err, broken) || sent != 1 {
		t.Fatalf("err %v after %d keepalives", err, sent)
	}
}

func TestCollectKeptAliveReportsNoOlderState(t *testing.T) {
	state, err := storage.NewState(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	collected, release := make(chan struct{}, 1), make(chan struct{})
	got, err := collectKeptAlive(time.Millisecond, time.Minute, state, func() error {
		select {
		case <-collected:
			defer close(release)
			return state.Update(&volume_server_pb.VolumeServerState{Maintenance: true})
		default:
			return nil
		}
	}, func() *master_pb.Heartbeat {
		heartbeat := &master_pb.Heartbeat{State: state.Proto()}
		collected <- struct{}{}
		<-release
		return heartbeat
	})
	if err != nil || !got.GetState().GetMaintenance() {
		t.Fatalf("reported %v, %v, want the maintenance mode a keepalive told", got.GetState(), err)
	}
}

// stuckBackend is a volume's .dat whose stat waits, as on a stuck disk, once
// stuck is set.
type stuckBackend struct {
	backend.BackendStorageFile
	stuck   atomic.Bool
	entered chan struct{}
	release chan struct{}
}

func (b *stuckBackend) GetStat() (int64, time.Time, error) {
	if b.stuck.Load() {
		select {
		case b.entered <- struct{}{}:
		default:
		}
		<-b.release
	}
	return b.BackendStorageFile.GetStat()
}

// holdVolume adds a volume to vs whose .dat can be made to hold a heartbeat.
func holdVolume(t *testing.T, vs *VolumeServer) *stuckBackend {
	t.Helper()
	const vid = needle.VolumeId(7)
	if err := vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	<-vs.store.NewVolumesChan
	volume := vs.store.GetVolume(vid)
	disk := &stuckBackend{
		BackendStorageFile: volume.DataBackend,
		entered:            make(chan struct{}, 1),
		release:            make(chan struct{}),
	}
	volume.DataBackend = disk
	return disk
}

// holdHeartbeat waits for the first heartbeat, and then for one held by disk.
func holdHeartbeat(t *testing.T, master *fakeHeartbeatMaster, disk *stuckBackend) {
	t.Helper()
	select {
	case <-master.heartbeats:
	case <-time.After(5 * time.Second):
		t.Fatal("no first heartbeat")
	}
	disk.stuck.Store(true)
	select {
	case <-disk.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("no heartbeat waits on the stuck volume")
	}
}

// keepalivesWithin returns the heartbeats with only the server's address that
// master receives within d.
func keepalivesWithin(master *fakeHeartbeatMaster, d time.Duration) (keepalives []*master_pb.Heartbeat) {
	end := time.After(d)
	for {
		select {
		case hb := <-master.heartbeats:
			if hb.Ip != "" && len(hb.MaxVolumeCounts) == 0 {
				keepalives = append(keepalives, hb)
			}
		case <-end:
			return keepalives
		}
	}
}

// A stuck volume keeps the server known to the master that registered it, and
// only to that one: a follower that named the leader can win the election next,
// and would register the server from a heartbeat without its id or gRPC port.
func TestStuckVolumeKeepsHeartbeatAliveOnlyWhereRegistered(t *testing.T) {
	const pulse = 300 * time.Millisecond
	const leader = pb.ServerAddress("leader.example.com:9333.19333")
	for name, named := range map[string]pb.ServerAddress{"leader": "", "follower": leader} {
		t.Run(name, func(t *testing.T) {
			master := &fakeHeartbeatMaster{
				leader:     string(named),
				release:    make(chan struct{}),
				heartbeats: make(chan *master_pb.Heartbeat, 256),
			}
			address := startFakeMasterServerForLeaderLookup(t, master)
			answer := sync.OnceFunc(func() { close(master.release) })
			t.Cleanup(answer)

			vs := newHeartbeatTestVolumeServer(t)
			disk := holdVolume(t, vs)
			startHeartbeatWithPulse(t, vs, address, pulse)
			defer close(disk.release)
			holdHeartbeat(t, master, disk)
			answer()
			answeredBy := address
			if named != "" {
				answeredBy = named
			}
			waitForCurrentMaster(t, vs, answeredBy)

			keepalives := len(keepalivesWithin(master, 4*pulse))
			if registered := named == ""; (keepalives > 0) != registered {
				t.Fatalf("%d keepalives while the volume was stuck, registered %v", keepalives, registered)
			}
		})
	}
}

// The master that registered the server learns of its maintenance mode while a
// heartbeat is held. Once it names another leader it gets no more keepalives,
// though it is left only when that heartbeat ends.
func TestStuckVolumeKeepalivesTellTheStateUntilARedirect(t *testing.T) {
	const pulse = 300 * time.Millisecond
	const leader = pb.ServerAddress("leader.example.com:9333.19333")
	master := &fakeHeartbeatMaster{
		leader:     string(leader),
		leads:      make(chan struct{}),
		heartbeats: make(chan *master_pb.Heartbeat, 256),
	}
	address := startFakeMasterServerForLeaderLookup(t, master)
	vs := newHeartbeatTestVolumeServer(t)
	// the limit the master names, so that its answer leaves the volume alone
	vs.store.SetVolumeSizeLimit(1 << 30)
	disk := holdVolume(t, vs)
	startHeartbeatWithPulse(t, vs, address, pulse)
	defer close(disk.release)
	holdHeartbeat(t, master, disk)
	waitForCurrentMaster(t, vs, address)

	if err := vs.store.State.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}
	kept := keepalivesWithin(master, 4*pulse)
	if len(kept) == 0 || !kept[len(kept)-1].GetState().GetMaintenance() {
		t.Fatalf("the keepalives %v do not tell the master of the maintenance mode", kept)
	}

	close(master.leads)
	waitForCurrentMaster(t, vs, leader)
	keepalivesWithin(master, pulse/2) // those sent before the redirect arrived
	if sent := keepalivesWithin(master, 4*pulse); len(sent) > 0 {
		t.Fatalf("%d keepalives to a master that named another leader", len(sent))
	}
}

// A state queued for the master before a heartbeat was held must not undo what
// the keepalives told of a later one.
func TestQueuedStateDoesNotUndoAKeepalive(t *testing.T) {
	const pulse = 300 * time.Millisecond
	master := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 256)}
	address := startFakeMasterServerForLeaderLookup(t, master)
	vs := newHeartbeatTestVolumeServer(t)
	vs.store.SetVolumeSizeLimit(1 << 30)
	disk := holdVolume(t, vs)
	startHeartbeatWithPulse(t, vs, address, pulse)
	release := sync.OnceFunc(func() { close(disk.release) })
	defer release()
	holdHeartbeat(t, master, disk)
	waitForCurrentMaster(t, vs, address)

	vs.store.StateUpdateChan <- vs.store.State.Proto()
	if err := vs.store.State.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}
	kept := keepalivesWithin(master, 4*pulse)
	if len(kept) == 0 || !kept[len(kept)-1].GetState().GetMaintenance() {
		t.Fatalf("the keepalives %v do not tell the master of the maintenance mode", kept)
	}

	release()
	for end := time.After(4 * pulse); ; {
		select {
		case hb := <-master.heartbeats:
			if hb.State != nil && !hb.State.GetMaintenance() {
				t.Fatalf("%v undoes the maintenance mode", hb)
			}
		case <-end:
			if queued := len(vs.store.StateUpdateChan); queued > 0 {
				t.Fatalf("%d states still queued", queued)
			}
			return
		}
	}
}

// A server told to leave while a heartbeat is held goes silent, so that the
// master drops it.
func TestStuckVolumeKeepalivesStopOnLeave(t *testing.T) {
	const pulse = 300 * time.Millisecond
	master := &fakeHeartbeatMaster{heartbeats: make(chan *master_pb.Heartbeat, 256)}
	address := startFakeMasterServerForLeaderLookup(t, master)
	vs := newHeartbeatTestVolumeServer(t)
	vs.store.SetVolumeSizeLimit(1 << 30)
	disk := holdVolume(t, vs)
	run := startHeartbeatWithPulse(t, vs, address, pulse)
	defer close(disk.release)
	holdHeartbeat(t, master, disk)
	waitForCurrentMaster(t, vs, address)
	if len(keepalivesWithin(master, 4*pulse)) == 0 {
		t.Fatal("no keepalive while the volume was stuck")
	}

	run.stop()
	keepalivesWithin(master, pulse/2) // those sent before
	if sent := keepalivesWithin(master, 4*pulse); len(sent) > 0 {
		t.Fatalf("%d keepalives after the server left", len(sent))
	}
}

// A volume server without masters starts, and heartbeat says that it has none.
func TestCheckWithMasterWithoutMasters(t *testing.T) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		(&VolumeServer{}).checkWithMaster()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("waits for a master, and has none to ask")
	}
}
