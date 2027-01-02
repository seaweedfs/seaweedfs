package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// previousLeader tells a master that connects about the one volume server it
// holds a volume on, and pulses every 100ms.
type previousLeader struct {
	master_pb.UnimplementedSeaweedServer
}

func (previousLeader) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{
		Url: "10.0.0.1:8080", PublicUrl: "10.0.0.1:8080", NewVids: []uint32{7},
	}}); err != nil {
		return err
	}
	for {
		if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
			return err
		}
		select {
		case <-time.After(100 * time.Millisecond):
		case <-stream.Context().Done():
			return nil
		}
	}
}

// newBriefWarmupMaster is a master that knew volumes, with a one second pulse
// and so a three second warm-up window, before it becomes the leader.
func newBriefWarmupMaster(t *testing.T) *MasterServer {
	t.Helper()
	ms := newLeaderMaster()
	ms.Topo = topology.NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 1, false)
	ms.Topo.RaftServer = leaderRaftServer{}
	ms.Topo.UpAdjustMaxVolumeId(7)
	return ms
}

// followPreviousLeader connects ms's master client to a previous leader, as a
// follower does, and waits until it has held that leader's whole view for
// watch.
func followPreviousLeader(t *testing.T, ms *MasterServer, watch time.Duration) pb.ServerAddress {
	t.Helper()
	previous := startFakeMasterServerForLeaderLookup(t, previousLeader{})
	followLeader(t, ms, previous, watch)
	return previous
}

func followLeader(t *testing.T, ms *MasterServer, previous pb.ServerAddress, watch time.Duration) {
	t.Helper()
	ms.MasterClient = wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", cluster.MasterType, "", "", "",
		*pb.ServerAddresses(string(previous)).ToServiceDiscovery())
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ms.MasterClient.KeepConnectedToMaster(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(5 * time.Second):
			t.Error("the master client did not stop")
		}
	})
	require.Eventually(t, func() bool {
		view := ms.MasterClient.VolumeServerView()
		return view.From != "" && view.HeardAt.Sub(view.WholeSince) >= watch
	}, watch+5*time.Second, 10*time.Millisecond, "test setup: no whole view of the previous leader")
}

// becomeLeader is the leader change ms goes through, with the lookup of the
// servers to wait for that follows it.
func becomeLeader(t *testing.T, ms *MasterServer) {
	t.Helper()
	ms.Topo.SetLastLeaderChangeTime(time.Now())
	require.True(t, ms.Topo.IsWarmingUp(), "precondition: the new leader is warming up")
	ms.expectWarmupReports(ms.Topo.WarmupTerm())
}

func reportAgain(t *testing.T, ms *MasterServer, ip string) {
	t.Helper()
	_ = ms.SendHeartbeat(&fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{{
		Ip: ip, Port: 8080, MaxVolumeCounts: map[string]uint32{"": 10},
		Volumes: []*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, HasNoEcShards: true,
	}}})
}

// A new leader keeps its warm-up only until the volume servers the previous
// leader told it about have reported their full lists again.
func TestWarmupEndsOnceThePreviousLeadersVolumeServersReported(t *testing.T) {
	ms := newBriefWarmupMaster(t)
	followPreviousLeader(t, ms, ms.Topo.WarmupDuration())
	becomeLeader(t, ms)

	require.True(t, ms.Topo.IsWarmingUp(), "the warm-up ended before the volume server reported")
	reportAgain(t, ms, "10.0.0.1")
	require.False(t, ms.Topo.IsWarmingUp(), "the warm-up went on after the previous leader's volume server reported")
}

// A leader followed for less than a warm-up window may still have been warming
// up itself, with servers yet to report to it, so its view ends nothing.
func TestWarmupIgnoresAViewOfALeaderFollowedBriefly(t *testing.T) {
	ms := newBriefWarmupMaster(t)
	followPreviousLeader(t, ms, 0)
	becomeLeader(t, ms)

	reportAgain(t, ms, "10.0.0.1")
	require.True(t, ms.Topo.IsWarmingUp(), "the view of a leader followed briefly ended the warm-up")
}

// leaderAt leads and names itself by its address.
type leaderAt struct {
	leaderRaftServer
	address pb.ServerAddress
}

func (l leaderAt) Leader() string { return string(l.address) }

// startServingLeader starts a leader with volume 7 on 10.0.0.1, whose leader
// change was since ago.
func startServingLeader(t *testing.T, since time.Duration) (*MasterServer, pb.ServerAddress) {
	t.Helper()
	ms := newBriefWarmupMaster(t)
	ms.option.SingleMaster = true // no raft peers to admit
	ms.Cluster = cluster.NewCluster()
	ms.LockRingManager = cluster.NewLockRingManager(nil)
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("10.0.0.1", 8080, 18080, "10.0.0.1", "", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, node)
	ms.Topo.SetLastLeaderChangeTime(time.Now().Add(-since))
	address := startFakeMasterServerForLeaderLookup(t, ms)
	ms.Topo.RaftServer = leaderAt{address: address}
	return ms, address
}

// A master that itself started only shortly before it becomes the leader can
// still use the view of a leader that said its warm-up was over.
func TestWarmupEndsEarlyOnAMasterThatJustStarted(t *testing.T) {
	ms := newBriefWarmupMaster(t)
	_, previous := startServingLeader(t, time.Hour)
	followLeader(t, ms, previous, 0)
	require.Eventually(t, func() bool { return ms.MasterClient.VolumeServerView().WarmedUp },
		time.Second, time.Millisecond, "the leader did not say that its warm-up is over")
	becomeLeader(t, ms)

	require.True(t, ms.Topo.IsWarmingUp(), "the warm-up ended before the volume server reported")
	reportAgain(t, ms, "10.0.0.1")
	require.False(t, ms.Topo.IsWarmingUp(), "the warm-up went on after the volume server reported")
}

// A leader says that its warm-up is over only once it is, and after everything
// it learned in it.
func TestLeaderTellsMastersWhenItsWarmupIsOver(t *testing.T) {
	saved := masterPulsePeriod
	masterPulsePeriod = 10 * time.Millisecond
	t.Cleanup(func() { masterPulsePeriod = saved })

	leader, address := startServingLeader(t, 0)
	leader.Topo.ExpectWarmupReports(leader.Topo.WarmupTerm(), []string{"10.0.0.2:8080"})
	ms := newBriefWarmupMaster(t)
	followLeader(t, ms, address, 100*time.Millisecond)
	require.True(t, leader.Topo.IsWarmingUp(), "test setup: the warm-up is over already")
	require.False(t, ms.MasterClient.VolumeServerView().WarmedUp, "told of the end of a warm-up that goes on")

	stream := &heartbeatPulseStream{heartbeats: make(chan *master_pb.Heartbeat, 1)}
	stream.heartbeats <- &master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, MaxVolumeCounts: map[string]uint32{"": 10},
		Volumes: []*master_pb.VolumeInformationMessage{{Id: 8, Size: 100}}, HasNoEcShards: true}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = leader.SendHeartbeat(stream)
	}()
	defer func() {
		close(stream.heartbeats)
		<-done
	}()
	var view wdclient.VolumeServerView
	require.Eventually(t, func() bool {
		view = ms.MasterClient.VolumeServerView()
		return view.WarmedUp
	}, 2*time.Second, time.Millisecond, "the leader did not say that its warm-up is over")
	require.Contains(t, view.Servers, pb.ServerAddress("10.0.0.2:8080"), "the view lacks the server that ended the warm-up")
}

// Clients other than masters have no use for it.
func TestLeaderTellsOnlyMastersOfItsWarmup(t *testing.T) {
	leader, _ := startServingLeader(t, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	stream := &pulseRecordingStream{ctx: ctx}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = leader.KeepConnected(stream)
	}()
	require.Eventually(t, func() bool { return stream.pulseCount() > 0 }, 5*time.Second, time.Millisecond)
	cancel()
	<-done
	require.Zero(t, stream.warmedUp)
}

// What a new leader's own master client holds once it has connected to the
// new leader is the topology still being gathered, so it ends nothing.
func TestWarmupIgnoresAViewFromTheNewLeaderItself(t *testing.T) {
	ms := newBriefWarmupMaster(t)
	ms.option.Master = followPreviousLeader(t, ms, ms.Topo.WarmupDuration())
	becomeLeader(t, ms)

	reportAgain(t, ms, "10.0.0.1")
	require.True(t, ms.Topo.IsWarmingUp(), "a view from the new leader itself ended the warm-up")
}

// endWarmupEarly ends ms's warm-up the way the servers it waits for do.
func endWarmupEarly(t *testing.T, ms *MasterServer) {
	t.Helper()
	ms.Topo.ExpectWarmupReports(ms.Topo.WarmupTerm(), []string{"10.0.0.1:8080"})
	// A node without room, so that it changes no assign.
	reporter := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("10.0.0.1", 8080, 18080, "10.0.0.1", "", map[string]uint32{"": 0})
	ms.Topo.NoteWarmupReport(ms.Topo.WarmupTerm(), reporter, topology.WarmupVolumes|topology.WarmupEcShards)
	require.False(t, ms.Topo.IsWarmingUp(), "test setup: the warm-up did not end")
	require.True(t, ms.Topo.InWarmupWindow())
}

// An early end does not wait for servers the previous leader had not told
// about, so for the rest of the window a volume the leader does not know is
// still answered as warming up rather than not found.
func TestLookupVolumeWithinTheWarmupWindowAfterAnEarlyEnd(t *testing.T) {
	ms := newWarmingUpMaster(t)
	endWarmupEarly(t, ms)

	_, err := ms.LookupVolume(context.Background(), &master_pb.LookupVolumeRequest{VolumeOrFileIds: []string{"7", "8"}})
	require.Equal(t, codes.Unavailable, status.Code(err), "an unknown volume after an early end = %v", err)
}

// Likewise a rack an assign names may only be missing because its servers,
// which hold nothing, have not reported yet.
func TestAssignNamingAnUnknownRackWithinTheWarmupWindow(t *testing.T) {
	ms := newWarmingUpMaster(t)
	endWarmupEarly(t, ms)

	_, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Rack: "rack9"})
	require.Equal(t, codes.Unavailable, status.Code(err), "an unknown rack after an early end = %v", err)

	ms.Topo.SetLastLeaderChangeTime(time.Now().Add(-time.Hour))
	_, err = ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Rack: "rack9"})
	require.ErrorContains(t, err, "rack rack9 not found", "an unknown rack after the window")
}

// newFullWarmingUpMaster is a warming-up leader whose one volume server has no
// room for another volume.
func newFullWarmingUpMaster(t *testing.T) *MasterServer {
	t.Helper()
	ms := newLeaderMaster()
	full := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 1})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Size: 100}}, full)
	ms.Topo.SetLastLeaderChangeTime(time.Now())
	require.True(t, ms.Topo.IsWarmingUp(), "precondition: the new leader is warming up")
	return ms
}

// Servers that hold nothing are not in the previous leader's view either, so
// for the rest of the window after an early end an assign that finds no room
// may only be missing theirs: it is answered as warming up, which clients
// retry, rather than with the error a retry would not change.
func TestAssignWithoutRoomWithinTheWarmupWindow(t *testing.T) {
	ms := newFullWarmingUpMaster(t)
	endWarmupEarly(t, ms)

	_, err := ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Collection: "fresh"})
	require.Equal(t, codes.Unavailable, status.Code(err), "an assign without room after an early end = %v", err)
	_, err = ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Collection: "fresh2", Rack: "rack1"})
	require.Equal(t, codes.Unavailable, status.Code(err), "an assign without room in a named rack after an early end = %v", err)

	ms.Topo.SetLastLeaderChangeTime(time.Now().Add(-time.Hour))
	_, err = ms.Assign(context.Background(), &master_pb.AssignRequest{Count: 1, Collection: "fresh3"})
	require.ErrorContains(t, err, "no free volumes left", "an assign without room after the window")
}

func TestDirAssignWithoutRoomWithinTheWarmupWindow(t *testing.T) {
	ms := newFullWarmingUpMaster(t)
	endWarmupEarly(t, ms)

	w := httptest.NewRecorder()
	ms.dirAssignHandler(w, httptest.NewRequest(http.MethodGet, "/dir/assign?collection=fresh", nil))
	require.Equal(t, http.StatusServiceUnavailable, w.Code, "an assign without room after an early end: %s", w.Body.String())
	require.NotEmpty(t, w.Header().Get("Retry-After"))

	ms.Topo.SetLastLeaderChangeTime(time.Now().Add(-time.Hour))
	w = httptest.NewRecorder()
	ms.dirAssignHandler(w, httptest.NewRequest(http.MethodGet, "/dir/assign?collection=fresh2", nil))
	require.Equal(t, http.StatusNotAcceptable, w.Code, "an assign without room after the window: %s", w.Body.String())
	require.Contains(t, w.Body.String(), "no free volumes left")
}

// A server that reported and then left took its volumes out of the topology
// again, so the warm-up waits for its next report.
func TestWarmupWaitsAgainForAServerThatLeft(t *testing.T) {
	ms := newWarmingUpMaster(t)
	ms.Topo.ExpectWarmupReports(ms.Topo.WarmupTerm(), []string{"10.0.0.1:8080", "10.0.0.2:8080"})

	reportAgain(t, ms, "10.0.0.1") // its stream ends right after, unregistering it
	reportAgain(t, ms, "10.0.0.2")
	require.True(t, ms.Topo.IsWarmingUp(), "the warm-up ended with a server that left counted as reported")
}
