package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// drainLocations returns the volume locations the client channel holds now.
func drainLocations(client chan *master_pb.KeepConnectedResponse) (locations []*master_pb.VolumeLocation) {
	for {
		select {
		case resp := <-client:
			if resp.VolumeLocation != nil {
				locations = append(locations, resp.VolumeLocation)
			}
		default:
			return locations
		}
	}
}

func sameVids(got []uint32, want ...uint32) bool {
	got = slices.Clone(got)
	slices.Sort(got)
	slices.Sort(want)
	return slices.Equal(got, want)
}

func newFenceTestMaster(t *testing.T, stubs ...*recordingVolumeServer) (*MasterServer, []*topology.DataNode, chan *master_pb.KeepConnectedResponse) {
	t.Helper()
	topo := topology.NewTopology("test", nil, 32*1024, 5, false)
	var nodes []*topology.DataNode
	for i, stub := range stubs {
		nodes = append(nodes, addVolumeServer(t, topo, fmt.Sprintf("vs%d", i+1), stub))
	}
	ms := newCollectionTestMaster(topo)
	client := make(chan *master_pb.KeepConnectedResponse, 16)
	ms.clientChans = map[string]chan *master_pb.KeepConnectedResponse{"filer@10.0.0.9:8888": client}
	return ms, nodes, client
}

// A delete lists the collection's volumes as read-only to the clients before
// it asks any volume server to drop them, so a filer stops handing out file
// ids it drew from them before the fence. Other collections are left out.
func TestDeleteCollectionAnnouncesItsVolumesReadOnlyBeforeDeleting(t *testing.T) {
	const collection = "bucket-c"
	stub1, stub2 := newRecordingVolumeServer(), newRecordingVolumeServer()
	stub1.hang, stub2.hang = true, true
	ms, nodes, client := newFenceTestMaster(t, stub1, stub2)
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: collection, Version: 3},
		{Id: 2, Collection: collection, Version: 3, ReadOnly: true},
		{Id: 3, Collection: "other", Version: 3},
	}, nodes[0])
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 4, Collection: collection, Version: 3},
	}, nodes[1])

	done := make(chan error, 1)
	go func() { done <- ms.deleteCollection(context.Background(), collection) }()
	var first *recordingVolumeServer
	select {
	case <-stub1.calls:
		first = stub1
	case <-stub2.calls:
		first = stub2
	case <-time.After(15 * time.Second):
		t.Fatal("no volume server received DeleteCollection")
	}

	announced := make(map[string]*master_pb.VolumeLocation)
	for _, location := range drainLocations(client) {
		announced[location.Url] = location
	}
	if got := announced[nodes[0].Url()]; got == nil || !sameVids(got.NewVids, 1, 2) || !sameVids(got.ReadOnlyVids, 1, 2) {
		t.Errorf("%s was announced as %v before the delete, want volumes 1 and 2, both read-only", nodes[0].Url(), got)
	}
	if got := announced[nodes[1].Url()]; got == nil || !sameVids(got.NewVids, 4) || !sameVids(got.ReadOnlyVids, 4) {
		t.Errorf("%s was announced as %v before the delete, want volume 4 read-only", nodes[1].Url(), got)
	}

	first.Release()
	if first == stub1 {
		stub2.Release()
	} else {
		stub1.Release()
	}
	if err := <-done; err != nil {
		t.Fatalf("deleteCollection: %v", err)
	}
	if extra := drainLocations(client); len(extra) != 0 {
		t.Errorf("a delete that went through announced %v after it", extra)
	}
}

// A delete that fails leaves the collection, whose volumes take writes again:
// the clients are told their own state once more.
func TestFailedCollectionDeleteAnnouncesItsVolumesAsTheyAre(t *testing.T) {
	const collection = "bucket-c"
	stub := newRecordingVolumeServer()
	stub.failWith = errors.New("disk failure")
	ms, nodes, client := newFenceTestMaster(t, stub)
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: collection, Version: 3},
		{Id: 2, Collection: collection, Version: 3, ReadOnly: true},
	}, nodes[0])

	if err := ms.deleteCollection(context.Background(), collection); err == nil {
		t.Fatal("test setup: the delete went through")
	}
	locations := drainLocations(client)
	if len(locations) != 2 {
		t.Fatalf("announced %v, want the volumes read-only and then as they are", locations)
	}
	if fenced := locations[0]; !sameVids(fenced.ReadOnlyVids, 1, 2) {
		t.Errorf("during the delete the volumes were announced as %v, want both read-only", fenced)
	}
	if after := locations[1]; !sameVids(after.NewVids, 1, 2) || !sameVids(after.ReadOnlyVids, 2) {
		t.Errorf("after the failed delete the volumes were announced as %v, want only volume 2 read-only", after)
	}
}

// A change still on its way out that read no fence holds the delete's
// announcement back until it is sent: arriving after the announcement, it
// would list a volume of the collection as writable again. The change is
// stood in for by the shared hold broadcastVolumeLocation takes;
// TestBroadcastOnItsWayOutHoldsTheAnnouncementBack runs the real one.
func TestDeleteCollectionAnnouncesAfterAChangeOnItsWayOut(t *testing.T) {
	const collection = "bucket-c"
	stub := newRecordingVolumeServer()
	ms, nodes, client := newFenceTestMaster(t, stub)
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: collection, Version: 3},
	}, nodes[0])

	// where broadcastVolumeLocation holds it, between reading the fences and
	// sending
	ms.fenceAnnouncementLock.RLock()
	done := make(chan error, 1)
	go func() { done <- ms.deleteCollection(context.Background(), collection) }()
	select {
	case <-stub.calls:
		t.Fatal("the delete went ahead while a change was on its way out")
	case <-time.After(200 * time.Millisecond):
	}
	if early := drainLocations(client); len(early) != 0 {
		t.Fatalf("announced %v while a change was on its way out", early)
	}
	ms.fenceAnnouncementLock.RUnlock()

	awaitCall(t, stub, "the delete")
	if err := <-done; err != nil {
		t.Fatalf("deleteCollection: %v", err)
	}
	if locations := drainLocations(client); len(locations) != 1 || !sameVids(locations[0].ReadOnlyVids, 1) {
		t.Errorf("announced %v, want volume 1 read-only", locations)
	}
}

// broadcastVolumeLocation holds the delete's announcement back from reading
// the fences until it has sent the change, so the client is told the volume
// is read-only last, also when the delete fenced the collection in between.
func TestBroadcastOnItsWayOutHoldsTheAnnouncementBack(t *testing.T) {
	const collection = "bucket-c"
	stub := newRecordingVolumeServer()
	ms, nodes, client := newFenceTestMaster(t, stub)
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: collection, Version: 3},
	}, nodes[0])

	// the change waits to send behind the client lock
	ms.clientChansLock.Lock()
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		ms.broadcastVolumeLocation(&master_pb.VolumeLocation{
			Url: nodes[0].Url(), PublicUrl: nodes[0].PublicUrl, NewVids: []uint32{1},
		})
	}()
	require.Eventually(t, func() bool {
		if ms.fenceAnnouncementLock.TryLock() {
			ms.fenceAnnouncementLock.Unlock()
			return false
		}
		return true
	}, 5*time.Second, time.Millisecond, "a change waiting to be sent does not hold the announcement back")

	done := make(chan error, 1)
	go func() { done <- ms.deleteCollection(context.Background(), collection) }()
	require.Eventually(t, func() bool {
		probe := &master_pb.VolumeLocation{NewVids: []uint32{1}}
		ms.Topo.MarkFencedVolumesReadOnly(probe)
		return len(probe.ReadOnlyVids) == 1
	}, 5*time.Second, time.Millisecond, "test setup: the delete did not fence the collection")
	ms.clientChansLock.Unlock()

	<-sent
	awaitCall(t, stub, "the delete")
	require.NoError(t, <-done)
	locations := drainLocations(client)
	require.Len(t, locations, 2, "the change and the announcement")
	require.True(t, sameVids(locations[1].ReadOnlyVids, 1), "the client was told %v last, want volume 1 read-only", locations[1])
}

// While a delete fences a collection, a volume server's report of a volume of
// it reaches the clients read-only too.
func TestHeartbeatAnnouncesAVolumeOfAFencedCollectionReadOnly(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.RaftServer = admitTestRaftServer{}
	client := make(chan *master_pb.KeepConnectedResponse, 4)
	ms.clientChans = map[string]chan *master_pb.KeepConnectedResponse{"filer@10.0.0.9:8888": client}
	_, finish, fenced := ms.Topo.FenceGrowth("bucket-c")
	require.True(t, fenced, "test setup: the collection was not fenced")
	defer finish(false)

	stream := &heartbeatPulseStream{heartbeats: make(chan *master_pb.Heartbeat)}
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(stream) }()
	stream.heartbeats <- &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, MaxVolumeCounts: map[string]uint32{"": 10}}
	stream.heartbeats <- &master_pb.Heartbeat{NewVolumes: []*master_pb.VolumeShortInformationMessage{
		{Id: 5, Collection: "bucket-c", Version: 3},
		{Id: 6, Collection: "other", Version: 3},
	}}
	select {
	case resp := <-client:
		require.ElementsMatch(t, []uint32{5, 6}, resp.VolumeLocation.GetNewVids())
		require.ElementsMatch(t, []uint32{5}, resp.VolumeLocation.GetReadOnlyVids(),
			"only the volume of the collection being deleted is read-only")
	case <-time.After(5 * time.Second):
		t.Fatal("the new volumes were not announced")
	}

	close(stream.heartbeats)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("SendHeartbeat did not end with its stream")
	}
}

// locationRecordingStream registers one filer, keeps its stream open until ctx
// ends, and passes on the volume locations it is sent.
type locationRecordingStream struct {
	grpc.ServerStream
	ctx        context.Context
	registered bool
	locations  chan *master_pb.VolumeLocation
}

func (s *locationRecordingStream) Context() context.Context { return s.ctx }

func (s *locationRecordingStream) Recv() (*master_pb.KeepConnectedRequest, error) {
	if !s.registered {
		s.registered = true
		return &master_pb.KeepConnectedRequest{ClientType: cluster.FilerType, ClientAddress: "10.0.0.9:8888"}, nil
	}
	<-s.ctx.Done()
	return nil, s.ctx.Err()
}

func (s *locationRecordingStream) Send(resp *master_pb.KeepConnectedResponse) error {
	if len(resp.GetVolumeLocation().GetNewVids()) > 0 {
		s.locations <- resp.VolumeLocation
	}
	return nil
}

// A client that connects while a delete fences a collection gets the
// collection's volumes read-only from the start.
func TestKeepConnectedListsAFencedCollectionReadOnly(t *testing.T) {
	ms := newLeaderMaster()
	ms.Topo.RaftServer = namedLeaderRaftServer{}
	ms.Cluster = cluster.NewCluster()
	ms.LockRingManager = cluster.NewLockRingManager(nil)
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("10.0.0.1", 8080, 18080, "", "vs1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: "bucket-c", Version: 3},
		{Id: 2, Collection: "other", Version: 3},
	}, dn)
	_, finish, fenced := ms.Topo.FenceGrowth("bucket-c")
	require.True(t, fenced, "test setup: the collection was not fenced")
	defer finish(false)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stream := &locationRecordingStream{ctx: ctx, locations: make(chan *master_pb.VolumeLocation, 4)}
	done := make(chan error, 1)
	go func() { done <- ms.KeepConnected(stream) }()
	select {
	case location := <-stream.locations:
		require.ElementsMatch(t, []uint32{1, 2}, location.NewVids)
		require.ElementsMatch(t, []uint32{1}, location.ReadOnlyVids,
			"only the volume of the collection being deleted is read-only")
	case <-time.After(5 * time.Second):
		t.Fatal("the client got no volume locations")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("KeepConnected did not end with its stream")
	}
}

// While a delete fences a collection, a lookup answers its volumes read-only,
// so a client looking one up again does not cache it writable over the
// announcement. Deletes still go through, and a volume read-only before keeps
// its flags.
func TestLookupListsAFencedCollectionReadOnly(t *testing.T) {
	ms := newLeaderMaster()
	dn := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("10.0.0.1", 8080, 18080, "", "vs1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		{Id: 1, Collection: "bucket-c", Version: 3},
		{Id: 2, Collection: "bucket-c", Version: 3, ReadOnly: true},
		{Id: 3, Collection: "other", Version: 3},
	}, dn)
	lookup := func() map[string]*master_pb.Location {
		resp, err := ms.LookupVolume(context.Background(), &master_pb.LookupVolumeRequest{VolumeOrFileIds: []string{"1", "2", "3"}})
		require.NoError(t, err)
		found := make(map[string]*master_pb.Location)
		for _, vidLoc := range resp.VolumeIdLocations {
			require.Len(t, vidLoc.Locations, 1, "volume %s", vidLoc.VolumeOrFileId)
			found[vidLoc.VolumeOrFileId] = vidLoc.Locations[0]
		}
		return found
	}

	_, finish, fenced := ms.Topo.FenceGrowth("bucket-c")
	require.True(t, fenced, "test setup: the collection was not fenced")
	during := lookup()
	require.True(t, during["1"].ReadOnly && during["1"].ReadOnlyCanDelete, "volume 1 during the delete: %v", during["1"])
	require.True(t, during["2"].ReadOnly && !during["2"].ReadOnlyCanDelete, "volume 2 during the delete: %v", during["2"])
	require.False(t, during["3"].ReadOnly, "volume 3 of another collection: %v", during["3"])
	announced := ms.Topo.ToVolumeLocations()
	ms.Topo.MarkFencedVolumesReadOnly(announced...)
	require.Len(t, announced, 1)
	require.ElementsMatch(t, []uint32{1, 2}, announced[0].ReadOnlyVids, "announced as the lookup answers")
	require.ElementsMatch(t, []uint32{1}, announced[0].ReadOnlyCanDeleteVids, "announced as the lookup answers")

	finish(false)
	after := lookup()
	require.False(t, after["1"].ReadOnly || after["1"].ReadOnlyCanDelete, "volume 1 after the failed delete: %v", after["1"])
	require.True(t, after["2"].ReadOnly, "volume 2 after the failed delete: %v", after["2"])
}
