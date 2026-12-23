package weed_server

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type liveRegistrationStream struct {
	*silentHeartbeatStream
	sent chan *master_pb.HeartbeatResponse
}

func (s *liveRegistrationStream) Send(response *master_pb.HeartbeatResponse) error {
	select {
	case s.sent <- response:
	default:
	}
	return nil
}

// startLiveRegistration registers hb on a stream that stays open until stop.
func startLiveRegistration(t *testing.T, ms *MasterServer, hb *master_pb.Heartbeat) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	mismatch := uint64(1)
	hb.VolumeDigest = &mismatch
	heartbeats := make(chan *master_pb.Heartbeat)
	stream := &liveRegistrationStream{silentHeartbeatStream: &silentHeartbeatStream{ctx: ctx, heartbeats: heartbeats}, sent: make(chan *master_pb.HeartbeatResponse, 16)}
	done := make(chan error, 1)
	// The master would drop the idle stream of a test that runs longer.
	saved := volumeHeartbeatTimeout
	volumeHeartbeatTimeout = time.Hour
	go func() { done <- ms.SendHeartbeat(stream) }()
	heartbeats <- hb // received after SendHeartbeat has read the timeout
	volumeHeartbeatTimeout = saved
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	// The digest response follows application of the heartbeat, so the
	// stream is idle before the next registration starts.
	for registered := false; !registered; {
		select {
		case response := <-stream.sent:
			registered = response.ResendFullVolumeList
		case err := <-done:
			t.Fatalf("registration ended early: %v", err)
		case <-timer.C:
			t.Fatal("registration did not finish")
		}
	}
	return func() {
		t.Helper()
		cancel()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("stream did not finish")
		}
	}
}

func TestSendHeartbeatOverlappingStreamsReleaseTheirOwnReferences(t *testing.T) {
	ms := newLeaderMaster()
	start := func() func() {
		return startLiveRegistration(t, ms, &master_pb.Heartbeat{
			Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"},
		})
	}
	stopFirst := start()
	stopSecond := start()
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	dn := rack.FindDataNode("10.0.0.1", 8080)
	require.NotNil(t, dn)
	assert.EqualValues(t, 2, dn.Counter.Load())
	stopFirst()
	assert.EqualValues(t, 1, dn.Counter.Load())
	require.NotNil(t, dn.Parent())
	assert.Same(t, rack, dn.GetRack())
	assert.Equal(t, [][]string{{"disk-a"}}, ms.Topo.UuidMap[dn])
	stopSecond()
	assert.Zero(t, dn.Counter.Load())
	assert.Nil(t, rack.FindDataNode("10.0.0.1", 8080))
	assert.Empty(t, ms.Topo.UuidMap)
}

// Two nodes at one address keep their own directories, whichever leaves first.
func TestSendHeartbeatNodesSharingAnAddressKeepTheirUuids(t *testing.T) {
	for _, first := range []string{"old", "new"} {
		t.Run(first+" leaves first", func(t *testing.T) {
			ms := newLeaderMaster()
			rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
			start := func(id, uuid string) func() {
				return startLiveRegistration(t, ms, &master_pb.Heartbeat{
					Id: id, Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{uuid},
				})
			}
			loadedElsewhere := func(uuid string) bool {
				_, duplicates, _ := ms.RegisterUuids(&master_pb.Heartbeat{
					Id: "vs-3", Ip: "10.0.0.3", Port: 8080, LocationUuids: []string{uuid, "disk-a", "disk-b"},
				}, rack)
				for _, duplicate := range duplicates {
					if duplicate == uuid {
						return true
					}
				}
				return false
			}
			stopOld := start("vs-1", "disk-a")
			stopNew := start("vs-2", "disk-b")
			assert.True(t, loadedElsewhere("disk-a"))
			assert.True(t, loadedElsewhere("disk-b"))
			if first == "old" {
				stopOld()
				assert.False(t, loadedElsewhere("disk-a"))
				assert.True(t, loadedElsewhere("disk-b"))
				stopNew()
			} else {
				stopNew()
				assert.True(t, loadedElsewhere("disk-a"))
				assert.False(t, loadedElsewhere("disk-b"))
				stopOld()
			}
			assert.Empty(t, ms.Topo.UuidMap)
		})
	}
}

// The directories stay the old node's until its stream ends.
func TestSendHeartbeatRestartAsAnotherNodeWaitsForOldStream(t *testing.T) {
	for name, change := range map[string]func(*master_pb.Heartbeat){
		"id":          func(hb *master_pb.Heartbeat) { hb.Id = "vs-2" },
		"rack":        func(hb *master_pb.Heartbeat) { hb.Rack = "rack2" },
		"data center": func(hb *master_pb.Heartbeat) { hb.DataCenter = "dc2" },
	} {
		t.Run(name, func(t *testing.T) {
			ms := newLeaderMaster()
			hb := func() *master_pb.Heartbeat {
				return &master_pb.Heartbeat{
					Id: "vs-1", Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"},
				}
			}
			stopOld := startLiveRegistration(t, ms, hb())
			old := ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080")
			require.NotNil(t, old)
			ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}, old)
			restarted := hb()
			change(restarted)

			stream := &fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{restarted}}
			err := ms.SendHeartbeat(stream)
			require.Error(t, err)
			require.NotErrorIs(t, err, io.EOF)
			require.Len(t, stream.sent, 1)
			assert.Equal(t, []string{"disk-a"}, stream.sent[0].DuplicatedUuids)
			assert.Same(t, old, ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080"))
			assert.Len(t, ms.Topo.Lookup("", 7), 1)

			stopOld()
			stopNew := startLiveRegistration(t, ms, restarted)
			defer stopNew()
			assert.NotSame(t, old, ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080"))
		})
	}
}

func TestSendHeartbeatReconnectMayNameItsNode(t *testing.T) {
	ms := newLeaderMaster()
	hb := func(id string) *master_pb.Heartbeat {
		return &master_pb.Heartbeat{Id: id, Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"}}
	}
	stopOld := startLiveRegistration(t, ms, hb(""))
	stopNew := startLiveRegistration(t, ms, hb("vs-1"))
	defer stopNew()
	stopOld()
	dn := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack").FindDataNodeById("vs-1")
	require.NotNil(t, dn)
	assert.EqualValues(t, 1, dn.Counter.Load())
	assert.Equal(t, [][]string{{"disk-a"}}, ms.Topo.UuidMap[dn])
}

type failingRegistrationStream struct {
	fakeHeartbeatStream
	err error
}

func (s *failingRegistrationStream) Send(*master_pb.HeartbeatResponse) error { return s.err }

func TestRegisterUuidsAllowsReconnectAndRejectsOtherServers(t *testing.T) {
	ms := newLeaderMaster()
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	hb := &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, LocationUuids: []string{"disk-a"}}
	dn, _, err := ms.RegisterUuids(hb, rack)
	require.NoError(t, err)
	again, _, err := ms.RegisterUuids(hb, rack)
	require.NoError(t, err, "a reconnect must not collide with its own UUIDs")
	assert.Same(t, dn, again)
	_, duplicates, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: hb.LocationUuids}, rack)
	require.Error(t, err)
	assert.Equal(t, []string{"disk-a"}, duplicates)
	assert.Equal(t, map[*topology.DataNode][][]string{dn: {{"disk-a"}, {"disk-a"}}}, ms.Topo.UuidMap)
	assert.Nil(t, rack.FindDataNode("10.0.0.2", 8080))
}

func TestSendHeartbeatReconnectKeepsExistingRegistration(t *testing.T) {
	for _, mode := range []string{"uuid rejection", "uuid rejection send failure", "initial send failure", "successful reconnect"} {
		t.Run(mode, func(t *testing.T) {
			ms := newLeaderMaster()
			ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
			_, updates := ms.addClient("", "filer", "10.0.0.9:8888")
			hb := &master_pb.Heartbeat{
				Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack",
				LocationUuids: []string{"disk-a"}, MaxVolumeCounts: map[string]uint32{"": 10},
			}
			rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
			dn := rack.GetOrCreateDataNode(hb.Ip, int(hb.Port), 0, "", "", hb.MaxVolumeCounts)
			// Model the first stream, which still owns this node while its
			// replacement tries to register.
			dn.Counter.Add(1)
			_, _, err := ms.RegisterUuids(hb, rack)
			require.NoError(t, err)
			ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}, dn)
			if mode == "uuid rejection" || mode == "uuid rejection send failure" {
				_, _, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: []string{"disk-b"}}, rack)
				require.NoError(t, err)
				hb.LocationUuids = []string{"disk-b"}
			}
			stream := fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{hb}}
			if mode == "initial send failure" || mode == "uuid rejection send failure" {
				err = ms.SendHeartbeat(&failingRegistrationStream{fakeHeartbeatStream: stream, err: io.ErrClosedPipe})
				require.ErrorIs(t, err, io.ErrClosedPipe)
			} else {
				err = ms.SendHeartbeat(&stream)
				require.Error(t, err)
				if mode == "successful reconnect" {
					require.ErrorIs(t, err, io.EOF)
				}
			}
			assert.EqualValues(t, 1, dn.Counter.Load(), "only the first stream owns a reference now")
			require.NotNil(t, dn.Parent(), "the original stream's node must stay attached")
			assert.Same(t, rack, dn.GetRack(), "the original stream's node must stay attached")
			assert.Same(t, dn, rack.FindDataNode(hb.Ip, int(hb.Port)))
			_, err = dn.GetVolumesById(7)
			require.NoError(t, err, "live volumes must not be removed")
			assert.Equal(t, [][]string{{"disk-a"}}, ms.Topo.UuidMap[dn])
			select {
			case update := <-updates:
				assert.Empty(t, update.GetVolumeLocation().GetDeletedVids())
			default:
			}
		})
	}
}

// blockedRegistrationStream fails its initial response once released.
type blockedRegistrationStream struct {
	fakeHeartbeatStream
	sending, release chan struct{}
}

func (s *blockedRegistrationStream) Send(*master_pb.HeartbeatResponse) error {
	close(s.sending)
	<-s.release
	return io.ErrClosedPipe
}

// A reconnect that fails takes only its own directories with it, not those of
// the stream before it or of a reconnect that got in meanwhile.
func TestSendHeartbeatFailedReconnectLeavesOtherStreamsUuids(t *testing.T) {
	ms := newLeaderMaster()
	heartbeat := func(uuid string) *master_pb.Heartbeat {
		return &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{uuid}}
	}
	defer startLiveRegistration(t, ms, heartbeat("disk-a"))()
	dn := ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080")
	require.NotNil(t, dn)

	failing := &blockedRegistrationStream{
		fakeHeartbeatStream: fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{heartbeat("disk-b")}},
		sending:             make(chan struct{}), release: make(chan struct{}),
	}
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(failing) }()
	<-failing.sending
	defer startLiveRegistration(t, ms, heartbeat("disk-c"))()
	close(failing.release)
	require.ErrorIs(t, <-done, io.ErrClosedPipe)

	assert.EqualValues(t, 2, dn.Counter.Load())
	_, duplicates, err := ms.RegisterUuids(&master_pb.Heartbeat{
		Ip: "10.0.0.2", Port: 8080, LocationUuids: []string{"disk-a", "disk-b", "disk-c"},
	}, dn.GetRack())
	require.Error(t, err)
	assert.Equal(t, []string{"disk-a", "disk-c"}, duplicates)
}

func TestSendHeartbeatFailedInitialSendRemovesOwnRegistration(t *testing.T) {
	ms := newLeaderMaster()
	err := ms.SendHeartbeat(&failingRegistrationStream{
		fakeHeartbeatStream: fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{{
			Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"},
		}}},
		err: io.ErrClosedPipe,
	})
	require.ErrorIs(t, err, io.ErrClosedPipe)
	assert.False(t, ms.Topo.DataNodeExists("dc", "rack", "10.0.0.1:8080"))
	assert.Empty(t, ms.Topo.UuidMap)
}

func TestSendHeartbeatRejectedUuidDoesNotCreateNode(t *testing.T) {
	ms := newLeaderMaster()
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	owner, _, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: []string{"disk-a"}}, rack)
	require.NoError(t, err)
	stream := &fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{{
		Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"},
	}}}
	err = ms.SendHeartbeat(stream)
	require.Error(t, err)
	assert.False(t, errors.Is(err, io.EOF))
	assert.False(t, ms.Topo.DataNodeExists("dc", "rack", "10.0.0.1:8080"))
	assert.Equal(t, map[*topology.DataNode][][]string{owner: {{"disk-a"}}}, ms.Topo.UuidMap)
}

// sharedAddressMaster has vs-1 and then vs-2 register at one address, both
// holding volume 7 and EC volume 17, and vs-1 alone holding 8 and 18.
func sharedAddressMaster(t *testing.T) (ms *MasterServer, updates chan *master_pb.KeepConnectedResponse, report func(id string, vids, ecVids []uint32), stop map[string]func()) {
	ms = newLeaderMaster()
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	_, updates = ms.addClient("", "filer", "10.0.0.9:8888")
	uuids := map[string]string{"vs-1": "disk-a", "vs-2": "disk-b"}
	heartbeat := func(id string) *master_pb.Heartbeat {
		return &master_pb.Heartbeat{
			Id: id, Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{uuids[id]},
		}
	}
	stop = map[string]func(){}
	for _, id := range []string{"vs-1", "vs-2"} {
		stop[id] = startLiveRegistration(t, ms, heartbeat(id))
	}
	report = func(id string, vids, ecVids []uint32) {
		hb := heartbeat(id)
		hb.HasNoVolumes, hb.HasNoEcShards = len(vids) == 0, len(ecVids) == 0
		for _, vid := range vids {
			hb.Volumes = append(hb.Volumes, &master_pb.VolumeInformationMessage{Id: vid, Version: 3})
		}
		for _, vid := range ecVids {
			hb.EcShards = append(hb.EcShards, &master_pb.VolumeEcShardInformationMessage{Id: vid, EcIndexBits: 1})
		}
		require.ErrorIs(t, ms.SendHeartbeat(&fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{hb}}), io.EOF)
	}
	report("vs-1", []uint32{7, 8}, []uint32{17, 18})
	report("vs-2", []uint32{7}, []uint32{17})
	takeRemovals(updates)
	return ms, updates, report, stop
}

// takeRemovals drains updates and returns the removals they told clients of.
func takeRemovals(updates chan *master_pb.KeepConnectedResponse) (vids, ecVids []uint32) {
	for {
		select {
		case update := <-updates:
			vids = append(vids, update.GetVolumeLocation().GetDeletedVids()...)
			ecVids = append(ecVids, update.GetVolumeLocation().GetDeletedEcVids()...)
		default:
			return vids, ecVids
		}
	}
}

// applyUpdates follows updates as a client does, which knows one address here.
func applyUpdates(updates chan *master_pb.KeepConnectedResponse, vids, ecVids map[uint32]bool) {
	for len(updates) > 0 {
		location := (<-updates).GetVolumeLocation()
		for _, vid := range location.GetNewVids() {
			vids[vid] = true
		}
		for _, vid := range location.GetDeletedVids() {
			delete(vids, vid)
		}
		for _, vid := range location.GetNewEcVids() {
			ecVids[vid] = true
		}
		for _, vid := range location.GetDeletedEcVids() {
			delete(ecVids, vid)
		}
	}
}

// Clients know locations by address, so they are told of a removal only once
// the lookup names no node there.
func TestSendHeartbeatDepartedNodeLeavesVolumesServedAtItsAddress(t *testing.T) {
	t.Run("old node leaves first", func(t *testing.T) {
		ms, updates, _, stop := sharedAddressMaster(t)
		stop["vs-1"]()
		fresh := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack").FindDataNodeById("vs-2")
		assert.Equal(t, []*topology.DataNode{fresh}, ms.Topo.Lookup("", 7))
		assert.True(t, fresh.HasConsistentVolumeIndex())
		assert.Empty(t, ms.Topo.Lookup("", 8))
		vids, ecVids := takeRemovals(updates)
		assert.Equal(t, []uint32{8}, vids)
		assert.Equal(t, []uint32{18}, ecVids)
	})
	t.Run("new node leaves first", func(t *testing.T) {
		ms, updates, report, stop := sharedAddressMaster(t)
		old := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack").FindDataNodeById("vs-1")
		stop["vs-2"]()
		assert.Equal(t, []*topology.DataNode{old}, ms.Topo.Lookup("", 17))
		vids, ecVids := takeRemovals(updates)
		assert.Equal(t, []uint32{7}, vids, "the lookup entry went with the node it named")
		assert.Empty(t, ecVids)
		// the old node's next heartbeat is asked for the full list
		assert.False(t, old.HasConsistentVolumeIndex())
		report("vs-1", []uint32{7, 8}, []uint32{17, 18})
		assert.Equal(t, []*topology.DataNode{old}, ms.Topo.Lookup("", 7))
	})
}

func TestSendHeartbeatRemovalLeavesVolumesServedAtItsAddress(t *testing.T) {
	ms, updates, report, _ := sharedAddressMaster(t)
	fresh := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack").FindDataNodeById("vs-2")
	report("vs-1", nil, nil)
	assert.Equal(t, []*topology.DataNode{fresh}, ms.Topo.Lookup("", 7))
	assert.Equal(t, []*topology.DataNode{fresh}, ms.Topo.Lookup("", 17))
	vids, ecVids := takeRemovals(updates)
	assert.Equal(t, []uint32{8}, vids)
	assert.Equal(t, []uint32{18}, ecVids)

	report("vs-2", nil, nil)
	vids, ecVids = takeRemovals(updates)
	assert.Equal(t, []uint32{7}, vids)
	assert.Equal(t, []uint32{17}, ecVids)
}

// A reconnected server's old stream can still be applying a report while the
// new one applies its own. Whichever ends up last, the lookup and the clients
// must agree on what the node holds.
func TestSendHeartbeatOverlappingReportsLeaveClientsInStep(t *testing.T) {
	ms := newLeaderMaster()
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	_, updates := ms.addClient("", "filer", "10.0.0.9:8888")
	heartbeat := func() *master_pb.Heartbeat {
		return &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"}}
	}
	defer startLiveRegistration(t, ms, heartbeat())()
	dn := ms.Topo.LookupDataNodeByAddress("10.0.0.1:8080")
	require.NotNil(t, dn)

	holding, empty := heartbeat(), heartbeat()
	holding.Volumes = []*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}
	holding.EcShards = []*master_pb.VolumeEcShardInformationMessage{{Id: 17, EcIndexBits: 1}}
	empty.HasNoVolumes, empty.HasNoEcShards = true, true

	clientVids, clientEcVids := map[uint32]bool{}, map[uint32]bool{}
	for round := 0; round < 3000; round++ {
		capacity := map[string]uint32{"": uint32(10 + round)}
		holding.MaxVolumeCounts, empty.MaxVolumeCounts = capacity, capacity
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, hb := range []*master_pb.Heartbeat{holding, empty} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				ms.SendHeartbeat(&fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{hb}})
			}()
		}
		close(start)
		wg.Wait()
		applyUpdates(updates, clientVids, clientEcVids)
		require.EqualValues(t, 10+round, dn.ToDataNodeInfo(topology.VolumeFilter{}).DiskInfos[""].MaxVolumeCount, "round %d: capacity", round)
		require.True(t, dn.HasConsistentVolumeIndex(), "round %d: volume index", round)
		require.Equal(t, len(ms.Topo.Lookup("", 7)) > 0, clientVids[7], "round %d: volume", round)
		require.Equal(t, len(ms.Topo.Lookup("", 17)) > 0, clientEcVids[17], "round %d: ec volume", round)
		require.Equal(t, dn.HasEcShards(17), clientEcVids[17], "round %d: ec shards", round)
	}
}

// A removal checked before another node at the address took the volume over must
// reach the clients before that node's addition does.
func TestBroadcastNodeChangesSendsARemovalBeforeALaterAddition(t *testing.T) {
	ms, updates, _, _ := sharedAddressMaster(t)
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	old, fresh := rack.FindDataNodeById("vs-1"), rack.FindDataNodeById("vs-2")
	hold := func(dn *topology.DataNode) {
		ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}, dn)
		ms.Topo.SyncDataNodeEcShards([]*master_pb.VolumeEcShardInformationMessage{{Id: 17, EcIndexBits: 1}}, dn)
	}
	drop := func(dn *topology.DataNode) (removed []storage.VolumeInfo) {
		_, removed, _ = ms.Topo.SyncDataNodeRegistration(nil, dn)
		ms.Topo.SyncDataNodeEcShards(nil, dn)
		return removed
	}
	for round := 0; round < 200; round++ {
		drop(fresh)
		hold(old)
		clientVids, clientEcVids := map[uint32]bool{7: true}, map[uint32]bool{17: true}
		var wg sync.WaitGroup
		broadcast := func(message *master_pb.VolumeLocation, dn *topology.DataNode, removed []storage.VolumeInfo) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ms.broadcastNodeChanges(message, dn, removed)
			}()
			// long enough to get to the fence
			time.Sleep(200 * time.Microsecond)
		}

		ms.fenceAnnouncementLock.Lock()
		broadcast(&master_pb.VolumeLocation{DeletedEcVids: []uint32{17}}, old, drop(old))
		hold(fresh)
		broadcast(&master_pb.VolumeLocation{NewVids: []uint32{7}, NewEcVids: []uint32{17}}, fresh, nil)
		ms.fenceAnnouncementLock.Unlock()
		wg.Wait()

		applyUpdates(updates, clientVids, clientEcVids)
		require.True(t, clientVids[7], "round %d: volume", round)
		require.True(t, clientEcVids[17], "round %d: ec volume", round)
	}
}
