package weed_server

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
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
	heartbeats := make(chan *master_pb.Heartbeat, 1)
	heartbeats <- hb
	stream := &liveRegistrationStream{silentHeartbeatStream: &silentHeartbeatStream{ctx: ctx, heartbeats: heartbeats}, sent: make(chan *master_pb.HeartbeatResponse, 16)}
	done := make(chan error, 1)
	go func() { done <- ms.SendHeartbeat(stream) }()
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
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap[dn])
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
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap[dn])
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
	assert.Equal(t, map[*topology.DataNode][]string{dn: {"disk-a"}}, ms.Topo.UuidMap)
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
			assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap[dn])
			select {
			case update := <-updates:
				assert.Empty(t, update.GetVolumeLocation().GetDeletedVids())
			default:
			}
		})
	}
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
	assert.Equal(t, map[*topology.DataNode][]string{owner: {"disk-a"}}, ms.Topo.UuidMap)
}

func TestSendHeartbeatDepartedNodeLeavesVolumesServedAtItsAddress(t *testing.T) {
	ms := newLeaderMaster()
	ms.clientChans = make(map[string]chan *master_pb.KeepConnectedResponse)
	_, updates := ms.addClient("", "filer", "10.0.0.9:8888")
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	start := func(id, uuid string, vids, ecVids []uint32) func() {
		stop := startLiveRegistration(t, ms, &master_pb.Heartbeat{
			Id: id, Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{uuid},
		})
		var volumes []*master_pb.VolumeInformationMessage
		for _, vid := range vids {
			volumes = append(volumes, &master_pb.VolumeInformationMessage{Id: vid, Version: 3})
		}
		var shards []*master_pb.VolumeEcShardInformationMessage
		for _, vid := range ecVids {
			shards = append(shards, &master_pb.VolumeEcShardInformationMessage{Id: vid, EcIndexBits: 1})
		}
		dn := rack.FindDataNodeById(id)
		ms.Topo.SyncDataNodeRegistration(volumes, dn)
		ms.Topo.SyncDataNodeEcShards(shards, dn)
		return stop
	}
	stopOld := start("vs-1", "disk-a", []uint32{7, 8}, []uint32{17, 18})
	stopNew := start("vs-2", "disk-b", []uint32{7}, []uint32{17})
	defer stopNew()
	stopOld()

	fresh := rack.FindDataNodeById("vs-2")
	assert.Equal(t, []*topology.DataNode{fresh}, ms.Topo.Lookup("", 7))
	assert.True(t, fresh.HasConsistentVolumeIndex())
	assert.Empty(t, ms.Topo.Lookup("", 8))
	select {
	case update := <-updates:
		assert.Equal(t, []uint32{8}, update.GetVolumeLocation().GetDeletedVids())
		assert.Equal(t, []uint32{18}, update.GetVolumeLocation().GetDeletedEcVids())
	default:
		t.Fatal("clients were not told what left with the old node")
	}
}
