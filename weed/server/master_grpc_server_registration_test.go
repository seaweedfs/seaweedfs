package weed_server

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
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
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.1:8080"])
	stopSecond()
	assert.Zero(t, dn.Counter.Load())
	assert.Nil(t, rack.FindDataNode("10.0.0.1", 8080))
	assert.Empty(t, ms.Topo.UuidMap)
}

func TestSendHeartbeatOldStreamKeepsUuidsOfItsReplacement(t *testing.T) {
	ms := newLeaderMaster()
	start := func(id, uuid string) func() {
		return startLiveRegistration(t, ms, &master_pb.Heartbeat{
			Id: id, Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{uuid},
		})
	}
	stopOld := start("vs-1", "disk-a")
	stopNew := start("vs-2", "disk-b")
	stopOld()
	assert.Equal(t, []string{"disk-b"}, ms.Topo.UuidMap["10.0.0.1:8080"])
	stopNew()
	assert.Empty(t, ms.Topo.UuidMap)
}

// Volume layouts match replicas by address, so the old node's cleanup would
// take the volumes of a new node admitted at its address.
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
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.1:8080"])
}

type failingRegistrationStream struct {
	fakeHeartbeatStream
	err error
}

func (s *failingRegistrationStream) Send(*master_pb.HeartbeatResponse) error { return s.err }

func TestRegisterUuidsAllowsReconnectAndRejectsOtherServers(t *testing.T) {
	ms := newLeaderMaster()
	hb := &master_pb.Heartbeat{Ip: "10.0.0.1", Port: 8080, LocationUuids: []string{"disk-a"}}
	_, err := ms.RegisterUuids(hb)
	require.NoError(t, err)
	_, err = ms.RegisterUuids(hb)
	require.NoError(t, err, "a reconnect must not collide with its own UUIDs")
	duplicates, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: hb.LocationUuids})
	require.Error(t, err)
	assert.Equal(t, []string{"disk-a"}, duplicates)
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.1:8080"])
	assert.NotContains(t, ms.Topo.UuidMap, "10.0.0.2:8080")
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
			_, err := ms.RegisterUuids(hb)
			require.NoError(t, err)
			ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{{Id: 7, Version: 3}}, dn)
			if mode == "uuid rejection" || mode == "uuid rejection send failure" {
				_, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: []string{"disk-b"}})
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
			assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.1:8080"])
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
	_, err := ms.RegisterUuids(&master_pb.Heartbeat{Ip: "10.0.0.2", Port: 8080, LocationUuids: []string{"disk-a"}})
	require.NoError(t, err)
	stream := &fakeHeartbeatStream{heartbeats: []*master_pb.Heartbeat{{
		Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"},
	}}}
	err = ms.SendHeartbeat(stream)
	require.Error(t, err)
	assert.False(t, errors.Is(err, io.EOF))
	assert.False(t, ms.Topo.DataNodeExists("dc", "rack", "10.0.0.1:8080"))
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.2:8080"])
}
