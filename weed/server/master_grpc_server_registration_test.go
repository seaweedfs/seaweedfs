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

func TestSendHeartbeatOverlappingStreamsReleaseTheirOwnReferences(t *testing.T) {
	ms := newLeaderMaster()
	start := func() (context.CancelFunc, <-chan error) {
		ctx, cancel := context.WithCancel(context.Background())
		t.Cleanup(cancel)
		mismatch := uint64(1)
		heartbeats := make(chan *master_pb.Heartbeat, 1)
		heartbeats <- &master_pb.Heartbeat{
			Ip: "10.0.0.1", Port: 8080, DataCenter: "dc", Rack: "rack", LocationUuids: []string{"disk-a"}, VolumeDigest: &mismatch,
		}
		stream := &liveRegistrationStream{silentHeartbeatStream: &silentHeartbeatStream{ctx: ctx, heartbeats: heartbeats}, sent: make(chan *master_pb.HeartbeatResponse, 16)}
		done := make(chan error, 1)
		go func() { done <- ms.SendHeartbeat(stream) }()
		// The digest response follows application of the heartbeat, so the
		// stream is idle before the next registration starts.
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case response := <-stream.sent:
				if response.ResendFullVolumeList {
					return cancel, done
				}
			case err := <-done:
				t.Fatalf("registration ended early: %v", err)
			case <-timer.C:
				t.Fatal("registration did not finish")
			}
		}
	}
	stopFirst, firstDone := start()
	stopSecond, secondDone := start()
	rack := ms.Topo.GetOrCreateDataCenter("dc").GetOrCreateRack("rack")
	dn := rack.FindDataNode("10.0.0.1", 8080)
	require.NotNil(t, dn)
	assert.EqualValues(t, 2, dn.Counter.Load())
	stopFirst()
	select {
	case <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("first stream did not finish")
	}
	assert.EqualValues(t, 1, dn.Counter.Load())
	assert.Same(t, rack, dn.GetRack())
	assert.Equal(t, []string{"disk-a"}, ms.Topo.UuidMap["10.0.0.1:8080"])
	stopSecond()
	select {
	case <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("second stream did not finish")
	}
	assert.Zero(t, dn.Counter.Load())
	assert.Nil(t, rack.FindDataNode("10.0.0.1", 8080))
	assert.Empty(t, ms.Topo.UuidMap)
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
