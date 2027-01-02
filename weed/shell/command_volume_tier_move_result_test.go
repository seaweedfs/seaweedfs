package shell

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// noCopyTestServer freezes and thaws its volume but cannot be copied into.
type noCopyTestServer struct{ trimTestVolumeServer }

func (s *noCopyTestServer) VolumeMarkReadonly(context.Context, *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *noCopyTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	return &volume_server_pb.VolumeMarkWritableResponse{}, nil
}

func (s *noCopyTestServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{}, nil
}

// tierMoveResultMaster also tells its clients that holder has volume 7.
type tierMoveResultMaster struct {
	fsckIndexMaster
	holder *master_pb.DataNodeInfo
}

func (m *tierMoveResultMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	for _, location := range []*master_pb.VolumeLocation{{Leader: m.leader}, {Url: m.holder.Id, GrpcPort: m.holder.GrpcPort, NewVids: []uint32{7}}} {
		if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: location}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func TestTierMoveFailsWhenAVolumeIsNotMoved(t *testing.T) {
	for _, tt := range []struct {
		name     string
		ssdSlots int64
		apply    bool
		wantErr  string
	}{
		{"the copy fails", 8, true, "move volume 7 "},
		{"no server has room", 0, true, "can not find disk type ssd"},
		{"a dry run only says so", 0, false, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := startConfigureReplicationTestVolumeServer(t, &noCopyTestServer{}, 7)
			target := startConfigureReplicationTestVolumeServer(t, &noCopyTestServer{})
			target.DiskInfos = map[string]*master_pb.DiskInfo{"ssd": {Type: "ssd", MaxVolumeCount: tt.ssdSlots}}
			_, topology := configureReplicationTestEnv(source, target)
			master := &tierMoveResultMaster{fsckIndexMaster{topology: topology}, source}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()
			env.SetNoLock(true)
			require.Eventually(t, func() bool {
				_, found := env.MasterClient.GetLocationsClone(7)
				return found
			}, 3*time.Second, 10*time.Millisecond)

			moved, err := MoveVolumesToTier(context.Background(), env, io.Discard, topology, []needle.VolumeId{7}, TierMoveOptions{ToDiskType: types.SsdType, Apply: tt.apply})

			assert.Empty(t, moved)
			if tt.wantErr == "" {
				assert.NoError(t, err)
			} else {
				assert.ErrorContains(t, err, tt.wantErr)
			}
		})
	}
}

// tierMoveTwoHoldersMaster also tells its clients who holds volume 7.
type tierMoveTwoHoldersMaster struct {
	fsckIndexMaster
	holders []*master_pb.DataNodeInfo
}

func (m *tierMoveTwoHoldersMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	locations := []*master_pb.VolumeLocation{{Leader: m.leader}}
	for _, holder := range m.holders {
		locations = append(locations, &master_pb.VolumeLocation{Url: holder.Id, GrpcPort: holder.GrpcPort, NewVids: []uint32{7}})
	}
	for _, location := range locations {
		if err := stream.Send(&master_pb.KeepConnectedResponse{VolumeLocation: location}); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// A move deletes all replicas but copies of its source, so the source must not have a
// needle damaged that another one has intact.
func TestTierMoveNeedsAnIntactSource(t *testing.T) {
	const copies = "move volume 7 127.0.0.1" // the copy starts, and fails on the target of this test
	for _, tt := range []struct {
		name            string
		placed          bool // the first replica is on the target tier, by an earlier move
		damaged, intact []uint64
		tiered          bool
		wantErr         string
		reads           int
	}{
		{"both are intact", false, nil, nil, false, copies, 1},
		{"only the other one is damaged", false, nil, []uint64{1}, false, copies, 1},
		{"the source is damaged", false, []uint64{1}, nil, false, "volume.scrub -volumeId 7 -repair", 2},
		{"the same needle is damaged on both", false, []uint64{1}, []uint64{1}, false, copies, 2},
		{"another one is damaged on each", false, []uint64{1}, []uint64{2}, false, "volume.scrub -volumeId 7 -repair", 2},
		{"both are in the remote tier", false, []uint64{1}, nil, true, copies, 0},
		{"the source is on the target already, and damaged", true, []uint64{1}, nil, false, "volume.scrub -volumeId 7 -repair", 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// the source is the one with more needles, or that on the target tier
			source := &tierUploadVolumeServer{copies: 2, index: tierUploadIndex(1, 2, 3), damaged: tt.damaged, tiered: tt.tiered}
			other := &tierUploadVolumeServer{copies: 2, index: tierUploadIndex(1, 2, 3), damaged: tt.intact, tiered: tt.tiered}
			holders := []*master_pb.DataNodeInfo{
				startConfigureReplicationTestVolumeServer(t, source, 7), startConfigureReplicationTestVolumeServer(t, other, 7),
			}
			target := startConfigureReplicationTestVolumeServer(t, &noCopyTestServer{})
			target.DiskInfos = map[string]*master_pb.DiskInfo{"ssd": {Type: "ssd", MaxVolumeCount: 8}}
			for i, holder := range holders {
				holder.DiskInfos[""].VolumeInfos[0].ReplicaPlacement = 10
				if i == 0 && tt.placed {
					disk := holder.DiskInfos[""]
					disk.Type, disk.VolumeInfos[0].DiskType, disk.MaxVolumeCount = "ssd", "ssd", 8
					holder.DiskInfos = map[string]*master_pb.DiskInfo{"ssd": disk}
				}
			}
			_, topology := configureReplicationTestEnv(holders[0], holders[1], target)
			master := &tierMoveTwoHoldersMaster{fsckIndexMaster{topology: topology}, holders}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()
			env.SetNoLock(true)
			require.Eventually(t, func() bool {
				locations, _ := env.MasterClient.GetLocationsClone(7)
				return len(locations) == 2
			}, 3*time.Second, 10*time.Millisecond)

			var output bytes.Buffer
			moved, err := MoveVolumesToTier(context.Background(), env, &output, topology, []needle.VolumeId{7}, TierMoveOptions{ToDiskType: types.SsdType, Apply: true})

			assert.Empty(t, moved)
			assert.ErrorContains(t, err, tt.wantErr, output.String())
			assert.Equal(t, tt.reads, source.reads+other.reads, output.String())
			assert.Equal(t, tt.wantErr != copies, strings.Contains(output.String(), "-repair first"), output.String())
			if tt.wantErr != copies {
				assert.False(t, source.frozen || other.frozen, "a replica stays read-only")
			}
		})
	}
}

// A replica that could not be deleted stays on the old tier, so the volume is not
// reported as moved. Running the command again deletes it.
func TestTierMoveFailsWhenAnOldReplicaStays(t *testing.T) {
	// the first is on the target tier already, the other one refuses to be deleted
	holders := []*master_pb.DataNodeInfo{
		startConfigureReplicationTestVolumeServer(t, &tierUploadVolumeServer{copies: 2, index: tierUploadIndex(1, 2, 3)}, 7),
		startConfigureReplicationTestVolumeServer(t, &tierUploadVolumeServer{copies: 2, index: tierUploadIndex(1, 2, 3)}, 7),
	}
	disk := holders[0].DiskInfos[""]
	disk.Type, disk.VolumeInfos[0].DiskType, disk.MaxVolumeCount = "ssd", "ssd", 8
	holders[0].DiskInfos = map[string]*master_pb.DiskInfo{"ssd": disk}
	_, topology := configureReplicationTestEnv(holders...)
	master := &tierMoveTwoHoldersMaster{fsckIndexMaster{topology: topology}, holders}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 20*time.Second)
	defer cancel()
	env.SetNoLock(true)
	require.Eventually(t, func() bool {
		locations, _ := env.MasterClient.GetLocationsClone(7)
		return len(locations) == 2
	}, 3*time.Second, 10*time.Millisecond)

	var output bytes.Buffer
	moved, err := MoveVolumesToTier(context.Background(), env, &output, topology, []needle.VolumeId{7}, TierMoveOptions{ToDiskType: types.SsdType, Apply: true})

	assert.Contains(t, output.String(), "failed to delete volume 7 on "+holders[1].Id)
	assert.Empty(t, moved)
	assert.ErrorContains(t, err, "the old replica on "+holders[1].Id+" is not deleted")
}
