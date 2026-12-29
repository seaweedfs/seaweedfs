package shell

import (
	"context"
	"io"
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
