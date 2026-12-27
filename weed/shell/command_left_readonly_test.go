package shell

import (
	"bytes"
	"context"
	"errors"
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

// stuckTestServer marks volume 7 read-only, and with writableErr cannot mark it
// writable again.
type stuckTestServer struct {
	trimTestVolumeServer
	writableErr error
}

func (s *stuckTestServer) VolumeMarkReadonly(context.Context, *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, nil
}

func (s *stuckTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	return &volume_server_pb.VolumeMarkWritableResponse{}, s.writableErr
}

// the move compares the replicas' vacuum records before it completes
func (s *stuckTestServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{}, nil
}

// locatingMaster also tells its clients where volume 7 is.
type locatingMaster struct {
	fsckIndexMaster
	holders []*master_pb.DataNodeInfo
}

func (m *locatingMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	messages := []*master_pb.KeepConnectedResponse{{VolumeLocation: &master_pb.VolumeLocation{Leader: m.leader}}}
	for _, node := range m.holders {
		messages = append(messages, &master_pb.KeepConnectedResponse{VolumeLocation: &master_pb.VolumeLocation{Url: node.Id, GrpcPort: node.GrpcPort, NewVids: []uint32{7}}})
	}
	for _, message := range messages {
		if err := stream.Send(message); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

func TestTierMoveReportsAReplicaLeftReadonly(t *testing.T) {
	// A replica already on ssd: the move deletes the hdd one and reopens it.
	hddNode := startConfigureReplicationTestVolumeServer(t, &stuckTestServer{}, 7)
	ssdNode := startConfigureReplicationTestVolumeServer(t, &stuckTestServer{writableErr: errors.New("disk is broken")})
	ssdNode.DiskInfos = map[string]*master_pb.DiskInfo{"ssd": {Type: "ssd", VolumeCount: 1, MaxVolumeCount: 8,
		VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 7, DiskType: "ssd"}}}}
	_, topology := configureReplicationTestEnv(hddNode, ssdNode)
	master := &locatingMaster{fsckIndexMaster{topology: topology}, []*master_pb.DataNodeInfo{hddNode, ssdNode}}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)
	require.Eventually(t, func() bool {
		locations, _ := env.MasterClient.GetLocationsClone(7)
		return len(locations) == 2
	}, 3*time.Second, 10*time.Millisecond)

	var out bytes.Buffer
	moved, _ := MoveVolumesToTier(context.Background(), env, &out, topology, []needle.VolumeId{7}, TierMoveOptions{ToDiskType: types.SsdType, Apply: true})

	assert.Empty(t, moved)
	assert.Contains(t, out.String(), "volume 7 stays read-only on "+ssdNode.Id)
}

// failingUploadTestServer fails the upload, and then cannot reopen the volume.
type failingUploadTestServer struct{ tierUploadVolumeServer }

func (s *failingUploadTestServer) VolumeTierMoveDatToRemote(*volume_server_pb.VolumeTierMoveDatToRemoteRequest, volume_server_pb.VolumeServer_VolumeTierMoveDatToRemoteServer) error {
	return errors.New("backend unreachable")
}

func (s *failingUploadTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	return nil, errors.New("disk is broken")
}

func TestTierUploadReportsAReplicaLeftReadonly(t *testing.T) {
	node := startConfigureReplicationTestVolumeServer(t, &failingUploadTestServer{tierUploadVolumeServer{copies: 1}}, 7)
	_, topology := configureReplicationTestEnv(node)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()

	err := doVolumeTierUpload(env, io.Discard, "", 7, "", "s3.default", false, 0)

	assert.ErrorContains(t, err, "backend unreachable")
	assert.ErrorContains(t, err, "volume 7 stays read-only on "+node.Id)
}

// mergeTestServer takes part in a merge of volume 7, which holds one needle.
type mergeTestServer struct{ stuckTestServer }

func (s *mergeTestServer) AllocateVolume(context.Context, *volume_server_pb.AllocateVolumeRequest) (*volume_server_pb.AllocateVolumeResponse, error) {
	return &volume_server_pb.AllocateVolumeResponse{}, nil
}

func (s *mergeTestServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{FileCount: 1}, nil
}

func (s *mergeTestServer) VolumeTailSender(*volume_server_pb.VolumeTailSenderRequest, volume_server_pb.VolumeServer_VolumeTailSenderServer) error {
	return nil
}

func (s *mergeTestServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	return nil
}

func TestVolumeMergeReportsAReplicaLeftReadonly(t *testing.T) {
	stuck := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{stuckTestServer: stuckTestServer{writableErr: errors.New("disk is broken")}}, 7)
	other := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{}, 7)
	spare := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{})
	_, topology := configureReplicationTestEnv(stuck, other, spare)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)

	var out bytes.Buffer
	err := (&commandVolumeMerge{}).Do([]string{"-volumeId=7", "-noLock"}, env, &out)

	assert.ErrorContains(t, err, "volume 7 stays read-only on "+stuck.Id)
	assert.NotContains(t, err.Error(), other.Id)
}
