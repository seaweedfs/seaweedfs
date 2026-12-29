package shell

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stuckTestServer marks volume 7 read-only, with readonlyErr after freezing it
// locally, and with writableErr cannot mark it writable again. A sealed one has it
// read-only from the start.
type stuckTestServer struct {
	trimTestVolumeServer
	sealed                   bool
	readonlyErr, writableErr error
	frozen, reopened         atomic.Bool
}

func (s *stuckTestServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{IsReadOnly: s.sealed}, nil
}

func (s *stuckTestServer) VolumeMarkReadonly(context.Context, *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.frozen.Store(true)
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, s.readonlyErr
}

func (s *stuckTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.reopened.Store(true)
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

// moveOntoSsdReplica moves volume 7, held by hdd and by ssd on an ssd disk, to
// ssd: the move completes onto the ssd replica and deletes the hdd one.
func moveOntoSsdReplica(t *testing.T, hdd, ssd *stuckTestServer) (moved []needle.VolumeId, out string, ssdId string) {
	hddNode := startConfigureReplicationTestVolumeServer(t, hdd, 7)
	ssdNode := startConfigureReplicationTestVolumeServer(t, ssd)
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

	var buf bytes.Buffer
	moved, _ = MoveVolumesToTier(context.Background(), env, &buf, topology, []needle.VolumeId{7}, TierMoveOptions{ToDiskType: types.SsdType, Apply: true})
	return moved, buf.String(), ssdNode.Id
}

func TestTierMoveReportsAReplicaLeftReadonly(t *testing.T) {
	moved, out, ssdId := moveOntoSsdReplica(t, &stuckTestServer{}, &stuckTestServer{writableErr: errors.New("disk is broken")})

	assert.Empty(t, moved)
	assert.Contains(t, out, "volume 7 stays read-only on "+ssdId)
}

func TestTierMoveReopensReplicasWhenTheFreezeFails(t *testing.T) {
	hdd, ssd := &stuckTestServer{}, &stuckTestServer{readonlyErr: errors.New("master unreachable")}
	moved, out, _ := moveOntoSsdReplica(t, hdd, ssd)

	assert.Empty(t, moved)
	assert.Contains(t, out, "master unreachable")
	assert.True(t, ssd.reopened.Load(), "the replica that failed the freeze may be half-marked")
	assert.Equal(t, hdd.frozen.Load(), hdd.reopened.Load())
}

// A replica that was read-only before the move, as one sealed by an operator, is not
// reopened by it, whether the move fails or keeps the replica.
func TestTierMoveLeavesASealedReplicaReadonly(t *testing.T) {
	t.Run("the move keeps it", func(t *testing.T) {
		ssd := &stuckTestServer{sealed: true}
		moved, _, _ := moveOntoSsdReplica(t, &stuckTestServer{sealed: true}, ssd)

		assert.Equal(t, []needle.VolumeId{7}, moved)
		assert.False(t, ssd.reopened.Load())
	})
	t.Run("the move fails", func(t *testing.T) {
		hdd, ssd := &stuckTestServer{sealed: true, readonlyErr: errors.New("disk is broken")}, &stuckTestServer{sealed: true, readonlyErr: errors.New("disk is broken")}
		moved, out, _ := moveOntoSsdReplica(t, hdd, ssd)

		assert.Empty(t, moved)
		assert.Contains(t, out, "disk is broken")
		assert.False(t, hdd.reopened.Load())
		assert.False(t, ssd.reopened.Load())
	})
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

func TestVolumeMergeReopensReplicasWhenTheFreezeFails(t *testing.T) {
	failing := &mergeTestServer{stuckTestServer: stuckTestServer{readonlyErr: errors.New("master unreachable")}}
	other := &mergeTestServer{}
	failingNode := startConfigureReplicationTestVolumeServer(t, failing, 7)
	otherNode := startConfigureReplicationTestVolumeServer(t, other, 7)
	spare := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{})
	_, topology := configureReplicationTestEnv(failingNode, otherNode, spare)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)

	err := (&commandVolumeMerge{}).Do([]string{"-volumeId=7", "-noLock"}, env, io.Discard)

	assert.ErrorContains(t, err, "master unreachable")
	assert.True(t, failing.reopened.Load(), "the replica that failed the freeze may be half-marked")
	assert.Equal(t, other.frozen.Load(), other.reopened.Load())
}
