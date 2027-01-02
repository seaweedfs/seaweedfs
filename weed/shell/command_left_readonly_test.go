package shell

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stuckTestServer marks volume 7 read-only, with readonlyErr after freezing it
// locally, and with writableErr cannot mark it writable again. saved is what it
// keeps for the volume across restarts, and lastMark the last read-only mark.
type stuckTestServer struct {
	trimTestVolumeServer
	readonlyErr, writableErr error
	saved                    *volume_server_pb.VolumeInfo
	diskLow                  bool
	frozen, reopened         atomic.Bool
	lastMark                 atomic.Pointer[volume_server_pb.VolumeMarkReadonlyRequest]
}

func (s *stuckTestServer) VolumeMarkReadonly(_ context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.frozen.Store(true)
	s.lastMark.Store(req)
	return &volume_server_pb.VolumeMarkReadonlyResponse{}, s.readonlyErr
}

func (s *stuckTestServer) VolumeMarkWritable(context.Context, *volume_server_pb.VolumeMarkWritableRequest) (*volume_server_pb.VolumeMarkWritableResponse, error) {
	s.reopened.Store(true)
	return &volume_server_pb.VolumeMarkWritableResponse{}, s.writableErr
}

// the move compares the replicas' vacuum records before it completes
func (s *stuckTestServer) ReadVolumeFileStatus(context.Context, *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeInfo: s.saved}, nil
}

func (s *stuckTestServer) VacuumVolumeCheck(context.Context, *volume_server_pb.VacuumVolumeCheckRequest) (*volume_server_pb.VacuumVolumeCheckResponse, error) {
	return &volume_server_pb.VacuumVolumeCheckResponse{DiskSpaceLow: s.diskLow}, nil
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

// A mark saved with volume.mark outlasts the move, whether it fails or keeps the
// replica.
func TestTierMoveKeepsASavedReadonlyMark(t *testing.T) {
	broken := errors.New("disk is broken")
	for _, tc := range []struct {
		name        string
		readonlyErr error
		wantMoved   []needle.VolumeId
	}{
		{"the move keeps the replica", nil, []needle.VolumeId{7}},
		{"the move fails", broken, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sealed := &stuckTestServer{readonlyErr: tc.readonlyErr, saved: &volume_server_pb.VolumeInfo{ReadOnly: true}}
			moved, _, _ := moveOntoSsdReplica(t, &stuckTestServer{}, sealed)
			assert.Equal(t, tc.wantMoved, moved)
			assert.False(t, sealed.reopened.Load())

			canDelete := &stuckTestServer{readonlyErr: tc.readonlyErr, saved: &volume_server_pb.VolumeInfo{ReadOnly: true, ReadOnlyCanDelete: true}}
			moveOntoSsdReplica(t, &stuckTestServer{}, canDelete)
			assert.False(t, canDelete.reopened.Load())
			assert.True(t, canDelete.lastMark.Load().CanDelete, "takes deletes again")
			assert.True(t, canDelete.lastMark.Load().Persist, "a mark that is not saved does not lift the freeze")
		})
	}
}

// A mark saved with volume.mark is saved again by the commands that lift it for a repair. A volume that is
// read-only for the low space on its disk is repaired as far as that goes, and gets no mark.
func TestRepairsKeepASavedReadonlyMark(t *testing.T) {
	for name, repair := range map[string]func(env *CommandEnv, sealed *master_pb.DataNodeInfo) error{
		"volume.check.disk": func(env *CommandEnv, _ *master_pb.DataNodeInfo) error {
			return (&commandVolumeCheckDisk{}).Do([]string{"-volumeId=7", "-slow", "-fixReadOnly", "-apply"}, env, io.Discard)
		},
		"volume.fsck": func(env *CommandEnv, sealed *master_pb.DataNodeInfo) error {
			no := false
			c := &commandVolumeFsck{env: env, writer: io.Discard, forcePurging: &no, verbose: &no}
			return c.purgeOneVolume(7, map[string]int{"7,0100000007": 2}, 2, []VInfo{{server: pb.NewServerAddressFromDataNode(sealed), isReadOnly: true}})
		},
	} {
		for state, sealed := range map[string]*stuckTestServer{
			"no deletes":     {saved: &volume_server_pb.VolumeInfo{ReadOnly: true}},
			"can delete":     {saved: &volume_server_pb.VolumeInfo{ReadOnly: true, ReadOnlyCanDelete: true}},
			"low disk space": {diskLow: true},
		} {
			t.Run(name+", "+state, func(t *testing.T) {
				sealedNode := startConfigureReplicationTestVolumeServer(t, sealed, 7)
				for _, disk := range sealedNode.DiskInfos {
					disk.VolumeInfos[0].ReadOnly, disk.VolumeInfos[0].ReadOnlyCanDelete = true, sealed.saved.GetReadOnlyCanDelete()
				}
				otherNode := startConfigureReplicationTestVolumeServer(t, &stuckTestServer{}, 7)
				_, topology := configureReplicationTestEnv(sealedNode, otherNode)
				master := &locatingMaster{fsckIndexMaster{topology: topology}, []*master_pb.DataNodeInfo{sealedNode, otherNode}}
				master.leader = startFakeDiscoveryMaster(t, master)
				env, cancel := discoveryEnv(master.leader, 3*time.Second)
				defer cancel()
				env.SetNoLock(true)
				require.Eventually(t, func() bool {
					locations, _ := env.MasterClient.GetLocationsClone(7)
					return len(locations) == 2
				}, 3*time.Second, 10*time.Millisecond)

				require.NoError(t, repair(env, sealedNode))

				if sealed.diskLow {
					assert.Nil(t, sealed.lastMark.Load(), "a mark would outlast the low space")
					return
				}
				assert.True(t, sealed.reopened.Load())
				require.NotNil(t, sealed.lastMark.Load())
				assert.True(t, sealed.lastMark.Load().Persist, "a restart must not open the volume")
				assert.Equal(t, sealed.saved.ReadOnlyCanDelete, sealed.lastMark.Load().CanDelete)
			})
		}
	}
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
// It is read-only if that is saved, and markedAfterCopy once it is marked again after the merged copy came.
type mergeTestServer struct {
	stuckTestServer
	copyErr                 error
	copied, markedAfterCopy atomic.Bool
}

func (s *mergeTestServer) VolumeMarkReadonly(ctx context.Context, req *volume_server_pb.VolumeMarkReadonlyRequest) (*volume_server_pb.VolumeMarkReadonlyResponse, error) {
	s.markedAfterCopy.Store(s.copied.Load())
	return s.stuckTestServer.VolumeMarkReadonly(ctx, req)
}

func (s *mergeTestServer) AllocateVolume(context.Context, *volume_server_pb.AllocateVolumeRequest) (*volume_server_pb.AllocateVolumeResponse, error) {
	return &volume_server_pb.AllocateVolumeResponse{}, nil
}

func (s *mergeTestServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	return &volume_server_pb.VolumeStatusResponse{FileCount: 1, IsReadOnly: s.saved.GetReadOnly()}, nil
}

func (s *mergeTestServer) VolumeTailSender(*volume_server_pb.VolumeTailSenderRequest, volume_server_pb.VolumeServer_VolumeTailSenderServer) error {
	return nil
}

func (s *mergeTestServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	s.copied.Store(true)
	return s.copyErr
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

// The merged copy takes the place of the files that a mark of volume.mark is saved in.
func TestVolumeMergeKeepsASavedReadonlyMark(t *testing.T) {
	sealed := &mergeTestServer{stuckTestServer: stuckTestServer{saved: &volume_server_pb.VolumeInfo{ReadOnly: true, ReadOnlyCanDelete: true}}}
	open := &mergeTestServer{}
	sealedNode := startConfigureReplicationTestVolumeServer(t, sealed, 7)
	openNode := startConfigureReplicationTestVolumeServer(t, open, 7)
	spare := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{})
	_, topology := configureReplicationTestEnv(sealedNode, openNode, spare)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)

	require.NoError(t, (&commandVolumeMerge{}).Do([]string{"-volumeId=7", "-noLock"}, env, io.Discard))

	assert.True(t, sealed.markedAfterCopy.Load(), "the copy is writable")
	assert.True(t, sealed.lastMark.Load().Persist && sealed.lastMark.Load().CanDelete)
	assert.False(t, open.markedAfterCopy.Load())
}

// A re-run finds no mark on a replica that already has the merged copy, or that lost its files to a failed one.
func TestVolumeMergeNamesTheReadonlyMarksItLost(t *testing.T) {
	broken := errors.New("disk is broken")
	saved := &volume_server_pb.VolumeInfo{ReadOnly: true}
	notMarked := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{stuckTestServer: stuckTestServer{saved: saved, readonlyErr: broken}}, 7)
	notCopied := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{stuckTestServer: stuckTestServer{saved: &volume_server_pb.VolumeInfo{ReadOnly: true, ReadOnlyCanDelete: true}}, copyErr: errors.New("no space")}, 7)
	spare := startConfigureReplicationTestVolumeServer(t, &mergeTestServer{})
	_, topology := configureReplicationTestEnv(notMarked, notCopied, spare)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)

	err := (&commandVolumeMerge{}).Do([]string{"-volumeId=7", "-noLock"}, env, io.Discard)

	assert.ErrorContains(t, err, "no space")
	assert.ErrorContains(t, err, "volume 7 was marked -readonlyCanDelete on "+notCopied.Id)
	assert.ErrorContains(t, err, "volume 7 was marked -readonly on "+notMarked.Id)
}
