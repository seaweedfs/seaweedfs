package shell

import (
	"io"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type copyTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	full   bool
	copies atomic.Int32
}

func (s *copyTestVolumeServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	s.copies.Add(1)
	if s.full {
		return status.Error(codes.Unknown, "no space left for disk type hdd")
	}
	return nil
}

// The server with the most free slots does not take the copies. They go to the
// next one instead of failing there again and again.
func TestFixUnderReplicatedVolumesTriesAnotherServerAfterAFailure(t *testing.T) {
	commandEnv, _ := configureReplicationTestEnv()
	node := func(server *copyTestVolumeServer, freeSlots int64) location {
		dataNode := startConfigureReplicationTestVolumeServer(t, server)
		dataNode.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: freeSlots, FreeVolumeCount: freeSlots}}
		return location{dc: "dc1", rack: "r1", dataNode: dataNode}
	}
	full, roomy := &copyTestVolumeServer{full: true}, &copyTestVolumeServer{}
	src := node(&copyTestVolumeServer{}, 0)
	allLocations := []location{src, node(full, 100), node(roomy, 10)}

	rp, _ := super_block.NewReplicaPlacementFromString("001")
	volumeReplicas := make(map[uint32][]*VolumeReplica)
	volumeIds := []uint32{1, 2, 3, 4, 5}
	for _, vid := range volumeIds {
		volumeReplicas[vid] = []*VolumeReplica{{location: &src, info: &master_pb.VolumeInformationMessage{Id: vid, ReplicaPlacement: uint32(rp.Byte())}}}
	}

	c := &commandVolumeFixReplication{}
	fixed, err := c.fixUnderReplicatedVolumes(commandEnv, io.Discard, true, volumeIds, volumeReplicas, allLocations, 5, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(fixed) != len(volumeIds) || roomy.copies.Load() != int32(len(volumeIds)) {
		t.Errorf("%d volumes fixed, %d copies on the server with room, want %d", len(fixed), roomy.copies.Load(), len(volumeIds))
	}
	if n := full.copies.Load(); n != 1 {
		t.Errorf("the full server was asked %d times, want once", n)
	}
}

// When no other server is left, the one that failed is tried again.
func TestFixUnderReplicatedVolumesRetriesTheOnlyServer(t *testing.T) {
	commandEnv, _ := configureReplicationTestEnv()
	full := &copyTestVolumeServer{full: true}
	src := testFixLocation("dc1", "r1", "dn0", 0)
	dataNode := startConfigureReplicationTestVolumeServer(t, full)
	dataNode.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 100, FreeVolumeCount: 100}}

	rp, _ := super_block.NewReplicaPlacementFromString("001")
	volumeReplicas := map[uint32][]*VolumeReplica{1: {{location: &src, info: &master_pb.VolumeInformationMessage{Id: 1, ReplicaPlacement: uint32(rp.Byte())}}}}
	c := &commandVolumeFixReplication{}
	fixed, err := c.fixUnderReplicatedVolumes(commandEnv, io.Discard, true, []uint32{1}, volumeReplicas, []location{src, {dc: "dc1", rack: "r1", dataNode: dataNode}}, 2, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if n := full.copies.Load(); len(fixed) != 0 || n != 3 {
		t.Errorf("%d volumes fixed after %d copies, want none after 3", len(fixed), n)
	}
}
