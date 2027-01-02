package shell

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type copyTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	full     bool
	lost     atomic.Int32 // copies that end with a lost connection first
	copies   atomic.Int32
	fills    bool // full after them
	internal bool // refuses as a Rust volume server does
}

func (s *copyTestVolumeServer) VolumeCopy(*volume_server_pb.VolumeCopyRequest, volume_server_pb.VolumeServer_VolumeCopyServer) error {
	s.copies.Add(1)
	if s.lost.Add(-1) >= 0 {
		return status.Error(codes.Unavailable, "connection reset")
	}
	if s.full && s.internal {
		return status.Error(codes.Internal, "no space left hdd")
	}
	if s.full || s.fills && s.copies.Load() < 4 {
		return errors.New("no space left for disk type hdd")
	}
	return nil
}

// The server with the most free slots does not take the copies. Each goes to the
// next server then, instead of failing there again and again.
func TestFixUnderReplicatedVolumesTriesAnotherServerAfterAFailure(t *testing.T) {
	for _, internal := range []bool{false, true} {
		t.Run(map[bool]string{false: "go", true: "rust"}[internal], func(t *testing.T) {
			testTriesAnotherServerAfterAFailure(t, internal)
		})
	}
}

func testTriesAnotherServerAfterAFailure(t *testing.T, internal bool) {
	commandEnv, _ := configureReplicationTestEnv()
	node := func(server *copyTestVolumeServer, freeSlots int64) location {
		dataNode := startConfigureReplicationTestVolumeServer(t, server)
		dataNode.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: freeSlots, FreeVolumeCount: freeSlots}}
		return location{dc: "dc1", rack: "r1", dataNode: dataNode}
	}
	full, roomy := &copyTestVolumeServer{full: true, internal: internal}, &copyTestVolumeServer{}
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
	if n := full.copies.Load(); n != int32(len(volumeIds)) {
		t.Errorf("the full server was asked %d times, want once per volume", n)
	}
}

// After a lost connection the server can have the copy. Another server would
// make it one too many.
func TestFixUnderReplicatedVolumesStaysOnTheServerAfterALostConnection(t *testing.T) {
	commandEnv, _ := configureReplicationTestEnv()
	first, second := &copyTestVolumeServer{fills: true}, &copyTestVolumeServer{}
	first.lost.Store(2)
	src := testFixLocation("dc1", "r1", "dn0", 0)
	allLocations := []location{src}
	for server, freeSlots := range map[*copyTestVolumeServer]int64{first: 100, second: 10} {
		dataNode := startConfigureReplicationTestVolumeServer(t, server)
		dataNode.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: freeSlots, FreeVolumeCount: freeSlots}}
		allLocations = append(allLocations, location{dc: "dc1", rack: "r1", dataNode: dataNode})
	}

	rp, _ := super_block.NewReplicaPlacementFromString("001")
	volumeReplicas := map[uint32][]*VolumeReplica{1: {{location: &src, info: &master_pb.VolumeInformationMessage{Id: 1, ReplicaPlacement: uint32(rp.Byte())}}}}
	c := &commandVolumeFixReplication{}
	fixed, err := c.fixUnderReplicatedVolumes(commandEnv, io.Discard, true, []uint32{1}, volumeReplicas, allLocations, 5, 0, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	if len(fixed) != 1 || first.copies.Load() != 4 || second.copies.Load() != 0 {
		t.Errorf("%d volumes fixed after %d copies to the first server and %d to the other, want 1 after 4 and 0", len(fixed), first.copies.Load(), second.copies.Load())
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

// refusingTrimServer does not let go of volume 1, or does not even answer for it.
type refusingTrimServer struct {
	trimTestVolumeServer
	away bool
}

func (s *refusingTrimServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	if s.away && req.VolumeId == 1 {
		return status.Error(codes.Unavailable, "restarting")
	}
	return s.trimTestVolumeServer.CopyFile(req, stream)
}

func (s *refusingTrimServer) VolumeDelete(ctx context.Context, req *volume_server_pb.VolumeDeleteRequest) (*volume_server_pb.VolumeDeleteResponse, error) {
	if req.VolumeId == 1 {
		return nil, status.Error(codes.Unavailable, "restarting")
	}
	return s.trimTestVolumeServer.VolumeDelete(ctx, req)
}

// A surplus replica that stays is an error, after the other volumes are trimmed.
func TestFixReplicationFailsWhenASurplusReplicaStays(t *testing.T) {
	if testing.Short() {
		t.Skip("collects the topology after 15 seconds")
	}
	for _, tt := range []struct {
		name    string
		missing bool // volume 3 has no second replica, and no server has room for one
		away    bool // the check before the delete fails already
	}{{name: "alone"}, {name: "with a volume that cannot be copied", missing: true}, {name: "that cannot be checked", away: true}} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			servers := []*refusingTrimServer{{away: tt.away}, {away: tt.away}}
			var nodes []*master_pb.DataNodeInfo
			for _, server := range servers {
				nodes = append(nodes, startConfigureReplicationTestVolumeServer(t, server, 1, 2))
			}
			if tt.missing {
				disk := nodes[0].DiskInfos[""]
				disk.VolumeInfos = disk.VolumeInfos[:1]
				nodes[1].DiskInfos[""].VolumeInfos = append(nodes[1].DiskInfos[""].VolumeInfos[:1], &master_pb.VolumeInformationMessage{Id: 3, ReplicaPlacement: 1})
			}
			commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes}), 10*time.Second)
			defer cancel()
			commandEnv.ForceNoLock()

			err := (&commandVolumeFixReplication{}).Do([]string{"-apply"}, commandEnv, io.Discard)
			require.ErrorContains(t, err, "surplus replica of volume 1 on ")
			if tt.missing {
				assert.ErrorContains(t, err, "no progress made on 1 under replicated volumes")
				return
			}
			assert.NotContains(t, err.Error(), "volume 2")
			assert.EqualValues(t, 1, servers[0].deletes.Load()+servers[1].deletes.Load(), "volume 2 is trimmed")
		})
	}
}
