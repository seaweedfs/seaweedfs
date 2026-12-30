package topology

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type askedVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu    sync.Mutex
	asked []uint32
}

func (s *askedVolumeServer) VacuumVolumeCheck(_ context.Context, req *volume_server_pb.VacuumVolumeCheckRequest) (*volume_server_pb.VacuumVolumeCheckResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, req.VolumeId)
	return &volume_server_pb.VacuumVolumeCheckResponse{GarbageRatio: -1}, nil // not even for a threshold of 0
}

func (s *askedVolumeServer) takeAsked() []uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()
	asked := s.asked
	s.asked = nil
	slices.Sort(asked)
	return asked
}

// The heartbeats tell which volumes have no garbage worth a vacuum, so the
// automatic vacuum does not ask about each copy in the cluster.
func TestAutomaticVacuumAsksAboutVolumesWithGarbage(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	twoCopies, err := super_block.NewReplicaPlacementFromString("001")
	require.NoError(t, err)
	var servers [2]askedVolumeServer
	var nodes [2]*DataNode
	port, dialOption := startFakeVolumeServer(t, &servers[0])
	nodes[0] = rack.GetOrCreateDataNode("127.0.0.1", 8080, port, "127.0.0.1", "dn1", map[string]uint32{"": 20})
	port, dialOption = startFakeVolumeServer(t, &servers[1])
	nodes[1] = rack.GetOrCreateDataNode("127.0.0.1", 8081, port, "127.0.0.1", "dn2", map[string]uint32{"": 20})

	const mb = 1 << 20
	volume := func(id int, files, deletes uint32, size, deleted uint64) storage.VolumeInfo {
		return storage.VolumeInfo{Id: needle.VolumeId(id), Collection: "c", FileCount: files, DeleteCount: deletes, Size: size, DeletedByteCount: deleted,
			Version: needle.GetCurrentVersion(), ReplicaPlacement: twoCopies, Ttl: needle.EMPTY_TTL}
	}
	both := []storage.VolumeInfo{
		volume(1, 0, 0, 8, 0),
		volume(2, 1000, 0, 100*mb, 0),
		volume(3, 1000, 100, 100*mb, 10*mb),
		volume(4, 1000, 400, 100*mb, 40*mb),
		volume(5, 1000, 100, 100*mb, 0),                             // the index does not have the sizes of what was deleted
		volume(6, 100_000, 30_000, 100_000*48+30_000*32, 30_000*10), // files of 10 bytes: 30% of the content, 5% of the .dat
	}
	first := append(slices.Clone(both), volume(7, 1000, 0, 100*mb, 0))
	second := append(slices.Clone(both), volume(7, 1000, 500, 100*mb, 50*mb))
	for i, volumes := range [][]storage.VolumeInfo{first, second} {
		nodes[i].UpdateVolumes(volumes)
		for _, v := range volumes {
			topo.RegisterVolumeLayout(v, nodes[i])
		}
	}

	for _, tc := range []struct {
		automatic bool
		threshold float64
		volume    uint32
		want      []uint32
	}{
		{true, 0.3, 0, []uint32{4, 5, 6, 7}},
		{true, 0.15, 0, []uint32{3, 4, 5, 6, 7}},
		{true, 0, 0, []uint32{1, 2, 3, 4, 5, 6, 7}},
		// a request may come right after the deletes
		{false, 0.3, 0, []uint32{1, 2, 3, 4, 5, 6, 7}},
		{false, 0.3, 2, []uint32{2}},
	} {
		require.NoError(t, topo.Vacuum(dialOption, tc.threshold, 5, 0, tc.volume, "c", 0, tc.automatic, 0))
		for i := range servers {
			require.Equal(t, tc.want, servers[i].takeAsked(), "automatic %v, threshold %v, volume %d, server %d", tc.automatic, tc.threshold, tc.volume, i)
		}
	}
}

func TestMaxGarbageRatioIsAtLeastTheRealOne(t *testing.T) {
	for _, size := range []uint32{1, 5, 40, 1000, 1 << 20} {
		for _, deleted := range []uint64{1, 100, 400, 999} {
			const files = 1000
			dat := uint64(super_block.SuperBlockSize) + files*uint64(needle.GetActualSize(types.Size(size), needle.GetCurrentVersion())) + deleted*uint64(needle.GetActualSize(0, needle.GetCurrentVersion()))
			v := storage.VolumeInfo{FileCount: files, DeleteCount: uint32(deleted), Size: dat, DeletedByteCount: deleted * uint64(size)}
			real := float64(v.DeletedByteCount) / float64(files*uint64(size))
			most := maxGarbageRatio(v)
			require.GreaterOrEqual(t, most, real, "%d of %d files of %d bytes deleted", deleted, files, size)
			if size >= 1000 {
				require.Less(t, most, real*1.1, "%d of %d files of %d bytes deleted", deleted, files, size)
			}
		}
	}
}
