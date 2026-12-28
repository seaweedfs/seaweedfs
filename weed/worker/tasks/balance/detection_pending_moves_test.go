package balance

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Moves planned for one disk type or collection are not counted when balancing
// another: s1 and s2 hold 6 and 0 volumes of the first set, 1 and 3 of the
// second, which needs one move from s2.
func TestDetectionCountsOnlyPendingMovesOfTheVolumesBalanced(t *testing.T) {
	for _, tt := range []struct{ name, diskType, collection string }{
		{"another disk type", "ssd", "a"},
		{"another collection", "", "b"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			first := makeVolumes("s1", "", "dc1", "r1", "a", 1, 6)
			second := append(makeVolumes("s1", tt.diskType, "dc1", "r1", tt.collection, 10, 1),
				makeVolumes("s2", tt.diskType, "dc1", "r1", tt.collection, 20, 3)...)

			var nodes []*master_pb.DataNodeInfo
			for _, server := range []string{"s1", "s2"} {
				disks := map[string]*master_pb.DiskInfo{
					"":          {MaxVolumeCount: 100},
					tt.diskType: {Type: tt.diskType, DiskId: 1, MaxVolumeCount: 100},
				}
				for _, m := range append(first, second...) {
					if m.Server == server {
						disk := disks[m.DiskType]
						disk.VolumeInfos = append(disk.VolumeInfos, &master_pb.VolumeInformationMessage{Id: m.VolumeID, Collection: m.Collection, Size: m.Size})
						disk.VolumeCount++
					}
				}
				nodes = append(nodes, &master_pb.DataNodeInfo{Id: server, Address: server + ":8080", DiskInfos: disks})
			}
			activeTopology := topology.NewActiveTopology(0)
			require.NoError(t, activeTopology.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
				Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: nodes}},
			}}}))
			clusterInfo := &types.ClusterInfo{ActiveTopology: activeTopology}

			tasks, _, err := Detection(first, clusterInfo, defaultConf(), 0)
			require.NoError(t, err)
			require.Len(t, tasks, 3, "moves of the first set, left pending")

			tasks, _, err = Detection(second, clusterInfo, defaultConf(), 0)
			require.NoError(t, err)
			require.Len(t, tasks, 1)
			assert.Equal(t, "s2:8080", tasks[0].TypedParams.Sources[0].Node)
		})
	}
}
