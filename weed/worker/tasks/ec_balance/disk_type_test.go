package ec_balance

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Volumes 1-3 are erasure coded on two HDD servers, volume 9 on one of two SSD
// servers: both types have shards to move.
func TestDetectionKeepsShardsOnTheirDiskType(t *testing.T) {
	server := func(id, diskType string, shards map[uint32]uint32) *master_pb.DataNodeInfo {
		var ecShards []*master_pb.VolumeEcShardInformationMessage
		for vid, bits := range shards {
			ecShards = append(ecShards, &master_pb.VolumeEcShardInformationMessage{Id: vid, FileCount: 1, EcIndexBits: bits, DiskType: diskType})
		}
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{
			diskType: {Type: diskType, MaxVolumeCount: 100, EcShardInfos: ecShards},
		}}
	}
	diskTypeOf := map[string]string{"hdd1": "hdd", "hdd2": "hdd", "ssd1": "ssd", "ssd2": "ssd"}
	topoInfo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{
		server("hdd1", "", map[uint32]uint32{1: 0x007F, 2: 0x007F, 3: 0x007F}),
		server("hdd2", "", map[uint32]uint32{1: 0x3F80, 2: 0x3F80, 3: 0x3F80}),
		server("ssd1", "ssd", map[uint32]uint32{9: 0x3FFF}),
		server("ssd2", "ssd", nil),
	}}}}}}
	activeTopology := topology.NewActiveTopology(0)
	require.NoError(t, activeTopology.UpdateTopology(topoInfo))

	for _, tt := range []struct {
		configured string
		types      []string
	}{
		{"", []string{"hdd", "ssd"}},
		{"ssd", []string{"ssd"}},
		{"hdd", []string{"hdd"}},
	} {
		t.Run("disk_type="+tt.configured, func(t *testing.T) {
			config := NewDefaultConfig()
			config.MinServerCount = 2
			config.DiskType = tt.configured
			results, _, err := Detection(context.Background(), nil, &types.ClusterInfo{ActiveTopology: activeTopology}, config, 0)
			require.NoError(t, err)

			moved := make(map[string]bool)
			for _, result := range results {
				source, target := result.TypedParams.Sources[0].Node, result.TypedParams.Targets[0].Node
				assert.Equal(t, diskTypeOf[source], diskTypeOf[target], "shard %d.%d: %s -> %s", result.VolumeID, result.TypedParams.Sources[0].ShardIds[0], source, target)
				// the volume server holds the copy to the same type
				assert.Equal(t, diskTypeOf[source], result.TypedParams.GetEcBalanceParams().DiskType)
				moved[diskTypeOf[source]] = true
			}
			var movedTypes []string
			for diskType := range moved {
				movedTypes = append(movedTypes, diskType)
			}
			assert.ElementsMatch(t, tt.types, movedTypes, "disk types with moves")
		})
	}
}
