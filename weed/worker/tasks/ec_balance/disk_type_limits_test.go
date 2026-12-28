package ec_balance

import (
	"context"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func oneRackTopology(t *testing.T, nodes ...*master_pb.DataNodeInfo) *types.ClusterInfo {
	activeTopology := topology.NewActiveTopology(0)
	require.NoError(t, activeTopology.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: nodes}},
	}}}))
	return &types.ClusterInfo{ActiveTopology: activeTopology}
}

func ecNode(id string, disks map[string][]*master_pb.VolumeEcShardInformationMessage) *master_pb.DataNodeInfo {
	node := &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{}}
	for i, diskType := range []string{"", "ssd"} {
		shards := disks[diskType]
		for _, shard := range shards {
			shard.DiskId = uint32(i)
		}
		node.DiskInfos[diskType] = &master_pb.DiskInfo{Type: diskType, DiskId: uint32(i), MaxVolumeCount: 100, EcShardInfos: shards}
	}
	return node
}

// A shard delete removes every copy on a server, and a plan for one disk type
// does not see the other: a volume with shards on two types is not touched.
func TestDetectionLeavesVolumesOnTwoDiskTypes(t *testing.T) {
	shards := func(bits uint32, encodeTsNs int64) []*master_pb.VolumeEcShardInformationMessage {
		return []*master_pb.VolumeEcShardInformationMessage{{Id: 1, FileCount: 1, EcIndexBits: bits, EncodeTsNs: encodeTsNs}}
	}
	type disks = map[string][]*master_pb.VolumeEcShardInformationMessage
	for _, tt := range []struct {
		name  string
		nodes []disks
	}{
		// Deleting the duplicate of shard 0 from the first server would delete
		// the newer encode's shard 0 on its SSD too.
		{"left over from an earlier encode", []disks{{"": shards(0x1, 1), "ssd": shards(0x3FFF, 2)}, {"": shards(0x1, 1)}, {}}},
		{"spilled by the encode", []disks{{"": shards(0x007F, 1)}, {"ssd": shards(0x3F80, 1)}, {}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var nodes []*master_pb.DataNodeInfo
			for i, d := range tt.nodes {
				nodes = append(nodes, ecNode([]string{"a", "b", "c"}[i], d))
			}
			results, _, err := Detection(context.Background(), nil, oneRackTopology(t, nodes...), NewDefaultConfig(), 0)
			require.NoError(t, err)
			for _, result := range results {
				assert.Fail(t, "moved a shard", result.Reason)
			}
		})
	}
}

// The per-rack cap on global moves is for the detection run, however many disk
// types it plans.
func TestDetectionSharesTheGlobalCapBetweenDiskTypes(t *testing.T) {
	// volumes from first on, one shard each, all on one server
	loaded := func(first uint32) (shards []*master_pb.VolumeEcShardInformationMessage) {
		for vid := first; vid < first+20; vid++ {
			shards = append(shards, &master_pb.VolumeEcShardInformationMessage{Id: vid, FileCount: 1, EcIndexBits: 1})
		}
		return shards
	}
	clusterInfo := oneRackTopology(t,
		ecNode("a", map[string][]*master_pb.VolumeEcShardInformationMessage{"": loaded(1), "ssd": loaded(101)}),
		ecNode("b", nil), ecNode("c", nil))
	config := NewDefaultConfig()
	config.GlobalMaxMovesPerRack = 3

	results, _, err := Detection(context.Background(), nil, clusterInfo, config, 0)

	require.NoError(t, err)
	global := 0
	for _, result := range results {
		if strings.Contains(result.Reason, " global:") {
			global++
		}
	}
	assert.Equal(t, 3, global)
}

// A capped run takes the disk types in turn, so one type's backlog does not
// keep the other waiting.
func TestDetectionTakesDiskTypesInTurn(t *testing.T) {
	whole := func(vids ...uint32) (shards []*master_pb.VolumeEcShardInformationMessage) {
		for _, vid := range vids {
			shards = append(shards, &master_pb.VolumeEcShardInformationMessage{Id: vid, FileCount: 1, EcIndexBits: 0x3FFF})
		}
		return shards
	}
	clusterInfo := oneRackTopology(t,
		ecNode("a", map[string][]*master_pb.VolumeEcShardInformationMessage{"": whole(1, 2, 3), "ssd": whole(101, 102, 103)}),
		ecNode("b", nil), ecNode("c", nil))

	results, hasMore, err := Detection(context.Background(), nil, clusterInfo, NewDefaultConfig(), 4)

	require.NoError(t, err)
	assert.True(t, hasMore)
	perType := make(map[string]int)
	for _, result := range results {
		perType[result.TypedParams.GetEcBalanceParams().DiskType]++
	}
	assert.Equal(t, map[string]int{"hdd": 2, "ssd": 2}, perType)
}
