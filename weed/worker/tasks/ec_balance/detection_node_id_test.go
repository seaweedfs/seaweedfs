package ec_balance

import (
	"context"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Volume servers started with -id have names for node ids, and the worker dials
// what the task names.
func TestDetectionNamesServersByAddress(t *testing.T) {
	var nodes []*master_pb.DataNodeInfo
	var addresses []string
	// node1 holds all of volume 1 and node2 a second copy of shard 0: the plan
	// has a duplicate to delete and shards to move.
	for i, shards := range []uint32{0x3FFF, 0x0001, 0} {
		nodes = append(nodes, &master_pb.DataNodeInfo{Id: fmt.Sprintf("node%d", i+1), Address: fmt.Sprintf("10.0.0.%d:8080", i+1), GrpcPort: 19000,
			DiskInfos: map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 100, EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: 1, FileCount: 1, EcIndexBits: shards}}}}})
		addresses = append(addresses, fmt.Sprintf("10.0.0.%d:8080.19000", i+1))
	}
	activeTopology := topology.NewActiveTopology(0)
	require.NoError(t, activeTopology.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "r1", DataNodeInfos: nodes}},
	}}}))

	results, _, err := Detection(context.Background(), nil, &types.ClusterInfo{ActiveTopology: activeTopology}, NewDefaultConfig(), 0)
	require.NoError(t, err)

	duplicates := 0
	for _, result := range results {
		params := result.TypedParams
		assert.Contains(t, addresses, params.Sources[0].Node)
		assert.Contains(t, addresses, params.Targets[0].Node)
		if keep := params.GetEcBalanceParams().DedupKeepNode; keep != "" {
			assert.Contains(t, addresses, keep)
			duplicates++
		}
	}
	require.Equal(t, 1, duplicates)
	require.Greater(t, len(results), duplicates)
}
