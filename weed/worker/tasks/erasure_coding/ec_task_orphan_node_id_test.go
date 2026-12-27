package erasure_coding

import (
	"context"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/topology"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/worker/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// A volume server started with -id has a name for a node id: the cleanup of its
// orphaned replica has to dial its address.
func TestCleanupOrphanDialsTheAddressOfANamedNode(t *testing.T) {
	const volumeID = uint32(958)
	replica := &fakeOrphanServer{files: map[string][]byte{".idx": indexBytes(indexEntry{key: 1, size: 100})}}
	holder := &fakeOrphanServer{files: map[string][]byte{".ecx": indexBytes(indexEntry{key: 1, size: 100})}}
	node := func(id, serverAddr string, disk *master_pb.DiskInfo) *master_pb.DataNodeInfo {
		grpcPort, err := strconv.Atoi(serverAddr[strings.LastIndex(serverAddr, ".")+1:])
		require.NoError(t, err)
		return &master_pb.DataNodeInfo{Id: id, Address: "127.0.0.1:1", GrpcPort: uint32(grpcPort), DiskInfos: map[string]*master_pb.DiskInfo{"hdd": disk}}
	}
	activeTopology := topology.NewActiveTopology(10)
	require.NoError(t, activeTopology.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1", RackInfos: []*master_pb.RackInfo{{Id: "rack1", DataNodeInfos: []*master_pb.DataNodeInfo{
			node("node1", startFakeOrphanServer(t, replica), &master_pb.DiskInfo{
				VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: volumeID}},
			}),
			node("node2", startFakeOrphanServer(t, holder), &master_pb.DiskInfo{
				EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: volumeID, EcIndexBits: uint32(1)<<erasure_coding.TotalShardsCount - 1, EncodeTsNs: 1}},
			}),
		}}},
	}}}))
	backdateOrphanSource(t, volumeID, "", "node1")

	deleted, err := cleanupOrphanSourceReplicas(context.Background(), &types.ClusterInfo{
		ActiveTopology: activeTopology,
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, &types.VolumeHealthMetrics{VolumeID: volumeID}, erasure_coding.TotalShardsCount)

	require.NoError(t, err)
	require.Equal(t, 1, deleted)
	require.True(t, replica.wasDeleted())
}
