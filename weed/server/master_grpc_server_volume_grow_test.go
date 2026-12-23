package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// master.volume_growth.disable leaves growth to explicit requests, so these
// still create volumes.
func TestVolumeGrowWithAutomaticGrowthDisabled(t *testing.T) {
	stub := &growingVolumeServer{volumes: make(map[uint32]string)}
	grpcPort := serveGrpc(t, func(s *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(s, stub)
	})
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	topo.RaftServer = growthRaftServer{topo: topo}
	topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", grpcPort-10000, grpcPort, "", "vs1", map[string]uint32{"": 10})
	ms := newCollectionTestMaster(topo)
	ms.option = &MasterOption{VolumeGrowthDisabled: true}
	ms.vg = topology.NewDefaultVolumeGrowth()

	_, err := ms.VolumeGrow(context.Background(), &master_pb.VolumeGrowRequest{Collection: "c", Replication: "000", WritableVolumeCount: 2})
	require.NoError(t, err)
	require.Len(t, stub.volumes, 2)
}
