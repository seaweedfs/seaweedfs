package shell

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// threeNodeMaster has volume 1 on the first of three volume servers.
type threeNodeMaster struct {
	fakeDiscoveryServer
}

func (s *threeNodeMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{}, nil
}

func (s *threeNodeMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	node := func(id string, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: volumes}}}
	}
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc", RackInfos: []*master_pb.RackInfo{{Id: "r", DataNodeInfos: []*master_pb.DataNodeInfo{
			node("a:8080", &master_pb.VolumeInformationMessage{Id: 1}), node("b:8080"), node("c:8080"),
		}}},
	}}}}, nil
}

func TestEcEncodeSaysWhyItSkipsASmallCluster(t *testing.T) {
	master := &threeNodeMaster{}
	addr := startFakeDiscoveryMaster(t, master)
	master.leader = addr
	commandEnv, cancel := discoveryEnv(addr, 10*time.Second)
	defer cancel()
	commandEnv.noLock = true

	var out bytes.Buffer
	require.NoError(t, (&commandEcEncode{}).Do([]string{"-volumeId=1"}, commandEnv, &out))
	assert.Equal(t, "skip erasure coding with 3 nodes, less than recommended 4 nodes; use -force to encode anyway\n", out.String())
}
