package shell

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// growMaster has one ttl volume of collection c on hdd, and a free ssd disk in
// data center dc only.
type growMaster struct {
	fakeDiscoveryServer
	grows []*master_pb.VolumeGrowRequest
}

func (s *growMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc2",
		RackInfos: []*master_pb.RackInfo{{Id: "r", DataNodeInfos: []*master_pb.DataNodeInfo{{
			Id:        "b:8080",
			DiskInfos: map[string]*master_pb.DiskInfo{"": {}},
		}}}},
	}, {
		Id: "dc",
		RackInfos: []*master_pb.RackInfo{{Id: "r", DataNodeInfos: []*master_pb.DataNodeInfo{{
			Id: "a:8080",
			DiskInfos: map[string]*master_pb.DiskInfo{
				"":    {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1, Collection: "c", ReplicaPlacement: 1, Ttl: 0x0303}}},
				"ssd": {Type: "ssd"},
			},
		}}}},
	}}}}, nil
}

func (s *growMaster) VolumeGrow(_ context.Context, req *master_pb.VolumeGrowRequest) (*master_pb.VolumeGrowResponse, error) {
	s.grows = append(s.grows, req)
	return &master_pb.VolumeGrowResponse{}, nil
}

func TestVolumeGrowSendsDiskType(t *testing.T) {
	master := &growMaster{}
	addr := startFakeDiscoveryMaster(t, master)
	master.leader = addr
	commandEnv, cancel := discoveryEnv(addr, 10*time.Second)
	defer cancel()

	for _, tt := range []struct {
		name     string
		args     []string
		diskType string
		wantErr  string
	}{
		{name: "as the collection's volumes", args: []string{"-collection=c"}, diskType: ""},
		{name: "on the requested disk type", args: []string{"-collection=c", "-diskType=ssd"}, diskType: "ssd"},
		{name: "at a location with the disk type", args: []string{"-collection=c", "-diskType=ssd", "-dataCenter=dc"}, diskType: "ssd"},
		{name: "at a location without the disk type", args: []string{"-collection=c", "-diskType=ssd", "-dataCenter=dc2"}, wantErr: "disk type not found"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			master.grows = nil
			err := (&commandGrow{}).Do(tt.args, commandEnv, io.Discard)
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)
				require.Empty(t, master.grows)
				return
			}
			require.NoError(t, err)
			require.Len(t, master.grows, 1)
			assert.Equal(t, tt.diskType, master.grows[0].DiskType)
			assert.Equal(t, "001", master.grows[0].Replication)
			assert.Equal(t, "3d", master.grows[0].Ttl)
		})
	}
}
