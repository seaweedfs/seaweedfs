package dash

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A volume server started with -id is known by that name, not by its address.
func TestVolumeServerWithIdIsShownAtItsAddress(t *testing.T) {
	node := &master_pb.DataNodeInfo{Id: "node-a", Address: "10.0.0.1:8080", GrpcPort: 18080,
		DiskInfos: map[string]*master_pb.DiskInfo{"": {
			VolumeInfos:  []*master_pb.VolumeInformationMessage{{Id: 7}},
			EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: 8, EcIndexBits: 1}},
		}},
	}
	admin := newVolumeServersTestAdmin(t, volumeAccessTestTopology(node))

	servers, err := admin.GetClusterVolumeServers()
	require.NoError(t, err)
	require.Len(t, servers.VolumeServers, 1)
	assert.Equal(t, "node-a", servers.VolumeServers[0].ID)
	assert.Equal(t, "10.0.0.1:8080", servers.VolumeServers[0].Address)

	topology, err := admin.GetClusterTopology()
	require.NoError(t, err)
	require.Len(t, topology.VolumeServers, 1)
	assert.Equal(t, "node-a", topology.VolumeServers[0].ID)
	assert.Equal(t, "10.0.0.1:8080", topology.VolumeServers[0].Address)

	volumes, err := admin.GetClusterVolumes(1, 100, "", "", "")
	require.NoError(t, err)
	require.Len(t, volumes.Volumes, 1)
	assert.Equal(t, "node-a", volumes.Volumes[0].Server)
	assert.Equal(t, "10.0.0.1:8080", volumes.Volumes[0].ServerAddress)

	volume, err := admin.GetVolumeDetails(7, "node-a")
	require.NoError(t, err)
	assert.Equal(t, "10.0.0.1:8080", volume.Volume.ServerAddress)

	ecVolume, err := admin.GetEcVolumeDetails(8, "", "")
	require.NoError(t, err)
	require.Len(t, ecVolume.Shards, 1)
	assert.Equal(t, "10.0.0.1:8080", ecVolume.Shards[0].ServerAddress)
}
