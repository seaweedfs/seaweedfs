package dash

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/require"
)

func TestGetClusterCollectionsCountsTheSizeOfEcVolumes(t *testing.T) {
	admin := newVolumeServersTestAdmin(t, volumeAccessTestTopology(&master_pb.DataNodeInfo{
		Id: "node-a",
		DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {
			VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 1, Collection: "mixed", Size: 1000}},
			EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
				{Id: 2, Collection: "mixed", EcIndexBits: 0b11, ShardSizes: []int64{100, 100}},
				{Id: 3, Collection: "cold", EcIndexBits: 0b1, ShardSizes: []int64{70}},
			},
		}},
	}))
	data, err := admin.GetClusterCollections()
	require.NoError(t, err)
	sizes := map[string]int64{}
	for _, collection := range data.Collections {
		sizes[collection.Name] = collection.TotalSize
	}
	require.Equal(t, map[string]int64{"mixed": 1200, "cold": 70}, sizes)
	require.Equal(t, int64(1270), data.TotalSize)
}
