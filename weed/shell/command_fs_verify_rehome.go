package shell

import (
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// shadowedVolume is a volume id the cluster holds both as EC shards and as
// regular copies. Reads go to the regular copies, so a needle written to them
// after the encode reads fine but is lost with them.
type shadowedVolume struct {
	collection string
	regular    []pb.ServerAddress
	ecHolders  []pb.ServerAddress
}

func findShadowedVolumes(topologyInfo *master_pb.TopologyInfo) map[uint32]*shadowedVolume {
	volumes := make(map[uint32]*shadowedVolume)
	volume := func(vid uint32) *shadowedVolume {
		v, found := volumes[vid]
		if !found {
			v = &shadowedVolume{}
			volumes[vid] = v
		}
		return v
	}
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, nodeInfo *master_pb.DataNodeInfo) {
		server := pb.NewServerAddressFromDataNode(nodeInfo)
		for _, diskInfo := range nodeInfo.DiskInfos {
			for _, vi := range diskInfo.VolumeInfos {
				v := volume(vi.Id)
				if len(v.regular) == 0 {
					v.collection = vi.Collection
				}
				if !slices.Contains(v.regular, server) {
					v.regular = append(v.regular, server)
				}
			}
			for _, si := range diskInfo.EcShardInfos {
				v := volume(si.Id)
				if !slices.Contains(v.ecHolders, server) {
					v.ecHolders = append(v.ecHolders, server)
				}
			}
		}
	})
	for vid, v := range volumes {
		if len(v.regular) == 0 || len(v.ecHolders) == 0 {
			delete(volumes, vid)
		}
	}
	return volumes
}
