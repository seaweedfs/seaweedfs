package balancer

import "github.com/seaweedfs/seaweedfs/weed/pb/master_pb"

// VolumeKey names a volume: the same id in two collections is two volumes.
type VolumeKey struct {
	Collection string
	Id         uint32
}

// ErasureCodedVolumes lists the volumes with EC shards in the topology. The
// plain replicas of such a volume belong to an encode that has not finished,
// or to one whose source cleanup is pending, and the encoder owns them; a
// replica repair must leave them alone. A volume server does not load a .dat
// beside a valid EC volume, so a copy a repair makes there vanishes on the
// next restart and the volume reads as under-replicated again.
func ErasureCodedVolumes(topo *master_pb.TopologyInfo) map[VolumeKey]bool {
	encoded := make(map[VolumeKey]bool)
	for _, dc := range topo.GetDataCenterInfos() {
		for _, rack := range dc.GetRackInfos() {
			for _, dn := range rack.GetDataNodeInfos() {
				for _, disk := range dn.GetDiskInfos() {
					for _, shards := range disk.GetEcShardInfos() {
						encoded[VolumeKey{Collection: shards.Collection, Id: shards.Id}] = true
					}
				}
			}
		}
	}
	return encoded
}
