package dash

import (
	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/topology/balancer"
)

// countReplicaIssues counts the volumes volume.fix.replication would repair:
// under-replicated ones, missing a copy or not spread as their placement
// asks, and misplaced ones. Like it, it leaves out a volume with all its EC
// shards and only read-only replicas, though it cannot also check, as the
// shell does, that the shards hold every needle of those replicas.
func countReplicaIssues(topologyInfo *master_pb.TopologyInfo) (underReplicated, misplaced int) {
	replicas := make(map[uint32][]balancer.Replica)
	placements := make(map[uint32]uint32)
	collections := make(map[uint32]string)
	for _, dc := range topologyInfo.GetDataCenterInfos() {
		for _, rack := range dc.RackInfos {
			for _, dn := range rack.DataNodeInfos {
				loc := balancer.Location{
					DataCenter: dc.Id,
					Rack:       rack.Id,
					NodeID:     dn.Id,
					Host:       pb.NewServerAddressFromDataNode(dn).ToHost(),
				}
				for _, disk := range dn.DiskInfos {
					for _, v := range disk.VolumeInfos {
						if _, found := placements[v.Id]; !found {
							placements[v.Id] = v.ReplicaPlacement
							collections[v.Id] = v.Collection
						}
						replicas[v.Id] = append(replicas[v.Id], balancer.Replica{Location: loc})
					}
				}
			}
		}
	}
	erasureCoded := ec.ErasureCodedVolumes(topologyInfo)
	for vid, rs := range replicas {
		if erasureCoded[ec.EcVolumeKey{VolumeId: vid, Collection: collections[vid]}] {
			continue
		}
		rp, _ := super_block.NewReplicaPlacementFromByte(byte(placements[vid]))
		locs := make([]balancer.Location, len(rs))
		for i, r := range rs {
			locs[i] = r.Location
		}
		switch {
		case rp.GetCopyCount() > len(rs) || !balancer.SatisfyReplicaCurrentLocation(rp, locs):
			underReplicated++
		case balancer.IsMisplaced(rs, rp):
			misplaced++
		}
	}
	return
}
