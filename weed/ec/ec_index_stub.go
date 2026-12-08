package ec

import (
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// ecIndexEntryCount is the largest .ecx entry count dn reports for vid across
// its disks, and whether dn holds any shard of vid.
func ecIndexEntryCount(dn *master_pb.DataNodeInfo, vid needle.VolumeId) (count uint64, holds bool) {
	for _, diskInfo := range dn.DiskInfos {
		if diskInfo == nil {
			continue
		}
		for _, info := range diskInfo.EcShardInfos {
			if info.Id == uint32(vid) {
				holds = true
				count = max(count, info.FileCount)
			}
		}
	}
	return
}

// ecIndexStubOn reports whether holder's .ecx for vid is empty while another
// holder's has entries, and names that holder. A volume encoded with no live
// needles has an empty index on every holder, so an empty index beside a
// non-empty one is a stub left by an interrupted copy or a full disk.
func ecIndexStubOn(dataNodes []*master_pb.DataNodeInfo, holder pb.ServerAddress, vid needle.VolumeId) (peer pb.ServerAddress, peerCount uint64, stub bool) {
	holderEmpty := false
	for _, dn := range dataNodes {
		count, holds := ecIndexEntryCount(dn, vid)
		if !holds {
			continue
		}
		if addr := pb.NewServerAddressFromDataNode(dn); addr == holder {
			if count > 0 {
				return "", 0, false
			}
			holderEmpty = true
		} else if count > peerCount {
			peer, peerCount = addr, count
		}
	}
	return peer, peerCount, holderEmpty && peerCount > 0
}

// excludeEcIndexStubs drops the holders of a stub .ecx from the decode
// targets; nil eligibleTargets means every holder is eligible.
func excludeEcIndexStubs(topoInfo *master_pb.TopologyInfo, nodeToShardsInfo map[pb.ServerAddress]*erasure_coding.ShardsInfo, vid needle.VolumeId, eligibleTargets map[pb.ServerAddress]struct{}) map[pb.ServerAddress]struct{} {
	var dataNodes []*master_pb.DataNodeInfo
	EachDataNode(topoInfo, func(_ DataCenterId, _ RackId, dn *master_pb.DataNodeInfo) {
		dataNodes = append(dataNodes, dn)
	})
	for location := range nodeToShardsInfo {
		peer, peerCount, stub := ecIndexStubOn(dataNodes, location, vid)
		if !stub {
			continue
		}
		if eligibleTargets == nil {
			eligibleTargets = make(map[pb.ServerAddress]struct{}, len(nodeToShardsInfo))
			for l := range nodeToShardsInfo {
				eligibleTargets[l] = struct{}{}
			}
		}
		delete(eligibleTargets, location)
		fmt.Printf("ec volume %d: %s has an empty .ecx while %s indexes %d needles; not decoding there\n", vid, location, peer, peerCount)
	}
	return eligibleTargets
}

// holdsEcIndexStub reports whether node's .ecx for vid is a stub. A rebuilder
// holding shards keeps its own .ecx and mounts the regenerated shards against
// it. Caller holds ecNodesMu.
func (erb *ecRebuilder) holdsEcIndexStub(node *EcNode, vid needle.VolumeId) bool {
	if count, holds := ecIndexEntryCount(node.Info, vid); !holds || count > 0 {
		return false
	}
	dataNodes := make([]*master_pb.DataNodeInfo, 0, len(erb.ecNodes))
	for _, n := range erb.ecNodes {
		dataNodes = append(dataNodes, n.Info)
	}
	peer, peerCount, stub := ecIndexStubOn(dataNodes, pb.NewServerAddressFromDataNode(node.Info), vid)
	if stub {
		erb.write("%s has an empty .ecx for volume %d while %s indexes %d needles; not rebuilding there\n", node.Info.Id, vid, peer, peerCount)
	}
	return stub
}
