package ec

import (
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// ecIndexEntryCounts is the smallest and largest .ecx entry count dn reports
// for vid across its disks, and whether dn holds any shard of vid.
func ecIndexEntryCounts(dn *master_pb.DataNodeInfo, vid needle.VolumeId) (least, most uint64, holds bool) {
	for _, diskInfo := range dn.DiskInfos {
		if diskInfo == nil {
			continue
		}
		for _, info := range diskInfo.EcShardInfos {
			if info.Id != uint32(vid) {
				continue
			}
			if !holds || info.FileCount < least {
				least = info.FileCount
			}
			most = max(most, info.FileCount)
			holds = true
		}
	}
	return
}

// ecIndexStubOn reports whether any of holder's disks has an empty .ecx for
// vid while a disk elsewhere has entries, and names that disk's node. A volume
// encoded with no live needles has an empty index on every holder, so an empty
// index beside a non-empty one is a stub left by an interrupted copy or a full
// disk.
func ecIndexStubOn(dataNodes []*master_pb.DataNodeInfo, holder pb.ServerAddress, vid needle.VolumeId) (peer pb.ServerAddress, peerCount uint64, stub bool) {
	holderEmpty := false
	for _, dn := range dataNodes {
		least, most, holds := ecIndexEntryCounts(dn, vid)
		if !holds {
			continue
		}
		addr := pb.NewServerAddressFromDataNode(dn)
		if addr == holder && least == 0 {
			holderEmpty = true
		}
		if most > peerCount {
			peer, peerCount = addr, most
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
	if least, _, holds := ecIndexEntryCounts(node.Info, vid); !holds || least > 0 {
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
