package ec

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// ecIndexTopo builds a one-rack topology where node i holds shards of vid 7
// and reports fileCounts[i] .ecx entries.
func ecIndexTopo(fileCounts ...uint64) (*master_pb.TopologyInfo, map[pb.ServerAddress]*erasure_coding.ShardsInfo) {
	rack := &master_pb.RackInfo{}
	shards := make(map[pb.ServerAddress]*erasure_coding.ShardsInfo)
	for i, count := range fileCounts {
		dn := &master_pb.DataNodeInfo{
			Id: string(rune('a'+i)) + ":8080",
			DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
				{Id: 7, EcIndexBits: 1 << uint(i), FileCount: count},
			}}},
		}
		rack.DataNodeInfos = append(rack.DataNodeInfos, dn)
		shards[pb.NewServerAddressFromDataNode(dn)] = erasure_coding.ShardsInfoFromVolumeEcShardInformationMessage(dn.DiskInfos["hdd"].EcShardInfos[0])
	}
	return &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{rack}}}}, shards
}

func TestExcludeEcIndexStubs(t *testing.T) {
	a, c := pb.ServerAddress("a:8080"), pb.ServerAddress("c:8080")

	topo, shards := ecIndexTopo(0, 5, 5)
	got := excludeEcIndexStubs(topo, shards, needle.VolumeId(7), nil)
	if _, ok := got[a]; ok || len(got) != 2 {
		t.Errorf("an empty .ecx beside indexed peers must not be a decode target, got %v", got)
	}
	got = excludeEcIndexStubs(topo, shards, needle.VolumeId(7), map[pb.ServerAddress]struct{}{a: {}, c: {}})
	if _, ok := got[c]; !ok || len(got) != 1 {
		t.Errorf("only the stub holder must leave the eligible set, got %v", got)
	}

	topo, shards = ecIndexTopo(0, 0, 0)
	if got := excludeEcIndexStubs(topo, shards, needle.VolumeId(7), nil); got != nil {
		t.Errorf("a volume encoded with no live needles has an empty .ecx everywhere and stays decodable, got %v", got)
	}

	topo, shards = ecIndexTopo(3, 5, 5)
	if got := excludeEcIndexStubs(topo, shards, needle.VolumeId(7), nil); got != nil {
		t.Errorf("non-empty indexes are never stubs, got %v", got)
	}
}
