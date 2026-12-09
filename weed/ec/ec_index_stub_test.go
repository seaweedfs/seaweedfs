package ec

import (
	"bytes"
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

	topo, shards = ecIndexTopo(5, 5)
	topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0].DiskInfos["ssd"] = &master_pb.DiskInfo{EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
		{Id: 7, EcIndexBits: 1 << 5, DiskId: 1},
	}}
	got = excludeEcIndexStubs(topo, shards, needle.VolumeId(7), nil)
	if _, ok := got[a]; ok || len(got) != 1 {
		t.Errorf("a good index on one disk must not hide a stub on a sibling disk, got %v", got)
	}
}

func setEcIndexEntryCount(node *EcNode, vid uint32, count uint64) *EcNode {
	for _, diskInfo := range node.Info.DiskInfos {
		for _, info := range diskInfo.EcShardInfos {
			if info.Id == vid {
				info.FileCount = count
			}
		}
	}
	return node
}

func TestSelectAndReserveRebuilder_SkipsEcIndexStub(t *testing.T) {
	var log bytes.Buffer
	stubHolder := setEcIndexEntryCount(newEcNode("dc1", "rack1", "stub", 100).
		addEcVolumeAndShardsForTest(1, "c1", []erasure_coding.ShardId{0, 1, 2, 3, 4, 5}), 1, 0)
	indexed := setEcIndexEntryCount(newEcNode("dc1", "rack1", "indexed", 50).
		addEcVolumeAndShardsForTest(1, "c1", []erasure_coding.ShardId{6, 7, 8, 9}), 1, 5)
	erb := newDryRunRebuilder(&log, stubHolder, indexed)

	rebuilder, _, err := erb.selectAndReserveRebuilder("c1", needle.VolumeId(1))
	if err != nil {
		t.Fatalf("selectAndReserveRebuilder: %v", err)
	}
	if rebuilder != indexed {
		t.Errorf("a holder with an empty .ecx beside an indexed peer must not rebuild, got %s", rebuilder.Info.Id)
	}

	setEcIndexEntryCount(indexed, 1, 0)
	erb = newDryRunRebuilder(&log, stubHolder, indexed)
	if rebuilder, _, err = erb.selectAndReserveRebuilder("c1", needle.VolumeId(1)); err != nil || rebuilder != stubHolder {
		t.Errorf("with an empty .ecx on every holder the freest node still rebuilds, got %v, %v", rebuilder, err)
	}
}
