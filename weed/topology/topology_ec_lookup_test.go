package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestLookupEcShardsIsNotChangedByALaterHeartbeat(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
	first := rack.GetOrCreateDataNode("127.0.0.1", 8080, 0, "127.0.0.1", "first", map[string]uint32{"": 10})
	second := rack.GetOrCreateDataNode("127.0.0.1", 8081, 0, "127.0.0.1", "second", map[string]uint32{"": 10})
	const vid = needle.VolumeId(7)
	shards := []*master_pb.VolumeEcShardInformationMessage{buildEcShardMessage(uint32(vid), "c", "", 0, []erasure_coding.ShardId{0})}
	topo.SyncDataNodeEcShards(shards, first)
	topo.SyncDataNodeEcShards(shards, second)

	before, found := topo.LookupEcShards(vid)
	if !found {
		t.Fatal("ec volume not found")
	}
	topo.SyncDataNodeEcShards(nil, first)

	if nodes := before.Locations[0]; len(nodes) != 2 || nodes[0] != first || nodes[1] != second {
		t.Errorf("an earlier lookup now has %v, want both nodes", nodes)
	}
	if after, _ := topo.LookupEcShards(vid); len(after.Locations[0]) != 1 || after.Locations[0][0] != second {
		t.Errorf("lookup after the heartbeat = %v, want the second node only", after.Locations[0])
	}
}
