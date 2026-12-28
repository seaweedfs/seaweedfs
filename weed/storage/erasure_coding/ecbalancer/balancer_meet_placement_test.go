package ecbalancer

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// Of two servers without a shard, the one on the machine of the source is taken:
// a move there leaves the machines as they are.
func TestMeetPlacementCountsTheMachineAfterTheMove(t *testing.T) {
	topo := NewTopology()
	node := func(id, host string, free int, held ...int) *Node {
		n := addCapNode(topo, id, "dc1:rack1", free+len(held))
		n.SetHost(host)
		putShards(n, held...)
		return n
	}
	node("a1", "a", 10, 0, 1, 2)
	same := node("a2", "a", 10)
	node("b1", "b", 10, 3, 4)
	node("b2", "b", 10, 5)
	node("b3", "b", 100)

	moves := meetPlacement(capTestVk, topo.nodes, buildRacks(topo.nodes), "", 10, &super_block.ReplicaPlacement{SameRackCount: 2})
	if len(moves) != 1 || moves[0].target != same {
		t.Errorf("%d moves, want one to %s", len(moves), same.id)
	}
}
