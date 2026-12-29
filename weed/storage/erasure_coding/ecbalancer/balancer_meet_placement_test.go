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

	moves := meetPlacement(capTestVk, topo.nodes, buildRacks(topo.nodes), "", 10, 4, &super_block.ReplicaPlacement{SameRackCount: 2})
	if len(moves) != 1 || moves[0].target != same {
		t.Errorf("%d moves, want one to %s", len(moves), same.id)
	}
}

// A server over the limit whose only receivers would take another machine past
// the parity shards keeps its shards: 4/4/3/3 must not become 3/5/3/3.
func TestMeetPlacementKeepsAMachineWithinTheParityShards(t *testing.T) {
	topo := NewTopology()
	node := func(id, host string, free int, held ...int) *Node {
		n := addCapNode(topo, id, "dc1:rack1", free+len(held))
		n.SetHost(host)
		putShards(n, held...)
		return n
	}
	node("a1", "a", 0, 0, 1, 2, 3)
	node("a2", "a", 0)
	node("b1", "b", 10, 4, 5)
	node("b2", "b", 10, 6, 7)
	node("b3", "b", 100)
	node("c1", "c", 0, 8, 9, 10)
	node("d1", "d", 0, 11, 12, 13)

	racks := buildRacks(topo.nodes)
	for _, m := range meetPlacement(capTestVk, topo.nodes, racks, "", 10, 4, &super_block.ReplicaPlacement{SameRackCount: 3}) {
		t.Errorf("move of shard %d from %s to %s", m.shardID, m.source.id, m.target.id)
	}
	if got := machineVolumeCount(racks["dc1:rack1"], "b", capTestVk); got != 4 {
		t.Errorf("machine b holds %d shards, want 4", got)
	}
}

// Where only one server has room, on a machine at the shards the volume can
// lose, a server over the limit keeps its shards: 6/4/2/2 must not become 5/5/2/2.
func TestMeetPlacementMakesNoSecondMachineCritical(t *testing.T) {
	topo := NewTopology()
	node := func(id, host string, free int, held ...int) *Node {
		n := addCapNode(topo, id, "dc1:rack1", free+len(held))
		n.SetHost(host)
		putShards(n, held...)
		return n
	}
	node("a1", "a", 0, 0, 1, 2, 3)
	node("a2", "a", 0, 4, 5)
	node("b1", "b", 1, 6, 7)
	node("b2", "b", 0, 8, 9)
	node("c1", "c", 0, 10, 11)
	node("d1", "d", 0, 12, 13)

	racks := buildRacks(topo.nodes)
	for _, m := range meetPlacement(capTestVk, topo.nodes, racks, "", 10, 4, &super_block.ReplicaPlacement{SameRackCount: 3}) {
		t.Errorf("move of shard %d from %s to %s", m.shardID, m.source.id, m.target.id)
	}
}
