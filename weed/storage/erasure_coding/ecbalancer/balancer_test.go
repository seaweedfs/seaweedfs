package ecbalancer

import (
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func bits(ids ...int) erasure_coding.ShardBits {
	var b erasure_coding.ShardBits
	for _, id := range ids {
		b = b.Set(erasure_coding.ShardId(id))
	}
	return b
}

// addEmptyNode adds an EC-empty destination node with six disks and capacity.
func addEmptyNode(t *Topology, id, rackKey string) {
	n := t.AddNode(id, "dc1", rackKey, 600)
	for d := uint32(1); d <= 6; d++ {
		n.AddDisk(d, "", 100, 0)
	}
}

func ratio(d, p int) func(string) (int, int) {
	return func(string) (int, int) { return d, p }
}

func TestPickBestDiskOnNode(t *testing.T) {
	const vid = uint32(100)
	const ds = erasure_coding.DataShardsCount
	vk := volKey{collection: "c", vid: vid}

	t.Run("skips disks with no free slots", func(t *testing.T) {
		topo := NewTopology()
		n := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		n.AddDisk(1, "", 0, 0)
		n.AddDisk(2, "", 10, 0)
		if got := pickBestDiskOnNode(n, vk, "", 0, ds); got != 2 {
			t.Errorf("got disk %d, want 2", got)
		}
	})

	t.Run("spreads a volume's shards across disks", func(t *testing.T) {
		topo := NewTopology()
		n := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		n.AddDisk(1, "", 10, 1)
		n.AddDisk(2, "", 10, 0)
		n.AddShards(vid, "c", 1, bits(0))
		if got := pickBestDiskOnNode(n, vk, "", 5, ds); got != 2 {
			t.Errorf("got disk %d, want 2 (disk 1 already holds this volume)", got)
		}
	})

	t.Run("data shard avoids disk holding parity", func(t *testing.T) {
		topo := NewTopology()
		n := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		n.AddDisk(1, "", 10, 1)
		n.AddDisk(2, "", 10, 0)
		n.AddShards(vid, "c", 1, bits(ds)) // parity on disk 1
		if got := pickBestDiskOnNode(n, vk, "", 0, ds); got != 2 {
			t.Errorf("got disk %d, want 2 (anti-affinity)", got)
		}
	})

	t.Run("anti-affinity follows the supplied ratio boundary", func(t *testing.T) {
		topo := NewTopology()
		n := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		n.AddDisk(1, "", 10, 1)
		n.AddDisk(2, "", 10, 2)
		n.AddShards(vid, "c", 1, bits(7)) // parity at 6+3
		n.AddShards(vid, "c", 2, bits(2)) // data
		if got := pickBestDiskOnNode(n, vk, "", 1, 6); got != 2 {
			t.Errorf("ratio 6: got disk %d, want 2", got)
		}
		if got := pickBestDiskOnNode(n, vk, "", 1, erasure_coding.DataShardsCount); got != 1 {
			t.Errorf("boundary 10: got disk %d, want 1", got)
		}
	})

	t.Run("only matching disk type when set", func(t *testing.T) {
		topo := NewTopology()
		n := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		n.AddDisk(1, "ssd", 10, 0)
		n.AddDisk(2, "hdd", 10, 0)
		if got := pickBestDiskOnNode(n, vk, "hdd", 0, ds); got != 2 {
			t.Errorf("got disk %d, want 2 (only hdd)", got)
		}
	})
}

func TestPickBestNodeForVolume(t *testing.T) {
	const vid = uint32(100)
	vk := volKey{collection: "c", vid: vid}

	t.Run("more free slots wins the count tie", func(t *testing.T) {
		topo := NewTopology()
		thin := topo.AddNode("n1", "dc1", "dc1:r1", 5)
		thin.AddDisk(1, "", 5, 0)
		fat := topo.AddNode("n2", "dc1", "dc1:r1", 50)
		fat.AddDisk(1, "", 50, 0)
		if got := pickBestNodeForVolume([]*Node{thin, fat}, vk, nil); got != fat {
			t.Errorf("got %v, want n2 (more free slots)", got.id)
		}
	})

	t.Run("fewer live shards wins the free tie", func(t *testing.T) {
		topo := NewTopology()
		idle := topo.AddNode("n1", "dc1", "dc1:r1", 10)
		idle.AddDisk(1, "", 10, 0)
		busy := topo.AddNode("n2", "dc1", "dc1:r1", 10)
		busy.AddDisk(1, "", 10, 9)
		if got := pickBestNodeForVolume([]*Node{busy, idle}, vk, nil); got != idle {
			t.Errorf("got %v, want n1 (fewer live shards)", got.id)
		}
	})

	t.Run("volume spread beats free slots", func(t *testing.T) {
		topo := NewTopology()
		holding := topo.AddNode("n1", "dc1", "dc1:r1", 100)
		holding.AddDisk(1, "", 100, 1)
		holding.AddShards(vid, "c", 1, bits(0))
		empty := topo.AddNode("n2", "dc1", "dc1:r1", 1)
		empty.AddDisk(1, "", 1, 0)
		if got := pickBestNodeForVolume([]*Node{holding, empty}, vk, nil); got != empty {
			t.Errorf("got %v, want n2 (volume spread first)", got.id)
		}
	})
}

func TestPlanSkipsDestinationsWithoutMatchingDiskType(t *testing.T) {
	topo := NewTopology()
	src := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
	src.AddDisk(0, "ssd", 0, 14)
	src.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13))
	// Aggregate capacity alone would make the hdd-only node look like the
	// roomiest destination; none of its slots can take an ssd shard.
	wrong := topo.AddNode("node2", "dc1", "dc1:rack2", 600)
	wrong.AddDisk(1, "hdd", 600, 0)
	right := topo.AddNode("node3", "dc1", "dc1:rack3", 600)
	right.AddDisk(1, "ssd", 600, 0)

	moves := Plan(topo, Options{ImbalanceThreshold: 0.01, DiskType: "ssd", Ratio: ratio(10, 4)})
	if len(moves) == 0 {
		t.Fatal("expected moves")
	}
	for _, m := range moves {
		if m.TargetNode == wrong.id {
			t.Errorf("shard %d targeted the hdd-only node", m.ShardID)
		}
		if m.TargetNode == right.id && m.TargetDisk != 1 {
			t.Errorf("shard %d landed on disk %d, want 1", m.ShardID, m.TargetDisk)
		}
	}
}

func TestPlanSourceDiskAttribution(t *testing.T) {
	shardsByDisk := map[uint32][]int{0: {0, 1, 2}, 1: {3, 4, 5}, 2: {6, 7}, 3: {8, 9}, 4: {10, 11}, 5: {12, 13}}
	shardToDisk := map[int]uint32{}
	for d, ss := range shardsByDisk {
		for _, s := range ss {
			shardToDisk[s] = d
		}
	}
	topo := NewTopology()
	src := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
	for d, ss := range shardsByDisk {
		src.AddDisk(d, "", 0, len(ss))
		src.AddShards(100, "col1", d, bits(ss...))
	}
	addEmptyNode(topo, "node2", "dc1:rack2")

	moves := Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(10, 4)})
	if len(moves) == 0 {
		t.Fatal("expected moves")
	}
	for _, m := range moves {
		if m.Phase != "cross_rack" {
			continue
		}
		if want := shardToDisk[m.ShardID]; m.SourceDisk != want {
			t.Errorf("shard %d: source disk %d, want %d", m.ShardID, m.SourceDisk, want)
		}
	}
}

func TestPlanSpreadsAcrossDestinationDisks(t *testing.T) {
	topo := NewTopology()
	src := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
	src.AddDisk(0, "", 0, 14)
	src.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13))
	addEmptyNode(topo, "node2", "dc1:rack2")

	moves := Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(10, 4)})
	distinct := map[uint32]bool{}
	crossRack := 0
	for _, m := range moves {
		if m.Phase == "cross_rack" {
			crossRack++
			distinct[m.TargetDisk] = true
		}
	}
	if crossRack != 7 {
		t.Fatalf("got %d cross-rack moves, want 7", crossRack)
	}
	if len(distinct) != 6 {
		t.Errorf("cross-rack moves used %d distinct disks, want 6: %v", len(distinct), distinct)
	}
}

func TestPlanCrossRackParityAntiAffinity(t *testing.T) {
	topo := NewTopology()
	src := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
	src.AddDisk(0, "", 0, 3)
	src.AddShards(100, "col1", 0, bits(0, 1, 2)) // 1 data + 2 parity at ratio 1+2
	addEmptyNode(topo, "node2", "dc1:rack2")
	addEmptyNode(topo, "node3", "dc1:rack3")

	moves := Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(1, 2)})
	if len(moves) == 0 {
		t.Fatal("expected parity moves across racks")
	}
	for _, m := range moves {
		if m.ShardID < 1 {
			t.Errorf("data shard %d moved; it fits in rack1", m.ShardID)
		}
		if m.TargetNode == "node1" {
			t.Errorf("parity shard %d moved onto data-bearing node1", m.ShardID)
		}
	}
}

func TestWithinRackParityAntiAffinity(t *testing.T) {
	// Test the within-rack phase in isolation (the global phase, which balances
	// total load, would otherwise also act on this single rack).
	topo := NewTopology()
	src := topo.AddNode("node1", "dc1", "dc1:rack1", 600)
	src.AddDisk(0, "", 600, 3)
	src.AddShards(100, "col1", 0, bits(0, 1, 2))
	addEmptyNode(topo, "node2", "dc1:rack1")
	addEmptyNode(topo, "node3", "dc1:rack1")

	racks := buildRacks(topo.nodes)
	moves := detectWithinRackImbalance(volKey{collection: "col1", vid: 100}, topo.nodes, racks, "", 0.01, 1, 2, nil)
	if len(moves) == 0 {
		t.Fatal("expected parity moves within rack")
	}
	for _, m := range moves {
		if m.shardID < 1 {
			t.Errorf("data shard %d moved; it fits on node1", m.shardID)
		}
		if m.target.id == "node1" {
			t.Errorf("parity shard %d moved onto data-bearing node1", m.shardID)
		}
	}
}

func TestPlanReplicaPlacementCapsPerRack(t *testing.T) {
	build := func() *Topology {
		topo := NewTopology()
		src := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
		src.AddDisk(0, "", 0, 6)
		src.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5)) // all data at ratio 6+0
		addEmptyNode(topo, "node2", "dc1:rack2")
		addEmptyNode(topo, "node3", "dc1:rack3")
		return topo
	}

	countCross := func(moves []Move) int {
		n := 0
		for _, m := range moves {
			if m.Phase == "cross_rack" {
				n++
			}
		}
		return n
	}

	if got := countCross(Plan(build(), Options{ImbalanceThreshold: 0.01, Ratio: ratio(6, 0)})); got != 4 {
		t.Fatalf("without replica placement: %d cross-rack moves, want 4", got)
	}
	rp := &super_block.ReplicaPlacement{DiffRackCount: 1}
	if got := countCross(Plan(build(), Options{ImbalanceThreshold: 0.01, ReplicaPlacement: rp, Ratio: ratio(6, 0)})); got != 2 {
		t.Errorf("with DiffRackCount=1: %d cross-rack moves, want 2", got)
	}
}

func TestPlanDedup(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 5)
	n1.AddDisk(0, "", 5, 2)
	n1.AddShards(100, "col1", 0, bits(0, 1))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack2", 10)
	n2.AddDisk(0, "", 10, 1)
	n2.AddShards(100, "col1", 0, bits(0)) // shard 0 duplicated on node2

	var dedup []Move
	for _, m := range Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(10, 4)}) {
		if m.Phase == "dedup" {
			dedup = append(dedup, m)
		}
	}
	if len(dedup) != 1 {
		t.Fatalf("got %d dedup moves, want 1", len(dedup))
	}
	if dedup[0].ShardID != 0 || dedup[0].SourceNode != "node1" || dedup[0].TargetNode != "node1" {
		t.Errorf("dedup move = %+v, want shard 0 deleted on node1 (fewer free slots)", dedup[0])
	}
}

func TestCeilDivide(t *testing.T) {
	for _, tc := range []struct{ a, b, want int }{{14, 3, 5}, {10, 3, 4}, {0, 5, 0}, {5, 0, 0}} {
		if got := ceilDivide(tc.a, tc.b); got != tc.want {
			t.Errorf("ceilDivide(%d,%d)=%d want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

func allBits(n int) erasure_coding.ShardBits {
	var b erasure_coding.ShardBits
	for i := 0; i < n; i++ {
		b = b.Set(erasure_coding.ShardId(i))
	}
	return b
}

// TestPlanConvergesToBalancedLoadOverRounds starts skewed -- machine 10.0.0.1 holds
// 4 shards of every volume, the others 2 -- and runs repeated worker-style balance
// passes (capped moves per pass). It must converge to an even per-machine shard load.
func TestPlanConvergesToBalancedLoadOverRounds(t *testing.T) {
	topo := NewTopology()
	hosts := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3", "10.0.0.4", "10.0.0.5", "10.0.0.6"}
	for _, h := range hosts {
		for _, p := range []string{":8080", ":8081"} {
			n := topo.AddNode(h+p, "dc1", "dc1:rack1", 4000)
			n.SetHost(h)
			n.AddDisk(0, "", 4000, 0)
		}
	}
	add := func(id string, vid uint32, ids ...int) {
		n := topo.nodes[id]
		n.AddShards(vid, "c1", 0, bits(ids...))
		n.disks[0].shardCount += len(ids)
		n.disks[0].freeSlots -= len(ids)
		n.freeSlots -= len(ids)
	}
	const volumes = 60
	for v := 0; v < volumes; v++ {
		vid := uint32(v)
		add("10.0.0.1:8080", vid, 0, 1) // machine 10.0.0.1 gets 4 shards/volume
		add("10.0.0.1:8081", vid, 2, 3)
		add("10.0.0.2:8080", vid, 4)
		add("10.0.0.2:8081", vid, 5)
		add("10.0.0.3:8080", vid, 6)
		add("10.0.0.3:8081", vid, 7)
		add("10.0.0.4:8080", vid, 8)
		add("10.0.0.4:8081", vid, 9)
		add("10.0.0.5:8080", vid, 10)
		add("10.0.0.5:8081", vid, 11)
		add("10.0.0.6:8080", vid, 12)
		add("10.0.0.6:8081", vid, 13)
	}

	perMachine := func() map[string]int {
		m := map[string]int{}
		for _, h := range hosts {
			m[h] = 0 // seed every host so a fully drained one still counts
		}
		for _, n := range topo.nodes {
			for _, info := range n.shards {
				m[n.host] += info.shardBits.Count()
			}
		}
		return m
	}
	opts := Options{Ratio: ratio(10, 4), GlobalUtilizationBased: true, GlobalMaxMovesPerRack: 8}

	rounds, converged := 0, false
	for ; rounds < 200; rounds++ {
		if len(Plan(topo, opts)) == 0 {
			converged = true
			break
		}
	}
	if !converged {
		t.Fatalf("balance did not converge within %d rounds", rounds)
	}

	pm := perMachine()
	min, max := 1<<30, 0
	for _, c := range pm {
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}
	t.Logf("converged after %d rounds: %v", rounds, pm)
	if rounds < 2 {
		t.Errorf("expected convergence to take multiple rounds (capped moves), took %d", rounds)
	}
	if float64(max) > 1.1*float64(min) {
		t.Errorf("did not converge to balanced load: min=%d max=%d %v", min, max, pm)
	}
}

func TestGlobalImbalanceMovesFromFullToEmpty(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 5)
	n1.AddShards(100, "col1", 0, allBits(14))
	n1.AddShards(200, "col1", 0, allBits(6))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack1", 30)
	n2.AddShards(300, "col1", 0, allBits(2))

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, nil, nil, nil, 0, true)
	if len(moves) == 0 {
		t.Fatal("expected global balance moves")
	}
	for _, m := range moves {
		if m.phase != "global" || m.source.id != "node1" || m.target.id != "node2" {
			t.Errorf("move = %+v, want global node1->node2", m)
		}
	}
}

// TestGlobalImbalanceHeterogeneousCapacity: node1 holds more shards but is less
// utilized (high capacity); moves must drain the more-utilized node2.
func TestGlobalImbalanceHeterogeneousCapacity(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 90)
	n1.AddShards(100, "col1", 0, allBits(10))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack1", 2)
	n2.AddShards(200, "col1", 0, allBits(3))

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, nil, nil, nil, 0, true)
	if len(moves) == 0 {
		t.Fatal("expected moves from high-util node2 to low-util node1")
	}
	seen := map[[2]int]bool{}
	for _, m := range moves {
		if m.source.id != "node2" || m.target.id != "node1" {
			t.Errorf("move = %+v, want node2->node1", m)
		}
		key := [2]int{int(m.volumeID), m.shardID}
		if seen[key] {
			t.Errorf("duplicate move for volume %d shard %d", m.volumeID, m.shardID)
		}
		seen[key] = true
	}
}

func TestGlobalImbalanceSkipsFullNodes(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 10)
	n1.AddShards(100, "col1", 0, allBits(14))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack1", 0) // full, cannot receive
	n2.AddShards(200, "col1", 0, allBits(2))

	if moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, nil, nil, nil, 0, true); len(moves) != 0 {
		t.Fatalf("expected 0 moves (node2 full), got %d", len(moves))
	}
}

// TestPlanBalancesSkewedDataParityWithEvenTotals guards the per-type gate: two
// racks hold equal shard totals (7 each) but the data shards are skewed (7 vs 3).
// A total-count gate would skip balancing; the per-type gate must still act.
func TestPlanBalancesSkewedDataParityWithEvenTotals(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 100)
	n1.AddDisk(0, "", 100, 7)
	n1.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6)) // 7 data shards
	n2 := topo.AddNode("node2", "dc1", "dc1:rack2", 100)
	n2.AddDisk(0, "", 100, 7)
	n2.AddShards(100, "col1", 0, bits(7, 8, 9, 10, 11, 12, 13)) // 3 data + 4 parity

	moves := Plan(topo, Options{ImbalanceThreshold: 0, Ratio: ratio(10, 4)})

	crossRack, dataMoved := 0, 0
	for _, m := range moves {
		if m.Phase == "cross_rack" {
			crossRack++
			if m.ShardID < 10 {
				dataMoved++
			}
		}
	}
	if crossRack == 0 {
		t.Fatal("even totals masked a data/parity skew: no cross-rack moves produced")
	}
	if dataMoved == 0 {
		t.Error("expected skewed data shards to rebalance across racks")
	}
}

// TestPlanVolumeRatioOverridesCollection verifies the per-volume ratio (reported on
// the heartbeat, surfaced via Options.VolumeRatio) takes precedence over the
// collection ratio, so a mixed-ratio collection is classified and spread by each
// volume's own data/parity split. The same 14-shard volume is planned three ways:
// the per-volume 7+7 override must reproduce the 7+7-collection plan and differ from
// the 10+4-collection plan. A VolumeRatio that returns 0 defers to the collection
// ratio (the always-0 OSS case), so existing collection-keyed behavior is preserved.
func TestPlanVolumeRatioOverridesCollection(t *testing.T) {
	build := func() *Topology {
		topo := NewTopology()
		n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 100)
		n1.AddDisk(0, "", 100, 7)
		n1.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6))
		n2 := topo.AddNode("node2", "dc1", "dc1:rack2", 100)
		n2.AddDisk(0, "", 100, 7)
		n2.AddShards(100, "col1", 0, bits(7, 8, 9, 10, 11, 12, 13))
		return topo
	}
	crossRack := func(moves []Move) int {
		n := 0
		for _, m := range moves {
			if m.Phase == "cross_rack" {
				n++
			}
		}
		return n
	}

	collection104 := crossRack(Plan(build(), Options{ImbalanceThreshold: 0, Ratio: ratio(10, 4)}))
	collection77 := crossRack(Plan(build(), Options{ImbalanceThreshold: 0, Ratio: ratio(7, 7)}))
	if collection104 == collection77 {
		t.Fatalf("test setup: 10+4 and 7+7 collection plans must differ, both gave %d cross-rack moves", collection104)
	}

	// Collection ratio stays 10+4, but vol100 reports 7+7 per-volume; the planner
	// must classify/spread vol100 as 7+7 and match the 7+7-collection plan.
	perVolume := crossRack(Plan(build(), Options{
		ImbalanceThreshold: 0,
		Ratio:              ratio(10, 4),
		VolumeRatio: func(collection string, vid uint32) (int, int) {
			if collection == "col1" && vid == 100 {
				return 7, 7
			}
			return 0, 0
		},
	}))
	if perVolume != collection77 {
		t.Errorf("per-volume 7+7 override gave %d cross-rack moves, want %d (the 7+7-collection plan)", perVolume, collection77)
	}
	if perVolume == collection104 {
		t.Errorf("per-volume override had no effect: %d cross-rack moves, same as the 10+4 collection plan", perVolume)
	}
}

// TestGlobalPrefersVolumeAbsentFromDestination guards the global phase's
// volume-diversity preference: when draining a node, move a shard of a volume the
// destination does not hold at all before piling a second shard of an
// already-present volume onto it. node1 (full) holds vol100 and vol200; node2
// (empty) holds only vol100, so the first global move should be a vol200 shard.
func TestGlobalPrefersVolumeAbsentFromDestination(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 0)
	n1.AddShards(100, "col1", 0, bits(0, 1))
	n1.AddShards(200, "col1", 0, bits(0, 1))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack1", 3)
	n2.AddShards(100, "col1", 0, bits(2))

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, nil, nil, nil, 0, true)
	if len(moves) == 0 {
		t.Fatal("expected a global move from the full node")
	}
	if moves[0].volumeID != 200 {
		t.Errorf("first global move is volume %d, want 200 (the volume absent from node2)", moves[0].volumeID)
	}
	for _, m := range moves {
		if m.source.id != "node1" || m.target.id != "node2" {
			t.Errorf("move %+v, want node1->node2", m)
		}
	}
}

// TestPlanKeepsCollectionsWithSameVolumeIdDistinct guards EC identity: a numeric
// volume id reused across collections must not be merged. (A,5) on node1 and
// (B,5) on node2 are different volumes, so neither dedup nor any move should
// treat them as copies of one another.
func TestPlanKeepsCollectionsWithSameVolumeIdDistinct(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 100)
	n1.AddDisk(0, "", 100, 1)
	n1.AddShards(5, "A", 0, bits(0))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack2", 100)
	n2.AddDisk(0, "", 100, 1)
	n2.AddShards(5, "B", 0, bits(0))

	for _, m := range Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(10, 4)}) {
		if m.Phase == "dedup" {
			t.Errorf("dedup %+v: (A,5) and (B,5) are different volumes and must not be deduped", m)
		}
	}
}

// TestDedupFreesCapacityForLaterPhases checks that capacity opened by deleting a
// duplicate is usable by a later phase in the same Plan. node2 is full (0 free)
// but holds a duplicate of node1's shard 0; node1 is roomier, so dedup deletes
// node2's copy, freeing a slot. The within-rack phase must then be able to move a
// shard onto node2.
func TestDedupFreesCapacityForLaterPhases(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("node1", "dc1", "dc1:rack1", 5)
	n1.AddDisk(0, "", 5, 7)
	n1.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6))
	n2 := topo.AddNode("node2", "dc1", "dc1:rack1", 0) // full
	n2.AddDisk(0, "", 0, 1)
	n2.AddShards(100, "col1", 0, bits(0)) // duplicate of node1's shard 0

	moves := Plan(topo, Options{ImbalanceThreshold: 0.01, Ratio: ratio(10, 4)})

	dedup := false
	toNode2 := 0
	for _, m := range moves {
		if m.Phase == "dedup" {
			dedup = true
			continue
		}
		if m.TargetNode == "node2" {
			toNode2++
		}
	}
	if !dedup {
		t.Fatal("expected a dedup move for the duplicated shard 0")
	}
	if toNode2 == 0 {
		t.Error("slot freed by dedup on node2 was not usable by a later phase")
	}
}

// TestWithinRackSpreadsAcrossMachines: a 10+4 volume's 14 shards all sit on boxA
// (two of its servers), with three other machines free. Four machines is enough for
// the spread to stay within parity, so the within-rack phase must move shards out
// until no machine holds more than ceil(14/4)=4, even though they looked spread
// across boxA's two nodes.
func TestWithinRackSpreadsAcrossMachines(t *testing.T) {
	topo := NewTopology()
	mk := func(id, host string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.SetHost(host)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	a1 := mk("a1", "boxA")
	a2 := mk("a2", "boxA")
	mk("b1", "boxB")
	mk("c1", "boxC")
	mk("d1", "boxD")
	a1.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5, 6))     // 7 shards on boxA
	a2.AddShards(100, "col1", 0, bits(7, 8, 9, 10, 11, 12, 13)) // 7 shards on boxA (all 14)

	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 10, 4, nil)

	perHost := map[string]int{}
	for _, n := range topo.nodes {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			perHost[n.host] += info.shardBits.Count()
		}
	}
	if len(perHost) < 3 {
		t.Fatalf("shards not spread across machines: %v", perHost)
	}
	for h, c := range perHost {
		if c > 4 {
			t.Errorf("machine %s holds %d shards, want <=4 (ceil(14/4), within parity)", h, c)
		}
	}
}

// TestWithinRackMachineSpreadBalancesCombinedOccupancy: a 5+5 volume on two machines
// where each shard type is already within its own per-type cap (boxA 3 data + 3
// parity = 6, boxB 2 data + 2 parity = 4). Spreading data and parity independently
// would leave boxA at 6, past parity; balancing the combined count must move one
// shard to reach 5/5 so a machine loss stays recoverable.
func TestWithinRackMachineSpreadBalancesCombinedOccupancy(t *testing.T) {
	topo := NewTopology()
	mk := func(id, host string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.SetHost(host)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	a1 := mk("a1", "boxA")
	a2 := mk("a2", "boxA") // two nodes on boxA -> numMachines(2) < numNodes(3)
	b1 := mk("b1", "boxB")
	a1.AddShards(100, "col1", 0, bits(0, 1, 2))    // 3 data
	a2.AddShards(100, "col1", 0, bits(5, 6, 7))    // 3 parity (ids >= 5)
	b1.AddShards(100, "col1", 0, bits(3, 4, 8, 9)) // 2 data + 2 parity

	// dataShards=5, parityShards=5: feasibility ceil(10/2)=5 <= 5, so machine spread runs.
	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 5, 5, nil)

	perHost := map[string]int{}
	for _, n := range topo.nodes {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			perHost[n.host] += info.shardBits.Count()
		}
	}
	if perHost["boxA"] > 5 {
		t.Errorf("boxA holds %d shards, want <=5 (parity); data and parity spread independently", perHost["boxA"])
	}
}

// TestWithinRackMachineSpreadActsOnExactlyHalfSkew: a 5/4/3 machine layout for a 10+4
// volume is only 50% skewed ((5-3)/4 = 0.5), which a 0.5 relative-imbalance threshold
// would skip -- but the 5-shard machine is already past parity. The spread must act
// regardless (the even cap, not a skew threshold, is the bound) and bring every
// machine to <=ceil(12/3)=4.
func TestWithinRackMachineSpreadActsOnExactlyHalfSkew(t *testing.T) {
	topo := NewTopology()
	mk := func(id, host string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.SetHost(host)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	a1 := mk("a1", "boxA")
	a2 := mk("a2", "boxA")
	b1 := mk("b1", "boxB")
	b2 := mk("b2", "boxB")
	c1 := mk("c1", "boxC")
	c2 := mk("c2", "boxC")
	a1.AddShards(100, "col1", 0, bits(0, 1, 2))
	a2.AddShards(100, "col1", 0, bits(3, 4)) // boxA = 5
	b1.AddShards(100, "col1", 0, bits(5, 6))
	b2.AddShards(100, "col1", 0, bits(7, 8)) // boxB = 4
	c1.AddShards(100, "col1", 0, bits(9, 10))
	c2.AddShards(100, "col1", 0, bits(11)) // boxC = 3

	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 10, 4, nil)

	perHost := map[string]int{}
	for _, n := range topo.nodes {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			perHost[n.host] += info.shardBits.Count()
		}
	}
	for h, c := range perHost {
		if c > 4 {
			t.Errorf("machine %s holds %d shards, want <=4 (ceil(12/3)); a 50%% skew was skipped", h, c)
		}
	}
}

// TestWithinRackSpreadUsesRackLocalShardCount: a rack holds only 7 shards of a 10+4
// volume (cross-rack spreading moved the rest to other racks). Two machines can hold
// those 7 within parity (ceil(7/2)=4), so machine spread must apply -- gating on the
// full 14-shard total would wrongly fall back to node spread and pile 6 onto boxA's
// two nodes, exceeding parity.
func TestWithinRackSpreadUsesRackLocalShardCount(t *testing.T) {
	topo := NewTopology()
	mk := func(id, host string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.SetHost(host)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	a1 := mk("a1", "boxA")
	a2 := mk("a2", "boxA")
	mk("b1", "boxB")
	a1.AddShards(100, "col1", 0, bits(0, 1, 2, 3))
	a2.AddShards(100, "col1", 0, bits(4, 5, 6)) // boxA holds all 7 of this rack's shards

	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 10, 4, nil)

	perHost := map[string]int{}
	for _, n := range topo.nodes {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			perHost[n.host] += info.shardBits.Count()
		}
	}
	if perHost["boxA"] > 4 {
		t.Errorf("boxA holds %d shards, want <=4 (parity); rack-local feasibility not used", perHost["boxA"])
	}
	if perHost["boxB"] == 0 {
		t.Error("no shards moved to boxB; machine spread did not apply")
	}
}

// TestWithinRackNodeFallbackHonorsThreshold: one server per host with a 6/4 data
// split is the cosmetic node fallback (a 2-node rack can't be machine-fault-tolerant
// for a 10+4 volume). At 40% skew it's below the 0.5 threshold, so it must be left to
// the global utilization phase rather than churned -- a count move here can worsen
// utilization on unequal-capacity nodes.
func TestWithinRackNodeFallbackHonorsThreshold(t *testing.T) {
	topo := NewTopology()
	mk := func(id string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	n1 := mk("n1") // distinct hosts (default host = id) -> node fallback
	n2 := mk("n2")
	n1.AddShards(100, "col1", 0, bits(0, 1, 2, 3, 4, 5)) // 6 data
	n2.AddShards(100, "col1", 0, bits(6, 7, 8, 9))       // 4 data

	moves := detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0.5, 10, 4, nil)
	if len(moves) != 0 {
		t.Errorf("node fallback moved %d shards on a 40%%-skewed 6/4 layout at threshold 0.5; want 0", len(moves))
	}
}

// TestWithinRackSpreadDefaultsToNodes: with no SetHost each node is its own
// machine, so the within-rack phase still spreads a volume off an overloaded node
// exactly as before (machine grouping reduces to node grouping).
func TestWithinRackSpreadDefaultsToNodes(t *testing.T) {
	topo := NewTopology()
	mk := func(id string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	n1 := mk("n1")
	mk("n2")
	mk("n3")
	n1.AddShards(100, "col1", 0, allBits(14)) // all 14 piled on one node

	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 10, 4, nil)

	perNode := map[string]int{}
	for id, n := range topo.nodes {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			perNode[id] = info.shardBits.Count()
		}
	}
	if perNode["n1"] == 14 {
		t.Fatal("no within-rack spread happened with one server per host")
	}
	if len(perNode) < 3 {
		t.Errorf("shards not spread across all three nodes: %v", perNode)
	}
	// Per-type even caps: ceil(10/3) data + ceil(4/3) parity = 4+2 per node.
	for id, c := range perNode {
		if c > 6 {
			t.Errorf("node %s holds %d shards, want <=6 (dataCap+parityCap)", id, c)
		}
	}
}

// TestGlobalDoesNotConcentrateVolumeAcrossMachines: when the volume's machine spread
// is achievable (here 2 machines, a 2+2 volume, one machine can hold <= parity), a
// load move must not raise a machine's shard count of the volume past the source's.
// boxA's only volume is also on boxB, so pass 0 finds nothing and the sole pass-1
// option is the cross-machine boxA->boxB move, which must be rejected (boxB already
// holds as many shards as boxA). Same-machine node rebalancing would still be fine.
func TestGlobalDoesNotConcentrateVolumeAcrossMachines(t *testing.T) {
	topo := NewTopology()
	a1 := topo.AddNode("a1", "dc1", "dc1:rack1", 0) // full -> high util, the max node
	a1.SetHost("boxA")
	a1.AddShards(100, "col1", 0, bits(0, 1))
	b1 := topo.AddNode("b1", "dc1", "dc1:rack1", 0) // full -> cannot receive
	b1.SetHost("boxB")
	b1.AddShards(100, "col1", 0, bits(2, 3))
	b2 := topo.AddNode("b2", "dc1", "dc1:rack1", 10) // empty -> low util, the min node
	b2.SetHost("boxB")

	data := map[volKey]int{{collection: "col1", vid: 100}: 2}
	parity := map[volKey]int{{collection: "col1", vid: 100}: 2}
	for _, m := range detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, data, parity, nil, 0, true) {
		if m.source.host != m.target.host {
			t.Errorf("cross-machine global move %d.%d from %s to %s concentrates the volume on a machine",
				m.volumeID, m.shardID, m.source.host, m.target.host)
		}
	}
}

// TestWithinRackMachineSkipsCappedMachine: a machine whose only node is already at
// the per-node SameRackCount cap is not a viable target, and the within-rack spread
// must move shards to the next machine that is, rather than picking the capped one
// and skipping the move. Four machines (boxA has two nodes) make the spread active;
// boxB's node holds two parity shards (== SameRackCount), so boxA's over-concentrated
// data shards must land on the viable boxC/boxD.
func TestWithinRackMachineSkipsCappedMachine(t *testing.T) {
	rp, _ := super_block.NewReplicaPlacementFromString("002") // SameRackCount=2
	topo := NewTopology()
	mk := func(id, host string) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", 100)
		n.SetHost(host)
		n.AddDisk(0, "", 100, 0)
		return n
	}
	a1 := mk("a1", "boxA")
	mk("a2", "boxA") // boxA's second node makes numMachines(4) < numNodes(5)
	b1 := mk("b1", "boxB")
	c1 := mk("c1", "boxC")
	d1 := mk("d1", "boxD")
	a1.AddShards(100, "col1", 0, bits(0, 1, 2, 3)) // 4 data shards, over-concentrated on boxA
	b1.AddShards(100, "col1", 0, bits(10, 11))     // 2 parity -> b1 at SameRackCount cap

	detectWithinRackImbalance(volKey{"col1", 100}, topo.nodes, buildRacks(topo.nodes), "", 0, 10, 4, rp)

	moved := 0
	for _, n := range []*Node{c1, d1} {
		if info, ok := n.shards[volKey{"col1", 100}]; ok {
			moved += info.shardBits.Count()
		}
	}
	if moved == 0 {
		t.Error("data shards were not moved to the viable machines boxC/boxD; the capped boxB blocked the move")
	}
}

// TestGlobalPrefersVolumeAbsentFromDestinationMachine: the global load phase must
// judge "volume already present" at the machine level. boxB's sibling node holds
// vol100, so draining boxA onto boxB's empty node should move a vol200 shard first
// (vol200 is absent from boxB) rather than piling a second vol100 copy onto boxB.
func TestGlobalPrefersVolumeAbsentFromDestinationMachine(t *testing.T) {
	topo := NewTopology()
	n1 := topo.AddNode("n1", "dc1", "dc1:rack1", 0)
	n1.SetHost("boxA")
	n1.AddShards(100, "col1", 0, bits(0, 1, 2, 3))
	n1.AddShards(200, "col1", 0, bits(0, 1, 2, 3))
	n2 := topo.AddNode("n2", "dc1", "dc1:rack1", 5)
	n2.SetHost("boxB")
	n2.AddShards(100, "col1", 0, bits(4)) // vol100 already on boxB (sibling node)
	n3 := topo.AddNode("n3", "dc1", "dc1:rack1", 5)
	n3.SetHost("boxB") // empty destination node, but its machine holds vol100

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.01, nil, nil, nil, 0, true)
	if len(moves) == 0 {
		t.Fatal("expected a global move from the full node")
	}
	if moves[0].volumeID != 200 {
		t.Errorf("first global move is volume %d, want 200 (vol100 already on the destination machine)", moves[0].volumeID)
	}
}

// TestNoReceiveNodeNeverTargeted: a node that refused a copy ("no space left")
// must not be picked as a destination no matter how many free slots it reports,
// but it still sheds its own over-cap shards as a source.
func TestNoReceiveNodeNeverTargeted(t *testing.T) {
	const vid = uint32(1)
	topo := NewTopology()
	src := topo.AddNode("n1", "dc1", "dc1:r1", 50)
	src.AddShards(vid, "c", 0, bits(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))
	full := topo.AddNode("n2", "dc1", "dc1:r1", 50)
	full.AddShards(vid, "c", 0, bits(10, 11, 12, 13)) // all parity, over the 2/node cap
	full.SetNoReceive()
	topo.AddNode("n3", "dc1", "dc1:r1", 50)

	moves := Plan(topo, Options{Ratio: ratio(10, 4)})
	if len(moves) == 0 {
		t.Fatal("expected moves off the over-cap nodes")
	}
	shed := false
	for _, m := range moves {
		if m.TargetNode == "n2" {
			t.Fatalf("move targets the refusing node: %+v", m)
		}
		if m.SourceNode == "n2" {
			shed = true
		}
	}
	if !shed {
		t.Error("the refusing node should still shed its over-cap shards as a source")
	}
}

// TestNoReceiveDiskLeavesSiblingsEligible: an explicit-disk refusal marks only
// that disk, not the node — the planner may still target the node's other
// disks, but never the refused one.
func TestNoReceiveDiskLeavesSiblingsEligible(t *testing.T) {
	const vid = uint32(1)
	topo := NewTopology()
	src := topo.AddNode("n1", "dc1", "dc1:r1", 50)
	src.AddShards(vid, "c", 0, bits(0, 1, 2, 3, 4, 5, 6, 7, 8, 9))
	n2 := topo.AddNode("n2", "dc1", "dc1:r1", 50)
	// The refused disk scores better (empty); without the noReceive check the
	// picker would choose it again.
	n2.AddDisk(1, "hdd", 50, 0)
	n2.AddDisk(2, "hdd", 50, 50)
	n2.AddShards(vid, "c", 2, bits(10, 11, 12, 13))
	n2.SetDiskNoReceive(1)
	topo.AddNode("n3", "dc1", "dc1:r1", 50)

	moves := Plan(topo, Options{Ratio: ratio(10, 4)})
	targeted := false
	for _, m := range moves {
		if m.TargetNode != "n2" {
			continue
		}
		targeted = true
		if m.TargetDisk == 1 {
			t.Fatalf("move targets the refused disk: %+v", m)
		}
	}
	if !targeted {
		t.Fatal("a node with one refused disk should still receive on its other disks")
	}
}

// TestGlobalDrainsToSameMachineWhenOtherMachinesAreBlocked: hosts run one server
// per disk, and every volume has one shard on each machine, all on the first
// server. The emptiest server is on another machine, where any shard would
// concentrate its volume, so the fullest server must drain onto its own
// machine's empty server instead of the phase giving up for the whole rack.
func TestGlobalDrainsToSameMachineWhenOtherMachinesAreBlocked(t *testing.T) {
	topo := NewTopology()
	mk := func(id, host string, free int) *Node {
		n := topo.AddNode(id, "dc1", "dc1:rack1", free)
		n.SetHost(host)
		return n
	}
	a1, b1, c1 := mk("a1", "boxA", 2), mk("b1", "boxB", 4), mk("c1", "boxC", 4)
	a2, c2 := mk("a2", "boxA", 40), mk("c2", "boxC", 40)
	mk("b2", "boxB", 40) // the emptiest server, on another machine than a1
	a2.AddShards(99, "col1", 0, bits(0))
	c2.AddShards(99, "col1", 0, bits(1))
	data, parity := map[volKey]int{{"col1", 99}: 2}, map[volKey]int{{"col1", 99}: 1}
	for vid := uint32(1); vid <= 6; vid++ {
		a1.AddShards(vid, "col1", 0, bits(0))
		b1.AddShards(vid, "col1", 0, bits(1))
		c1.AddShards(vid, "col1", 0, bits(2))
		data[volKey{"col1", vid}], parity[volKey{"col1", vid}] = 2, 1
	}

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.2, data, parity, nil, 10, true)
	if len(moves) == 0 {
		t.Fatal("no global moves: the fullest server never drained")
	}
	if moves[0].source != a1 || moves[0].target != a2 {
		t.Errorf("first move %s -> %s, want a1 -> a2", moves[0].source.id, moves[0].target.id)
	}
	held := map[string]map[uint32]int{}
	for _, m := range moves {
		if m.source.host != m.target.host {
			t.Errorf("cross-machine move %d.%d %s -> %s concentrates the volume", m.volumeID, m.shardID, m.source.id, m.target.id)
		}
		if held[m.target.id] == nil {
			held[m.target.id] = map[uint32]int{}
		}
		if held[m.target.id][m.volumeID]++; held[m.target.id][m.volumeID] > 1 {
			t.Errorf("%s received two shards of volume %d", m.target.id, m.volumeID)
		}
	}
}

// TestGlobalTriesTargetsByFullnessAfterTheMove: a one-slot server is the
// emptiest but would be full after one shard, which must not stop the search
// before a larger server that can take the shard.
func TestGlobalTriesTargetsByFullnessAfterTheMove(t *testing.T) {
	topo := NewTopology()
	src := topo.AddNode("src", "dc1", "dc1:rack1", 2)
	topo.AddNode("tiny", "dc1", "dc1:rack1", 1)
	big := topo.AddNode("big", "dc1", "dc1:rack1", 9)
	data, parity := map[volKey]int{}, map[volKey]int{}
	for vid := uint32(1); vid <= 9; vid++ {
		n := src
		if vid == 9 {
			n = big
		}
		n.AddShards(vid, "col1", 0, bits(0))
		data[volKey{"col1", vid}], parity[volKey{"col1", vid}] = 2, 1
	}

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.2, data, parity, nil, 10, true)
	if len(moves) == 0 {
		t.Fatal("no global moves: the one-slot server stopped the search")
	}
	for _, m := range moves {
		if m.source != src || m.target != big {
			t.Errorf("move %d.%d %s -> %s, want src -> big", m.volumeID, m.shardID, m.source.id, m.target.id)
		}
	}
}

// TestPlanGlobalPhaseKeepsARequestedLimit: draining a nearly full node must not
// take another past the requested SameRackCount. Where the limit cannot be met,
// the surplus is still spread.
func TestPlanGlobalPhaseKeepsARequestedLimit(t *testing.T) {
	cases := []struct {
		name         string
		limit        int
		nodesPerHost int
		held         [][]int // the shards of each node at the start
		free         []int
		maxPerNode   int
	}{
		{name: "002, two servers per host", limit: 2, nodesPerHost: 2, maxPerNode: 2,
			held: [][]int{{0, 1}, {2, 10}, {3, 11}, {4}, {5, 12}, {6}, {7, 13}, {8, 9}},
			free: []int{1, 100, 1000, 100, 100, 100, 100, 100}},
		{name: "005, three servers", limit: 5, nodesPerHost: 1, maxPerNode: 5,
			held: [][]int{{0, 1, 2, 10, 11}, {3, 4, 5, 12, 13}, {6, 7, 8, 9}},
			free: []int{1, 1000, 100}},
		{name: "002 on 4 servers cannot be met", limit: 2, nodesPerHost: 1, maxPerNode: 4,
			held: [][]int{{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}, nil, nil, nil},
			free: []int{86, 100, 100, 100}}, // every node has 100 slots
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			topo := NewTopology()
			var nodes []*Node
			for i, held := range tc.held {
				n := addCapNode(topo, fmt.Sprintf("n%d", i), "dc1:rack1", tc.free[i]+len(held))
				n.SetHost(fmt.Sprintf("h%d", i/tc.nodesPerHost))
				putShards(n, held...)
				nodes = append(nodes, n)
			}

			opts := Options{ReplicaPlacement: &super_block.ReplicaPlacement{SameRackCount: tc.limit}, Ratio: ratio(10, 4), GlobalUtilizationBased: true}
			Plan(topo, opts)

			sum := 0
			for _, n := range nodes {
				count := volumeShardCount(n, capTestVk)
				sum += count
				if count > tc.maxPerNode {
					t.Errorf("node %s holds %d shards, want at most %d", n.id, count, tc.maxPerNode)
				}
			}
			if sum != erasure_coding.TotalShardsCount {
				t.Errorf("%d shards placed, want %d", sum, erasure_coding.TotalShardsCount)
			}
			if first := volumeShardCount(nodes[0], capTestVk); first >= len(tc.held[0]) {
				t.Errorf("the fullest node kept %d shards, want it drained", first)
			}
		})
	}
}

// TestPlanMeetsARequestedPlacement: one Plan brings a volume within the limits
// of a requested placement whenever the nodes can hold it that way, from all
// shards on one node, as ec.encode generates them.
func TestPlanMeetsARequestedPlacement(t *testing.T) {
	for _, tc := range []struct {
		sameRackCount, diffRackCount int
		nodesPerRack                 []int
	}{
		{sameRackCount: 4, nodesPerRack: []int{2, 2, 1}},
		{sameRackCount: 2, nodesPerRack: []int{5, 2, 2}},
		{sameRackCount: 1, diffRackCount: 4, nodesPerRack: []int{1, 4, 4, 3, 2}},
		{sameRackCount: 2, diffRackCount: 4, nodesPerRack: []int{2, 1, 3, 4}},
		{diffRackCount: 4, nodesPerRack: []int{1, 1, 1, 1}},
	} {
		total := 0
		for _, count := range tc.nodesPerRack {
			total += count
		}
		for source := range total {
			topo := NewTopology()
			var nodes []*Node
			for r, count := range tc.nodesPerRack {
				for i := range count {
					nodes = append(nodes, addCapNode(topo, fmt.Sprintf("n%d-%d", r, i), fmt.Sprintf("dc1:rack%d", r), 100))
				}
			}
			putShards(nodes[source], 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13)

			rp := &super_block.ReplicaPlacement{SameRackCount: tc.sameRackCount, DiffRackCount: tc.diffRackCount}
			opts := Options{ReplicaPlacement: rp, Ratio: ratio(10, 4), GlobalUtilizationBased: true}
			Plan(topo, opts)
			for _, n := range nodes {
				if count := volumeShardCount(n, capTestVk); tc.sameRackCount > 0 && count > tc.sameRackCount {
					t.Errorf("%s on racks of %v: node %s holds %d shards", rp, tc.nodesPerRack, n.id, count)
				}
			}
			for rk, count := range shardTotalsPerRack(topo) {
				if tc.diffRackCount > 0 && count > tc.diffRackCount {
					t.Errorf("%s on racks of %v: %s holds %d shards", rp, tc.nodesPerRack, rk, count)
				}
			}
		}
	}
}

// TestGlobalMoveFreesTheSourceDisk: a shard moved off a server frees its disk
// slot, so a later pick of that server can choose the disk again.
func TestGlobalMoveFreesTheSourceDisk(t *testing.T) {
	topo := NewTopology()
	src := topo.AddNode("src", "dc1", "dc1:rack1", 0)
	src.AddDisk(1, "", 0, 4)
	topo.AddNode("dst", "dc1", "dc1:rack1", 10)
	data, parity := map[volKey]int{}, map[volKey]int{}
	for vid := uint32(1); vid <= 4; vid++ {
		src.AddShards(vid, "col1", 1, bits(0))
		data[volKey{"col1", vid}], parity[volKey{"col1", vid}] = 2, 1
	}

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.2, data, parity, nil, 1, true)
	if len(moves) != 1 {
		t.Fatalf("got %d moves, want 1", len(moves))
	}
	if d := src.disks[1]; d.freeSlots != 1 || d.shardCount != 3 {
		t.Errorf("source disk after the move: %d free, %d shards; want 1 free, 3 shards", d.freeSlots, d.shardCount)
	}
}

// TestGlobalSameMachineMoveSkipsASiblingHoldingTheVolume: a same-machine move
// must not put a second shard of a volume on a server that already holds one.
func TestGlobalSameMachineMoveSkipsASiblingHoldingTheVolume(t *testing.T) {
	topo := NewTopology()
	a1 := topo.AddNode("a1", "dc1", "dc1:rack1", 1)
	a2 := topo.AddNode("a2", "dc1", "dc1:rack1", 10)
	a1.SetHost("boxA")
	a2.SetHost("boxA")
	data, parity := map[volKey]int{}, map[volKey]int{}
	for vid := uint32(1); vid <= 3; vid++ {
		a1.AddShards(vid, "col1", 0, bits(0))
		data[volKey{"col1", vid}], parity[volKey{"col1", vid}] = 2, 1
	}
	a2.AddShards(1, "col1", 0, bits(1))

	moves := detectGlobalImbalance(topo.nodes, buildRacks(topo.nodes), "", 0.2, data, parity, nil, 10, true)
	if len(moves) == 0 {
		t.Fatal("no global moves")
	}
	for _, m := range moves {
		if m.volumeID == 1 {
			t.Errorf("moved shard 1.%d %s -> %s onto a server holding the volume", m.shardID, m.source.id, m.target.id)
		}
	}
}

// TestPlanSettles: volumes start on one server each, as ec.encode generates
// them. After one Plan another has nothing left to move: the global phase leaves
// the spread of data and parity shards as the within-rack phase wants it.
func TestPlanSettles(t *testing.T) {
	for _, racks := range [][]int{{6}, {10}, {5, 5}, {4, 4, 4}} {
		for _, slots := range [][]int{{5000}, {3000, 6000, 12000}} {
			topo := NewTopology()
			var nodes []*Node
			for r, servers := range racks {
				for i := range servers {
					free := slots[len(nodes)%len(slots)]
					n := topo.AddNode(fmt.Sprintf("n%d-%02d", r, i), "dc1", fmt.Sprintf("dc1:rack%d", r), free)
					n.AddDisk(0, "", free, 0)
					nodes = append(nodes, n)
				}
			}
			for vid := range 100 {
				n := nodes[vid*7%len(nodes)]
				n.AddShards(uint32(vid), "c1", 0, allBits(erasure_coding.TotalShardsCount))
				n.freeSlots -= erasure_coding.TotalShardsCount
				n.disks[0].freeSlots -= erasure_coding.TotalShardsCount
				n.disks[0].shardCount += erasure_coding.TotalShardsCount
			}
			opts := Options{GlobalUtilizationBased: true}
			first := Plan(topo, opts)
			if again := Plan(topo, opts); len(first) == 0 || len(again) != 0 {
				t.Errorf("racks of %v servers with %v slots: %d moves, then %d more", racks, slots, len(first), len(again))
			}
		}
	}
}

// TestGlobalRelievesAFullNodeOnASharedMachine: the within-rack phase spreads the
// sum of the shards over machines with several nodes, so there the global phase
// may move any shard. a1 is full, the others are half full.
func TestGlobalRelievesAFullNodeOnASharedMachine(t *testing.T) {
	topo := NewTopology()
	var nodes []*Node
	for _, n := range []struct {
		id, host string
		slots    int
		shards   []int
	}{
		{"a1", "a", 14, []int{0}},
		{"a2", "a", 84, []int{1, 2, 10}},
		{"b", "b", 84, []int{3, 11, 12}},
		{"c", "c", 84, []int{4, 5, 13}},
		{"d", "d", 112, []int{6, 7, 8, 9}},
	} {
		free := n.slots - 14*len(n.shards)
		node := topo.AddNode(n.id, "dc1", "dc1:rack1", free)
		node.SetHost(n.host)
		node.AddDisk(0, "", free, 14*len(n.shards))
		for vid := range 14 {
			node.AddShards(uint32(vid), "c1", 0, bits(n.shards...))
		}
		nodes = append(nodes, node)
	}
	opts := Options{GlobalUtilizationBased: true}
	Plan(topo, opts)
	held := 0
	for _, info := range nodes[0].shards {
		held += info.shardBits.Count()
	}
	if held > 8 {
		t.Errorf("a1 still has %d of 14 shards", held)
	}
	if again := Plan(topo, opts); len(again) != 0 {
		t.Errorf("a second Plan has %d moves", len(again))
	}
}

// Deleting a duplicate makes room on the node for each copy that was not on a
// source-only disk.
func TestDedupFreesSlotsOfReceivingDisksOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		disks, sourceOnly []uint32
		want              int
	}{
		"receiving disk":                 {disks: []uint32{1}, want: 1},
		"two receiving disks":            {disks: []uint32{1, 2}, want: 2},
		"source-only disk":               {sourceOnly: []uint32{3}, want: 0},
		"receiving and source-only disk": {disks: []uint32{1}, sourceOnly: []uint32{3}, want: 1},
	} {
		topo := NewTopology()
		for _, id := range []string{"a", "b"} {
			n := topo.AddNode(id, "dc1", "dc1:r1", 0)
			for _, d := range tc.disks {
				n.AddDisk(d, "", 0, 1)
				n.AddShards(1, "c", d, 1)
			}
			for _, d := range tc.sourceOnly {
				n.SetDiskSourceOnly(d)
				n.AddShards(1, "c", d, 1)
			}
		}
		racks := buildRacks(topo.nodes)
		moves := detectDuplicateShards(volKey{collection: "c", vid: 1}, topo.nodes, erasure_coding.TotalShardsCount)
		applyMovesToTopology(moves, racks)
		if got := topo.nodes["a"].freeSlots + topo.nodes["b"].freeSlots; len(moves) != 1 || got != tc.want || racks["dc1:r1"].freeSlots != tc.want {
			t.Errorf("%s: %d deletions free %d slots on the nodes and %d in the rack, want %d", name, len(moves), got, racks["dc1:r1"].freeSlots, tc.want)
		}
	}
}

// A move within a rack off a source-only disk takes a slot of the rack.
func TestWithinRackMovesOffSourceOnlyDiskUseRackSlots(t *testing.T) {
	for name, hosts := range map[string][]string{
		"spread over nodes":    {"h0", "h1", "h2"},
		"spread over machines": {"h0", "h1", "h2", "h3", "h3"},
	} {
		topo := NewTopology()
		for i, host := range hosts {
			free := 5
			if i == 0 {
				free = 0
			}
			n := topo.AddNode(fmt.Sprintf("n%d", i), "dc1", "dc1:r1", free)
			n.SetHost(host)
			n.AddDisk(1, "", free, 0)
			if i == 0 {
				n.SetDiskSourceOnly(2)
				n.AddShards(1, "c", 2, 1<<erasure_coding.TotalShardsCount-1)
			}
		}
		racks := buildRacks(topo.nodes)
		moves := detectWithinRackImbalance(volKey{collection: "c", vid: 1}, topo.nodes, racks, "", 0.01, 10, 4, nil)
		want := 5*(len(hosts)-1) - len(moves)
		if got := racks["dc1:r1"].freeSlots; len(moves) == 0 || got != want {
			t.Errorf("%s: %d moves leave %d free slots in the rack, want %d", name, len(moves), got, want)
		}
	}
}
