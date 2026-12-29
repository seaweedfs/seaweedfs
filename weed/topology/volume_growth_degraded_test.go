package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// dc3 has no data node left, as when a whole data center is down.
var topologyLayoutOneDataCenterDown = `
{
  "dc1":{"rack1":{"server11":{"ip":"10.0.0.11","volumes":[],"limit":10},
                  "server12":{"ip":"10.0.0.12","volumes":[],"limit":10}}},
  "dc2":{"rack1":{"server21":{"ip":"10.0.0.21","volumes":[],"limit":10}}},
  "dc3":{}
}
`

// All three data centers are up, but dc3 has no free slot.
var topologyLayoutOneDataCenterFull = `
{
  "dc1":{"rack1":{"server11":{"ip":"10.0.0.11","volumes":[],"limit":10}}},
  "dc2":{"rack1":{"server21":{"ip":"10.0.0.21","volumes":[],"limit":10}}},
  "dc3":{"rack1":{"server31":{"ip":"10.0.0.31","volumes":[],"limit":0}}}
}
`

// Only dc1 is left, with one rack of two servers.
var topologyLayoutOneDataCenterLeft = `
{
  "dc1":{"rack1":{"server11":{"ip":"10.0.0.11","volumes":[],"limit":10},
                  "server12":{"ip":"10.0.0.12","volumes":[],"limit":10}}},
  "dc2":{},
  "dc3":{}
}
`

// Neither data center holds 011: dc1 has one rack, dc2 one server per rack.
var topologyLayoutRacksSplit = `
{
  "dc1":{"rack1":{"server11":{"ip":"10.0.0.11","volumes":[],"limit":10},
                  "server12":{"ip":"10.0.0.12","volumes":[],"limit":10}}},
  "dc2":{"rack1":{"server21":{"ip":"10.0.0.21","volumes":[],"limit":10}},
         "rack2":{"server22":{"ip":"10.0.0.22","volumes":[],"limit":10}}}
}
`

func mustPlacement(t *testing.T, s string) *super_block.ReplicaPlacement {
	t.Helper()
	rp, err := super_block.NewReplicaPlacementFromString(s)
	if err != nil {
		t.Fatalf("placement %s: %v", s, err)
	}
	return rp
}

func TestDegradedPlacements(t *testing.T) {
	cases := []struct {
		rp        string
		minCopies int
		want      []string
	}{
		{"200", 2, []string{"100", "010", "001"}},
		{"200", 1, []string{"100", "010", "001", "000"}},
		{"210", 2, []string{"200", "110", "101", "020", "011", "002", "100", "010", "001"}},
		{"011", 2, []string{"010", "001"}},
		{"110", 2, []string{"100", "010", "001"}},
		{"001", 2, nil},
		{"000", 1, nil},
	}
	for _, c := range cases {
		got := degradedPlacements(mustPlacement(t, c.rp), c.minCopies)
		if len(got) != len(c.want) {
			t.Fatalf("%s min %d: got %v, want %v", c.rp, c.minCopies, got, c.want)
		}
		for i := range got {
			if got[i].String() != c.want[i] {
				t.Errorf("%s min %d: got %v, want %v", c.rp, c.minCopies, got, c.want)
			}
		}
	}
}

func TestTopologyCanHold(t *testing.T) {
	down := setup(topologyLayoutOneDataCenterDown)
	if topologyCanHold(down, mustPlacement(t, "200")) {
		t.Error("200 should not fit two data centers")
	}
	if !topologyCanHold(down, mustPlacement(t, "100")) {
		t.Error("100 should fit two data centers")
	}
	full := setup(topologyLayoutOneDataCenterFull)
	if !topologyCanHold(full, mustPlacement(t, "200")) {
		t.Error("a full data center still holds 200; free space is not the topology")
	}
	findDataNode(t, full, "server31").SetMaintenanceMode(true)
	if topologyCanHold(full, mustPlacement(t, "200")) {
		t.Error("a data node in maintenance receives no volume and must not count")
	}
}

func TestFindDegradedSlots(t *testing.T) {
	vg := NewDefaultVolumeGrowth()
	option := &VolumeGrowOption{ReplicaPlacement: mustPlacement(t, "200")}
	// CanGrowDegraded answers the same without taking the slots.
	expect := func(topo *Topology, option *VolumeGrowOption, want bool) {
		t.Helper()
		if got := topo.CanGrowDegraded(option); got != want {
			t.Errorf("CanGrowDegraded(%s) = %v, want %v", option.ReplicaPlacement, got, want)
		}
	}

	down := setup(topologyLayoutOneDataCenterDown)
	expect(down, option, true)
	expect(down, &VolumeGrowOption{ReplicaPlacement: mustPlacement(t, "100")}, false)
	servers, reservation, rp, ok := vg.findDegradedSlots(down, option)
	if !ok {
		t.Fatal("expected degraded slots with one data center down")
	}
	defer reservation.releaseAllReservations()
	if rp.String() != "100" || len(servers) != 2 {
		t.Fatalf("got placement %s on %d servers, want 100 on 2", rp, len(servers))
	}
	if servers[0].GetDataCenterId() == servers[1].GetDataCenterId() {
		t.Errorf("both copies in %s", servers[0].GetDataCenterId())
	}

	left := setup(topologyLayoutOneDataCenterLeft)
	expect(left, option, true)
	servers, reservation, rp, ok = vg.findDegradedSlots(left, option)
	if !ok {
		t.Fatal("expected two copies in the one data center left")
	}
	defer reservation.releaseAllReservations()
	if rp.String() != "001" || len(servers) != 2 || servers[0] == servers[1] {
		t.Fatalf("got placement %s on %v, want 001 on two servers", rp, servers)
	}

	full := setup(topologyLayoutOneDataCenterFull)
	expect(full, option, false)
	expect(full, &VolumeGrowOption{ReplicaPlacement: mustPlacement(t, "210")}, false)
	if _, _, _, ok := vg.findDegradedSlots(full, option); ok {
		t.Error("lack of free space must not degrade the placement")
	}
	// 210 cannot fit one rack per data center; 200 can, but dc3 has no free slot.
	// Dropping to 100 would lose a copy for lack of space.
	if _, _, _, ok := vg.findDegradedSlots(full, &VolumeGrowOption{ReplicaPlacement: mustPlacement(t, "210")}); ok {
		t.Error("a relaxed placement the topology holds must not be relaxed further for lack of space")
	}

	// 010 is tried first and fits dc2, not the requested dc1; 001 has as
	// many copies and fits dc1.
	split := setup(topologyLayoutRacksSplit)
	inDc1 := &VolumeGrowOption{ReplicaPlacement: mustPlacement(t, "011"), DataCenter: "dc1"}
	expect(split, inDc1, true)
	servers, reservation, rp, ok = vg.findDegradedSlots(split, inDc1)
	if !ok {
		t.Fatal("expected an equal-copy alternative in the requested data center")
	}
	defer reservation.releaseAllReservations()
	if rp.String() != "001" || servers[0].GetDataCenterId() != "dc1" || servers[1].GetDataCenterId() != "dc1" {
		t.Errorf("got %s on %s and %s, want 001 in dc1", rp, servers[0].GetDataCenterId(), servers[1].GetDataCenterId())
	}
}

func TestDegradedVolumeWritability(t *testing.T) {
	topo := setup(topologyLayoutOneDataCenterDown)
	rp := mustPlacement(t, "200")
	vl := topo.GetVolumeLayout("", rp, needle.EMPTY_TTL, types.HardDriveType)

	register := func(vid needle.VolumeId, servers ...string) []*DataNode {
		var dns []*DataNode
		for _, id := range servers {
			dn := findDataNode(t, topo, id)
			vi := storage.VolumeInfo{Id: vid, ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Version: needle.GetCurrentVersion()}
			dn.AddOrUpdateVolume(vi)
			topo.RegisterVolumeLayout(vi, dn)
			dns = append(dns, dn)
		}
		return dns
	}
	writable := func(vid needle.VolumeId) bool {
		vl.accessLock.RLock()
		defer vl.accessLock.RUnlock()
		_, ok := vl.writableMembers[vid]
		return ok
	}

	register(1, "server11", "server21")
	if writable(1) {
		t.Fatal("a volume missing a copy must stay read-only without the degraded flag")
	}

	vl.markDegraded(2, []*DataNode{findDataNode(t, topo, "server11"), findDataNode(t, topo, "server21")})
	dns := register(2, "server11")
	if writable(2) {
		t.Fatal("a degraded volume must not be writable before all its copies are registered")
	}
	dns = append(dns, register(2, "server21")...)
	if !writable(2) {
		t.Fatal("a degraded volume with its minimum copies should be writable")
	}
	urls := []string{dns[0].Url(), dns[1].Url()}
	if n := topo.DegradedMinCopies("", 2, urls); n != 0 {
		t.Fatalf("lookup reports %d min copies before any degraded growth", n)
	}
	topo.degradedGrown.Store(true)
	if n := topo.DegradedMinCopies("", 2, urls); n != 2 {
		t.Fatalf("lookup reports %d min copies for the degraded volume, want 2", n)
	}
	if n := topo.DegradedMinCopies("", 1, urls); n != 0 {
		t.Fatalf("lookup reports %d min copies for a regular volume, want 0", n)
	}
	// locations read from another layout state than the current one
	other := findDataNode(t, topo, "server12").Url()
	for _, stale := range [][]string{{urls[0], other}, {urls[0]}, {urls[0], urls[1], other}} {
		if n := topo.DegradedMinCopies("", 2, stale); n != 0 {
			t.Fatalf("lookup reports %d min copies with locations %v, want 0", n, stale)
		}
	}

	vl.SetVolumeUnavailable(dns[1], 2)
	if writable(2) {
		t.Fatal("a degraded volume missing one of its copies must be read-only")
	}
	if n := topo.DegradedMinCopies("", 2, urls); n != 0 {
		t.Fatalf("lookup reports %d min copies for a degraded volume missing a copy, want 0", n)
	}
	replacement := register(2, "server12")
	if writable(2) {
		t.Fatal("a replacement copy must not stand in for a missing original one")
	}
	vl.SetVolumeUnavailable(replacement[0], 2)
	register(2, "server21")
	if !writable(2) {
		t.Fatal("the degraded volume should be writable again with its copies back")
	}

	// dc3 comes back: the topology holds 200 again.
	rack := NewRack("rack1")
	findDataCenter(t, topo, "dc3").LinkChildNode(rack)
	dn := NewDataNode("server31")
	dn.Ip = "10.0.0.31"
	rack.LinkChildNode(dn)
	dn.getOrCreateDisk("").UpAdjustDiskUsageDelta("", &DiskUsageCounts{maxVolumeCount: 10})

	topo.ReleaseDegradedVolumes()
	if writable(2) {
		t.Error("once the topology holds the placement, the degraded volume waits for repair read-only")
	}
	if vl.hasDegradedVolumes() {
		t.Error("degraded flags should be cleared")
	}
	if n := topo.DegradedMinCopies("", 2, urls); n != 0 {
		t.Errorf("lookup still reports %d min copies after release", n)
	}
}

func findDataCenter(t *testing.T, topo *Topology, id string) *DataCenter {
	t.Helper()
	for _, dc := range topo.Children() {
		if string(dc.Id()) == id {
			return dc.(*DataCenter)
		}
	}
	t.Fatalf("data center %s not found", id)
	return nil
}

func findDataNode(t *testing.T, topo *Topology, id string) *DataNode {
	t.Helper()
	for _, dc := range topo.Children() {
		for _, rack := range dc.Children() {
			for _, n := range rack.Children() {
				if string(n.Id()) == id {
					return n.(*DataNode)
				}
			}
		}
	}
	t.Fatalf("data node %s not found", id)
	return nil
}

func TestFindDegradedSlotsSkipsRefusedServers(t *testing.T) {
	vg := NewDefaultVolumeGrowth()
	down := setup(topologyLayoutOneDataCenterDown)
	server11 := findDataNode(t, down, "server11")
	option := &VolumeGrowOption{
		ReplicaPlacement: mustPlacement(t, "200"),
		refused:          map[*DataNode]bool{server11: true},
	}
	for i := 0; i < 20; i++ {
		servers, reservation, _, ok := vg.findDegradedSlots(down, option)
		if !ok {
			t.Fatal("expected degraded slots on the servers that did not refuse")
		}
		reservation.releaseAllReservations()
		for _, s := range servers {
			if s == server11 {
				t.Fatal("picked a server that refused the allocation while server12 fits")
			}
		}
	}

	server21 := findDataNode(t, down, "server21")
	option.refused[server21] = true
	servers, reservation, _, ok := vg.findDegradedSlots(down, option)
	if !ok {
		t.Fatal("refused servers must be retried when no other server fits")
	}
	reservation.releaseAllReservations()
	if len(servers) != 2 {
		t.Fatalf("got %d servers, want 2", len(servers))
	}
}
