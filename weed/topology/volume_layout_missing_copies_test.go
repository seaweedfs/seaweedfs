package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// When a volume server leaves, every volume it held a copy of becomes
// unwritable. Only those its return alone makes writable again count as
// missing a copy: a volume that is also full, oversized, read-only or being
// deleted stays out whatever registers.
func TestCountVolumesMissingCopies(t *testing.T) {
	const limit = 1000
	const (
		plain     needle.VolumeId = iota + 1
		crowded                   // near the size limit, still writable
		oversized                 // reported at the size limit
		full                      // assigned up to the size limit
		readOnly                  // read-only on the server that stays
		deleting                  // held out by a delete in progress
		lone                      // its only copy is on the server that leaves
	)
	topo := NewTopology("topo", sequence.NewMemorySequencer(), limit, 5, false)
	rp, _ := super_block.NewReplicaPlacementFromString("010")
	dc := topo.GetOrCreateDataCenter("dc1")
	dn1 := dc.GetOrCreateRack("rack1").GetOrCreateDataNode("10.0.0.1", 8080, 18080, "10.0.0.1", "dn1", map[string]uint32{"": 10})
	dn2 := dc.GetOrCreateRack("rack2").GetOrCreateDataNode("10.0.0.2", 8080, 18080, "10.0.0.2", "dn2", map[string]uint32{"": 10})

	register := func(dn *DataNode, vid needle.VolumeId, size uint64, isReadOnly bool) {
		v := storage.VolumeInfo{Id: vid, Collection: "c", ReplicaPlacement: rp, Ttl: needle.EMPTY_TTL, Size: size, ReadOnly: isReadOnly}
		dn.AddOrUpdateVolume(v)
		topo.RegisterVolumeLayout(v, dn)
	}
	registerOnLeaving := func(dn *DataNode) {
		register(dn, plain, 10, false)
		register(dn, crowded, limit*95/100, false)
		register(dn, oversized, limit, false)
		register(dn, full, 10, false)
		register(dn, readOnly, 10, false)
		register(dn, deleting, 10, false)
		register(dn, lone, 10, false)
	}
	register(dn1, plain, 10, false)
	register(dn1, crowded, limit*95/100, false)
	register(dn1, oversized, limit, false)
	register(dn1, full, 10, false)
	register(dn1, readOnly, 10, true)
	register(dn1, deleting, 10, false)
	registerOnLeaving(dn2)

	vl := topo.GetVolumeLayout("c", rp, needle.EMPTY_TTL, types.HardDriveType)
	vl.RecordAssign(full, limit)
	vl.MarkDeleting(deleting)

	count := func(option *VolumeGrowOption) int {
		t.Helper()
		return vl.CountVolumesMissingCopies(option)
	}
	if writable, _ := vl.GetWritableVolumeCount(); writable != 2 {
		t.Fatalf("%d writable volumes before the server leaves, want 2", writable)
	}
	// lone never had its second copy: nothing tells it from a volume whose
	// other copy is on a server that is away.
	if got := count(nil); got != 1 {
		t.Fatalf("%d volumes missing a copy before the server leaves, want 1", got)
	}

	topo.UnRegisterDataNode(dn2)

	if writable, _ := vl.GetWritableVolumeCount(); writable != 0 {
		t.Fatalf("%d writable volumes after the server left, want 0", writable)
	}
	// lone went with its last location.
	if got := count(nil); got != 2 {
		t.Fatalf("%d volumes missing only a copy after the server left, want the plain and the crowded one", got)
	}

	// A location counts the volumes with a registered copy inside it.
	for _, tc := range []struct {
		option VolumeGrowOption
		want   int
	}{
		{VolumeGrowOption{DataCenter: "dc1"}, 2},
		{VolumeGrowOption{Rack: "rack1"}, 2},
		{VolumeGrowOption{DataNode: "dn1"}, 2},
		{VolumeGrowOption{Rack: "rack2"}, 0},
		{VolumeGrowOption{DataCenter: "dc2"}, 0},
	} {
		if got := count(&tc.option); got != tc.want {
			t.Errorf("%d volumes missing only a copy in %+v, want %d", got, tc.option, tc.want)
		}
	}

	// A server in maintenance takes no writes, whatever comes back.
	topo.SetDataNodeMaintenanceMode(dn1, true)
	if got := count(nil); got != 0 {
		t.Errorf("%d volumes missing only a copy with the remaining server in maintenance, want 0", got)
	}
	topo.SetDataNodeMaintenanceMode(dn1, false)

	// The server is back: its volumes are writable again and miss nothing.
	dn2 = dc.GetOrCreateRack("rack2").GetOrCreateDataNode("10.0.0.2", 8080, 18080, "10.0.0.2", "dn2", map[string]uint32{"": 10})
	registerOnLeaving(dn2)
	if writable, _ := vl.GetWritableVolumeCount(); writable != 2 {
		t.Errorf("%d writable volumes after the server came back, want 2", writable)
	}
	if got := count(nil); got != 1 {
		t.Errorf("%d volumes missing a copy after the server came back, want 1", got)
	}
}
