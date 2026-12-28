package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
)

// A server whose disks fail holds no volumes for the master. If it kept its
// slots, it would be the emptiest one, and the first choice for every copy.
func TestAdjustMaxVolumeCountsToZero(t *testing.T) {
	topo := NewTopology("weedfs", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1:8080", "", map[string]uint32{"hdd": 10})
	for _, tc := range []struct {
		name     string
		reported map[string]uint32
		want     int64
	}{
		{"registered", map[string]uint32{"hdd": 10}, 10},
		{"a heartbeat with changes only", nil, 10},
		{"no disk of the type takes volumes", map[string]uint32{"hdd": 0}, 0},
		{"another type does", map[string]uint32{"hdd": 0, "ssd": 3}, 3},
		{"the disks work again", map[string]uint32{"hdd": 10, "ssd": 3}, 13},
	} {
		dn.AdjustMaxVolumeCounts(tc.reported)
		if node, all := dn.diskUsages.FreeSpace(), topo.diskUsages.FreeSpace(); node != tc.want || all != tc.want {
			t.Errorf("%s: %d free slots on the server and %d in the topology, want %d", tc.name, node, all, tc.want)
		}
	}
}
