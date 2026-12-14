package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
)

// Only a data center the topology has exists; another name is not taken for
// whichever data center was looked at last.
func TestDataCenterExistsOnlyForADataCenterInTheTopology(t *testing.T) {
	topo := NewTopology("test", sequence.NewMemorySequencer(), 1<<20, 5, false)
	topo.GetOrCreateDataCenter("dc1")
	topo.GetOrCreateDataCenter("dc2")

	for _, name := range []string{"dc1", "dc2", ""} {
		if !topo.DataCenterExists(name) {
			t.Errorf("data center %q does not exist", name)
		}
	}
	if topo.DataCenterExists("dc3") {
		t.Error("data center dc3 exists, though the topology has only dc1 and dc2")
	}
	if dc := topo.GetDataCenter("dc3"); dc != nil {
		t.Errorf("GetDataCenter(dc3) = %s, want none", dc.Id())
	}
}
