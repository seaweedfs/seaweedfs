package topology

import (
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestSetStartedAtKeepsFirstValue(t *testing.T) {
	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetStartedAt(0)
	if got := topo.GetStartedAt(); got != 0 {
		t.Fatalf("StartedAt = %d after zero, want 0", got)
	}
	topo.SetStartedAt(100)
	topo.SetStartedAt(200)
	if got := topo.GetStartedAt(); got != 100 {
		t.Fatalf("StartedAt = %d, want the first value 100", got)
	}
}

func TestMaxVolumeIdFileRestoresStartedAt(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(3)); err != nil {
		t.Fatalf("persist: %v", err)
	}
	topo.SetStartedAt(1700000000)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(3)); err != nil {
		t.Fatalf("persist after StartedAt: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetStartedAt(); got != 1700000000 {
		t.Fatalf("restored StartedAt = %d, want 1700000000", got)
	}
}
