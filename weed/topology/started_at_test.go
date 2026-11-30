package topology

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestSetStartedAtFollowsLatestValue(t *testing.T) {
	topo := NewTopology("topo", nil, 0, 5, false)
	first := time.Now().Unix()
	topo.SetStartedAt(first)
	topo.SetStartedAt(0)
	if got := topo.GetStartedAt(); got != first {
		t.Fatalf("StartedAt = %d after zero, want %d", got, first)
	}
	topo.SetStartedAt(first + 60)
	if got := topo.GetStartedAt(); got != first+60 {
		t.Fatalf("StartedAt = %d, want the latest value %d", got, first+60)
	}
}

func TestMaxVolumeIdFileRestoresStartedAt(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(3)); err != nil {
		t.Fatalf("persist: %v", err)
	}
	startedAt := time.Now().Unix()
	topo.SetStartedAt(startedAt)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(3)); err != nil {
		t.Fatalf("persist after StartedAt: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetStartedAt(); got != startedAt {
		t.Fatalf("restored StartedAt = %d, want %d", got, startedAt)
	}
}

func TestStartedAtMirrorKeepsHighestVolumeId(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(10)); err != nil {
		t.Fatalf("persist: %v", err)
	}
	topo.SetStartedAt(time.Now().Unix())
	if err := topo.PersistMaxVolumeId(needle.VolumeId(9)); err != nil {
		t.Fatalf("persist an older bound with StartedAt: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetMaxVolumeId(); got != needle.VolumeId(10) {
		t.Fatalf("restored max volume id = %d, want 10", got)
	}
	if restarted.GetStartedAt() == 0 {
		t.Fatal("StartedAt not mirrored")
	}
}
