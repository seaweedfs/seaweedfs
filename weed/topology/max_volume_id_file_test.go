package topology

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func TestMaxVolumeIdFileRestore(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(41)); err != nil {
		t.Fatalf("persist: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetMaxVolumeId(); got != needle.VolumeId(41) {
		t.Fatalf("restored max volume id = %d, want 41", got)
	}
}

func TestMaxVolumeIdFileRestoresTopologyId(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetTopologyId("cluster-a")
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(7)); err != nil {
		t.Fatalf("persist: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetTopologyId(); got != "cluster-a" {
		t.Fatalf("restored topology id = %q, want cluster-a", got)
	}
}

func TestMaxVolumeIdFileRewritesOnTopologyIdChange(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(7)); err != nil {
		t.Fatalf("persist: %v", err)
	}
	topo.SetTopologyId("cluster-b")
	if err := topo.PersistMaxVolumeId(needle.VolumeId(7)); err != nil {
		t.Fatalf("persist same bound with new topology id: %v", err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetTopologyId(); got != "cluster-b" {
		t.Fatalf("restored topology id = %q, want cluster-b", got)
	}
}

func TestMaxVolumeIdFileMonotonic(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(needle.VolumeId(10)); err != nil {
		t.Fatalf("persist: %v", err)
	}
	if err := topo.PersistMaxVolumeId(needle.VolumeId(5)); err != nil {
		t.Fatalf("persist lower: %v", err)
	}
	if got := topo.lastPersistedMaxVolumeId.Load(); got != 10 {
		t.Fatalf("lastPersisted = %d, want 10", got)
	}

	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatalf("read file: %v", err)
	}
	if len(data) == 0 {
		t.Fatal("mirror file is empty")
	}
}

func TestMaxVolumeIdFileCorrupt(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")
	if err := os.WriteFile(file, []byte("{not json"), 0644); err != nil {
		t.Fatal(err)
	}

	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if got := topo.GetMaxVolumeId(); got != 0 {
		t.Fatalf("corrupt file seeded bound %d, want 0", got)
	}
}

func TestMaxVolumeIdFileConcurrentPersist(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")
	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)

	// Queue writers with the old state while the mirror is busy. Regardless
	// of which writer gets the lock first, the new state must survive.
	topo.maxVolumeIdFileLock.Lock()
	ready := make(chan struct{})
	const writers = 8
	done := make(chan error, writers)
	for i := range writers {
		go func() {
			ready <- struct{}{}
			done <- topo.PersistMaxVolumeId(needle.VolumeId(i + 1))
		}()
		<-ready
	}
	topo.SetTopologyId("cluster-a")
	topo.SetStartedAt(42)
	topo.SetGrowthFrozen(true, 123, 0)
	topo.maxVolumeIdFileLock.Unlock()
	if err := topo.PersistMaxVolumeId(1); err != nil {
		t.Error(err)
	}
	for range writers {
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
	if t.Failed() {
		return
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if got := restarted.GetStartedAt(); got != 42 {
		t.Fatalf("restored start time %d, want 42", got)
	}
	id := restarted.GetTopologyId()
	frozen, at := restarted.GrowthFreezeState()
	if id != "cluster-a" || !frozen || at != 123 || restarted.GetMaxVolumeId() != writers {
		t.Fatalf("restored topology %q, frozen %t at %d, max volume id %d; want cluster-a, true at 123, 8", id, frozen, at, restarted.GetMaxVolumeId())
	}
}

func TestMaxVolumeIdFileConcurrentResume(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")
	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(7); err != nil {
		t.Fatal(err)
	}

	// Holding the mirror lock keeps the freeze write outstanding. A resume
	// matches the old mirror but must wait for that write, not skip its own.
	topo.maxVolumeIdFileLock.Lock()
	topo.SetGrowthFrozen(true, 456, 0)
	freeze := make(chan error, 1)
	go func() { freeze <- topo.PersistMaxVolumeId(7) }()
	topo.SetGrowthFrozen(false, 0, 456)
	resume := make(chan error, 1)
	go func() { resume <- topo.PersistMaxVolumeId(7) }()
	select {
	case err := <-resume:
		topo.maxVolumeIdFileLock.Unlock()
		t.Fatalf("resume returned %v while a freeze write was outstanding", err)
	case <-time.After(100 * time.Millisecond):
	}
	topo.maxVolumeIdFileLock.Unlock()
	for _, done := range []chan error{freeze, resume} {
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	}
	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if restarted.IsGrowthFrozen() || restarted.GetMaxVolumeId() != 7 {
		t.Fatal("expected resumed growth at volume id 7 after concurrent persist")
	}
}

func TestMaxVolumeIdFileFreezeInstantMoves(t *testing.T) {
	file := filepath.Join(t.TempDir(), "max_volume_id")
	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	topo.SetGrowthFrozen(true, 100, 0)
	if err := topo.PersistMaxVolumeId(3); err != nil {
		t.Fatal(err)
	}
	topo.SetGrowthFrozen(true, 200, 0)
	if err := topo.PersistMaxVolumeId(3); err != nil {
		t.Fatal(err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if frozen, at := restarted.GrowthFreezeState(); !frozen || at != 200 {
		t.Fatalf("restored freeze %t at %d, want true at 200", frozen, at)
	}
}

func TestMaxVolumeIdFileRewriteAfterDirSyncFailure(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs directory permissions to fail the directory sync")
	}
	dir := t.TempDir()
	file := filepath.Join(dir, "max_volume_id")
	topo := NewTopology("topo", nil, 0, 5, false)
	topo.SetMaxVolumeIdFile(file)
	if err := topo.PersistMaxVolumeId(3); err != nil {
		t.Fatal(err)
	}

	// Without read permission the rename lands but the directory sync fails.
	if err := os.Chmod(dir, 0300); err != nil {
		t.Fatal(err)
	}
	topo.SetGrowthFrozen(true, 100, 0)
	err := topo.PersistMaxVolumeId(3)
	if chmodErr := os.Chmod(dir, 0700); chmodErr != nil {
		t.Fatal(chmodErr)
	}
	if err == nil {
		t.Fatal("expected the directory sync to fail")
	}
	topo.SetGrowthFrozen(false, 0, 100)
	if err := topo.PersistMaxVolumeId(3); err != nil {
		t.Fatal(err)
	}

	restarted := NewTopology("topo", nil, 0, 5, false)
	restarted.SetMaxVolumeIdFile(file)
	if frozen, at := restarted.GrowthFreezeState(); frozen || restarted.GetMaxVolumeId() != 3 {
		t.Fatalf("restored freeze %t at %d, max volume id %d; want unfrozen at 3", frozen, at, restarted.GetMaxVolumeId())
	}
}
