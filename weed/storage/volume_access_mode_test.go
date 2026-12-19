package storage

import (
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// A write whose fsync fails can make the volume unavailable until the moment
// it lets go of the volume.
func TestAccessModeWaitsForTheWriteInFlight(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("create volume: %v", err)
	}
	defer v.Close()

	reason := make(chan string, 1)
	v.dataFileSyncLock.Lock()
	go func() {
		_, _, _, unavailableReason := v.AccessMode()
		reason <- unavailableReason
	}()
	select {
	case <-reason:
		t.Error("read while a write was in flight")
	case <-time.After(100 * time.Millisecond):
	}
	v.markIoUnavailable(os.ErrClosed)
	v.dataFileSyncLock.Unlock()
	select {
	case got := <-reason:
		if got != os.ErrClosed.Error() {
			t.Errorf("unavailable reason = %q", got)
		}
	case <-time.After(10 * time.Second):
		t.Error("AccessMode never returned")
	}
}
