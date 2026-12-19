package storage

import (
	"errors"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

func newStopWritesTestVolume(t *testing.T) *Volume {
	t.Helper()
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("create volume: %v", err)
	}
	t.Cleanup(v.Close)
	return v
}

// A write whose fsync fails can make the volume unavailable until the moment
// it lets go of the volume.
func TestStopWritesWaitsForTheWriteInFlight(t *testing.T) {
	v := newStopWritesTestVolume(t)

	reason := make(chan string, 1)
	v.dataFileSyncLock.Lock()
	go func() {
		_, _, _, unavailableReason := v.StopWrites()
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
		t.Error("StopWrites never returned")
	}
}

func TestStopWritesRefusesLaterWritesUntilResumed(t *testing.T) {
	v := newStopWritesTestVolume(t)
	write := func(fsync bool) error {
		data := []byte("data")
		_, _, _, err := v.writeNeedle2(&needle.Needle{Id: 1, Data: data, Checksum: needle.NewCRC(data)}, true, fsync, false)
		return err
	}
	if err := write(true); err != nil {
		t.Fatalf("write before the stop: %v", err)
	}

	noWriteOrDelete, _, _, _ := v.StopWrites()
	if noWriteOrDelete {
		t.Error("a writable volume reads as read-only")
	}
	for _, fsync := range []bool{false, true} {
		if err := write(fsync); !errors.Is(err, ErrorReadOnly) {
			t.Errorf("write with fsync=%v after the stop: %v", fsync, err)
		}
		if _, err := v.deleteNeedle2(&needle.Needle{Id: 1}, fsync); err == nil {
			t.Errorf("delete with fsync=%v went through after the stop", fsync)
		}
	}

	v.SetNoWriteOrDelete(noWriteOrDelete)
	if err := write(true); err != nil {
		t.Errorf("write after the resume: %v", err)
	}
}
