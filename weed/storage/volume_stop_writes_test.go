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

	if noWriteOrDelete, _, _, _ := v.StopWrites(); noWriteOrDelete {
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

	v.ResumeWrites()
	if err := write(true); err != nil {
		t.Errorf("write after the resume: %v", err)
	}
}

// A failed copy mounts the volume again with the marks StopWrites returned.
func TestMarksAreRefusedWhileWritesAreStopped(t *testing.T) {
	v := newStopWritesTestVolume(t)
	location := newTestLocation(10, false, 0)
	location.SetVolume(1, v)
	store := &Store{Locations: []*DiskLocation{location}}
	marks := map[string]func() error{
		"read-only":  func() error { return store.MarkVolumeReadonly(1, false, true) },
		"can delete": func() error { return store.MarkVolumeReadonly(1, true, false) },
		"writable":   func() error { return store.MarkVolumeWritable(1, false) },
	}

	v.StopWrites()
	for name, mark := range marks {
		if err := mark(); !errors.Is(err, ErrVolumeBeingReplaced) {
			t.Errorf("%s mark while the writes are stopped: %v", name, err)
		}
	}
	v.ResumeWrites()
	if readOnly, _, _, _ := v.ReadOnlyReasons(); readOnly {
		t.Error("a refused mark was set")
	}
	for name, mark := range marks {
		if err := mark(); err != nil {
			t.Errorf("%s mark after the resume: %v", name, err)
		}
	}
}

func TestRefusedDeleteKeepsPendingWrite(t *testing.T) {
	for _, fsync := range []bool{false, true} {
		v := newStopWritesTestVolume(t)
		n := newRandomNeedle(1)
		pending := v.TrackPendingWrite(n)
		del := func() error {
			_, err := v.deleteNeedle2(&needle.Needle{Id: n.Id, Cookie: n.Cookie}, fsync)
			return err
		}

		v.StopWrites()
		if err := del(); err == nil {
			t.Errorf("delete with fsync=%v went through", fsync)
		}
		if v.CheckCancelledWrite(n) != nil {
			t.Errorf("a refused delete with fsync=%v cancelled a write", fsync)
		}
		v.ResumeWrites()
		if err := del(); err != nil || v.CheckCancelledWrite(n) == nil {
			t.Errorf("delete with fsync=%v after the resume: %v", fsync, err)
		}
		pending.Untrack()
	}
}

// A commit reloads the index, which must stay writable for the resume.
func TestResumeWritesAfterCompactionCommit(t *testing.T) {
	v := newStopWritesTestVolume(t)
	for id := uint64(1); id <= 2; id++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false); err != nil {
			t.Fatalf("write: %v", err)
		}
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}

	release, err := v.ClaimCompaction()
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	v.StopWrites()
	if err := v.CommitCompact(); err == nil {
		t.Error("a commit went through a claimed volume")
	}
	release()
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	v.ResumeWrites()
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(3), true, false, false); err != nil {
		t.Errorf("write after the commit and the resume: %v", err)
	}
}
