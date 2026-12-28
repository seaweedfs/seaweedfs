//go:build !windows

package storage

import (
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The heartbeat stream and the creation of volumes write the stamp, so neither
// may wait for a disk that hangs.
func TestVidStampDoesNotWaitForADiskThatHangs(t *testing.T) {
	hanging, other := t.TempDir(), t.TempDir()
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{hanging, other}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
		NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3,
		stats.DefaultDiskIOProbeConfig())
	defer store.Close()

	// opening a pipe for writing waits for a reader
	pipe := filepath.Join(hanging, vidStampFileName+".tmp")
	if err := syscall.Mkfifo(pipe, 0600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		store.UpdateMaxVolumeIdSeen(42)
		store.UpdateMaxVolumeIdSeen(43)
		store.UpdateLastSeenTopologyId("cluster-a")
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Error("the update waits for the disk that hangs")
	}
	if stamp, err := readVidStamp(other); err != nil || stamp.MaxVolumeId != 43 || stamp.TopologyId != "cluster-a" {
		t.Errorf("stamp of the other disk: %+v, %v", stamp, err)
	}

	// the disk answers again
	reader, err := os.OpenFile(pipe, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		t.Fatal(err)
	}
	<-done
	os.Remove(pipe)
	defer reader.Close()
	for i := 0; ; i++ {
		store.UpdateMaxVolumeIdSeen(needle.VolumeId(1))
		stamp, err := readVidStamp(hanging)
		if err == nil && stamp.MaxVolumeId == 43 && stamp.TopologyId == "cluster-a" {
			return
		}
		if i == 100 {
			t.Fatalf("stamp of the disk that answers again: %+v, %v", stamp, err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// The first report to a master waits for the volumes being written, but not for
// one on a disk that hangs: the server's other volumes are reported without it.
func TestFirstReportLeavesOutAVolumeWhoseWriteHangs(t *testing.T) {
	limit := firstStatusWait
	firstStatusWait = 200 * time.Millisecond
	defer func() { firstStatusWait = limit }()

	store := newVidStampStore(t, t.TempDir())
	defer store.Close()
	for vid := needle.VolumeId(1); vid <= 3; vid++ {
		if err := store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
			t.Fatal(err)
		}
	}
	reported := func(within time.Duration) []uint32 {
		report := make(chan []uint32, 1)
		go func() {
			var vids []uint32
			for _, v := range store.CollectHeartbeat().Volumes {
				vids = append(vids, v.Id)
			}
			slices.Sort(vids)
			report <- vids
		}()
		select {
		case vids := <-report:
			return vids
		case <-time.After(within):
			t.Error("the report waits for the write that hangs")
			return nil
		}
	}
	if vids := reported(10 * time.Second); !slices.Equal(vids, []uint32{1, 2, 3}) {
		t.Fatalf("reported %v, want all three", vids)
	}

	hanging, written := store.GetVolume(2), store.GetVolume(3)
	hanging.dataFileAccessLock.Lock()
	store.ResetVolumeReporting()
	for written.refreshing.Load() {
		time.Sleep(time.Millisecond)
	}
	written.dataFileAccessLock.Lock()
	if vids := reported(10 * time.Second); !slices.Equal(vids, []uint32{1, 3}) {
		t.Errorf("first report: %v, want 1 and 3", vids)
	}
	written.dataFileAccessLock.Unlock()
	hanging.dataFileAccessLock.Unlock()
	for i := 0; ; i++ {
		store.RequestFullVolumeList()
		vids := reported(10 * time.Second)
		if slices.Equal(vids, []uint32{1, 2, 3}) {
			return
		}
		if i == 100 {
			t.Fatalf("reported %v once the write was done, want all three", vids)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A new volume is placed by how many volumes of its collection still take
// writes on each disk. Counting them does not wait for a write in progress,
// which on a disk that hangs would hold up every new volume of the server.
func TestAddVolumeDoesNotWaitForAWriteInProgress(t *testing.T) {
	store := newVidStampStore(t, t.TempDir())
	defer store.Close()
	store.SetVolumeSizeLimit(1 << 30)
	add := func(vid needle.VolumeId) error {
		return store.AddVolume(vid, "c", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0)
	}
	if err := add(1); err != nil {
		t.Fatal(err)
	}
	store.CollectHeartbeat()

	v := store.GetVolume(1)
	v.dataFileAccessLock.Lock()
	added := make(chan error, 1)
	go func() { added <- add(2) }()
	select {
	case err := <-added:
		if err != nil {
			t.Error(err)
		}
		v.dataFileAccessLock.Unlock()
	case <-time.After(10 * time.Second):
		t.Error("volume 2 waits for a write to volume 1")
		v.dataFileAccessLock.Unlock()
		<-added
	}
}
