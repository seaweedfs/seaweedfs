//go:build !windows

package storage

import (
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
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
	store.UpdateLastSeenTopologyId("cluster-a")

	// opening a pipe for writing waits for a reader
	pipe := filepath.Join(hanging, vidStampFileName+".tmp")
	if err := syscall.Mkfifo(pipe, 0600); err != nil {
		t.Skipf("mkfifo: %v", err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		store.UpdateLastSeenTopologyId("cluster-b")
		store.UpdateLastSeenTopologyId("cluster-a")
		if !store.vidStampDirty.Load() {
			t.Error("the stamp that hangs may still replace the one written before it")
		}
		store.UpdateMaxVolumeIdSeen(42)
		store.UpdateMaxVolumeIdSeen(43)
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

// A stamp can be in place and its write still fail, when the directory does not
// sync. The disk then does not have the stamp from before it.
func TestVidStampIsWrittenAgainAfterAFailedWrite(t *testing.T) {
	dir := t.TempDir()
	store := newVidStampStore(t, dir)
	defer store.Close()
	store.UpdateLastSeenTopologyId("cluster-a")

	// a directory in the way fails the write
	blocked := filepath.Join(dir, vidStampFileName+".tmp")
	if err := os.Mkdir(blocked, 0700); err != nil {
		t.Fatal(err)
	}
	store.UpdateLastSeenTopologyId("cluster-b")
	// what a write leaves that failed after the rename
	if err := os.WriteFile(filepath.Join(dir, vidStampFileName), []byte(`{"topologyId":"cluster-b"}`), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(blocked); err != nil {
		t.Fatal(err)
	}
	store.UpdateLastSeenTopologyId("cluster-a")
	if stamp, err := readVidStamp(dir); err != nil || stamp.TopologyId != "cluster-a" {
		t.Errorf("stamp after a failed write: %+v, %v, want cluster-a", stamp, err)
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
	reported := func() (vids []uint32, maxFileKey uint64) {
		report := make(chan *master_pb.Heartbeat, 1)
		go func() { report <- store.CollectHeartbeat() }()
		select {
		case heartbeat := <-report:
			for _, v := range heartbeat.Volumes {
				vids = append(vids, v.Id)
			}
			slices.Sort(vids)
			return vids, heartbeat.MaxFileKey
		case <-time.After(10 * time.Second):
			t.Error("the report waits for the write that hangs")
			return nil, 0
		}
	}
	hanging, written := store.GetVolume(2), store.GetVolume(3)
	if _, _, _, err := hanging.writeNeedle2(newRandomNeedle(77), true, false, false); err != nil {
		t.Fatal(err)
	}
	if vids, _ := reported(); !slices.Equal(vids, []uint32{1, 2, 3}) {
		t.Fatalf("reported %v, want all three", vids)
	}

	hanging.dataFileAccessLock.Lock()
	store.ResetVolumeReporting()
	for written.refreshing.Load() {
		time.Sleep(time.Millisecond)
	}
	written.dataFileAccessLock.Lock()
	if vids, maxFileKey := reported(); !slices.Equal(vids, []uint32{1, 3}) || maxFileKey != 77 {
		t.Errorf("first report: %v and needle ids up to %d, want 1 and 3, up to 77", vids, maxFileKey)
	}
	written.dataFileAccessLock.Unlock()
	hanging.dataFileAccessLock.Unlock()
	for i := 0; ; i++ {
		store.RequestFullVolumeList()
		vids, _ := reported()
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
	defer v.dataFileAccessLock.Unlock()
	for i, status := range []string{"known", "not known"} {
		if status == "not known" {
			v.forgetStatus()
		}
		vid := needle.VolumeId(2 + i)
		added := make(chan error, 1)
		go func() { added <- add(vid) }()
		select {
		case err := <-added:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("volume %d waits for a write to volume 1, whose status is %s", vid, status)
		}
	}
}
