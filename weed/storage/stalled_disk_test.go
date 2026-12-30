package storage

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A heartbeat names a disk on which a write does not finish, and until it does a
// new volume goes to another disk.
func TestHeartbeatNamesAStalledDisk(t *testing.T) {
	limit := stalledWriteTime
	stalledWriteTime = 20 * time.Millisecond
	defer func() { stalledWriteTime = limit }()

	for name, write := range map[string]func(v *Volume) error{
		"write": func(v *Volume) error {
			_, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false)
			return err
		},
		"durable write": func(v *Volume) error {
			_, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, true, false)
			return err
		},
		"delete": func(v *Volume) error {
			_, err := v.deleteNeedle2(newEmptyNeedle(1), false)
			return err
		},
		"blob": func(v *Volume) error {
			blob := make([]byte, needle.GetActualSize(0, v.Version()))
			return v.WriteNeedleBlob(1, withNeedleId(blob, 1), 0)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
				[]string{t.TempDir(), t.TempDir()}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
				NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3,
				stats.DefaultDiskIOProbeConfig())
			defer store.Close()
			// the disk the volume went to
			add := func(vid needle.VolumeId) uint32 {
				if err := store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
					t.Fatal(err)
				}
				return store.GetVolume(vid).diskId
			}
			stalled := func() (disks []uint32) {
				for _, disk := range store.CollectHeartbeat().DiskTags {
					if disk.WriteStalled {
						disks = append(disks, disk.DiskId)
					}
				}
				return disks
			}
			first := add(1)
			if disks := stalled(); len(disks) != 0 {
				t.Fatalf("stalled disks %v before the write", disks)
			}

			v := store.GetVolume(1)
			v.dataFileAccessLock.RLock() // the write waits for this
			done := make(chan error, 1)
			go func() { done <- write(v) }()
			for deadline := time.Now().Add(10 * time.Second); !v.writeStalled(); time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the write does not count as stalled")
				}
			}
			if disks := stalled(); !slices.Equal(disks, []uint32{first}) {
				t.Errorf("stalled disks %v, want %d", disks, first)
			}
			for vid := needle.VolumeId(2); vid <= 4; vid++ {
				if disk := add(vid); disk == first {
					t.Errorf("volume %d was put on the stalled disk", vid)
				}
			}

			v.dataFileAccessLock.RUnlock()
			if err := <-done; err != nil {
				t.Error(err)
			}
			if disks := stalled(); len(disks) != 0 {
				t.Errorf("stalled disks %v once the write is done", disks)
			}
			if disk := add(5); disk != first {
				t.Errorf("volume 5 is on disk %d, want the emptier one %d", disk, first)
			}
		})
	}
}
