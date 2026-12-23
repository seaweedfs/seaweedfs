package storage

import (
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// An index disk with no room for the .sdx used to leave a partial one, and the
// volume loaded without the needles it lacked.
func TestReadOnlyVolumeIndexesInMemoryWhenSortedFileDoesNotFit(t *testing.T) {
	const fullDevice = "/dev/full"
	if _, err := os.Stat(fullDevice); err != nil {
		t.Skipf("no %s: %v", fullDevice, err)
	}
	for _, canDelete := range []bool{false, true} {
		dir := t.TempDir()
		load := func() *Volume {
			t.Helper()
			v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			if err != nil {
				t.Fatalf("canDelete=%v: load volume: %v", canDelete, err)
			}
			return v
		}
		v := load()
		written := newRandomNeedle(1)
		if _, _, _, err := v.writeNeedle2(written, true, false, false); err != nil {
			t.Fatalf("write: %v", err)
		}
		if err := v.PersistReadOnly(true, canDelete); err != nil {
			t.Fatalf("persist read-only: %v", err)
		}
		v.Close()

		sdx := v.FileName(".sdx")
		for _, name := range []string{sdx, sdx + ".tmp"} {
			if err := os.Symlink(fullDevice, name); err != nil {
				t.Fatal(err)
			}
		}
		// The device must look older than the index, or it passes for a fresh .sdx.
		future := time.Now().Add(time.Hour)
		if err := os.Chtimes(v.FileName(".idx"), future, future); err != nil {
			t.Fatal(err)
		}

		v = load()
		defer v.Close()
		if !v.IsReadOnly() {
			t.Errorf("canDelete=%v: the volume came back writable", canDelete)
		}
		if _, err := v.readNeedle(&needle.Needle{Id: written.Id, Cookie: written.Cookie}, nil, nil); err != nil {
			t.Errorf("canDelete=%v: read: %v", canDelete, err)
		}
		// A copy of the volume reads the index through these.
		if _, idxSize, _ := v.FileStat(); idxSize != types.NeedleMapEntrySize {
			t.Errorf("canDelete=%v: index size = %d", canDelete, idxSize)
		}
		if key, _, _, err := v.nm.ReadIndexEntry(0); err != nil || key != written.Id {
			t.Errorf("canDelete=%v: first index entry = %v, %v", canDelete, key, err)
		}
		if _, err := os.Lstat(sdx + ".tmp"); !os.IsNotExist(err) {
			t.Errorf("canDelete=%v: partial sorted index left behind: %v", canDelete, err)
		}

		location := newTestLocation(10, false, 0)
		location.SetVolume(1, v)
		if canDelete {
			if _, err := v.deleteNeedle2(&needle.Needle{Id: written.Id, Cookie: written.Cookie}, false); err != nil {
				t.Errorf("delete: %v", err)
			}
		}
		if err := (&Store{Locations: []*DiskLocation{location}}).MarkVolumeWritable(1, false); err != nil {
			t.Fatalf("canDelete=%v: mark writable: %v", canDelete, err)
		}
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, false, false); err != nil {
			t.Errorf("canDelete=%v: write after marking writable: %v", canDelete, err)
		}
	}
}
