package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestAddVolumeThatFailsLeavesNoFiles(t *testing.T) {
	dir, idxDir := t.TempDir(), filepath.Join(t.TempDir(), "idx")
	if err := os.Mkdir(idxDir, 0755); err != nil {
		t.Fatal(err)
	}
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{10}, []util.MinFreeSpace{{}}, idxDir, NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	defer store.Close()
	add := func(vid needle.VolumeId) error {
		return store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 1<<20, needle.GetCurrentVersion(), 0, types.HardDriveType, 3)
	}
	files := func() []string {
		names, err := filepath.Glob(filepath.Join(dir, "[0-9]*"))
		if err != nil {
			t.Fatal(err)
		}
		return names
	}

	// the .dat is made first, then the index has nowhere to go
	if err := os.Remove(idxDir); err != nil {
		t.Fatal(err)
	}
	if err := add(1); err == nil {
		t.Fatal("a volume without an index was created")
	}
	if left := files(); len(left) != 0 {
		t.Fatalf("the failed volume left %v", left)
	}

	// what was there before the attempt stays, also beside the index
	if err := os.Mkdir(idxDir, 0755); err != nil {
		t.Fatal(err)
	}
	earlier := []string{filepath.Join(dir, "2.dat"), filepath.Join(idxDir, "3.vif")}
	for _, name := range earlier {
		if err := os.WriteFile(name, []byte("other data"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	for vid, index := range map[needle.VolumeId]string{2: "2.idx", 3: "3.idx"} {
		// an index that cannot be made
		if err := os.Symlink(filepath.Join(idxDir, "gone", index), filepath.Join(idxDir, index)); err != nil {
			t.Fatal(err)
		}
		if err := add(vid); err == nil {
			t.Fatalf("volume %d was created without an index", vid)
		}
	}
	for _, name := range earlier {
		if !util.FileExists(name) {
			t.Errorf("%s from before the attempt was removed", name)
		}
	}

	// so does a link to a disk that is not mounted
	link := filepath.Join(dir, "4.dat")
	if err := os.Symlink(filepath.Join(dir, "gone", "4.dat"), link); err != nil {
		t.Fatal(err)
	}
	if err := add(4); err == nil {
		t.Fatal("volume 4 was created through a link to nowhere")
	}
	if _, err := os.Lstat(link); err != nil {
		t.Errorf("the link from before the attempt was removed: %v", err)
	}
}
