package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An encode makes the shards of a volume and deletes the volume at the end. If
// the volume server is started again between the two, it loads the shards only.
func TestDeleteVolumeBesideTheShardsMadeFromIt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		size   int64 // of the .dat, over what the encode recorded
		source bool
	}{
		{"source", 0, true},
		{"another volume", 8, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir, vid := t.TempDir(), needle.VolumeId(57)
			base, n := writeEcVolumeFiles(t, dir, vid)
			store := startEcTestStore(t, dir)
			ecVolume, _ := store.FindEcVolume(vid)
			if err := os.WriteFile(base+".dat", make([]byte, ecVolume.DatFileSize()+tc.size), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(base+".idx", make([]byte, 16), 0o644); err != nil {
				t.Fatal(err)
			}

			err := store.DeleteVolume(vid, false, false, false)
			if tc.source && err != nil || !tc.source && !errors.Is(err, ErrVolumeNotFound) {
				t.Errorf("DeleteVolume = %v", err)
			}
			for _, ext := range []string{".dat", ".idx"} {
				if there := util.FileExists(base + ext); there == tc.source {
					t.Errorf("%s is there after the delete = %v, want %v", ext, there, !tc.source)
				}
			}
			if !util.FileExists(base + ".vif") {
				t.Error("the .vif of the shards was deleted")
			}
			if err := readEcNeedleBack(t, store, vid, n); err != nil {
				t.Errorf("read from the shards: %v", err)
			}
		})
	}
}

// The .dat stays while the index disk refuses, so that the delete can be
// repeated.
func TestDeleteVolumeBesideItsShardsAgainAfterTheIndexDiskRefused(t *testing.T) {
	dir, idxDir, vid := t.TempDir(), t.TempDir(), needle.VolumeId(57)
	base, _ := writeEcVolumeFiles(t, dir, vid)
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, idxDir,
		NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	ecVolume, found := store.FindEcVolume(vid)
	if !found {
		t.Fatal("no ec volume")
	}
	idx := VolumeFileName(idxDir, "", int(vid)) + ".idx"
	if err := os.WriteFile(base+".dat", make([]byte, ecVolume.DatFileSize()), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(idx, make([]byte, 16), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := os.Chmod(idxDir, 0o555); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(idxDir, 0o755) })
	if os.WriteFile(filepath.Join(idxDir, "probe"), nil, 0o644) == nil {
		t.Skip("directory permissions are not enforced here")
	}
	if err := store.DeleteVolume(vid, false, false, false); err == nil {
		t.Fatal("the delete succeeded with the .idx left")
	}
	if !util.FileExists(base + ".dat") {
		t.Fatal("the .dat is gone, a retry finds nothing")
	}
	if err := os.Chmod(idxDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := store.DeleteVolume(vid, false, false, false); err != nil {
		t.Fatal(err)
	}
	if util.FileExists(base+".dat") || util.FileExists(idx) {
		t.Error("the source is still there")
	}
}

// The loaded copy on one disk is not all that a delete of the volume removes.
func TestDeleteVolumeAlsoRemovesTheSourceBesideShardsOnAnotherDisk(t *testing.T) {
	loaded, hidden, vid := t.TempDir(), t.TempDir(), needle.VolumeId(57)
	v, err := NewVolume(loaded, loaded, "", vid, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	v.Close()
	base, n := writeEcVolumeFiles(t, hidden, vid)
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{loaded, hidden}, []int32{100, 100}, []util.MinFreeSpace{{}, {}}, "",
		NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	ecVolume, found := store.FindEcVolume(vid)
	if !found || !store.HasVolume(vid) {
		t.Fatal("want a loaded copy and shards")
	}
	if err := os.WriteFile(base+".dat", make([]byte, ecVolume.DatFileSize()), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := store.DeleteVolume(vid, false, false, false); err != nil {
		t.Fatal(err)
	}
	if store.HasVolume(vid) || util.FileExists(base+".dat") {
		t.Error("a copy of the volume is still there")
	}
	if err := readEcNeedleBack(t, store, vid, n); err != nil {
		t.Errorf("read from the shards: %v", err)
	}
}
