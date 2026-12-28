package storage

import (
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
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
