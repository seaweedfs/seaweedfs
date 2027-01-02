package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// A commit that fails after it closed the files leaves a volume that serves
// again once the cause is gone, without a restart.
func TestVolumeReopensAfterFailedVacuumCommit(t *testing.T) {
	for name, kind := range map[string]NeedleMapKind{"memory": NeedleMapInMemory, "leveldb": NeedleMapLevelDb} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			v, err := NewVolume(dir, dir, "", 1, kind, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
			require.NoError(t, err)
			defer v.Close()
			for id := uint64(1); id <= 3; id++ {
				_, _, _, err := v.writeNeedle2(newRandomNeedle(id), true, false, false)
				require.NoError(t, err)
			}
			_, err = v.deleteNeedle2(newEmptyNeedle(1), false)
			require.NoError(t, err)
			require.NoError(t, v.CompactByIndex(nil))

			// The commit marker cannot be written.
			blocker := filepath.Join(v.FileName(".cpc"), "blocker")
			require.NoError(t, os.MkdirAll(blocker, 0755))
			store := &Store{Locations: []*DiskLocation{{volumes: map[needle.VolumeId]*Volume{1: v}}}}
			_, _, err = store.CommitCompactVolume(1)
			require.Error(t, err)
			require.NoError(t, os.RemoveAll(v.FileName(".cpc")))

			require.Eventually(t, func() bool {
				_, err := v.readNeedle(newEmptyNeedle(3), nil, nil)
				return err == nil
			}, 10*time.Second, 20*time.Millisecond)
			_, err = v.readNeedle(newEmptyNeedle(1), nil, nil)
			require.Error(t, err)
			_, _, _, err = v.writeNeedle2(newRandomNeedle(4), true, false, false)
			require.NoError(t, err)
			_, err = v.readNeedle(newEmptyNeedle(2), nil, nil)
			require.NoError(t, err)
		})
	}
}
