package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/stretchr/testify/require"
)

// hangDisk takes all the reads that the disk with dir may have, as reads that
// do not end do.
func hangDisk(t *testing.T, dir string) {
	before := backend.DiskHangTime
	backend.DiskHangTime = 20 * time.Millisecond
	t.Cleanup(func() { backend.DiskHangTime = before })
	reads := backend.DiskReadsOf(dir)
	for range backend.MaxDiskReads {
		require.NoError(t, reads.Begin())
		t.Cleanup(reads.End)
	}
}

// The disk that hangs has the index of the EC volume, and so does another one.
func TestReadEcShardNeedleWhileADiskHangs(t *testing.T) {
	store := newTestStore(t, 2)
	const vid = needle.VolumeId(7)
	hanging, good := store.Locations[0].Directory, store.Locations[1].Directory
	baseFileName, n := writeEcVolumeFiles(t, hanging, vid)
	for _, ext := range []string{".ecx", ".ecj", ".vif"} {
		data, err := os.ReadFile(baseFileName + ext)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(good, "7"+ext), data, 0o644))
	}
	for id := erasure_coding.ShardId(0); id < erasure_coding.TotalShardsCount; id++ {
		if ext := erasure_coding.ToExt(int(id)); id >= erasure_coding.ParityShardsCount {
			require.NoError(t, os.Rename(baseFileName+ext, filepath.Join(good, "7"+ext)))
		}
		require.NoError(t, store.MountEcShards("", vid, id, ""))
	}
	require.NoError(t, readWrittenEcNeedle(t, store, vid, n))

	hangDisk(t, hanging)
	require.NoError(t, readWrittenEcNeedle(t, store, vid, n))

	// not with the index of another encode run
	other, _ := store.Locations[1].FindEcVolume(vid)
	other.EncodeTsNs++
	require.ErrorIs(t, readWrittenEcNeedle(t, store, vid, n), backend.ErrDiskHangs)
	other.EncodeTsNs--

	// a delete that only the disk that hangs has recorded
	ev, _ := store.Locations[0].FindEcVolume(vid)
	require.NoError(t, ev.DeleteNeedleFromEcx(n.Id))
	require.ErrorIs(t, readWrittenEcNeedle(t, store, vid, n), ErrorDeleted)
}

// The index of a read-only volume is on its disk: a lookup that is refused there
// must not pass for one of a file that is absent. Get cannot tell the two apart, so
// it is not refused.
func TestReadOfAReadOnlyVolumeWhileItsDiskHangs(t *testing.T) {
	dir := t.TempDir()
	open := func() *Volume {
		v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		require.NoError(t, err)
		return v
	}
	v := open()
	n := newRandomNeedle(1)
	_, _, _, err := v.writeNeedle2(n, true, false, false)
	require.NoError(t, err)
	require.NoError(t, v.PersistReadOnly(true, false))
	v.Close()
	v = open()
	defer v.Close()
	require.IsType(t, &SortedFileNeedleMap{}, v.nm)

	hangDisk(t, dir)
	_, err = v.readNeedle(newEmptyNeedle(1), nil, nil)
	require.ErrorIs(t, err, backend.ErrDiskHangs)
	_, err = v.ReadNeedleHeader(n.Id, false)
	require.ErrorIs(t, err, backend.ErrDiskHangs)
	_, _, err = v.LookupNeedle(n.Id)
	require.ErrorIs(t, err, backend.ErrDiskHangs)
	_, err = v.doDeleteRequest(newEmptyNeedle(1))
	require.ErrorIs(t, err, backend.ErrDiskHangs)
	_, found := v.nm.Get(n.Id)
	require.True(t, found)
}
