package storage

import (
	"os"
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// readOnlyFile is a .dat on a filesystem that turned read-only.
type readOnlyFile struct{ backend.BackendStorageFile }

func (f readOnlyFile) WriteAt([]byte, int64) (int, error) {
	return 0, &os.PathError{Op: "write", Path: f.Name(), Err: syscall.EROFS}
}

func (f readOnlyFile) Truncate(int64) error {
	return &os.PathError{Op: "truncate", Path: f.Name(), Err: syscall.EROFS}
}

// Linux makes a filesystem read-only when it finds an error in it. The first
// write that finds out stops the writes to all volumes there, so that the master
// assigns others. What they hold can still be read.
func TestDiskThatTurnsReadOnlyStopsTheWritesToItsVolumes(t *testing.T) {
	bad, good := t.TempDir(), t.TempDir()
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{bad, good}, []int32{10, 10}, []util.MinFreeSpace{{}, {}}, "",
		NeedleMapInMemory, []types.DiskType{types.HardDriveType, types.HardDriveType}, nil, 3,
		stats.DefaultDiskIOProbeConfig())
	defer store.Close()
	for vid := needle.VolumeId(1); vid <= 4; vid++ {
		require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	}
	var onBad, onGood []*Volume
	for vid := needle.VolumeId(1); vid <= 4; vid++ {
		if v := store.GetVolume(vid); v.location == store.Locations[0] {
			onBad = append(onBad, v)
		} else {
			onGood = append(onGood, v)
		}
	}
	require.Len(t, onBad, 2)
	readOnly := func() (vids []needle.VolumeId, maxVolumes uint32) {
		heartbeat := store.CollectHeartbeat()
		for _, v := range heartbeat.Volumes {
			if v.ReadOnly {
				require.False(t, v.ReadOnlyCanDelete)
				vids = append(vids, needle.VolumeId(v.Id))
			}
		}
		slices.Sort(vids)
		return vids, heartbeat.MaxVolumeCounts[""]
	}
	n := newRandomNeedle(1)
	_, _, _, err := onBad[0].writeNeedle2(n, true, false, false)
	require.NoError(t, err)
	vids, maxVolumes := readOnly()
	require.Empty(t, vids)
	require.EqualValues(t, 20, maxVolumes)

	onBad[0].DataBackend = readOnlyFile{onBad[0].DataBackend}
	_, _, _, err = onBad[0].writeNeedle2(newRandomNeedle(2), true, false, false)
	require.Error(t, err)

	store.RequestFullVolumeList()
	vids, maxVolumes = readOnly()
	require.Equal(t, []needle.VolumeId{onBad[0].Id, onBad[1].Id}, vids)
	require.EqualValues(t, 12, maxVolumes, "the disk offers no free slots")
	for _, v := range onBad {
		require.ErrorIs(t, v.CheckWritable(), ErrorReadOnly)
	}
	for _, v := range onGood {
		require.NoError(t, v.CheckWritable())
	}
	for vid := needle.VolumeId(5); vid <= 6; vid++ {
		require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
		require.Same(t, store.Locations[1], store.GetVolume(vid).location, "volume %d", vid)
	}
	read := &needle.Needle{Id: n.Id, Cookie: n.Cookie}
	_, err = onBad[0].readNeedle(read, nil, nil)
	require.NoError(t, err)
	require.Equal(t, n.Data, read.Data)

	// the check that runs every minute finds the folder writable
	store.Locations[0].checkReadOnly()
	store.RequestFullVolumeList()
	vids, maxVolumes = readOnly()
	require.Empty(t, vids)
	require.EqualValues(t, 20, maxVolumes)
}
