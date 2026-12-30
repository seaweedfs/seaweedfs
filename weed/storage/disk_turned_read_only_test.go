package storage

import (
	"fmt"
	"os"
	"slices"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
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

// readOnlySync is a .dat on a filesystem that turned read-only once the page
// cache had taken the write.
type readOnlySync struct{ backend.BackendStorageFile }

func (f readOnlySync) Sync() error {
	return &os.PathError{Op: "sync", Path: f.Name(), Err: syscall.EROFS}
}

// readOnlyIndex is an .idx on a filesystem that turned read-only.
type readOnlyIndex struct{ NeedleMapper }

func (readOnlyIndex) Put(types.NeedleId, types.Offset, types.Size) error {
	return fmt.Errorf("cannot write to indexfile: %w", syscall.EROFS)
}

func (readOnlyIndex) Delete(types.NeedleId, types.Offset) error {
	return fmt.Errorf("cannot write to indexfile: %w", syscall.EROFS)
}

func (readOnlyIndex) Sync() error {
	return fmt.Errorf("cannot sync indexfile: %w", syscall.EROFS)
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
		require.Error(t, v.CheckDeletable())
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
	store.Locations[0].checkReadOnly(false)
	store.RequestFullVolumeList()
	vids, maxVolumes = readOnly()
	require.Empty(t, vids)
	require.EqualValues(t, 20, maxVolumes)
}

// newVolumeOnADisk returns a volume of a disk location with one needle in it.
func newVolumeOnADisk(t *testing.T) (*Volume, *needle.Needle) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	t.Cleanup(v.Close)
	v.location = &DiskLocation{Directory: dir, IdxDirectory: dir}
	n := newRandomNeedle(1)
	_, _, _, err = v.writeNeedle2(n, true, false, false)
	require.NoError(t, err)
	return v, n
}

// The index can be on a filesystem of its own, and that one turns read-only.
func TestIndexThatTurnsReadOnlyStopsTheWrites(t *testing.T) {
	for name, change := range map[string]func(v *Volume, n *needle.Needle) error{
		"write": func(v *Volume, _ *needle.Needle) error {
			_, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, false, false)
			return err
		},
		"sync": func(v *Volume, _ *needle.Needle) error {
			return v.SyncToDisk()
		},
		"delete": func(v *Volume, n *needle.Needle) error {
			_, err := v.deleteNeedle2(&needle.Needle{Id: n.Id, Cookie: n.Cookie}, false)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			v, n := newVolumeOnADisk(t)
			v.nm = readOnlyIndex{v.nm}
			require.Error(t, change(v, n))
			require.True(t, v.location.isReadOnly())
		})
	}
}

// The page cache can take a durable change, and only its sync finds the
// filesystem read-only.
func TestSyncThatFindsTheDiskReadOnlyStopsTheWrites(t *testing.T) {
	for name, change := range map[string]func(v *Volume, n *needle.Needle) error{
		"write in a batch": func(v *Volume, _ *needle.Needle) error {
			_, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, true, false)
			return err
		},
		"write on its own": func(v *Volume, _ *needle.Needle) error {
			_, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, true, true)
			return err
		},
		"delete in a batch": func(v *Volume, n *needle.Needle) error {
			_, err := v.deleteNeedle2(&needle.Needle{Id: n.Id, Cookie: n.Cookie}, true)
			return err
		},
		"delete on its own": func(v *Volume, n *needle.Needle) error {
			_, err := v.syncDelete(&needle.Needle{Id: n.Id, Cookie: n.Cookie}, true)
			return err
		},
		"sync of the volume": func(v *Volume, _ *needle.Needle) error {
			return v.SyncToDisk()
		},
	} {
		t.Run(name, func(t *testing.T) {
			v, n := newVolumeOnADisk(t)
			v.DataBackend = readOnlySync{v.DataBackend}
			require.ErrorIs(t, change(v, n), syscall.EROFS)
			require.True(t, v.location.isReadOnly())
		})
	}
}

// The check tries out whether the disk takes writes. A write can find it
// read-only between that and the check saying so, and the disk may answer the
// try with another error.
func TestOnlyALaterSuccessClearsAReadOnlyMark(t *testing.T) {
	l := &DiskLocation{}
	l.foundReadOnly()
	seen := l.turnedReadOnly.Load()
	l.foundReadOnly()
	l.settleReadOnly(seen, nil)
	require.True(t, l.isReadOnly(), "a write found the disk read-only after the try")

	l.settleReadOnly(l.turnedReadOnly.Load(), &os.PathError{Op: "open", Path: "x", Err: syscall.EIO})
	require.True(t, l.isReadOnly(), "a file that could not be created says nothing good")

	l.settleReadOnly(l.turnedReadOnly.Load(), nil)
	require.False(t, l.isReadOnly())

	l.foundReadOnly()
	seen = l.turnedReadOnly.Load()
	l.settleReadOnly(seen, nil)
	l.foundReadOnly()
	l.settleReadOnly(seen, nil)
	require.True(t, l.isReadOnly(), "found again after another check had cleared the mark")
}
