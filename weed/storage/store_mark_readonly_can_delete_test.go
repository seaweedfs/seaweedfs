package storage

import (
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newSingleDirStore builds a single-disk store over dir, draining every notify
// channel so mount and unmount never block.
func newSingleDirStore(t *testing.T, dir string) *Store {
	t.Helper()
	require.NoError(t, os.MkdirAll(dir, 0o755))
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, "",
		NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3,
		stats.DefaultDiskIOProbeConfig())
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-store.NewVolumesChan:
			case <-store.DeletedVolumesChan:
			case <-store.NewEcShardsChan:
			case <-store.DeletedEcShardsChan:
			case <-store.StateUpdateChan:
			case <-done:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(done)
	})
	return store
}

// canDelete rejects writes, keeps accepting deletes, and survives a restart.
func TestMarkVolumeReadonlyCanDelete(t *testing.T) {
	dir := t.TempDir()
	store := newSingleDirStore(t, dir)
	const vid = needle.VolumeId(11)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	n1, n2 := newRandomNeedle(1), newRandomNeedle(2)
	_, err := store.WriteVolumeNeedle(vid, n1, true, false)
	require.NoError(t, err)
	_, err = store.WriteVolumeNeedle(vid, n2, true, false)
	require.NoError(t, err)

	require.NoError(t, store.MarkVolumeReadonly(vid, true, true))
	v := store.GetVolume(vid)
	require.True(t, v.noWriteCanDelete)
	require.False(t, v.noWriteOrDelete)
	require.True(t, v.IsReadOnly())

	_, err = store.WriteVolumeNeedle(vid, newRandomNeedle(3), true, false)
	require.Error(t, err, "writes must be rejected")
	_, err = store.DeleteVolumeNeedle(vid, n1, false)
	require.NoError(t, err, "deletes must still land")

	store.Close()
	store2 := newSingleDirStore(t, dir)
	v2 := store2.GetVolume(vid)
	require.NotNil(t, v2)
	require.True(t, v2.noWriteCanDelete)
	require.False(t, v2.noWriteOrDelete)

	_, err = store2.WriteVolumeNeedle(vid, newRandomNeedle(4), true, false)
	require.Error(t, err, "writes must stay rejected after restart")
	_, err = store2.DeleteVolumeNeedle(vid, n2, false)
	require.NoError(t, err, "deletes must still land after restart")

	// Downgrading to plain readonly clears the canDelete flag.
	require.NoError(t, store2.MarkVolumeReadonly(vid, false, true))
	require.True(t, v2.noWriteOrDelete)
	require.False(t, v2.noWriteCanDelete)
	_, err = store2.DeleteVolumeNeedle(vid, n2, false)
	require.Error(t, err, "plain readonly must reject deletes")

	// -writable clears the state again.
	require.NoError(t, store2.MarkVolumeWritable(vid, false))
	require.False(t, v2.IsReadOnly())
	n5 := newRandomNeedle(5)
	_, err = store2.WriteVolumeNeedle(vid, n5, true, false)
	require.NoError(t, err)

	// The master's transient canDelete mark keeps a strict freeze it raced,
	// but still applies to a writable volume.
	require.NoError(t, store2.MarkVolumeReadonly(vid, false, false))
	require.NoError(t, store2.MarkVolumeReadonly(vid, true, false))
	require.True(t, v2.noWriteOrDelete)
	require.False(t, v2.noWriteCanDelete)
	_, err = store2.DeleteVolumeNeedle(vid, n5, false)
	require.Error(t, err, "the strict freeze must keep rejecting deletes")
	require.NoError(t, store2.MarkVolumeWritable(vid, false))
	require.NoError(t, store2.MarkVolumeReadonly(vid, true, false))
	require.False(t, v2.noWriteOrDelete)
	require.True(t, v2.noWriteCanDelete)

	// The master's quarantine lift clears that mark but keeps a strict freeze.
	require.NoError(t, store2.MarkVolumeWritable(vid, true))
	require.False(t, v2.IsReadOnly())
	require.NoError(t, store2.MarkVolumeReadonly(vid, false, false))
	require.ErrorIs(t, store2.MarkVolumeWritable(vid, true), ErrVolumeStrictReadOnly)
	require.True(t, v2.noWriteOrDelete)
	store2.Close()
}

// Upgrading a volume that booted plain persisted-readonly to canDelete must
// reopen the O_RDONLY .idx for writing, or delete tombstones cannot append.
func TestMarkVolumeReadonlyCanDelete_AfterReadonlyBoot(t *testing.T) {
	dir := t.TempDir()
	store := newSingleDirStore(t, dir)
	const vid = needle.VolumeId(12)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	n := newRandomNeedle(1)
	_, err := store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)
	require.NoError(t, store.MarkVolumeReadonly(vid, false, true))
	store.Close()

	store2 := newSingleDirStore(t, dir)
	v := store2.GetVolume(vid)
	require.NotNil(t, v)
	require.True(t, v.noWriteOrDelete)
	_, err = store2.DeleteVolumeNeedle(vid, n, false)
	require.Error(t, err, "plain readonly must reject deletes")

	require.NoError(t, store2.MarkVolumeReadonly(vid, true, true))
	require.False(t, v.noWriteOrDelete)
	require.True(t, v.noWriteCanDelete)
	_, err = store2.DeleteVolumeNeedle(vid, n, false)
	require.NoError(t, err, "deletes must land once canDelete is set")
	store2.Close()
}

func TestMountVolumeAnnouncesReadOnlyState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		canDelete bool
	}{
		{name: "plain read-only"},
		{name: "read-only can delete", canDelete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
				[]string{dir}, []int32{100}, []util.MinFreeSpace{{}}, "",
				NeedleMapInMemory, []types.DiskType{types.HardDriveType}, nil, 3,
				stats.DefaultDiskIOProbeConfig())
			t.Cleanup(store.Close)
			const vid = needle.VolumeId(13)

			require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0,
				needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
			<-store.NewVolumesChan
			require.NoError(t, store.MarkVolumeReadonly(vid, tc.canDelete, true))
			require.NoError(t, store.UnmountVolume(vid))
			<-store.DeletedVolumesChan
			require.NoError(t, store.MountVolume(vid, nil))

			message := <-store.NewVolumesChan
			require.True(t, message.ReadOnly)
			require.Equal(t, tc.canDelete, message.ReadOnlyCanDelete)
		})
	}
}

func TestLowDiskVolumeReportsCanDelete(t *testing.T) {
	store := newSingleDirStore(t, t.TempDir())
	defer store.Close()
	const vid = needle.VolumeId(14)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	v := store.GetVolume(vid)
	n := newRandomNeedle(1)
	_, err := store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)

	store.Locations[0].isDiskSpaceLow.Store(true)
	_, message := v.ToVolumeInformationMessage(nil)
	require.True(t, message.ReadOnly)
	require.True(t, message.ReadOnlyCanDelete)
	require.Equal(t, message.ReadOnlyCanDelete, store.CollectHeartbeat().Volumes[0].ReadOnlyCanDelete)
	_, err = store.DeleteVolumeNeedle(vid, n, false)
	require.NoError(t, err)

	require.NoError(t, store.MarkVolumeReadonly(vid, false, false))
	_, message = v.ToVolumeInformationMessage(nil)
	require.True(t, message.ReadOnly)
	require.False(t, message.ReadOnlyCanDelete)
}

// After a restart a canDelete volume is served from .sdx; its deletes must
// still move the counters volume.deleteEmpty and vacuum read, and land them
// where the next reload would.
func TestMarkVolumeReadonlyCanDelete_CountsDeletesAfterRestart(t *testing.T) {
	dir := t.TempDir()
	store := newSingleDirStore(t, dir)
	const vid = needle.VolumeId(13)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	needles := []*needle.Needle{newRandomNeedle(1), newRandomNeedle(2), newRandomNeedle(3)}
	for _, n := range needles {
		_, err := store.WriteVolumeNeedle(vid, n, true, false)
		require.NoError(t, err)
	}
	require.NoError(t, store.MarkVolumeReadonly(vid, true, true))
	store.Close()

	store2 := newSingleDirStore(t, dir)
	v := store2.GetVolume(vid)
	require.NotNil(t, v)
	require.IsType(t, &SortedFileNeedleMap{}, v.nm)
	for _, n := range needles {
		_, err := store2.DeleteVolumeNeedle(vid, n, false)
		require.NoError(t, err)
	}
	counters := func(v *Volume) [4]uint64 {
		return [4]uint64{v.FileCount(), v.DeletedCount(), v.ContentSize(), v.DeletedSize()}
	}
	afterDeletes := counters(v)
	require.Equal(t, uint64(len(needles)), afterDeletes[0])
	require.Equal(t, afterDeletes[0], afterDeletes[1], "an emptied volume must report every file deleted")
	require.Equal(t, afterDeletes[2], afterDeletes[3])
	store2.Close()

	store3 := newSingleDirStore(t, dir)
	v3 := store3.GetVolume(vid)
	require.NotNil(t, v3)
	require.Equal(t, afterDeletes, counters(v3))
	store3.Close()
}

// A write accepted before the stop would be lost if the mount is undone.
func TestVolumeMountedStoppedRefusesWritesUntilResumed(t *testing.T) {
	store := newSingleDirStore(t, t.TempDir())
	const vid = needle.VolumeId(12)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	require.NoError(t, store.UnmountVolume(vid))

	location := store.Locations[0]
	prepared := false
	require.True(t, location.LoadVolume(0, vid, NeedleMapInMemory, nil, true, func(*Volume) {
		prepared = true
		_, found := location.FindVolume(vid)
		require.False(t, found, "the volume can be found before it is prepared")
	}))
	require.True(t, prepared)
	require.NoError(t, store.UnmountVolume(vid))

	require.NoError(t, store.MountVolumeAt(location, vid, nil, func(v *Volume) { v.StopWrites() }))
	_, err := store.WriteVolumeNeedle(vid, newRandomNeedle(1), true, false)
	require.Error(t, err)
	store.ResumeVolumeWrites(store.GetVolume(vid))
	_, err = store.WriteVolumeNeedle(vid, newRandomNeedle(1), true, false)
	require.NoError(t, err)
}

// A volume that closes under a delete has left the server. ErrorNotFound would
// tell the filer that the file is deleted already.
func TestDeleteFromAVolumeThatCloses(t *testing.T) {
	store := newSingleDirStore(t, t.TempDir())
	const vid = needle.VolumeId(12)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	n := newRandomNeedle(1)
	_, err := store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)

	size, err := store.DeleteVolumeNeedle(vid, newRandomNeedle(2), false)
	require.NoError(t, err, "a file that is not there")
	require.Zero(t, size)

	store.GetVolume(vid).Close()
	for _, fsync := range []bool{false, true} {
		_, err = store.DeleteVolumeNeedle(vid, n, fsync)
		require.EqualError(t, err, "volume 12 not found on localhost:8080")
	}
}
