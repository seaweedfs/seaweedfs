package storage

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// newVolumeWithGarbage writes live+deleted needles and deletes the first
// deleted ones, so the volume carries that much garbage on disk.
func newVolumeWithGarbage(t *testing.T, live, deleted int) *Volume {
	t.Helper()
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("NewVolume: %v", err)
	}
	t.Cleanup(v.Close)
	for i := 1; i <= live+deleted; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(uint64(i)), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	for i := 1; i <= deleted; i++ {
		if _, err := v.deleteNeedle2(newEmptyNeedle(uint64(i)), false); err != nil {
			t.Fatalf("delete needle %d: %v", i, err)
		}
	}
	return v
}

func stubCompactionDiskFree(t *testing.T, free uint64) {
	t.Helper()
	prev := compactionDiskFree
	compactionDiskFree = func(string) uint64 { return free }
	t.Cleanup(func() { compactionDiskFree = prev })
}

func TestCompactionSpaceNeeded_CountsLiveBytesNotVolumeSize(t *testing.T) {
	v := newVolumeWithGarbage(t, 20, 2000)
	datSize, idxSize, _ := v.FileStat()
	liveContent := int64(v.ContentSize() - v.DeletedSize())

	dataBytes, indexBytes := compactionSpaceNeeded(v, 0)

	if dataBytes < liveContent+super_block.SuperBlockSize {
		t.Fatalf("data estimate %d does not cover the %d live content bytes plus the superblock", dataBytes, liveContent)
	}
	if indexBytes < 20*types.NeedleMapEntrySize {
		t.Fatalf("index estimate %d does not cover 20 live entries", indexBytes)
	}
	if dataBytes+indexBytes >= int64(datSize+idxSize) {
		t.Fatalf("space needed %d is not below the current volume size %d: a mostly-garbage volume must not require its own size to compact", dataBytes+indexBytes, datSize+idxSize)
	}
}

func TestCompactionSpaceNeeded_AllGarbageNeedsAlmostNothing(t *testing.T) {
	v := newVolumeWithGarbage(t, 0, 2000)
	datSize, _, _ := v.FileStat()

	dataBytes, indexBytes := compactionSpaceNeeded(v, 0)

	if needed := dataBytes + indexBytes; needed > int64(datSize)/10 {
		t.Fatalf("an all-garbage volume of %d bytes still asks for %d bytes", datSize, needed)
	}
}

func TestCompactionSpaceNeeded_NeverAboveCurrentVolume(t *testing.T) {
	// Nothing deleted: the estimate may not exceed what is already on disk.
	v := newVolumeWithGarbage(t, 200, 0)
	datSize, idxSize, _ := v.FileStat()

	dataBytes, indexBytes := compactionSpaceNeeded(v, 0)

	if dataBytes > int64(datSize) || indexBytes > int64(idxSize) {
		t.Fatalf("estimate data=%d index=%d exceeds the current files data=%d index=%d", dataBytes, indexBytes, datSize, idxSize)
	}
}

func TestCompactionSpaceNeeded_PreallocateWinsForDataOnly(t *testing.T) {
	// The new .dat is preallocated to this size; the rebuilt index is a
	// separate file and still needs its own room.
	v := newVolumeWithGarbage(t, 5, 5)
	const preallocate = int64(1) << 30

	dataBytes, indexBytes := compactionSpaceNeeded(v, preallocate)

	if dataBytes != preallocate {
		t.Fatalf("data estimate %d, want the preallocate size %d", dataBytes, preallocate)
	}
	if indexBytes < 5*types.NeedleMapEntrySize {
		t.Fatalf("index estimate %d does not cover 5 live entries", indexBytes)
	}
}

func TestEnsureCompactVolumeSpace_FullDiskWithGarbage(t *testing.T) {
	// The disk-full case from #11516: free space is far below the volume's
	// size, but well above what compacting its live needles will write.
	v := newVolumeWithGarbage(t, 20, 2000)
	datSize, idxSize, _ := v.FileStat()
	dataBytes, indexBytes := compactionSpaceNeeded(v, 0)
	needed := dataBytes + indexBytes
	if uint64(needed) >= datSize+idxSize {
		t.Fatalf("test setup: estimate %d is not below volume size %d", needed, datSize+idxSize)
	}

	stubCompactionDiskFree(t, uint64(needed))
	if err := ensureCompactVolumeSpace(v, 0); err != nil {
		t.Fatalf("free %d covers the estimate %d, volume is %d: unexpected %v", needed, needed, datSize+idxSize, err)
	}

	stubCompactionDiskFree(t, uint64(needed)-1)
	err := ensureCompactVolumeSpace(v, 0)
	if !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("free %d below the estimate %d: got %v, want ErrInsufficientSpace", needed-1, needed, err)
	}
}

func TestEnsureCompactVolumeSpace_SeparateIndexDisk(t *testing.T) {
	dataDir, idxDir := t.TempDir(), t.TempDir()
	v, err := NewVolume(dataDir, idxDir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("NewVolume: %v", err)
	}
	t.Cleanup(v.Close)
	for i := 1; i <= 50; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(uint64(i)), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	dataBytes, indexBytes := compactionSpaceNeeded(v, 0)

	free := map[string]uint64{dataDir: uint64(dataBytes), idxDir: uint64(indexBytes)}
	prevFree, prevSame := compactionDiskFree, compactionSameFilesystem
	compactionDiskFree = func(dir string) uint64 { return free[dir] }
	compactionSameFilesystem = func(string, string) bool { return false }
	t.Cleanup(func() { compactionDiskFree, compactionSameFilesystem = prevFree, prevSame })

	if err := ensureCompactVolumeSpace(v, 0); err != nil {
		t.Fatalf("each disk covers its own share: unexpected %v", err)
	}
	// Plenty of room on the data disk cannot make up for a full index disk.
	free[dataDir] = uint64(dataBytes) * 10
	free[idxDir] = uint64(indexBytes) - 1
	if err := ensureCompactVolumeSpace(v, 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("full index disk: got %v, want ErrInsufficientSpace", err)
	}

	// Two directories on one filesystem draw on the same free space, so the
	// data and the index estimates must be covered together.
	compactionSameFilesystem = func(string, string) bool { return true }
	free[dataDir] = uint64(dataBytes+indexBytes) - 1
	free[idxDir] = uint64(dataBytes+indexBytes) - 1
	if err := ensureCompactVolumeSpace(v, 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("shared filesystem short of the sum: got %v, want ErrInsufficientSpace", err)
	}
	free[dataDir] = uint64(dataBytes + indexBytes)
	free[idxDir] = uint64(dataBytes + indexBytes)
	if err := ensureCompactVolumeSpace(v, 0); err != nil {
		t.Fatalf("shared filesystem covering the sum: unexpected %v", err)
	}
	// A mount point the identity check cannot see: the index directory
	// reports its own, smaller pool and must still be checked.
	free[idxDir] = uint64(indexBytes) - 1
	if err := ensureCompactVolumeSpace(v, 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("index mount point short of the index: got %v, want ErrInsufficientSpace", err)
	}
}

func TestSameFilesystem(t *testing.T) {
	dir := t.TempDir()
	if !sameFilesystem(dir, dir) {
		t.Fatal("a directory is on its own filesystem")
	}
	if !sameFilesystem(dir, filepath.Join(dir, "missing")) {
		t.Fatal("an unreadable path must be treated as shared, so the check asks for the sum")
	}
}

// The estimate may not fall below the current .dat size: an all-live
// volume's compacted copy is byte-for-byte its current one.
func TestCompactionSpaceNeededCoversNeedleFraming(t *testing.T) {
	dir := t.TempDir()

	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()

	for i := 1; i <= 100; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(uint64(i)), true, false, false); err != nil {
			t.Fatalf("write needle %d: %v", i, err)
		}
	}
	datSize, _, _ := v.FileStat()

	dataBytes, _ := compactionSpaceNeeded(v, 0)
	if dataBytes < int64(datSize) {
		t.Fatalf("estimate %d below .dat size %d for an all-live volume: missing per-needle framing", dataBytes, datSize)
	}
}

// disk_space_low is only reported when low space is the sole read-only cause.
func TestCheckCompactVolumeDiskLowSoleCauseOnly(t *testing.T) {
	dir := t.TempDir()
	store := newSingleDirStore(t, dir)
	defer store.Close()
	const vid = needle.VolumeId(7)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))

	_, low, _, err := store.CheckCompactVolume(vid)
	require.NoError(t, err)
	require.False(t, low)

	store.Locations[0].isDiskSpaceLow.Store(true)
	_, low, _, err = store.CheckCompactVolume(vid)
	require.NoError(t, err)
	require.True(t, low)

	require.NoError(t, store.MarkVolumeReadonly(vid, false, false))
	_, low, _, err = store.CheckCompactVolume(vid)
	require.NoError(t, err)
	require.False(t, low)
}

// can_delete_mark is reported for a readonlyCanDelete mark with nothing that
// refuses deletes: low disk space does not hide it, a plain read-only mark or
// an I/O quarantine does.
func TestCheckCompactVolumeCanDeleteMark(t *testing.T) {
	dir := t.TempDir()
	store := newSingleDirStore(t, dir)
	defer store.Close()
	const vid = needle.VolumeId(8)
	require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	check := func() (low, mark bool) {
		t.Helper()
		_, low, mark, err := store.CheckCompactVolume(vid)
		require.NoError(t, err)
		return low, mark
	}

	_, mark := check()
	require.False(t, mark, "a writable volume carries no mark")

	require.NoError(t, store.MarkVolumeReadonly(vid, true, false))
	_, mark = check()
	require.True(t, mark)

	store.Locations[0].isDiskSpaceLow.Store(true)
	low, mark := check()
	require.False(t, low, "the mark is a read-only cause besides low disk space")
	require.True(t, mark, "low disk space does not hide the mark")
	store.Locations[0].isDiskSpaceLow.Store(false)

	require.NoError(t, store.MarkVolumeReadonly(vid, false, false))
	_, mark = check()
	require.False(t, mark, "a plain read-only mark refuses deletes")

	require.NoError(t, store.MarkVolumeReadonly(vid, true, false))
	store.GetVolume(vid).markIoUnavailable(errors.New("injected"))
	_, mark = check()
	require.False(t, mark, "an I/O quarantine wins over the mark")
}

// Compacting a readonlyCanDelete volume keeps the mark: writes stay refused,
// deletes keep landing, and a persisted mark survives a restart.
func TestCompactKeepsReadonlyCanDeleteMark(t *testing.T) {
	for _, persist := range []bool{false, true} {
		name := "memory"
		if persist {
			name = "persisted"
		}
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			store := newSingleDirStore(t, dir)
			const vid = needle.VolumeId(13)
			require.NoError(t, store.AddVolume(vid, "", NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
			var needles []*needle.Needle
			for i := uint64(1); i <= 6; i++ {
				n := newRandomNeedle(i)
				_, err := store.WriteVolumeNeedle(vid, n, true, false)
				require.NoError(t, err)
				needles = append(needles, n)
			}
			require.NoError(t, store.MarkVolumeReadonly(vid, true, persist))
			for _, n := range needles[:3] {
				_, err := store.DeleteVolumeNeedle(vid, n, false)
				require.NoError(t, err)
			}
			ratio, _, mark, err := store.CheckCompactVolume(vid)
			require.NoError(t, err)
			require.True(t, mark)
			require.Greater(t, ratio, 0.0, "precondition: the deletes left garbage")

			require.NoError(t, store.CompactVolume(vid, 0, 0, nil))
			readOnly, _, err := store.CommitCompactVolume(vid)
			require.NoError(t, err)
			require.True(t, readOnly)

			ratio, _, mark, err = store.CheckCompactVolume(vid)
			require.NoError(t, err)
			require.True(t, mark, "the compaction must keep the mark")
			require.Zero(t, ratio, "the compaction reclaimed the deletes")
			_, noWriteOrDelete, noWriteCanDelete, _ := store.GetVolume(vid).ReadOnlyReasons()
			require.True(t, noWriteCanDelete)
			require.False(t, noWriteOrDelete)

			_, err = store.WriteVolumeNeedle(vid, newRandomNeedle(7), true, false)
			require.Error(t, err, "writes stay refused")
			_, err = store.DeleteVolumeNeedle(vid, needles[3], false)
			require.NoError(t, err, "deletes still land")
			ratio, _, _, err = store.CheckCompactVolume(vid)
			require.NoError(t, err)
			require.Greater(t, ratio, 0.0, "the new delete is garbage again")
			for _, n := range needles[4:] {
				read := newEmptyNeedle(uint64(n.Id))
				_, err = store.ReadVolumeNeedle(vid, read, nil, nil)
				require.NoError(t, err)
				require.Equal(t, n.Data, read.Data)
			}
			store.Close()

			store2 := newSingleDirStore(t, dir)
			defer store2.Close()
			_, noWriteOrDelete, noWriteCanDelete, _ = store2.GetVolume(vid).ReadOnlyReasons()
			require.Equal(t, persist, noWriteCanDelete, "only a persisted mark survives a restart")
			require.False(t, noWriteOrDelete)
			for i, n := range needles[3:] {
				read := newEmptyNeedle(uint64(n.Id))
				_, err = store2.ReadVolumeNeedle(vid, read, nil, nil)
				if i == 0 {
					require.Error(t, err, "the delete after the compaction stays deleted")
					continue
				}
				require.NoError(t, err)
				require.Equal(t, n.Data, read.Data)
			}
		})
	}
}
