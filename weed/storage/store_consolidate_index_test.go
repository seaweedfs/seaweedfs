package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestRenameOrCopyFile(t *testing.T) {
	dir := t.TempDir()
	src := filepath.Join(dir, "a.idx")
	dst := filepath.Join(dir, "sub", "a.idx")
	require.NoError(t, os.MkdirAll(filepath.Dir(dst), 0o755))
	content := []byte("index-bytes")
	require.NoError(t, os.WriteFile(src, content, 0o644))

	require.NoError(t, RenameOrCopyFile(src, dst))

	_, err := os.Stat(src)
	require.True(t, os.IsNotExist(err), "source should be gone after the move")
	got, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, content, got, "content must survive the move")
}

// Across filesystems the copy lands under a temp name and replaces dst by
// rename, so an existing dst is never truncated and rewritten in place.
func TestRenameOrCopyFileAcrossFilesystems(t *testing.T) {
	dir, shm := crossDeviceDirs(t)
	src := filepath.Join(dir, "a.idx")
	dst := filepath.Join(shm, "a.idx")
	content := []byte("index-bytes")
	require.NoError(t, os.WriteFile(src, content, 0o644))
	require.NoError(t, os.WriteFile(dst, []byte("stale"), 0o644))
	before, err := os.Stat(dst)
	require.NoError(t, err)

	require.NoError(t, RenameOrCopyFile(src, dst))

	_, err = os.Stat(src)
	require.True(t, os.IsNotExist(err), "source should be gone after the move")
	got, err := os.ReadFile(dst)
	require.NoError(t, err)
	require.Equal(t, content, got)
	after, err := os.Stat(dst)
	require.NoError(t, err)
	require.False(t, os.SameFile(before, after), "dst was rewritten in place")
	_, err = os.Stat(dst + ".tmp")
	require.True(t, os.IsNotExist(err), "temp copy left behind")
}

// A failed cross-device copy keeps src and drops an older dst, so the loader
// cannot pick the stale dst over src.
func TestRenameOrCopyFileAcrossFilesystemsFailureDropsDst(t *testing.T) {
	dir, shm := crossDeviceDirs(t)
	src := filepath.Join(dir, "a.idx")
	dst := filepath.Join(shm, "a.idx")
	content := []byte("index-bytes")
	require.NoError(t, os.WriteFile(src, content, 0o644))
	require.NoError(t, os.WriteFile(dst, []byte("stale"), 0o644))
	require.NoError(t, os.Mkdir(dst+".tmp", 0o755))

	require.Error(t, RenameOrCopyFile(src, dst))

	got, err := os.ReadFile(src)
	require.NoError(t, err)
	require.Equal(t, content, got, "source must survive a failed move")
	_, err = os.Stat(dst)
	require.True(t, os.IsNotExist(err), "stale dst survived a failed move")
}

// When the older dst cannot be removed either, the error says so.
func TestRenameOrCopyFileAcrossFilesystemsReportsUnremovableDst(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	dir, shm := crossDeviceDirs(t)
	src := filepath.Join(dir, "a.idx")
	dstDir := filepath.Join(shm, "ro")
	dst := filepath.Join(dstDir, "a.idx")
	require.NoError(t, os.WriteFile(src, []byte("index-bytes"), 0o644))
	require.NoError(t, os.Mkdir(dstDir, 0o755))
	require.NoError(t, os.WriteFile(dst, []byte("stale"), 0o644))
	require.NoError(t, os.Chmod(dstDir, 0o555))
	t.Cleanup(func() { os.Chmod(dstDir, 0o755) })

	err := RenameOrCopyFile(src, dst)
	require.Error(t, err)
	require.Contains(t, err.Error(), "remove "+dst)
	_, statErr := os.Stat(src)
	require.NoError(t, statErr, "source must survive a failed move")
}

// crossDeviceDirs returns a temp dir and a /dev/shm dir on another filesystem,
// skipping the test when no such pair exists.
func crossDeviceDirs(t *testing.T) (string, string) {
	shm, err := os.MkdirTemp("/dev/shm", "rename-or-copy-")
	if err != nil {
		t.Skipf("no /dev/shm: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(shm) })
	dir := t.TempDir()
	probe := filepath.Join(dir, "probe")
	require.NoError(t, os.WriteFile(probe, nil, 0o644))
	if os.Rename(probe, filepath.Join(shm, "probe")) == nil {
		t.Skip("/dev/shm and the temp dir share a filesystem")
	}
	return dir, shm
}

// newIdxSplitStore builds a single-disk store whose index directory differs
// from its data directory (-dir.idx), draining every notify channel so mount
// and unmount never block.
func newIdxSplitStore(t *testing.T, dataDir, idxDir string) *Store {
	t.Helper()
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.MkdirAll(idxDir, 0o755))
	store := NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{dataDir}, []int32{100}, []util.MinFreeSpace{{}}, idxDir,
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
		store.Close()
		close(done)
	})
	return store
}

// TestConsolidateVolumeIndexMovesIdxToIdxDir pins the relocate a decode runs
// once the EC shards are gone: an index co-located with the data (where the
// reconstruct left it) is moved back to the -dir.idx directory, and the volume
// stays mounted.
func TestConsolidateVolumeIndexMovesIdxToIdxDir(t *testing.T) {
	root := t.TempDir()
	dataDir := filepath.Join(root, "data")
	idxDir := filepath.Join(root, "idx")
	require.NoError(t, os.MkdirAll(dataDir, 0o755))
	require.NoError(t, os.MkdirAll(idxDir, 0o755))
	const vid = needle.VolumeId(7)

	// Create the volume with its index co-located in the data dir (the state a
	// reconstruct leaves), then close it so the store mounts it fresh.
	v, err := NewVolume(dataDir, dataDir, "", vid, NeedleMapInMemory,
		&super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	v.Close()

	dataIdx := filepath.Join(dataDir, "7.idx")
	idxDirIdx := filepath.Join(idxDir, "7.idx")
	require.FileExists(t, dataIdx, "precondition: index co-located with the data")

	store := newIdxSplitStore(t, dataDir, idxDir)
	require.NoError(t, store.MountVolume(vid, nil))

	// Write a needle so the relocate has real index state to preserve.
	mounted := store.findVolume(vid)
	require.NotNil(t, mounted)
	n := &needle.Needle{Id: types.Uint64ToNeedleId(42), Data: []byte("payload-across-relocate")}
	n.Checksum = needle.NewCRC(n.Data)
	_, _, _, err = mounted.writeNeedle2(n, true, false, false)
	require.NoError(t, err)

	require.NoError(t, store.ConsolidateVolumeIndex(vid))

	require.FileExists(t, idxDirIdx, "index should have moved to the idx dir")
	_, err = os.Stat(dataIdx)
	require.True(t, os.IsNotExist(err), "index should be gone from the data dir")
	require.NotNil(t, store.findVolume(vid), "volume should stay mounted after consolidation")

	// The volume stayed mounted and reloaded in place, so the needle still reads
	// back — a concurrent read would have blocked on the lock, never failed.
	got := &needle.Needle{Id: n.Id}
	_, err = store.ReadVolumeNeedle(vid, got, &ReadOption{}, func(types.Size) {})
	require.NoError(t, err, "volume must serve reads after consolidation")
	require.Equal(t, n.Data, got.Data, "needle content survives the relocate")
}

// TestConsolidateVolumeIndexNoopWithoutIdxDir pins that the relocate is a no-op
// when no separate index directory is configured.
func TestConsolidateVolumeIndexNoopWithoutIdxDir(t *testing.T) {
	dataDir := t.TempDir()
	const vid = needle.VolumeId(8)
	v, err := NewVolume(dataDir, dataDir, "", vid, NeedleMapInMemory,
		&super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	v.Close()

	store := newIdxSplitStore(t, dataDir, dataDir) // idx dir == data dir
	require.NoError(t, store.MountVolume(vid, nil))

	require.NoError(t, store.ConsolidateVolumeIndex(vid))
	require.FileExists(t, filepath.Join(dataDir, "8.idx"), "index stays put without -dir.idx")
	require.NotNil(t, store.findVolume(vid), "volume stays mounted")
}
