package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// The remote file takes no appends, so a volume refuses writes from the moment
// it is attached, also when the caller did not freeze it first.
func TestAttachRemoteDatFileRefusesLaterWrites(t *testing.T) {
	b := newLocalDirBackend(t)
	registerTestBackend(t, b)

	for _, tc := range []struct {
		replication string
		frozen      bool
	}{{"000", false}, {"010", false}, {"010", true}} {
		rp, err := super_block.NewReplicaPlacementFromString(tc.replication)
		require.NoError(t, err)
		dir := t.TempDir()
		v, err := NewVolume(dir, dir, "", 91, NeedleMapInMemory, rp, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
		require.NoError(t, err)
		defer v.Close()
		_, _, _, err = v.writeNeedle2(newRandomNeedle(1), true, false, false)
		require.NoError(t, err)
		v.noWriteOrDelete = tc.frozen

		diskFile := v.DataBackend.(*backend.DiskFile)
		key, size, err := b.CopyFile(diskFile.File, nil, 0)
		require.NoError(t, err)
		bType, bId := backend.BackendNameToTypeId(testBackendName)
		require.NoError(t, v.AttachRemoteDatFile(diskFile, &volume_server_pb.RemoteFile{
			BackendType: bType, BackendId: bId, Key: key, FileSize: uint64(size),
			ModifiedTime: uint64(time.Now().Unix()), Extension: ".dat",
		}))

		for _, fsync := range []bool{false, true} {
			_, _, _, err = v.writeNeedle2(newRandomNeedle(2), true, fsync, false)
			require.ErrorIs(t, err, ErrorReadOnly, "%+v fsync=%v", tc, fsync)
		}
		_, noWriteOrDelete, _, _ := v.ReadOnlyReasons()
		require.Equal(t, tc.frozen, noWriteOrDelete, "%+v: attaching must not change whether deletes are refused", tc)
	}
}

// markWritableBackend marks the volume writable while the remote file is being
// opened, like a MarkVolumeWritable that reopened the index before the attach.
type markWritableBackend struct {
	*localDirBackend
	v *Volume
}

func (b *markWritableBackend) NewStorageFile(key string, tierInfo *volume_server_pb.VolumeInfo) backend.BackendStorageFile {
	b.v.noWriteLock.Lock()
	b.v.noWriteOrDelete = false
	b.v.noWriteCanDelete = b.v.HasRemoteFile()
	b.v.noWriteLock.Unlock()
	return b.localDirBackend.NewStorageFile(key, tierInfo)
}

func TestAttachRemoteDatFileRefusesWritesAfterARacingWritableMark(t *testing.T) {
	rp, err := super_block.NewReplicaPlacementFromString("010")
	require.NoError(t, err)
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 92, NeedleMapInMemory, rp, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	require.NoError(t, err)
	defer v.Close()
	_, _, _, err = v.writeNeedle2(newRandomNeedle(1), true, false, false)
	require.NoError(t, err)

	b := &markWritableBackend{newLocalDirBackend(t), v}
	registerTestBackend(t, b.localDirBackend)
	backend.BackendStorages[testBackendName] = b
	diskFile := v.DataBackend.(*backend.DiskFile)
	key, size, err := b.CopyFile(diskFile.File, nil, 0)
	require.NoError(t, err)
	bType, bId := backend.BackendNameToTypeId(testBackendName)
	require.NoError(t, v.AttachRemoteDatFile(diskFile, &volume_server_pb.RemoteFile{
		BackendType: bType, BackendId: bId, Key: key, FileSize: uint64(size),
		ModifiedTime: uint64(time.Now().Unix()), Extension: ".dat",
	}))

	_, _, _, err = v.writeNeedle2(newRandomNeedle(2), true, false, false)
	require.ErrorIs(t, err, ErrorReadOnly)
}
