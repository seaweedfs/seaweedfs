package weed_server

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// A repeated tier-up succeeds only once the .vif rename is durable: the caller
// goes on to copy the .vif to the other replicas.
func TestTierUploadRetryReportsAVifThatIsNotDurable(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("no directory fsync")
	}
	store := tierUploadForDeletes(t, "001")
	dir := filepath.Dir(store.GetVolume(1).FileName(".vif"))
	retry := func() error {
		return (&VolumeServer{store: store}).VolumeTierMoveDatToRemote(&volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId: 1, DestinationBackendName: tierTimestampTestBackendName,
		}, &discardServerStream[volume_server_pb.VolumeTierMoveDatToRemoteResponse]{})
	}

	// Write and search only, so the sync cannot open the directory.
	require.NoError(t, os.Chmod(dir, 0o300))
	t.Cleanup(func() { os.Chmod(dir, 0o755) })
	if d, err := os.Open(dir); err == nil {
		d.Close()
		t.Skip("running as root")
	}
	require.Error(t, retry())

	require.NoError(t, os.Chmod(dir, 0o755))
	require.NoError(t, retry())
}

// The .dat that an upload was to keep goes with the next one that is not, once the end
// of the remote copy was read.
func TestTierUploadRemovesTheDatThatAnEarlierOneKept(t *testing.T) {
	remote := &tierTestBackend{root: t.TempDir()}
	backend.BackendStorages["s3.kept"] = remote
	t.Cleanup(func() { delete(backend.BackendStorages, "s3.kept") })
	store := newTierTestStore(t, t.TempDir())
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version3, 0, types.HardDriveType, 0))
	n := &needle.Needle{Id: 1, Cookie: 7, Data: []byte("the content of a needle")}
	n.Checksum = needle.NewCRC(n.Data)
	_, err := store.WriteVolumeNeedle(1, n, true, false)
	require.NoError(t, err)
	upload := func(keep bool) error {
		return (&VolumeServer{store: store}).VolumeTierMoveDatToRemote(&volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId: 1, DestinationBackendName: "s3.kept", KeepLocalDatFile: keep,
		}, &discardServerStream[volume_server_pb.VolumeTierMoveDatToRemoteResponse]{})
	}
	dat := store.GetVolume(1).FileName(".dat")

	require.NoError(t, upload(true))
	require.FileExists(t, dat)
	require.NoError(t, upload(true))
	require.FileExists(t, dat)

	objects, err := os.ReadDir(remote.root)
	require.NoError(t, err)
	require.Len(t, objects, 1)
	object := filepath.Join(remote.root, objects[0].Name())
	content, err := os.ReadFile(object)
	require.NoError(t, err)
	for _, tc := range []struct {
		content []byte
		want    string
	}{
		{append(bytes.Clone(content[:len(content)-1]), content[len(content)-1]^1), "is another one"},
		{content[:len(content)-1], "read the remote copy"},
	} {
		require.NoError(t, os.WriteFile(object, tc.content, 0o644))
		require.ErrorContains(t, upload(false), tc.want)
		require.FileExists(t, dat)
	}
	require.NoError(t, os.WriteFile(object, content, 0o644))

	require.NoError(t, upload(false))
	require.NoFileExists(t, dat)
	require.NoError(t, upload(false))
	read := &needle.Needle{Id: 1}
	_, err = store.ReadVolumeNeedle(1, read, nil, nil)
	require.NoError(t, err)
	require.Equal(t, n.Data, read.Data)
}

// deletedDuringReadBackend runs onRead while the remote copy is read.
type deletedDuringReadBackend struct {
	*tierTestBackend
	onRead func()
}

func (b *deletedDuringReadBackend) NewStorageFile(key string, info *volume_server_pb.VolumeInfo) backend.BackendStorageFile {
	return &deletedDuringReadFile{b.tierTestBackend.NewStorageFile(key, info), b}
}

type deletedDuringReadFile struct {
	backend.BackendStorageFile
	backend *deletedDuringReadBackend
}

func (f *deletedDuringReadFile) ReadAt(p []byte, off int64) (int, error) {
	if f.backend.onRead != nil {
		f.backend.onRead()
	}
	return f.BackendStorageFile.ReadAt(p, off)
}

// The .dat is that of a new volume if the tiered one was deleted while its remote copy
// was read.
func TestTierUploadKeepsTheDatOfANewVolume(t *testing.T) {
	remote := &deletedDuringReadBackend{tierTestBackend: &tierTestBackend{root: t.TempDir()}}
	backend.BackendStorages["s3.replaced"] = remote
	t.Cleanup(func() { delete(backend.BackendStorages, "s3.replaced") })
	store := newTierTestStore(t, t.TempDir())
	addVolume := func() {
		require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version3, 0, types.HardDriveType, 0))
	}
	addVolume()
	upload := func(keep bool) error {
		return (&VolumeServer{store: store}).VolumeTierMoveDatToRemote(&volume_server_pb.VolumeTierMoveDatToRemoteRequest{
			VolumeId: 1, DestinationBackendName: "s3.replaced", KeepLocalDatFile: keep,
		}, &discardServerStream[volume_server_pb.VolumeTierMoveDatToRemoteResponse]{})
	}
	require.NoError(t, upload(true))
	dat := store.GetVolume(1).FileName(".dat")

	remote.onRead = func() {
		remote.onRead = nil
		require.NoError(t, store.DeleteVolume(1, false, false, true))
		addVolume()
	}
	require.ErrorContains(t, upload(false), "deleted or loaded again")
	require.FileExists(t, dat)
}
