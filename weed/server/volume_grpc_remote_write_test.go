package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type zeroRemote struct {
	remote_storage.RemoteStorageClient
}

func (zeroRemote) ReadFile(_ *remote_pb.RemoteStorageLocation, _ int64, size int64) ([]byte, error) {
	return make([]byte, size), nil
}

type zeroRemoteMaker struct{}

func (zeroRemoteMaker) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return zeroRemote{}, nil
}
func (zeroRemoteMaker) HasBucket() bool { return true }

// exitingBackend ends the writing goroutine inside the append. Like a panic,
// that runs the deferred calls without returning from the write.
type exitingBackend struct {
	backend.BackendStorageFile
}

func (exitingBackend) WriteAt([]byte, int64) (int, error) {
	runtime.Goexit()
	return 0, nil
}

func TestFetchAndWriteNeedleFailsWhenTheLocalWriteNeverReturns(t *testing.T) {
	const remoteType = "volumetest-zero"
	remote_storage.RemoteStorageClientMakers[remoteType] = zeroRemoteMaker{}
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, remoteType) })

	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "", storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 0, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	if err := store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	vs := &VolumeServer{store: store}
	fetch := func(needleId uint64) error {
		_, err := vs.FetchAndWriteNeedle(context.Background(), &volume_server_pb.FetchAndWriteNeedleRequest{
			VolumeId: 1, NeedleId: needleId, Cookie: 7, Size: 16,
			RemoteConf:     &remote_pb.RemoteConf{Name: remoteType, Type: remoteType},
			RemoteLocation: &remote_pb.RemoteStorageLocation{Name: remoteType, Path: "/object"},
		})
		return err
	}

	if err := fetch(1); err != nil {
		t.Fatalf("healthy volume: %v", err)
	}
	v := store.GetVolume(1)
	v.DataBackend = exitingBackend{v.DataBackend}
	if err := fetch(2); err == nil {
		t.Fatal("acknowledged a write that never finished")
	}
}

// refusingRemote records the sizes it is asked for and reads nothing.
type refusingRemote struct {
	remote_storage.RemoteStorageClient
	sizes []int64
}

func (r *refusingRemote) ReadFile(_ *remote_pb.RemoteStorageLocation, _ int64, size int64) ([]byte, error) {
	r.sizes = append(r.sizes, size)
	return nil, errors.New("not read")
}
func (r *refusingRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}
func (r *refusingRemote) HasBucket() bool { return true }

func TestFetchAndWriteNeedleSizeLimit(t *testing.T) {
	const remoteType = "volumetest-refusing"
	for _, tc := range []struct {
		name              string
		fileSizeLimit     int64
		largest, tooLarge int64
	}{
		{"default", 256 << 20, 256 << 20, 256<<20 + 1},
		{"small -fileSizeLimitMB", 1 << 20, 256 << 20, 256<<20 + 1},
		{"large -fileSizeLimitMB", 1 << 30, 1 << 30, 1<<30 + 1},
		{"-fileSizeLimitMB over a needle", 1 << 40, needle.MaxNeedleDataSize, needle.MaxNeedleDataSize + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote := &refusingRemote{}
			remote_storage.RemoteStorageClientMakers[remoteType] = remote
			t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, remoteType) })
			vs := &VolumeServer{store: expiryVolume(t, nil).store, fileSizeLimitBytes: tc.fileSizeLimit}
			fetch := func(size int64) error {
				_, err := vs.FetchAndWriteNeedle(context.Background(), &volume_server_pb.FetchAndWriteNeedleRequest{
					VolumeId: 1, NeedleId: 1, Cookie: 7, Size: size,
					RemoteConf:     &remote_pb.RemoteConf{Name: t.Name(), Type: remoteType},
					RemoteLocation: &remote_pb.RemoteStorageLocation{Name: t.Name(), Path: "/object"},
				})
				return err
			}
			require.Equal(t, codes.InvalidArgument, status.Code(fetch(tc.tooLarge)))
			require.Empty(t, remote.sizes)
			require.ErrorContains(t, fetch(tc.largest), "not read")
			require.Equal(t, []int64{tc.largest}, remote.sizes)
		})
	}
}

// A replica that says another needle has the file id is reported over a local
// failure, so the filer leaves that needle alone.
func TestFetchAndWriteNeedleReportsATakenFileIdOverTheLocalError(t *testing.T) {
	const remoteType = "volumetest-zero"
	remote_storage.RemoteStorageClientMakers[remoteType] = zeroRemoteMaker{}
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, remoteType) })
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		w.Write([]byte(`{"error":"failed to write to local disk: mismatching cookie 2b"}`))
	}))
	t.Cleanup(replica.Close)

	store := storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "", storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 0, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	if err := store.AddVolume(1, "", storage.NeedleMapInMemory, "001", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkVolumeReadonly(1, false, false); err != nil {
		t.Fatal(err)
	}
	vs := &VolumeServer{store: store, AllowUntrustedRemoteEndpoints: true}
	_, err := vs.FetchAndWriteNeedle(context.Background(), &volume_server_pb.FetchAndWriteNeedleRequest{
		VolumeId: 1, NeedleId: 1, Cookie: 7, Size: 16,
		Replicas:       []*volume_server_pb.FetchAndWriteNeedleRequest_Replica{{Url: replica.URL}},
		RemoteConf:     &remote_pb.RemoteConf{Name: remoteType, Type: remoteType},
		RemoteLocation: &remote_pb.RemoteStorageLocation{Name: remoteType, Path: "/object"},
	})
	if !operation.IsFileIdTaken(err) {
		t.Fatalf("error %v", err)
	}
}
