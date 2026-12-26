package weed_server

import (
	"context"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"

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
