package weed_server

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// remoteCacheMaster assigns every chunk to one fake volume server.
type remoteCacheMaster struct {
	reuseManifestMaster
	volume   pb.ServerAddress
	grpcPort int
}

func (m *remoteCacheMaster) Assign(context.Context, *master_pb.AssignRequest) (*master_pb.AssignResponse, error) {
	return &master_pb.AssignResponse{
		Fid:      fmt.Sprintf("1,%x%08x", m.next.Add(1), 0xc0de),
		Count:    1,
		Location: &master_pb.Location{Url: m.volume.ToHttpAddress(), PublicUrl: m.volume.ToHttpAddress(), GrpcPort: uint32(m.grpcPort)},
	}, nil
}

// remoteCacheVolume accepts every remote fetch without storing anything.
type remoteCacheVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (remoteCacheVolume) FetchAndWriteNeedle(context.Context, *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	return &volume_server_pb.FetchAndWriteNeedleResponse{ETag: "etag"}, nil
}

// With the wall clock behind the log, caching a remote object fences its
// commit above the log floor and below the commit's own event.
func TestCacheRemoteObjectLogTsNsAcrossClockStep(t *testing.T) {
	fs, store, _ := newRemoteMountTestServer(t)
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	fs.grpcDialOption = dialOption

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := lis.Addr().(*net.TCPAddr).Port
	volumeAddr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), port)
	volumeServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(volumeServer, remoteCacheVolume{})
	go volumeServer.Serve(lis)
	t.Cleanup(volumeServer.Stop)

	master := &remoteCacheMaster{volume: volumeAddr, grpcPort: port}
	master.volumeHost = volumeAddr.ToHttpAddress()
	masterAddr := startFakeMasterServerForLeaderLookup(t, master)
	fs.filer.MasterClient = wdclient.NewMasterClient(dialOption, "test", cluster.FilerType, pb.ServerAddress("localhost:0"), "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"master": masterAddr}))
	masterCtx, cancelMaster := context.WithCancel(context.Background())
	t.Cleanup(cancelMaster)
	go fs.filer.MasterClient.KeepConnectedToMaster(masterCtx)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelWait()
	require.NotEmpty(t, fs.filer.MasterClient.GetMaster(waitCtx), "fake master did not become available")

	obj := remoteOnlyFileEntry("/buckets/b/obj.bin")
	store.entries[string(obj.FullPath)] = obj

	floor := stepMetaLogClockBack(fs.filer, time.Hour)
	resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: "/buckets/b", Name: "obj.bin",
	})
	require.NoError(t, err)
	require.NotEmpty(t, resp.GetEntry().GetChunks(), "object was not cached")
	require.NotNil(t, resp.MetadataEvent, "cache commit logged no event")
	require.Greater(t, resp.LogTsNs, floor, "fence below the log floor")
	require.Less(t, resp.LogTsNs, resp.MetadataEvent.TsNs, "fence not below the commit's event")
}
