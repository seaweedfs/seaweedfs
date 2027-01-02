package operation

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"sync"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

// publicVolumeMaster answers every lookup with one volume server, which is
// reached at its public url only.
type publicVolumeMaster struct {
	master_pb.UnimplementedSeaweedServer
	url, publicUrl string
	grpcPort       uint32
}

func (s *publicVolumeMaster) LookupVolume(_ context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	resp := &master_pb.LookupVolumeResponse{}
	for _, vid := range req.VolumeOrFileIds {
		resp.VolumeIdLocations = append(resp.VolumeIdLocations, &master_pb.LookupVolumeResponse_VolumeIdLocation{
			VolumeOrFileId: vid,
			Locations:      []*master_pb.Location{{Url: s.url, PublicUrl: s.publicUrl, GrpcPort: s.grpcPort}},
		})
	}
	return resp, nil
}

type deletingVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu      sync.Mutex
	deleted []string
}

func (s *deletingVolumeServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, fileId := range req.FileIds {
		s.deleted = append(s.deleted, fileId)
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: fileId, Status: http.StatusAccepted})
	}
	return resp, nil
}

// "weed upload -usePublicUrl" runs where only the public urls of the volume
// servers are reached. The chunks of a file it could not finish are deleted there
// as well.
func TestDeleteFileIdsAtThePublicUrl(t *testing.T) {
	t.Run("with a port", func(t *testing.T) { testDeleteFileIdsAtThePublicUrl(t, "127.0.0.1:8080") })
	t.Run("without a port", func(t *testing.T) { testDeleteFileIdsAtThePublicUrl(t, "127.0.0.1") })
}

func testDeleteFileIdsAtThePublicUrl(t *testing.T, publicUrl string) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	volumeServer := &deletingVolumeServer{}
	grpcServer := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(grpcServer, volumeServer)
	go grpcServer.Serve(lis)
	t.Cleanup(grpcServer.Stop)
	_, port, _ := net.SplitHostPort(lis.Addr().String())
	grpcPort, _ := strconv.Atoi(port)

	// nothing listens at 127.0.0.2
	master := startFakeServer(t, &publicVolumeMaster{url: "127.0.0.2:8080", publicUrl: publicUrl, grpcPort: uint32(grpcPort)})
	masterFn := func(context.Context) pb.ServerAddress { return master }
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())

	const fileId = "97301,01637037d6"
	t.Cleanup(func() { InvalidateVolumeIdLocationCache("97301") })
	for _, usePublicUrl := range []bool{true, false} {
		results := DeleteFileIds(masterFn, usePublicUrl, dialOption, []string{fileId})
		if len(results) != 1 {
			t.Fatalf("public url %v: %d results for one file id", usePublicUrl, len(results))
		}
		if reached := results[0].Status == http.StatusAccepted; reached != usePublicUrl {
			t.Errorf("public url %v: status %d %s", usePublicUrl, results[0].Status, results[0].Error)
		}
	}
	if len(volumeServer.deleted) != 1 {
		t.Errorf("the volume server was asked to delete %v", volumeServer.deleted)
	}
}
