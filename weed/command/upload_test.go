package command

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
)

type uploadTestMaster struct {
	master_pb.UnimplementedSeaweedServer
}

func (*uploadTestMaster) GetMasterConfiguration(context.Context, *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{}, nil
}

func TestUploadDirectoryInclude(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	master_pb.RegisterSeaweedServer(server, &uploadTestMaster{})
	go server.Serve(lis)
	t.Cleanup(server.Stop)

	old := upload
	t.Cleanup(func() { upload = old })
	port := lis.Addr().(*net.TCPAddr).Port
	upload.master = new(fmt.Sprintf("127.0.0.1:%d.%d", port, port))
	upload.replication = new(string)
	upload.dir = new(t.TempDir())
	upload.include = new("sample*[")
	if runUpload(cmdUpload, nil) {
		t.Error("invalid include pattern succeeded on an empty directory")
	}

	if err := os.WriteFile(filepath.Join(*upload.dir, "sample.txt"), []byte("test"), 0600); err != nil {
		t.Fatal(err)
	}
	*upload.include = "*.png"
	if !runUpload(cmdUpload, nil) {
		t.Error("valid include pattern with no matches failed")
	}
}
