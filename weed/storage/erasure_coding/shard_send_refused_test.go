package erasure_coding

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type refusingReceiveServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (refusingReceiveServer) ReceiveFile(volume_server_pb.VolumeServer_ReceiveFileServer) error {
	return status.Error(codes.FailedPrecondition, "volume server is in maintenance mode")
}

// A refused upload must report the server's reason, not the io.EOF that
// Send returns once the server has ended the stream.
func TestSendShardFileReportsServerRefusal(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	volume_server_pb.RegisterVolumeServerServer(srv, refusingReceiveServer{})
	go srv.Serve(lis)
	defer srv.Stop()

	shard := filepath.Join(t.TempDir(), "1.ec00")
	if err := os.WriteFile(shard, make([]byte, 8<<20), 0o644); err != nil {
		t.Fatalf("write shard: %v", err)
	}
	dest := fmt.Sprintf("127.0.0.1:8080.%d", lis.Addr().(*net.TCPAddr).Port)
	err = sendShardFileToDestination(context.Background(), 1, "", grpc.WithTransportCredentials(insecure.NewCredentials()), dest, 0, shard, "ec00")
	if err == nil || !strings.Contains(err.Error(), "maintenance mode") {
		t.Fatalf("sendShardFileToDestination error = %v, want the server's maintenance-mode refusal", err)
	}
}
