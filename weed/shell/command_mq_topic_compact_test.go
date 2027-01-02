package shell

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// plainTopicFiler holds the configuration of a topic that has no record type
type plainTopicFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (plainTopicFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: []byte("{}"), Attributes: &filer_pb.FuseAttributes{}}}, nil
}

// A topic without a record type has no columns to compact into: the command says so.
func TestMqTopicCompactWithoutARecordType(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, plainTopicFiler{})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	pb.InvalidateGrpcConnection(listener.Addr().String())

	commandEnv := &CommandEnv{option: &ShellOptions{
		FilerAddress:   pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port),
		GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}
	err = (&commandMqTopicCompact{}).Do([]string{"-namespace", "kafka", "-topic", "plain"}, commandEnv, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "no record type") {
		t.Errorf("compacting a topic without a record type: %v", err)
	}
}
