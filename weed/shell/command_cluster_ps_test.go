package shell

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

type clusterPsVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (*clusterPsVolumeServer) VolumeServerStatus(context.Context, *volume_server_pb.VolumeServerStatusRequest) (*volume_server_pb.VolumeServerStatusResponse, error) {
	return &volume_server_pb.VolumeServerStatusResponse{Version: "9.99"}, nil
}

// A volume server that does not answer is counted, so it has to be named as well.
func TestClusterPsNamesUnreachableVolumeServers(t *testing.T) {
	var nodes []*master_pb.DataNodeInfo
	for _, name := range []string{"up", "down"} {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		pb.InvalidateGrpcConnection(lis.Addr().String())
		nodes = append(nodes, &master_pb.DataNodeInfo{Id: name, Address: "127.0.0.1:1", GrpcPort: uint32(lis.Addr().(*net.TCPAddr).Port)})
		if name == "down" {
			lis.Close()
			continue
		}
		grpcServer := grpc.NewServer()
		volume_server_pb.RegisterVolumeServerServer(grpcServer, &clusterPsVolumeServer{})
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
	}
	commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, &scrubTestMaster{nodes: nodes}), 10*time.Second)
	defer cancel()

	var output bytes.Buffer
	if err := (&commandClusterPs{}).Do(nil, commandEnv, &output); err != nil {
		t.Fatalf("cluster.ps: %v\n%s", err, output.String())
	}
	for _, want := range []string{"* volume servers 2\n", "      * up (9.99)\n", "      * down\n          failed to connect: "} {
		if !strings.Contains(output.String(), want) {
			t.Errorf("no %q in\n%s", want, fmt.Sprint(output.String()))
		}
	}
}
