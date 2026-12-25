package shell

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"google.golang.org/grpc"
)

// volumeMoveTestVolumeServer has volume 7 and never answers for volume 9.
type volumeMoveTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	marked atomic.Int32
}

func (s *volumeMoveTestVolumeServer) ReadVolumeFileStatus(ctx context.Context, req *volume_server_pb.ReadVolumeFileStatusRequest) (*volume_server_pb.ReadVolumeFileStatusResponse, error) {
	switch req.VolumeId {
	case 7:
		return &volume_server_pb.ReadVolumeFileStatusResponse{VolumeId: 7}, nil
	case 9:
		select {
		case <-ctx.Done():
		case <-time.After(30 * time.Second):
		}
	}
	return nil, fmt.Errorf("not found volume id %d", req.VolumeId)
}

// VolumeStatus is the first thing a move asks its source.
func (s *volumeMoveTestVolumeServer) VolumeStatus(context.Context, *volume_server_pb.VolumeStatusRequest) (*volume_server_pb.VolumeStatusResponse, error) {
	s.marked.Add(1)
	return nil, fmt.Errorf("source is not for moving")
}

func TestVolumeMoveRefusesATargetThatHoldsTheVolume(t *testing.T) {
	start := func() (*volumeMoveTestVolumeServer, int) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		server := &volumeMoveTestVolumeServer{}
		grpcServer := grpc.NewServer()
		volume_server_pb.RegisterVolumeServerServer(grpcServer, server)
		go grpcServer.Serve(lis)
		t.Cleanup(grpcServer.Stop)
		pb.InvalidateGrpcConnection(lis.Addr().String())
		return server, lis.Addr().(*net.TCPAddr).Port
	}
	source, sourcePort := start()
	_, targetPort := start()
	// a master that lists no volume: only the target knows what it holds
	commandEnv, cancel := discoveryEnv(startFakeDiscoveryMaster(t, &fsckIndexMaster{topology: &master_pb.TopologyInfo{}}), 10*time.Second)
	defer cancel()
	commandEnv.noLock = true
	address := func(host string, port int) string { return fmt.Sprintf("%s:%d.%d", host, port, port) }

	for _, tc := range []struct {
		name, target, volumeId, want string
		started                      bool
	}{
		{"holds it", address("127.0.0.1", targetPort), "7", "already has a copy", false},
		{"holds it, spelled otherwise", address("localhost", targetPort), "7", "already has a copy", false},
		{"cannot be reached", "127.0.0.1:1.1", "7", "check volume 7 on 127.0.0.1:1.1", false},
		{"does not answer in time", address("127.0.0.1", targetPort), "9", "check volume 9 on", false},
		{"lacks it", address("127.0.0.1", targetPort), "8", "source is not for moving", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source.marked.Store(0)
			err := (&commandVolumeMove{}).Do([]string{"-source", address("127.0.0.1", sourcePort), "-target", tc.target, "-volumeId", tc.volumeId, "-timeout", "2s"}, commandEnv, io.Discard)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error %v, want %q", err, tc.want)
			}
			if started := source.marked.Load() > 0; started != tc.started {
				t.Errorf("move started on the source: %v, want %v", started, tc.started)
			}
		})
	}
}
