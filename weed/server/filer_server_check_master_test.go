package weed_server

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type fakeMetricsConfigServer struct {
	master_pb.UnimplementedSeaweedServer
}

func (s *fakeMetricsConfigServer) GetMasterConfiguration(_ context.Context, _ *master_pb.GetMasterConfigurationRequest) (*master_pb.GetMasterConfigurationResponse, error) {
	return &master_pb.GetMasterConfigurationResponse{MetricsAddress: "gateway:9091", MetricsIntervalSeconds: 15}, nil
}

func newCheckWithMasterFilerServer(masters ...pb.ServerAddress) *FilerServer {
	discovery := &pb.ServerDiscovery{}
	discovery.SetInstances(masters)
	return &FilerServer{
		filer:          &filer.Filer{},
		option:         &FilerOption{Masters: discovery},
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
}

func checkWithMasterWithin(t *testing.T, fs *FilerServer, limit time.Duration) {
	t.Helper()
	done := make(chan struct{})
	start := time.Now()
	go func() {
		fs.checkWithMaster()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("checkWithMaster still running after %v", limit)
	}
	t.Logf("checkWithMaster took %v", time.Since(start))
	if fs.metricsAddress != "gateway:9091" || fs.metricsIntervalSec != 15 {
		t.Fatalf("metrics = %q every %ds, want gateway:9091 every 15s", fs.metricsAddress, fs.metricsIntervalSec)
	}
}

func TestCheckWithMasterStopsAtFirstAnswer(t *testing.T) {
	live := startFakeMasterServerForLeaderLookup(t, &fakeMetricsConfigServer{})
	fs := newCheckWithMasterFilerServer(live, startUnresponsiveMaster(t))
	checkWithMasterWithin(t, fs, 3*time.Second)
}

func TestCheckWithMasterMovesPastUnresponsiveMaster(t *testing.T) {
	live := startFakeMasterServerForLeaderLookup(t, &fakeMetricsConfigServer{})
	fs := newCheckWithMasterFilerServer(startUnresponsiveMaster(t), live)
	checkWithMasterWithin(t, fs, 10*time.Second)
}
