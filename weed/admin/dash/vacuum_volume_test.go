package dash

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type vacuumTestMaster struct {
	volumeAccessTestMaster
	vacuums chan *master_pb.VacuumVolumeRequest
}

func (s *vacuumTestMaster) VacuumVolume(_ context.Context, req *master_pb.VacuumVolumeRequest) (*master_pb.VacuumVolumeResponse, error) {
	s.vacuums <- req
	return &master_pb.VacuumVolumeResponse{}, nil
}

func TestVacuumVolumeNeedsAKnownReplica(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	master := &vacuumTestMaster{
		volumeAccessTestMaster: volumeAccessTestMaster{topology: volumeAccessTestTopology(&master_pb.DataNodeInfo{
			Id:        "node-a",
			DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 7}, {Id: 0}}}},
		})},
		vacuums: make(chan *master_pb.VacuumVolumeRequest, 8),
	}
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, master)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	discovery := pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"master": pb.NewServerAddress("127.0.0.1", 9333, port)})
	masterClient := wdclient.NewMasterClient(dialOption, "", "admin", "", "", "", *discovery)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	go masterClient.KeepConnectedToMaster(ctx)
	admin := &AdminServer{masterClient: masterClient, grpcDialOption: dialOption}

	for _, tc := range []struct {
		volumeID uint32
		server   string
	}{
		{0, "node-a"}, // the master would vacuum every volume
		{8, "node-a"},
		{7, "node-b"},
	} {
		err := admin.VacuumVolume(tc.volumeID, tc.server)
		assert.ErrorIs(t, err, ErrVolumeNotFound, "volume %d on %s", tc.volumeID, tc.server)
		assert.NotContains(t, err.Error(), tc.server)
	}
	assert.Empty(t, master.vacuums, "the master must not be asked to vacuum")

	require.NoError(t, admin.VacuumVolume(7, "node-a"))
	require.Len(t, master.vacuums, 1)
	assert.EqualValues(t, 7, (<-master.vacuums).VolumeId)
}
