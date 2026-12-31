package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// pingMaster is a master of a cluster with one filer and one volume server.
type pingMaster struct {
	fsckIndexMaster
	filer   string
	filers  []*master_pb.ListClusterNodesResponse_ClusterNode // instead of filer
	pingErr error
}

func (m *pingMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	if len(m.filers) > 0 {
		return &master_pb.ListClusterNodesResponse{ClusterNodes: m.filers}, nil
	}
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{Address: m.filer}}}, nil
}

func (m *pingMaster) Ping(context.Context, *master_pb.PingRequest) (*master_pb.PingResponse, error) {
	return &master_pb.PingResponse{}, m.pingErr
}

type pingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	pingErr error
}

func (f *pingFiler) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return &filer_pb.PingResponse{}, f.pingErr
}

type pingVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	pingErr error
}

func (v *pingVolumeServer) Ping(context.Context, *volume_server_pb.PingRequest) (*volume_server_pb.PingResponse, error) {
	return &volume_server_pb.PingResponse{}, v.pingErr
}

func startPingFiler(t *testing.T, server filer_pb.SeaweedFilerServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, server)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	return fmt.Sprintf("127.0.0.1:0.%d", lis.Addr().(*net.TCPAddr).Port)
}

func TestClusterCheckFailsWhenACheckFails(t *testing.T) {
	refused := status.Error(codes.InvalidArgument, "unknown ping target")
	broken := errors.New("connection refused")
	for _, tc := range []struct {
		name                            string
		fromMaster, fromFiler, fromNode error
		want                            string
	}{
		{name: "all reachable"},
		// to the volume server and to the other master, from both masters
		{name: "from the masters", fromMaster: broken, want: "4 check(s) failed"},
		// to both masters, the volume server and itself
		{name: "from the filer", fromFiler: broken, want: "4 check(s) failed"},
		// to both masters
		{name: "from the volume server", fromNode: broken, want: "2 check(s) failed"},
		// an empty volume server is not yet known to a filer or a follower
		{name: "refused", fromMaster: refused, fromFiler: refused, fromNode: refused},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := startConfigureReplicationTestVolumeServer(t, &pingVolumeServer{pingErr: tc.fromNode})
			_, topology := configureReplicationTestEnv(node)
			topology.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 8}}
			filer := startPingFiler(t, &pingFiler{pingErr: tc.fromFiler})
			leader := &pingMaster{fsckIndexMaster: fsckIndexMaster{topology: topology}, filer: filer, pingErr: tc.fromMaster}
			leader.leader = startFakeDiscoveryMaster(t, leader)
			follower := &pingMaster{pingErr: tc.fromMaster}
			follower.leader = leader.leader
			env, cancel := discoveryEnv(leader.leader+","+startFakeDiscoveryMaster(t, follower), 3*time.Second)
			defer cancel()

			var out bytes.Buffer
			err := (&commandClusterCheck{}).Do(nil, env, &out)
			if tc.want == "" {
				assert.NoError(t, err, out.String())
			} else {
				assert.EqualError(t, err, tc.want, out.String())
			}
			for _, failure := range []error{tc.fromMaster, tc.fromFiler, tc.fromNode} {
				if failure != nil {
					assert.Contains(t, out.String(), status.Convert(failure).Message())
				}
			}
		})
	}
}

func TestClusterCheckOfAFilerInTwoGroups(t *testing.T) {
	node := startConfigureReplicationTestVolumeServer(t, &pingVolumeServer{})
	_, topology := configureReplicationTestEnv(node)
	topology.DiskInfos = map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 8}}
	a, b, c := startPingFiler(t, &pingFiler{}), startPingFiler(t, &pingFiler{}), startPingFiler(t, &pingFiler{})
	leader := &pingMaster{fsckIndexMaster: fsckIndexMaster{topology: topology}, filers: []*master_pb.ListClusterNodesResponse_ClusterNode{
		{Address: a}, {Address: b}, {Address: a, FilerGroup: "g1"}, {Address: c, FilerGroup: "g1"},
	}}
	leader.leader = startFakeDiscoveryMaster(t, leader)
	env, cancel := discoveryEnv(leader.leader, 3*time.Second)
	defer cancel()

	var out bytes.Buffer
	require.NoError(t, (&commandClusterCheck{}).Do(nil, env, &out), out.String())
	for _, pair := range [][2]string{{a, b}, {b, a}, {a, c}, {c, a}} {
		assert.Contains(t, out.String(), fmt.Sprintf("checking filer %s to %s ... ok", pair[0], pair[1]))
	}
	assert.NotContains(t, out.String(), fmt.Sprintf("checking filer %s to %s ", b, c))
}
