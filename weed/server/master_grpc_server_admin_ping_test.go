package weed_server

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

func TestMasterIsKnownPingTarget(t *testing.T) {
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dc := topology.NewDataCenter("dc1")
	topo.LinkChildNode(dc)
	rack := topology.NewRack("rack1")
	dc.LinkChildNode(rack)

	dn := topology.NewDataNode("vol1")
	dn.Ip = "10.0.0.10"
	dn.Port = 8080
	dn.GrpcPort = 18080
	rack.LinkChildNode(dn)

	c := cluster.NewCluster()
	filerAddr := pb.ServerAddress("10.0.0.20:8888")
	c.AddClusterNode("", cluster.FilerType, "dc1", "rack1", filerAddr, "test")

	ms := &MasterServer{
		option:  &MasterOption{Master: pb.ServerAddress("10.0.0.1:9333")},
		Topo:    topo,
		Cluster: c,
	}

	ctx := context.Background()
	cases := []struct {
		name       string
		target     string
		targetType string
		want       bool
	}{
		{"known filer", string(filerAddr), cluster.FilerType, true},
		{"known volume server", "10.0.0.10:8080.18080", cluster.VolumeServerType, true},
		{"known volume server http addr", "10.0.0.10:8080", cluster.VolumeServerType, true},
		{"known self master", "10.0.0.1:9333", cluster.MasterType, true},
		{"known self master grpc addr", "10.0.0.1:9333.19333", cluster.MasterType, true},
		{"known self master with another grpc port", "10.0.0.1:9333.22", cluster.MasterType, false},
		{"unknown localhost low port", "127.0.0.1:1", cluster.VolumeServerType, false},
		{"unknown localhost high port", "127.0.0.1:65000", cluster.FilerType, false},
		{"unrelated host", "example.com:443", cluster.MasterType, false},
		{"unknown target type", string(filerAddr), "garbage", false},
		{"filer address checked as volume server", string(filerAddr), cluster.VolumeServerType, false},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got := ms.isKnownPingTarget(ctx, tc.target, tc.targetType)
			if got != tc.want {
				t.Fatalf("isKnownPingTarget(%q,%q) = %v, want %v", tc.target, tc.targetType, got, tc.want)
			}
		})
	}
}

// On a follower master the topology is empty because only the leader receives
// volume-server heartbeats. The gate must then fall back to the volume-server
// set learned over the MasterClient subscription instead of rejecting every
// volume-server target. The positive MasterClient.HasVolumeServer lookup is
// covered by wdclient.TestHasVolumeServer; here we lock in that an empty
// topology no longer short-circuits to false and that the fallback is
// nil-safe.
func TestMasterIsKnownPingTargetFollowerEmptyTopology(t *testing.T) {
	ctx := context.Background()
	vs := "10.0.0.10:8080.18080"

	// No topology and no MasterClient: nothing to consult, so reject.
	bare := &MasterServer{option: &MasterOption{Master: pb.ServerAddress("10.0.0.1:9333")}}
	if bare.isKnownPingTarget(ctx, vs, cluster.VolumeServerType) {
		t.Fatalf("volume server must be unknown without topology or MasterClient")
	}

	// Empty topology plus a MasterClient that has not learned this volume
	// server yet: still reject, but exercise the MasterClient fallback path.
	mc := wdclient.NewMasterClient(grpc.EmptyDialOption{}, "", cluster.MasterType, "", "", "", pb.ServerDiscovery{})
	follower := &MasterServer{
		option:       &MasterOption{Master: pb.ServerAddress("10.0.0.1:9333")},
		Topo:         topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false),
		MasterClient: mc,
	}
	if follower.isKnownPingTarget(ctx, vs, cluster.VolumeServerType) {
		t.Fatalf("volume server must be unknown until the MasterClient learns it")
	}
}

func TestMasterPingRegisteredTargetNeedsWhitelist(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	var dials atomic.Int32
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			dials.Add(1)
			conn.Close()
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	target := pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", port, port))

	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	dc := topology.NewDataCenter("dc1")
	topo.LinkChildNode(dc)
	rack := topology.NewRack("rack1")
	dc.LinkChildNode(rack)
	dn := topology.NewDataNode("vol1")
	dn.Ip, dn.Port, dn.GrpcPort = "127.0.0.1", port, port
	rack.LinkChildNode(dn)

	ms := &MasterServer{
		option:         &MasterOption{Master: target},
		Topo:           topo,
		Cluster:        cluster.NewCluster(),
		guard:          security.NewGuard([]string{"10.0.0.1"}, "", 0, "", 0, "", ""),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}
	registered := []string{cluster.FilerType, cluster.BrokerType, cluster.S3Type}
	for _, nodeType := range registered {
		ms.Cluster.AddClusterNode("", nodeType, "", "", target, "")
	}

	unlisted := ctxFromHost("10.13.37.66")
	for _, nodeType := range append(registered, cluster.VolumeServerType) {
		for _, address := range []string{string(target), "10.0.0.9:1"} {
			_, err := ms.Ping(unlisted, &master_pb.PingRequest{Target: address, TargetType: nodeType})
			if status.Code(err) != codes.PermissionDenied {
				t.Errorf("ping %s %s from an unlisted host: got %v, want PermissionDenied", nodeType, address, err)
			}
		}
	}
	if n := dials.Load(); n != 0 {
		t.Errorf("an unlisted host made the master dial %d times", n)
	}

	if _, err := ms.Ping(unlisted, &master_pb.PingRequest{}); err != nil {
		t.Errorf("liveness probe from an unlisted host: %v", err)
	}

	for _, tc := range []struct {
		ctx        context.Context
		targetType string
	}{
		{ctxFromHost("10.0.0.1"), cluster.FilerType},
		{unlisted, cluster.MasterType},
	} {
		before := dials.Load()
		_, err := ms.Ping(tc.ctx, &master_pb.PingRequest{Target: string(target), TargetType: tc.targetType})
		if status.Code(err) == codes.PermissionDenied || dials.Load() == before {
			t.Errorf("ping %s did not reach the target: %v", tc.targetType, err)
		}
	}
}

func TestVolumeServerIsKnownPingTarget(t *testing.T) {
	seed := pb.ServerAddress("10.0.0.1:9333")
	vs := &VolumeServer{
		SeedMasterNodes: []pb.ServerAddress{seed},
		seedMasterSet:   map[string]struct{}{seed.ToGrpcAddress(): {}},
	}
	vs.setCurrentMaster(pb.ServerAddress("10.0.0.2:9333.29333"))

	cases := []struct {
		name       string
		target     string
		targetType string
		want       bool
	}{
		{"seed master", string(seed), cluster.MasterType, true},
		{"seed master grpc addr", "10.0.0.1:9333.19333", cluster.MasterType, true},
		{"seed master with another grpc port", "10.0.0.1:9333.22", cluster.MasterType, false},
		{"current master", "10.0.0.2:9333.29333", cluster.MasterType, true},
		{"current master with another grpc port", "10.0.0.2:9333.22", cluster.MasterType, false},
		{"current master on the default grpc port", "10.0.0.2:9333", cluster.MasterType, false},
		{"malformed port", "10.0.0.1:abc", cluster.MasterType, false},
		{"other volume server", "10.0.0.5:8080", cluster.VolumeServerType, false},
		{"random filer", "10.0.0.6:8888", cluster.FilerType, false},
		{"unknown low port", "127.0.0.1:1", cluster.MasterType, false},
		{"unknown high port", "127.0.0.1:65000", cluster.MasterType, false},
		{"unrelated host", "example.com:443", cluster.MasterType, false},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			got := vs.isKnownPingTarget(tc.target, tc.targetType)
			if got != tc.want {
				t.Fatalf("isKnownPingTarget(%q,%q) = %v, want %v", tc.target, tc.targetType, got, tc.want)
			}
		})
	}
}

func TestFilerIsKnownPingTarget(t *testing.T) {
	masters := pb.ServerAddresses("10.0.0.1:9333,10.0.0.2:9333.29333").ToServiceDiscovery()
	fs := &FilerServer{
		option: &FilerOption{Masters: masters},
		filer: &filer.Filer{
			MasterClient:   wdclient.NewMasterClient(grpc.EmptyDialOption{}, "", cluster.FilerType, "", "", "", *pb.ServerAddresses("10.0.0.3:9333").ToServiceDiscovery()),
			MetaAggregator: filer.NewMetaAggregator(nil, "10.0.0.20:8888.18888", nil),
		},
	}
	t.Cleanup(fs.filer.MetaAggregator.Shutdown)

	for _, tc := range []struct {
		name       string
		target     string
		targetType string
		want       bool
	}{
		{"configured master", "10.0.0.1:9333", cluster.MasterType, true},
		{"configured master grpc addr", "10.0.0.1:9333.19333", cluster.MasterType, true},
		{"configured master with another grpc port", "10.0.0.1:9333.22", cluster.MasterType, false},
		{"configured master with a custom grpc port", "10.0.0.2:9333.29333", cluster.MasterType, true},
		{"custom grpc port left out", "10.0.0.2:9333", cluster.MasterType, false},
		{"master client's master", "10.0.0.3:9333.19333", cluster.MasterType, true},
		{"master client's master with another grpc port", "10.0.0.3:9333.22", cluster.MasterType, false},
		{"unrelated host", "example.com:443", cluster.MasterType, false},
		{"self", "10.0.0.20:8888", cluster.FilerType, true},
		{"self with another grpc port", "10.0.0.20:8888.22", cluster.FilerType, false},
		{"unknown volume server", "10.0.0.5:8080", cluster.VolumeServerType, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := fs.isKnownPingTarget(context.Background(), tc.target, tc.targetType); got != tc.want {
				t.Fatalf("isKnownPingTarget(%q,%q) = %v, want %v", tc.target, tc.targetType, got, tc.want)
			}
		})
	}
}
