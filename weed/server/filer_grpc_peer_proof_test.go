package weed_server

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// relayingFiler has no key and passes the calls that it gets on to a real filer.
type relayingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	ask      func(req *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error)
	followed chan struct{}
}

func (r *relayingFiler) GetFilerConfiguration(_ context.Context, req *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return r.ask(req)
}

func (r *relayingFiler) FollowBuckets(filer_pb.SeaweedFiler_FollowBucketsServer) error {
	close(r.followed)
	return nil
}

func TestFilersProveThatTheyHaveTheKey(t *testing.T) {
	c, key := newPeerFilers(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	read := func(fs *FilerServer, peer pb.ServerAddress, challenge bool) (resp *filer_pb.GetFilerConfigurationResponse, err error) {
		err = pb.WithFilerClient(false, 0, peer, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			if !challenge {
				resp, err = client.GetFilerConfiguration(fs.peerContext(ctx), &filer_pb.GetFilerConfigurationRequest{})
				return err
			}
			resp, err = fs.filer.ReadPeerConfiguration(ctx, client, peer)
			return err
		})
		return resp, err
	}
	require.Empty(t, c.fsA.peerProofKeys(), "without grpc_require_token")
	for _, fs := range []*FilerServer{c.fsA, c.fsB} {
		fs.option.Masters = pb.NewServiceDiscoveryFromMap(nil)
		fs.grpcScopeSettings.Store(&grpcScopeSettings{requireToken: true})
		fs.filer.PeerProofKeys = fs.peerProofKeys
	}
	require.Equal(t, []security.SigningKey{key}, c.fsA.peerProofKeys(), "each key once")

	resp, err := read(c.fsA, c.addrB, true)
	require.NoError(t, err)
	require.Len(t, resp.Proofs, 1)
	for _, proof := range resp.Proofs {
		require.False(t, security.IsFilerAdminToken(key, security.EncodedJwt(proof)))
	}
	resp, err = read(c.fsA, c.addrB, false)
	require.NoError(t, err)
	require.Empty(t, resp.Proofs, "nobody asked")

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	rogue := &relayingFiler{followed: make(chan struct{}), ask: func(req *filer_pb.GetFilerConfigurationRequest) (resp *filer_pb.GetFilerConfigurationResponse, err error) {
		err = pb.WithFilerClient(false, 0, c.addrB, c.dial, func(client filer_pb.SeaweedFilerClient) error {
			resp, err = client.GetFilerConfiguration(c.fsA.peerContext(ctx), req) // with the token that it was sent
			return err
		})
		return resp, err
	}}
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, rogue)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	rogueAddress := pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port)

	resp, err = read(c.fsA, rogueAddress, true)
	require.ErrorIs(t, err, filer.ErrPeerUnproven)
	require.Len(t, resp.Proofs, 1, "the one that names the real filer")

	err = c.fsA.followBucketOwner(ctx, nil, rogueAddress, nil)
	require.ErrorIs(t, err, filer.ErrPeerUnproven)
	select {
	case <-rogue.followed:
		t.Fatal("buckets are copied from a filer without the key")
	default:
	}
}

// With a key for gRPC alone, or while a key is replaced, filers have one key in
// common at least.
func TestFilersProveEachKey(t *testing.T) {
	server := func(shared, previous string, settings grpcScopeSettings) *FilerServer {
		settings.requireToken = true
		fs := &FilerServer{filerGuard: security.NewGuard(nil, shared, 10, "", 0, previous, "")}
		fs.grpcScopeSettings.Store(&settings)
		return fs
	}
	for name, c := range map[string]struct {
		a, b *FilerServer
		want bool
	}{
		"one key":              {server("new", "", grpcScopeSettings{}), server("new", "", grpcScopeSettings{}), true},
		"replaced on one":      {server("new", "old", grpcScopeSettings{}), server("old", "", grpcScopeSettings{}), true},
		"gRPC key on one":      {server("new", "", grpcScopeSettings{key: security.SigningKey("grpc")}), server("new", "", grpcScopeSettings{}), true},
		"gRPC key replaced":    {server("", "", grpcScopeSettings{key: security.SigningKey("g2"), previousKey: security.SigningKey("g1")}), server("", "", grpcScopeSettings{key: security.SigningKey("g1")}), true},
		"nothing in common":    {server("new", "old", grpcScopeSettings{}), server("other", "", grpcScopeSettings{}), false},
		"no key on one of two": {server("new", "", grpcScopeSettings{}), server("", "", grpcScopeSettings{}), false},
	} {
		challenge := security.NewPeerChallenge()
		for _, pair := range [][2]*FilerServer{{c.a, c.b}, {c.b, c.a}} {
			proofs := security.ProvePeer(challenge, "b:18888", pair[1].filerKeys()...)
			require.Equal(t, c.want, security.IsPeerProven(proofs, challenge, "b:18888", pair[0].peerProofKeys()...), name)
		}
	}
}

// leavingMaster lists its filers once, and then none.
type leavingMaster struct {
	shardMaster
	listed atomic.Bool
}

func (m *leavingMaster) ListClusterNodes(ctx context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	if m.listed.Swap(true) {
		return &master_pb.ListClusterNodesResponse{}, nil
	}
	return m.shardMaster.ListClusterNodes(ctx, req)
}

// silentMaster does not answer which filers it has.
type silentMaster struct {
	shardMaster
}

func (m *silentMaster) ListClusterNodes(ctx context.Context, _ *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// A new filer that finds no others at first, and then only refuses them, is not
// announced with an empty store, and copies from a peer when it starts again.
func TestLatePeersWithoutAProof(t *testing.T) {
	confirmTimeout := emptyMembershipConfirmTimeout
	emptyMembershipConfirmTimeout = time.Second
	t.Cleanup(func() { emptyMembershipConfirmTimeout = confirmTimeout })
	c, _ := newPeerFilers(t)
	fs := c.fsA
	c.store.kv = map[string][]byte{}
	for _, each := range []*FilerServer{c.fsA, c.fsB} {
		each.option.Masters = pb.NewServiceDiscoveryFromMap(nil)
		each.grpcScopeSettings.Store(&grpcScopeSettings{requireToken: true})
		each.filer.GrpcDialOption = c.dial
		each.filer.PeerProofKeys = each.peerProofKeys
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(server, &relayingFiler{ask: func(*filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
		return &filer_pb.GetFilerConfigurationResponse{}, nil
	}})
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	older := string(pb.NewServerAddressWithGrpcPort("127.0.0.1:1", listener.Addr().(*net.TCPAddr).Port))
	await := func(wait time.Duration, server master_pb.SeaweedServer) ([]pb.ServerAddress, error) {
		master := startFakeMasterServerForLeaderLookup(t, server)
		var err error
		fs.storeCopyPending, err = fs.filer.IsStoreCopyPending(t.Context())
		require.NoError(t, err)
		fs.filer.MasterClient = wdclient.NewMasterClient(c.dial, "", cluster.FilerType, "", "", "",
			*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": master}))
		fs.filer.MetaAggregator = filer.NewMetaAggregator(fs.filer, fs.option.Host, c.dial)
		t.Cleanup(fs.filer.MetaAggregator.Shutdown)
		return fs.awaitPeerBootstrap(time.Now().Add(wait))
	}

	for name, master := range map[string]master_pb.SeaweedServer{
		"it stays":             &shardMaster{filers: []string{older}},
		"it leaves":            &leavingMaster{shardMaster: shardMaster{filers: []string{older}}},
		"another one is ahead": &shardMaster{filers: []string{older, "127.0.0.1:1.1"}},
	} {
		delete(c.store.kv, filer.FilerStoreCopyPending)
		peers, err := await(4*time.Second, master)
		require.ErrorIs(t, err, filer.ErrPeerUnproven, name)
		require.Empty(t, peers, name)
		require.Contains(t, c.store.kv, filer.FilerStoreCopyPending, name)
	}

	// The next start finds a filer that is upgraded.
	peers, err := await(20*time.Second, &shardMaster{filers: []string{older, string(c.addrB)}})
	require.NoError(t, err)
	require.Len(t, peers, 2)
	require.NotContains(t, c.store.kv, filer.FilerStoreCopyPending)

	// It finds one that does not answer.
	require.NoError(t, c.store.KvPut(t.Context(), []byte(filer.FilerStoreCopyPending), []byte{1}))
	_, err = await(time.Second, &shardMaster{filers: []string{"127.0.0.1:1.1"}})
	require.Error(t, err)
	require.Contains(t, c.store.kv, filer.FilerStoreCopyPending)

	// The master does not tell it.
	_, err = await(2*time.Second, &silentMaster{})
	require.ErrorContains(t, err, "re-check existing peers")
	require.Contains(t, c.store.kv, filer.FilerStoreCopyPending)

	// It finds no other for as long as it looks. The last look is cut short.
	start := time.Now()
	peers, err = await(6*time.Second, &shardMaster{})
	require.NoError(t, err)
	require.GreaterOrEqual(t, time.Since(start), 6*time.Second)
	require.Empty(t, peers)
	require.NotContains(t, c.store.kv, filer.FilerStoreCopyPending)
}
