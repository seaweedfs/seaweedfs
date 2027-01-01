package credential_test

import (
	"context"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// s3Cluster is a master with one S3 server, which notes what it is told.
type s3Cluster struct {
	master_pb.UnimplementedSeaweedServer
	s3_pb.UnimplementedSeaweedS3IamCacheServer
	address   string
	store     *memory.MemoryStore
	onListing func() // what happens while the S3 servers are listed
	mu        sync.Mutex
	told      []string
}

func (c *s3Cluster) note(what string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.told = append(c.told, what)
}

func (c *s3Cluster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (c *s3Cluster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	if c.onListing != nil {
		c.onListing()
	}
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{Address: c.address}}}, nil
}

func (c *s3Cluster) PutGroup(ctx context.Context, req *iam_pb.PutGroupRequest) (*iam_pb.PutGroupResponse, error) {
	// as the S3 server does
	policies, err := c.store.ListGroupInlinePolicies(ctx, req.Group.Name)
	told := req.Group.Name + ":"
	if req.Group.Disabled {
		told = req.Group.Name + " (disabled):"
	}
	for _, name := range policies {
		told += " " + name
	}
	c.note(told)
	return &iam_pb.PutGroupResponse{}, err
}

func (c *s3Cluster) RemoveGroup(_ context.Context, req *iam_pb.RemoveGroupRequest) (*iam_pb.RemoveGroupResponse, error) {
	c.note(req.GroupName + " is gone")
	return &iam_pb.RemoveGroupResponse{}, nil
}

// startS3Cluster returns the cluster and a store that tells it of changes.
func startS3Cluster(t *testing.T) (*s3Cluster, *credential.PropagatingCredentialStore) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	servers := &s3Cluster{address: listener.Addr().String(), store: &memory.MemoryStore{}}
	require.NoError(t, servers.store.Initialize(nil, ""))
	grpcServer := grpc.NewServer()
	master_pb.RegisterSeaweedServer(grpcServer, servers)
	s3_pb.RegisterSeaweedS3IamCacheServer(grpcServer, servers)
	go func() { _ = grpcServer.Serve(listener) }()
	t.Cleanup(grpcServer.Stop)

	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	masterClient := wdclient.NewMasterClient(dialOption, "", cluster.S3Type, "localhost:0", "", "",
		*pb.NewServiceDiscoveryFromMap(map[string]pb.ServerAddress{"m": pb.ServerAddress("127.0.0.1:0." + port)}))
	connecting, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	go masterClient.KeepConnectedToMaster(connecting)
	waiting, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	masterClient.WaitUntilConnected(waiting)
	require.NoError(t, waiting.Err())
	return servers, credential.NewPropagatingCredentialStore(servers.store, masterClient, dialOption)
}

// An S3 server whose credential store is not a filer learns of the inline policies of a group
// only when it is told of the group.
func TestInlinePoliciesOfAGroupReachTheS3Servers(t *testing.T) {
	ctx := context.Background()
	servers, store := startS3Cluster(t)
	document := policy_engine.PolicyDocument{Version: "2012-10-17"}
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "ops", "read", document))
	require.NoError(t, store.DeleteGroupInlinePolicy(ctx, "ops", "read"))
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "ops", "write", document))
	require.NoError(t, store.DeleteGroup(ctx, "ops"))
	require.NoError(t, store.DeleteGroupInlinePolicy(ctx, "ops", "write"))
	servers.mu.Lock()
	defer servers.mu.Unlock()
	assert.Equal(t, []string{"ops:", "ops: read", "ops:", "ops: write", "ops is gone", "ops is gone"}, servers.told)
}

// Another server disables the group while this one looks for the S3 servers.
func TestInlinePoliciesOfAGroupDoNotEnableItAgain(t *testing.T) {
	ctx := context.Background()
	servers, store := startS3Cluster(t)
	require.NoError(t, store.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
	servers.onListing = func() {
		assert.NoError(t, servers.store.UpdateGroup(ctx, &iam_pb.Group{Name: "ops", Disabled: true}))
	}
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "ops", "read", policy_engine.PolicyDocument{Version: "2012-10-17"}))
	servers.mu.Lock()
	defer servers.mu.Unlock()
	assert.Equal(t, []string{"ops:", "ops (disabled): read"}, servers.told)
}

// The IAM API changes the inline policies of a group with its lock held and without a deadline.
func TestInlinePoliciesOfAGroupAreKeptWithoutAMaster(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
		defer cancel()
		upstream := &memory.MemoryStore{}
		require.NoError(t, upstream.Initialize(nil, ""))
		require.NoError(t, upstream.CreateGroup(ctx, &iam_pb.Group{Name: "ops"}))
		store := credential.NewPropagatingCredentialStore(upstream, &wdclient.MasterClient{}, nil)

		start := time.Now()
		require.NoError(t, store.PutGroupInlinePolicy(ctx, "ops", "read", policy_engine.PolicyDocument{Version: "2012-10-17"}))
		names, err := upstream.ListGroupInlinePolicies(ctx, "ops")
		require.NoError(t, err)
		assert.Equal(t, []string{"read"}, names)
		require.NoError(t, store.DeleteGroupInlinePolicy(ctx, "ops", "read"))
		assert.LessOrEqual(t, time.Since(start), 2*time.Minute)
	})
}
