package grpc

import (
	"context"
	"net"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The filer refuses a user or an access key id that is in its config file, and the admin server
// learns why.
func TestUserAndAccessKeyIdOfTheConfigFileAreRefused(t *testing.T) {
	ctx := context.Background()
	const key = "iam-admin-itest-key"
	filerManager, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	require.NoError(t, err)
	defer filerManager.Shutdown()
	path := filepath.Join(t.TempDir(), "s3.json")
	require.NoError(t, os.WriteFile(path, []byte(`{"identities":[{"name":"admin","credentials":[{"accessKey":"STATIC","secretKey":"s"}]}]}`), 0600))
	require.NoError(t, filerManager.LoadS3ConfigFile(path))
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(server, weed_server.NewIamGrpcServer(filerManager, security.NewGuard(nil, key, 0, "", 0, "", "")))
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	_, port, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(t, err)
	store := &IamGrpcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress { return pb.ServerAddress("127.0.0.1:0." + port) }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	store.SetAdminSigning(security.SigningKey(key), 0)
	cm := &credential.CredentialManager{Store: store}

	static := &iam_pb.Credential{AccessKey: "STATIC", SecretKey: "other"}
	alice := &iam_pb.Identity{Name: "alice"}
	require.NoError(t, cm.CreateUser(ctx, alice))
	require.NoError(t, cm.CreateAccessKey(ctx, "alice", &iam_pb.Credential{AccessKey: "ALICE", SecretKey: "s"}))
	alice.Credentials = []*iam_pb.Credential{static}
	assert.ErrorIs(t, cm.CreateAccessKey(ctx, "alice", static), credential.ErrAccessKeyInUse)
	assert.ErrorIs(t, cm.UpdateUser(ctx, "alice", alice), credential.ErrAccessKeyInUse)
	assert.ErrorIs(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "bob", Credentials: alice.Credentials}), credential.ErrAccessKeyInUse)
	assert.ErrorIs(t, cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice", Credential: static}), credential.ErrAccessKeyInUse)
	assert.ErrorIs(t, cm.SaveConfiguration(ctx, &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{alice}}), credential.ErrAccessKeyInUse)

	stored, err := filerManager.GetUser(ctx, "alice")
	require.NoError(t, err)
	require.Len(t, stored.Credentials, 1)
	assert.Equal(t, "ALICE", stored.Credentials[0].AccessKey)

	assert.ErrorIs(t, cm.CreateUser(ctx, &iam_pb.Identity{Name: "admin"}), credential.ErrUserAlreadyExists)
	_, err = filerManager.GetUser(ctx, "admin")
	assert.ErrorIs(t, err, credential.ErrUserNotFound)
}
