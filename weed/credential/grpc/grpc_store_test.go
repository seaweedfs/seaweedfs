package grpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	_ "github.com/seaweedfs/seaweedfs/weed/credential/memory"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// TestIamGrpcStore_AdminBearerToken pins the contract that broke in 4.24:
// after PR #9442 the filer's IAM gRPC service requires an admin-signed
// Bearer token on every RPC, and IamGrpcStore is the only production
// client that talks to it (from the admin server). If the store doesn't
// mint and attach a token the admin UI Users/Groups pages fail with
// Unauthenticated; that's what issues #9495/#9496 reported.
func TestIamGrpcStore_AdminBearerToken(t *testing.T) {
	const goodKey = "iam-admin-itest-key"
	const wrongKey = "iam-admin-itest-key-different"

	// Real IamGrpcServer backed by an in-memory credential manager so we
	// exercise the full handler (auth check + business logic), not a stub.
	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatalf("NewCredentialManager: %v", err)
	}
	defer cm.Shutdown()

	iamSrv := weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, goodKey, 0, "", 0, "", ""))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcSrv, iamSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	// pb.ServerAddress encodes the grpc port in the trailing ".N" segment.
	// host:0 is the unused HTTP port; the listener's actual port is the
	// gRPC one that ToGrpcAddress() unpacks for dialing.
	_, portStr, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatalf("split listener addr: %v", err)
	}
	serverAddr := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%s", portStr))

	newStore := func(key string) *IamGrpcStore {
		s := &IamGrpcStore{}
		s.SetFilerAddressFunc(func() pb.ServerAddress { return serverAddr }, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if key != "" {
			s.SetAdminSigning(security.SigningKey(key), 0)
		}
		return s
	}

	ctx := context.Background()

	t.Run("matching_key_succeeds", func(t *testing.T) {
		store := newStore(goodKey)
		if _, err := store.ListUsers(ctx); err != nil {
			t.Fatalf("ListUsers with matching key: %v", err)
		}
		if err := store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}); err != nil {
			t.Fatalf("CreateUser with matching key: %v", err)
		}
		got, err := store.GetUser(ctx, "alice")
		if err != nil {
			t.Fatalf("GetUser with matching key: %v", err)
		}
		if got == nil || got.Name != "alice" {
			t.Fatalf("GetUser returned %+v, want name=alice", got)
		}
	})

	t.Run("wrong_key_unauthenticated", func(t *testing.T) {
		store := newStore(wrongKey)
		_, err := store.ListUsers(ctx)
		if got := status.Code(err); got != codes.Unauthenticated {
			t.Fatalf("ListUsers with wrong key: got code %v err=%v, want Unauthenticated", got, err)
		}
	})

	t.Run("no_key_unauthenticated", func(t *testing.T) {
		store := newStore("")
		_, err := store.ListUsers(ctx)
		// Server reports "missing authorization metadata" when no token is
		// attached. Either way the gRPC status code is Unauthenticated.
		if got := status.Code(err); got != codes.Unauthenticated {
			t.Fatalf("ListUsers with no key: got code %v err=%v, want Unauthenticated", got, err)
		}
		if err != nil && !strings.Contains(err.Error(), "authorization") {
			t.Fatalf("ListUsers with no key: error message %q does not mention authorization", err)
		}
	})
}

// TestIamGrpcStore_DeleteAccessKeyNotFound pins the not-found translation:
// the filer reports a missing user or key as gRPC NotFound, and the store must
// surface it as credential.ErrAccessKeyNotFound so repeat deletes stay a no-op
// for IAM dispatchers that tolerate the sentinel.
func TestIamGrpcStore_DeleteAccessKeyNotFound(t *testing.T) {
	const goodKey = "iam-admin-itest-key"

	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatalf("NewCredentialManager: %v", err)
	}
	defer cm.Shutdown()

	iamSrv := weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, goodKey, 0, "", 0, "", ""))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcSrv, iamSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	_, portStr, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatalf("split listener addr: %v", err)
	}
	serverAddr := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%s", portStr))

	store := &IamGrpcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress { return serverAddr }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	store.SetAdminSigning(security.SigningKey(goodKey), 0)

	ctx := context.Background()
	if err := store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}

	if err := store.DeleteAccessKey(ctx, "alice", "AKIAMISSING0000000001"); !errors.Is(err, credential.ErrAccessKeyNotFound) {
		t.Fatalf("DeleteAccessKey with missing key: got %v, want ErrAccessKeyNotFound", err)
	}
	if err := store.DeleteAccessKey(ctx, "ghost", "AKIAMISSING0000000001"); !errors.Is(err, credential.ErrAccessKeyNotFound) {
		t.Fatalf("DeleteAccessKey with missing user: got %v, want ErrAccessKeyNotFound", err)
	}
}

// TestIamGrpcStore_DeleteUserErrors: callers tell these apart with errors.Is, as
// with the other stores.
func TestIamGrpcStore_DeleteUserErrors(t *testing.T) {
	const goodKey = "iam-admin-itest-key"

	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatalf("NewCredentialManager: %v", err)
	}
	defer cm.Shutdown()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcSrv, weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, goodKey, 0, "", 0, "", "")))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	serverAddr := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%d", lis.Addr().(*net.TCPAddr).Port))
	store := &IamGrpcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress { return serverAddr }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	store.SetAdminSigning(security.SigningKey(goodKey), 0)

	ctx := context.Background()
	if err := store.DeleteUser(ctx, "alice"); !errors.Is(err, credential.ErrUserNotFound) {
		t.Fatalf("DeleteUser of a missing user: got %v", err)
	}
	if err := store.CreateUser(ctx, &iam_pb.Identity{Name: "alice"}); err != nil {
		t.Fatalf("CreateUser: %v", err)
	}
	if err := cm.CreateServiceAccount(ctx, &iam_pb.ServiceAccount{Id: "sa:alice:1", ParentUser: "alice"}); err != nil {
		t.Fatalf("CreateServiceAccount: %v", err)
	}
	if err := store.DeleteUser(ctx, "alice"); !errors.Is(err, credential.ErrUserHasServiceAccounts) || !strings.Contains(err.Error(), "sa:alice:1") {
		t.Fatalf("DeleteUser with a service account: got %v", err)
	}
	if err := cm.DeleteServiceAccount(ctx, "sa:alice:1"); err != nil {
		t.Fatalf("DeleteServiceAccount: %v", err)
	}
	if err := store.DeleteUser(ctx, "alice"); err != nil {
		t.Fatalf("DeleteUser: %v", err)
	}
}

func TestIamGrpcStore_ServiceAccountNotFound(t *testing.T) {
	const goodKey = "iam-admin-itest-key"

	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatalf("NewCredentialManager: %v", err)
	}
	defer cm.Shutdown()

	iamSrv := weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, goodKey, 0, "", 0, "", ""))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcSrv, iamSrv)
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	_, portStr, err := net.SplitHostPort(lis.Addr().String())
	if err != nil {
		t.Fatalf("split listener addr: %v", err)
	}
	serverAddr := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%s", portStr))

	store := &IamGrpcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress { return serverAddr }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	store.SetAdminSigning(security.SigningKey(goodKey), 0)

	ctx := context.Background()
	if _, err := store.GetServiceAccount(ctx, "sa:alice:missing"); !errors.Is(err, credential.ErrServiceAccountNotFound) {
		t.Fatalf("GetServiceAccount of a missing account: got %v, want ErrServiceAccountNotFound", err)
	}
	if err := store.DeleteServiceAccount(ctx, "sa:alice:missing"); !errors.Is(err, credential.ErrServiceAccountNotFound) {
		t.Fatalf("DeleteServiceAccount of a missing account: got %v, want ErrServiceAccountNotFound", err)
	}
}

// The admin server has a manager for each filer group.
func TestManagersKeepTheirOwnFiler(t *testing.T) {
	var managers []*credential.CredentialManager
	for _, address := range []pb.ServerAddress{"east:8888", "west:8888"} {
		cm, err := credential.NewCredentialManager(credential.StoreTypeGrpc, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		cm.SetFilerAddressFunc(func() pb.ServerAddress { return address }, nil)
		managers = append(managers, cm)
	}
	if got := managers[0].Store.(*IamGrpcStore).filerAddressFunc(); got != "east:8888" {
		t.Errorf("the first manager uses filer %s", got)
	}
}

func TestIamGrpcStore_CreatePolicyKeepsTheOneThatIsStored(t *testing.T) {
	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatalf("NewCredentialManager: %v", err)
	}
	defer cm.Shutdown()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	grpcSrv := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(grpcSrv, weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, "", 0, "", 0, "", "")))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)
	serverAddr := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%d", lis.Addr().(*net.TCPAddr).Port))
	store := &IamGrpcStore{}
	store.SetFilerAddressFunc(func() pb.ServerAddress { return serverAddr }, grpc.WithTransportCredentials(insecure.NewCredentials()))

	ctx := context.Background()
	document := func(action string) policy_engine.PolicyDocument {
		return policy_engine.PolicyDocument{Version: "2012-10-17", Statement: []policy_engine.PolicyStatement{{
			Effect:   policy_engine.PolicyEffectAllow,
			Action:   policy_engine.NewStringOrStringSlice(action),
			Resource: policy_engine.NewStringOrStringSlicePtr("arn:aws:s3:::*"),
		}}}
	}
	expectAction := func(want string) {
		t.Helper()
		stored, err := store.GetPolicy(ctx, "p")
		if err != nil || stored == nil {
			t.Fatalf("GetPolicy: %v, %v", stored, err)
		}
		if got := stored.Statement[0].Action.Strings(); len(got) != 1 || got[0] != want {
			t.Fatalf("stored action = %v, want %s", got, want)
		}
	}
	if err := store.CreatePolicy(ctx, "p", document("s3:GetObject")); err != nil {
		t.Fatalf("CreatePolicy: %v", err)
	}
	if err := store.CreatePolicy(ctx, "p", document("s3:PutObject")); !errors.Is(err, credential.ErrPolicyAlreadyExists) {
		t.Fatalf("CreatePolicy of a name that exists: %v", err)
	}
	expectAction("s3:GetObject")
	if err := store.UpdatePolicy(ctx, "p", document("s3:PutObject")); err != nil {
		t.Fatalf("UpdatePolicy: %v", err)
	}
	expectAction("s3:PutObject")
}
