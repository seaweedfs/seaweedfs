package grpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// newStoreOfFiler returns a store that reaches cm through the IAM service of a filer.
func newStoreOfFiler(t *testing.T, cm *credential.CredentialManager) *IamGrpcStore {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	iam_pb.RegisterSeaweedIdentityAccessManagementServer(server, weed_server.NewIamGrpcServer(cm, security.NewGuard(nil, "", 0, "", 0, "", "")))
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	store := &IamGrpcStore{}
	address := pb.ServerAddress(fmt.Sprintf("127.0.0.1:0.%d", listener.Addr().(*net.TCPAddr).Port))
	store.SetFilerAddressFunc(func() pb.ServerAddress { return address }, grpc.WithTransportCredentials(insecure.NewCredentials()))
	return store
}

// A change through a filer keeps what somebody else changed after the user was read.
func TestIamGrpcStore_ChangeUserKeepsOtherChanges(t *testing.T) {
	ctx := context.Background()
	cm, err := credential.NewCredentialManager(credential.StoreTypeMemory, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer cm.Shutdown()
	store := newStoreOfFiler(t, cm)

	const name = "change-user-erin"
	if err := cm.CreateUser(ctx, &iam_pb.Identity{Name: name, PolicyNames: []string{"old"}}); err != nil {
		t.Fatal(err)
	}
	defer cm.DeleteUser(ctx, name)
	runs := 0
	err = store.ChangeUser(ctx, name, func(identity *iam_pb.Identity) error {
		if runs++; runs == 1 {
			if err := cm.ChangeUser(ctx, name, func(other *iam_pb.Identity) error {
				other.Disabled = true
				return nil
			}); err != nil {
				return err
			}
		}
		identity.PolicyNames = append(identity.PolicyNames, "new")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	stored, err := cm.GetUser(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	if runs != 2 || !stored.Disabled || !slices.Equal(stored.PolicyNames, []string{"old", "new"}) {
		t.Errorf("after %d runs: %v", runs, stored)
	}

	// An error of the change is passed on, and nothing is stored for a user that is gone.
	stop := errors.New("stop")
	if err := store.ChangeUser(ctx, name, func(*iam_pb.Identity) error { return stop }); !errors.Is(err, stop) {
		t.Errorf("error of the change: %v", err)
	}
	err = store.ChangeUser(ctx, name, func(identity *iam_pb.Identity) error {
		identity.Disabled = false
		return cm.DeleteUser(ctx, name)
	})
	if !errors.Is(err, credential.ErrUserNotFound) {
		t.Errorf("user deleted meanwhile: %v", err)
	}
	if _, err := cm.GetUser(ctx, name); !errors.Is(err, credential.ErrUserNotFound) {
		t.Errorf("the user is back: %v", err)
	}
}
