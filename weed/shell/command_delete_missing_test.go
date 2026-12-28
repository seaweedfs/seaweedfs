package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// noPolicyIamServer has no policy, and deletes any name without complaint.
type noPolicyIamServer struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
}

func (noPolicyIamServer) GetPolicy(_ context.Context, req *iam_pb.GetPolicyRequest) (*iam_pb.GetPolicyResponse, error) {
	return nil, status.Errorf(codes.NotFound, "policy %s not found", req.Name)
}

func (noPolicyIamServer) DeletePolicy(context.Context, *iam_pb.DeletePolicyRequest) (*iam_pb.DeletePolicyResponse, error) {
	return &iam_pb.DeletePolicyResponse{}, nil
}

// emptyFiler has no entry, and deletes any path without complaint.
type emptyFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (emptyFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}

func (emptyFiler) DeleteEntry(context.Context, *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	return &filer_pb.DeleteEntryResponse{}, nil
}

func TestDeletingAMissingNameFails(t *testing.T) {
	t.Run("s3.policy", func(t *testing.T) {
		commandEnv := newUserDeleteTestCommandEnv(t, noPolicyIamServer{})
		err := (&commandS3Policy{}).Do([]string{"-delete", "-name=nosuch"}, commandEnv, io.Discard)
		assert.ErrorContains(t, err, "policy nosuch not found")
	})
	t.Run("remote.configure", func(t *testing.T) {
		commandEnv, cleanup := newFsTestCommandEnv(t, emptyFiler{})
		defer cleanup()
		err := (&commandRemoteConfigure{}).Do([]string{"-delete", "-name=nosuch"}, commandEnv, io.Discard)
		assert.ErrorContains(t, err, "remote storage nosuch not found")
	})
}
