package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestIamGrpc_ListInlinePolicies(t *testing.T) {
	s, ctx, store := newDeleteUserTestServer(t)
	require.NoError(t, store.PutGroupInlinePolicy(ctx, "devs", "shared", policy_engine.PolicyDocument{Version: "2012-10-17"}))

	user, err := s.ListUserInlinePolicies(ctx, &iam_pb.ListUserInlinePoliciesRequest{Username: "alice"})
	require.NoError(t, err)
	require.Len(t, user.Policies, 1)
	require.Equal(t, "rw", user.Policies[0].Name)
	group, err := s.ListGroupInlinePolicies(ctx, &iam_pb.ListGroupInlinePoliciesRequest{GroupName: "devs"})
	require.NoError(t, err)
	require.Len(t, group.Policies, 1)
	require.Equal(t, "shared", group.Policies[0].Name)

	_, err = s.ListUserInlinePolicies(context.Background(), &iam_pb.ListUserInlinePoliciesRequest{Username: "alice"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
	_, err = s.ListGroupInlinePolicies(context.Background(), &iam_pb.ListGroupInlinePoliciesRequest{GroupName: "devs"})
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}
