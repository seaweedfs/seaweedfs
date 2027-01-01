package dash

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/stretchr/testify/require"
)

func TestDeleteGroupWithInlinePolicy(t *testing.T) {
	ctx, group := context.Background(), t.Name()
	s := newAdminServerWithMemoryStore(t)
	if _, err := s.CreateGroup(ctx, group); err != nil {
		t.Fatalf("create group: %v", err)
	}
	if err := s.credentialManager.PutGroupInlinePolicy(ctx, group, "guard", samplePolicyDocument()); err != nil {
		t.Fatalf("put group policy: %v", err)
	}
	if err := s.DeleteGroup(ctx, group); !errors.Is(err, credential.ErrGroupNotEmpty) {
		t.Fatalf("delete group with an inline policy: got %v, want ErrGroupNotEmpty", err)
	}
	if err := s.credentialManager.DeleteGroupInlinePolicy(ctx, group, "guard"); err != nil {
		t.Fatalf("delete group policy: %v", err)
	}
	if err := s.DeleteGroup(ctx, group); err != nil {
		t.Fatalf("delete group: %v", err)
	}
}

// The admin server reads the inline policies through the filer.
func TestDeleteGroupWithInlinePolicyOnTheFiler(t *testing.T) {
	ctx := context.Background()
	s, filer := newAdminOfFiler(t, iamServiceOf)
	require.NoError(t, filer.CreateGroup(ctx, &iam_pb.Group{Name: "devs"}))
	require.NoError(t, filer.PutGroupInlinePolicy(ctx, "devs", "guard", samplePolicyDocument()))
	require.ErrorIs(t, s.DeleteGroup(ctx, "devs"), credential.ErrGroupNotEmpty)
	require.NoError(t, filer.DeleteGroupInlinePolicy(ctx, "devs", "guard"))
	require.NoError(t, s.DeleteGroup(ctx, "devs"))
	_, err := filer.GetGroup(ctx, "devs")
	require.ErrorIs(t, err, credential.ErrGroupNotFound)
}
