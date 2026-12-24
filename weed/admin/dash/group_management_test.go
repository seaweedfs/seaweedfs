package dash

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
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
