package dash

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/credential"
)

func TestDeleteGroupWithInlinePolicy(t *testing.T) {
	ctx := context.Background()
	s := newAdminServerWithMemoryStore(t)
	if _, err := s.CreateGroup(ctx, "devs"); err != nil {
		t.Fatalf("create group: %v", err)
	}
	if err := s.credentialManager.PutGroupInlinePolicy(ctx, "devs", "guard", samplePolicyDocument()); err != nil {
		t.Fatalf("put group policy: %v", err)
	}
	if err := s.DeleteGroup(ctx, "devs"); !errors.Is(err, credential.ErrGroupNotEmpty) {
		t.Fatalf("delete group with an inline policy: got %v, want ErrGroupNotEmpty", err)
	}
	if err := s.credentialManager.DeleteGroupInlinePolicy(ctx, "devs", "guard"); err != nil {
		t.Fatalf("delete group policy: %v", err)
	}
	if err := s.DeleteGroup(ctx, "devs"); err != nil {
		t.Fatalf("delete group: %v", err)
	}
}
