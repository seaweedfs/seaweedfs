package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// A scoped delete whose key the other filer owns goes there like an unscoped
// one; the owner's own scope checks are covered with real tokens in
// filer_grpc_scope_moved_forward_test.go.
func TestScopeDeleteForwardsToOwnerAndAllowsOwnerLocal(t *testing.T) {
	for _, tc := range []struct {
		name           string
		scoped, remote bool
	}{
		{name: "scoped remote owner", scoped: true, remote: true},
		{name: "scoped local owner", scoped: true},
		{name: "unscoped remote owner", remote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTwoFilers(t)
			sharedWriteRing(c)
			owner := c.addrA
			if tc.remote {
				owner = c.addrB
			}
			p := c.keyOwnedBy(t, owner, owner)
			expected := c.seed(t, p)
			dir, name := p.DirAndName()
			req := &filer_pb.DeleteEntryRequest{
				Directory: dir, Name: name,
				ExpectedExtended: map[string][]byte{"v": expected.Extended["v"]},
			}
			ctx := context.Background()
			if tc.scoped {
				ctx = withScopeKeepOnly(ctx)
			}
			resp, err := c.fsA.DeleteEntry(ctx, req)
			if req.IsMoved != tc.remote {
				t.Fatalf("delete forwarded=%v, want %v", req.IsMoved, tc.remote)
			}
			if err != nil || resp.GetError() != "" {
				t.Fatalf("delete response=%v error=%v", resp, err)
			}
			if _, err := c.store.FindEntry(ctx, p); err != filer_pb.ErrNotFound {
				t.Fatalf("entry after allowed delete: error=%v, want not found", err)
			}
		})
	}
}
