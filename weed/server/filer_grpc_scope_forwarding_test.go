package weed_server

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func sharedWriteRing(c *twoFilers) {
	servers := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, servers)
	setRing(c.fsB, 0, servers)
}

func scopedForwardCreateRequest(p util.FullPath) *filer_pb.CreateEntryRequest {
	dir, name := p.DirAndName()
	return &filer_pb.CreateEntryRequest{
		Directory:                dir,
		OExcl:                    true,
		SkipCheckParentDirectory: true,
		Entry: &filer_pb.Entry{
			Name: name,
			Attributes: &filer_pb.FuseAttributes{
				FileMode: 0644,
			},
		},
	}
}

func scopedForwardUpdateRequest(p util.FullPath, expected *filer_pb.Entry, value string) *filer_pb.UpdateEntryRequest {
	dir, _ := p.DirAndName()
	next := proto.Clone(expected).(*filer_pb.Entry)
	next.Extended = map[string][]byte{"v": []byte(value)}
	return &filer_pb.UpdateEntryRequest{
		Directory:        dir,
		Entry:            next,
		ExpectedExtended: map[string][]byte{"v": expected.Extended["v"]},
	}
}

// A scoped conditional write whose key the other filer owns goes there like an
// unscoped one, marked moved; the owner's own scope checks are covered with
// real tokens in filer_grpc_scope_moved_forward_test.go.
func TestScopedConditionalWritesForwardToRemoteOwner(t *testing.T) {
	for _, tc := range []struct {
		name  string
		call  func(*twoFilers, util.FullPath) (moved bool, err error)
		check func(*testing.T, *twoFilers, util.FullPath)
	}{
		{
			name: "create",
			call: func(c *twoFilers, p util.FullPath) (bool, error) {
				req := scopedForwardCreateRequest(p)
				_, err := c.fsA.CreateEntry(withScopeKeepOnly(context.Background()), req)
				return req.IsMoved, err
			},
			check: func(t *testing.T, c *twoFilers, p util.FullPath) {
				if _, err := c.store.FindEntry(context.Background(), p); err != nil {
					t.Fatalf("forwarded scoped create was not stored: %v", err)
				}
			},
		},
		{
			name: "update",
			call: func(c *twoFilers, p util.FullPath) (bool, error) {
				expected := c.seed(t, p)
				req := scopedForwardUpdateRequest(p, expected, "changed")
				_, err := c.fsA.UpdateEntry(withScopeKeepOnly(context.Background()), req)
				return req.IsMoved, err
			},
			check: func(t *testing.T, c *twoFilers, p util.FullPath) {
				if got := c.stored(t, p); got != "changed" {
					t.Fatalf("forwarded scoped update stored %q, want changed", got)
				}
				if updates, moved := c.callsB.counts(); updates != 1 || moved != 1 {
					t.Fatalf("owner received %d updates (%d moved), want one forwarded update", updates, moved)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTwoFilers(t)
			sharedWriteRing(c)
			p := c.keyOwnedBy(t, c.addrB, c.addrB)
			moved, err := tc.call(c, p)
			if err != nil || !moved {
				t.Fatalf("scoped remote %s: moved=%v error=%v, want forwarded", tc.name, moved, err)
			}
			tc.check(t, c, p)
		})
	}
}

func TestScopedConditionalWritesApplyOnLocalOwner(t *testing.T) {
	for _, tc := range []struct {
		name  string
		call  func(*twoFilers, util.FullPath) error
		check func(*testing.T, *twoFilers, util.FullPath)
	}{
		{
			name: "create",
			call: func(c *twoFilers, p util.FullPath) error {
				_, err := c.fsA.CreateEntry(withScopeKeepOnly(context.Background()), scopedForwardCreateRequest(p))
				return err
			},
			check: func(t *testing.T, c *twoFilers, p util.FullPath) {
				if _, err := c.store.FindEntry(context.Background(), p); err != nil {
					t.Fatalf("scoped local create was not stored: %v", err)
				}
			},
		},
		{
			name: "update",
			call: func(c *twoFilers, p util.FullPath) error {
				expected := c.seed(t, p)
				_, err := c.fsA.UpdateEntry(withScopeKeepOnly(context.Background()), scopedForwardUpdateRequest(p, expected, "changed"))
				return err
			},
			check: func(t *testing.T, c *twoFilers, p util.FullPath) {
				if got := c.stored(t, p); got != "changed" {
					t.Fatalf("scoped local update stored %q, want changed", got)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTwoFilers(t)
			sharedWriteRing(c)
			p := c.keyOwnedBy(t, c.addrA, c.addrA)
			if err := tc.call(c, p); err != nil {
				t.Fatalf("scoped local %s: %v", tc.name, err)
			}
			tc.check(t, c, p)
			if updates, _ := c.callsB.counts(); updates != 0 {
				t.Fatalf("scoped local %s reached the other filer %d time(s)", tc.name, updates)
			}
		})
	}
}

func TestUnscopedConditionalUpdateStillForwards(t *testing.T) {
	c := newTwoFilers(t)
	sharedWriteRing(c)
	p := c.keyOwnedBy(t, c.addrB, c.addrB)
	expected := c.seed(t, p)

	if err := c.update(c.addrA, p, expected, "forwarded"); err != nil {
		t.Fatalf("unscoped conditional update: %v", err)
	}
	if got := c.stored(t, p); got != "forwarded" {
		t.Fatalf("forwarded update stored %q, want forwarded", got)
	}
	if updates, moved := c.callsB.counts(); updates != 1 || moved != 1 {
		t.Fatalf("owner received %d updates (%d moved), want one forwarded update", updates, moved)
	}
}
