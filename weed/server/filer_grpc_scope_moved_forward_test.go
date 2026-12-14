package weed_server

import (
	"context"
	"fmt"
	"net"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/posixlock"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// A scoped write the first filer forwards carries the caller's own token, and
// the owner runs every scope check again. A client that sets is_moved itself
// gets the same checks and, on a filer that is not the key's owner, the
// handler's refusal: the marker buys it nothing.

const (
	movedGrantDir   = "/in"
	movedOutsideDir = "/out"
	// notRingMember is a loopback source address no ring member listens on.
	notRingMember = "127.0.0.2"
)

func movedScopedToken(key security.SigningKey, write, read []string) string {
	return string(security.GenJwtForFilerScope(key, time.Minute, "moved-caller", write, read))
}

// peerClientFrom dials addr from a chosen source address, so the filer sees
// the call arrive from that host.
func peerClientFrom(t *testing.T, c *twoFilers, addr pb.ServerAddress, token, local string) filer_pb.SeaweedFilerClient {
	t.Helper()
	conn, err := grpc.NewClient(
		"passthrough:///"+addr.ToGrpcAddress(),
		c.dial,
		grpc.WithPerRPCCredentials(scopeToken(token)),
		grpc.WithContextDialer(func(ctx context.Context, target string) (net.Conn, error) {
			d := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP(local)}}
			return d.DialContext(ctx, "tcp", target)
		}),
	)
	if err != nil {
		t.Fatalf("dial filer %s from %s: %v", addr, local, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return filer_pb.NewSeaweedFilerClient(conn)
}

// movedKeyUnder returns an entry path under dir whose write owner is owner in
// both rings.
func movedKeyUnder(t *testing.T, c *twoFilers, dir string, owner pb.ServerAddress) util.FullPath {
	t.Helper()
	for i := 0; i < 4000; i++ {
		p := util.FullPath(fmt.Sprintf("%s/moved-%d", dir, i))
		key := entryRouteKey(p)
		if c.fsA.filer.Dlm.LockRing.WriteOwner(key) == owner && c.fsB.filer.Dlm.LockRing.WriteOwner(key) == owner {
			return p
		}
	}
	t.Fatalf("no path under %s owned by %s", dir, owner)
	return ""
}

func movedPosixKeyUnder(t *testing.T, c *twoFilers, dir string, owner pb.ServerAddress) string {
	t.Helper()
	for i := 0; i < 4000; i++ {
		key := fmt.Sprintf("%s%s/lock-%d", scopePosixLockKeyPrefix, dir, i)
		if c.fsA.filer.Dlm.LockRing.GetPrimary(key) == owner && c.fsB.filer.Dlm.LockRing.GetPrimary(key) == owner {
			return key
		}
	}
	t.Fatalf("no POSIX key under %s owned by %s", dir, owner)
	return ""
}

func newMovedPeerFilers(t *testing.T) (*twoFilers, security.SigningKey) {
	t.Helper()
	c, key := newPeerFilers(t)
	c.fsA.posixLocks = posixlock.NewManager()
	c.fsB.posixLocks = posixlock.NewManager()
	for _, dir := range []string{movedGrantDir, movedOutsideDir} {
		now := time.Now()
		if err := c.store.InsertEntry(context.Background(), &filer.Entry{
			FullPath: util.FullPath(dir),
			Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now},
		}); err != nil {
			t.Fatalf("seed %s: %v", dir, err)
		}
	}
	return c, key
}

func movedCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func movedLock(op filer_pb.PosixLockOp, typ uint32, id uint64) (filer_pb.PosixLockOp, *filer_pb.PosixLockRange) {
	return op, &filer_pb.PosixLockRange{Start: 0, End: 99, Type: typ, Sid: id, Owner: id, Pid: uint32(id)}
}

func (c *twoFilers) absent(t *testing.T, p util.FullPath) bool {
	t.Helper()
	_, err := c.store.FindEntry(context.Background(), p)
	return err == filer_pb.ErrNotFound
}

func posixLockCount(fs *FilerServer, key string) int {
	return len(fs.posixLocks.Snapshot()[key])
}

// movedOps are the scoped mutations a forward marks moved. Each runs against
// one client, with is_moved as given, on an entry path p (seeded where the op
// needs a stored entry) and reports whether its effect is now in the store.
type movedOp struct {
	name    string
	needs   bool // the op needs a stored entry at p
	call    func(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath, moved bool) error
	applied func(t *testing.T, c *twoFilers, p util.FullPath) bool
}

func movedOps() []movedOp {
	return []movedOp{
		{
			name: "exclusive create",
			call: func(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath, moved bool) error {
				dir, name := p.DirAndName()
				_, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
					Directory: dir, OExcl: true, IsMoved: moved,
					Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}, Extended: map[string][]byte{"v": []byte("created")}},
				})
				return err
			},
			applied: func(t *testing.T, c *twoFilers, p util.FullPath) bool { return !c.absent(t, p) },
		},
		{
			name:  "conditional update",
			needs: true,
			call: func(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath, moved bool) error {
				dir, name := p.DirAndName()
				entry := newFileEntry(string(p), 7).ToProtoEntry()
				entry.Name = name
				entry.Extended = map[string][]byte{"v": []byte("updated")}
				_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
					Directory: dir, Entry: entry, IsMoved: moved,
					ExpectedExtended: map[string][]byte{"v": []byte("seed")},
				})
				return err
			},
			applied: func(t *testing.T, c *twoFilers, p util.FullPath) bool { return c.stored(t, p) == "updated" },
		},
		{
			name:  "delete",
			needs: true,
			call: func(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath, moved bool) error {
				dir, name := p.DirAndName()
				resp, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{
					Directory: dir, Name: name, IsMoved: moved,
					ExpectedExtended: map[string][]byte{"v": []byte("seed")},
				})
				if err == nil && resp.GetError() != "" {
					err = status.Error(codes.Unknown, resp.GetError())
				}
				return err
			},
			applied: func(t *testing.T, c *twoFilers, p util.FullPath) bool { return c.absent(t, p) },
		},
		{
			name:  "rename",
			needs: true,
			call: func(ctx context.Context, client filer_pb.SeaweedFilerClient, p util.FullPath, moved bool) error {
				dir, name := p.DirAndName()
				_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: dir, OldName: name, NewDirectory: dir, NewName: name + "-renamed", IsMoved: moved,
				})
				return err
			},
			applied: func(t *testing.T, c *twoFilers, p util.FullPath) bool {
				return c.absent(t, p) && !c.absent(t, util.FullPath(string(p)+"-renamed"))
			},
		},
	}
}

// An in-grant scoped write to a key the other filer owns is forwarded with the
// caller's token and applied there; the same token outside its grant is
// refused, both by the first filer and by the owner when the hop goes
// straight to it.
func TestScopedForwardAppliesInGrantAndRefusesOutsideAtOwner(t *testing.T) {
	for _, op := range movedOps() {
		t.Run(op.name+"/in grant", func(t *testing.T) {
			c, key := newMovedPeerFilers(t)
			p := movedKeyUnder(t, c, movedGrantDir, c.addrB)
			if op.needs {
				c.seed(t, p)
			}
			client := peerClient(t, c, c.addrA, movedScopedToken(key, []string{movedGrantDir}, nil))
			if err := op.call(movedCtx(t), client, p, false); err != nil {
				t.Fatalf("in-grant forwarded %s: %v", op.name, err)
			}
			if !op.applied(t, c, p) {
				t.Fatalf("in-grant forwarded %s was not applied", op.name)
			}
		})
		t.Run(op.name+"/outside the grant", func(t *testing.T) {
			c, key := newMovedPeerFilers(t)
			p := movedKeyUnder(t, c, movedOutsideDir, c.addrB)
			if op.needs {
				c.seed(t, p)
			}
			token := movedScopedToken(key, []string{movedGrantDir}, nil)
			for _, via := range []struct {
				name   string
				client filer_pb.SeaweedFilerClient
				moved  bool
			}{
				{"through the forwarding filer", peerClient(t, c, c.addrA, token), false},
				{"as the hop at the owner", peerClient(t, c, c.addrB, token), true},
			} {
				if err := op.call(movedCtx(t), via.client, p, via.moved); status.Code(err) != codes.PermissionDenied {
					t.Fatalf("%s outside the grant %s: %v, want PermissionDenied", op.name, via.name, err)
				}
				if op.applied(t, c, p) {
					t.Fatalf("refused %s %s changed the store", op.name, via.name)
				}
			}
		})
	}
}

// The rename case above finds its source in the store both filers share, so
// it renames locally. On a store of its own the owner may hold a source this
// filer has not seen yet: the scoped rename then goes to the owner with the
// caller's token, and the owner renames it in its store.
func TestScopedRenameMissReachesOwnerStore(t *testing.T) {
	c, key := newMovedPeerFilers(t)
	storeB := separateStores(c)
	p := movedKeyUnder(t, c, movedGrantDir, c.addrB)
	ctx := context.Background()
	now := time.Now()
	if err := storeB.InsertEntry(ctx, &filer.Entry{
		FullPath: util.FullPath(movedGrantDir),
		Attr:     filer.Attr{Mode: os.ModeDir | 0755, Mtime: now, Crtime: now},
	}); err != nil {
		t.Fatalf("seed %s on the owner: %v", movedGrantDir, err)
	}
	if err := storeB.InsertEntry(ctx, newFileEntry(string(p), 7)); err != nil {
		t.Fatalf("seed %s on the owner: %v", p, err)
	}
	dir, name := p.DirAndName()
	renamed := util.FullPath(string(p) + "-renamed")

	client := peerClient(t, c, c.addrA, movedScopedToken(key, []string{movedGrantDir}, nil))
	if _, err := client.AtomicRenameEntry(movedCtx(t), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: dir, OldName: name, NewDirectory: dir, NewName: name + "-renamed",
	}); err != nil {
		t.Fatalf("scoped rename of a source only the owner holds: %v", err)
	}
	if _, err := storeB.FindEntry(ctx, p); err != filer_pb.ErrNotFound {
		t.Fatalf("the owner kept the source after the rename: %v", err)
	}
	if _, err := storeB.FindEntry(ctx, renamed); err != nil {
		t.Fatalf("the owner has no renamed entry: %v", err)
	}
	if !c.absent(t, renamed) {
		t.Fatal("the forwarding filer renamed into its own store")
	}
}

// is_moved set by a client is refused by a filer that does not own the key,
// and on the key's owner it is a direct write under the caller's scope.
func TestScopedClientSetMovedRefusedOnNonOwnerDirectOnOwner(t *testing.T) {
	for _, op := range movedOps() {
		t.Run(op.name+"/non-owner", func(t *testing.T) {
			c, key := newMovedPeerFilers(t)
			p := movedKeyUnder(t, c, movedGrantDir, c.addrB)
			if op.needs {
				c.seed(t, p)
			}
			client := peerClientFrom(t, c, c.addrA, movedScopedToken(key, []string{movedGrantDir}, nil), notRingMember)
			if err := op.call(movedCtx(t), client, p, true); status.Code(err) != codes.PermissionDenied {
				t.Fatalf("client-set is_moved %s on the non-owner: %v, want PermissionDenied", op.name, err)
			}
			if op.applied(t, c, p) {
				t.Fatalf("refused client-set is_moved %s changed the store", op.name)
			}
			if updates, _ := c.callsB.counts(); updates != 0 {
				t.Fatalf("refused client-set is_moved %s reached the owner %d time(s)", op.name, updates)
			}
		})
		t.Run(op.name+"/owner", func(t *testing.T) {
			c, key := newMovedPeerFilers(t)
			p := movedKeyUnder(t, c, movedGrantDir, c.addrB)
			if op.needs {
				c.seed(t, p)
			}
			client := peerClientFrom(t, c, c.addrB, movedScopedToken(key, []string{movedGrantDir}, nil), notRingMember)
			if err := op.call(movedCtx(t), client, p, true); err != nil {
				t.Fatalf("client-set is_moved %s on the owner: %v", op.name, err)
			}
			if !op.applied(t, c, p) {
				t.Fatalf("client-set is_moved %s on the owner was not applied", op.name)
			}
			if updates, _ := c.callsA.counts(); updates != 0 {
				t.Fatalf("the owner forwarded a direct %s %d time(s)", op.name, updates)
			}
		})
	}
}

// A POSIX lock keeps the write-grant rule when it is forwarded or marked moved:
// a read-only grant may query (GET_LK) but not take a write lock, and the
// lock-cooling probe stays filer-internal.
func TestScopedMovedPosixLockKeepsGrantRules(t *testing.T) {
	c, key := newMovedPeerFilers(t)
	lockKey := movedPosixKeyUnder(t, c, movedGrantDir, c.addrB)
	writer := movedScopedToken(key, []string{movedGrantDir}, nil)
	reader := movedScopedToken(key, nil, []string{movedGrantDir})

	lock := func(client filer_pb.SeaweedFilerClient, moved, probe bool, op filer_pb.PosixLockOp, rng *filer_pb.PosixLockRange) (*filer_pb.PosixLockResponse, error) {
		return client.PosixLock(movedCtx(t), &filer_pb.PosixLockRequest{Key: lockKey, Op: op, Lock: rng, IsMoved: moved, CoolingProbe: probe})
	}

	// Read-only grant: write lock refused through the forwarding filer and as
	// the hop at the owner; the query is forwarded and answered.
	for _, via := range []struct {
		name  string
		addr  pb.ServerAddress
		moved bool
	}{{"through the forwarding filer", c.addrA, false}, {"as the hop at the owner", c.addrB, true}} {
		op, rng := movedLock(filer_pb.PosixLockOp_TRY_LOCK, posixlock.Write, 3)
		if _, err := lock(peerClient(t, c, via.addr, reader), via.moved, false, op, rng); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("read-only write lock %s: %v, want PermissionDenied", via.name, err)
		}
		op, rng = movedLock(filer_pb.PosixLockOp_GET_LK, posixlock.Write, 3)
		if _, err := lock(peerClient(t, c, via.addr, reader), via.moved, false, op, rng); err != nil {
			t.Fatalf("read-only lock query %s: %v", via.name, err)
		}
	}
	if n := posixLockCount(c.fsB, lockKey) + posixLockCount(c.fsA, lockKey); n != 0 {
		t.Fatalf("refused read-only write locks left %d lock(s)", n)
	}

	// Write grant: forwarded and granted in the owner's table only.
	op, rng := movedLock(filer_pb.PosixLockOp_TRY_LOCK, posixlock.Write, 4)
	if resp, err := lock(peerClient(t, c, c.addrA, writer), false, false, op, rng); err != nil || !resp.GetGranted() {
		t.Fatalf("forwarded write lock: resp=%v err=%v, want granted", resp, err)
	}
	if posixLockCount(c.fsB, lockKey) != 1 || posixLockCount(c.fsA, lockKey) != 0 {
		t.Fatalf("forwarded write lock: owner holds %d, forwarder %d, want 1 and 0", posixLockCount(c.fsB, lockKey), posixLockCount(c.fsA, lockKey))
	}

	// Client-set is_moved: refused on the non-owner, a direct lock on the owner.
	op, rng = movedLock(filer_pb.PosixLockOp_TRY_LOCK, posixlock.Write, 5)
	if _, err := lock(peerClientFrom(t, c, c.addrA, writer, notRingMember), true, false, op, rng); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("client-set is_moved lock on the non-owner: %v, want PermissionDenied", err)
	}
	// The same from a ring member's address passes the marker check, but a
	// scoped lock is still decided only in the owner's table, which holds an
	// overlapping lock: the non-owner turns it down unapplied.
	op, rng = movedLock(filer_pb.PosixLockOp_TRY_LOCK, posixlock.Write, 7)
	if _, err := lock(peerClientFrom(t, c, c.addrA, writer, "127.0.0.1"), true, false, op, rng); !filer_pb.IsLockUnsettled(err) {
		t.Fatalf("scoped is_moved lock on the non-owner from a ring member's address: %v, want lock unsettled", err)
	}
	if posixLockCount(c.fsA, lockKey) != 0 || posixLockCount(c.fsB, lockKey) != 1 {
		t.Fatalf("after the turned-down lock: forwarder holds %d, owner %d, want 0 and 1", posixLockCount(c.fsA, lockKey), posixLockCount(c.fsB, lockKey))
	}
	op, rng = movedLock(filer_pb.PosixLockOp_UNLOCK, posixlock.Unlock, 4)
	if _, err := lock(peerClientFrom(t, c, c.addrB, writer, notRingMember), true, false, op, rng); err != nil {
		t.Fatalf("client-set is_moved unlock on the owner: %v", err)
	}
	if n := posixLockCount(c.fsB, lockKey) + posixLockCount(c.fsA, lockKey); n != 0 {
		t.Fatalf("after the refused lock and the owner's unlock %d lock(s) remain, want 0", n)
	}

	// The cooling probe is refused for a scoped caller from anywhere.
	for _, src := range []string{"127.0.0.1", notRingMember} {
		op, rng = movedLock(filer_pb.PosixLockOp_GET_LK, posixlock.Write, 6)
		if _, err := lock(peerClientFrom(t, c, c.addrB, writer, src), true, true, op, rng); status.Code(err) != codes.PermissionDenied {
			t.Fatalf("scoped cooling probe from %s: %v, want PermissionDenied", src, err)
		}
	}
}

// The owner applies the handler's stored-state checks, not only the scope's
// admission, to a moved scoped write.
func TestScopeMovedWritesEnforceWormAtTheOwner(t *testing.T) {
	for _, method := range []string{"CreateEntry", "UpdateEntry", "DeleteEntry"} {
		t.Run(method, func(t *testing.T) {
			fs, scope, store := newScopedWormServer(t)
			path := insertScopedWormEntry(t, store, "held", time.Now())
			var req any
			switch method {
			case "CreateEntry":
				req = &filer_pb.CreateEntryRequest{Directory: aliceWS, SkipCheckParentDirectory: true, Entry: &filer_pb.Entry{Name: "held"}, IsMoved: true}
			case "UpdateEntry":
				req = &filer_pb.UpdateEntryRequest{Directory: aliceWS, Entry: &filer_pb.Entry{Name: "held", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000001}}, IsMoved: true}
			case "DeleteEntry":
				req = &filer_pb.DeleteEntryRequest{Directory: aliceWS, Name: "held", IsMoved: true}
			}
			called := false
			err := scopedWormUnary(t, scope, method, req, func(ctx context.Context, r any) (any, error) {
				called = true
				switch method {
				case "CreateEntry":
					return fs.CreateEntry(ctx, r.(*filer_pb.CreateEntryRequest))
				case "UpdateEntry":
					return fs.UpdateEntry(ctx, r.(*filer_pb.UpdateEntryRequest))
				default:
					return fs.DeleteEntry(ctx, r.(*filer_pb.DeleteEntryRequest))
				}
			})
			if status.Code(err) != codes.PermissionDenied || !called {
				t.Fatalf("moved scoped %s on a WORM entry: err=%v called=%v, want the owner's handler to refuse", method, err, called)
			}
			got, findErr := store.FindEntry(context.Background(), path)
			if findErr != nil || string(got.Content) != "stored" {
				t.Fatalf("moved scoped %s changed the WORM entry: got=%v err=%v", method, got, findErr)
			}
		})
	}
}

func TestScopeMovedUpdateEnforcesRetentionAtTheOwner(t *testing.T) {
	for _, tc := range scopeRetentionCases() {
		if !tc.staleErr {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			path := scopeJoin(aliceWS, tc.initial.GetName())
			store.entries[path] = filer.FromPbEntry(aliceWS, proto.Clone(tc.initial).(*filer_pb.Entry))
			fs, scope := newScopeRetentionServer(t, store)
			req := &filer_pb.UpdateEntryRequest{Directory: aliceWS, Entry: proto.Clone(tc.initial).(*filer_pb.Entry), IsMoved: true}
			called := false
			_, err := scope.unary(scopedRetentionContext(), req, &grpc.UnaryServerInfo{FullMethod: scopeFilerMethodPrefix + "UpdateEntry"},
				func(ctx context.Context, r any) (any, error) {
					called = true
					// Another writer replaces the data between admission and the owner's lock.
					if updateErr := store.UpdateEntry(context.Background(), filer.FromPbEntry(aliceWS, proto.Clone(tc.replacement).(*filer_pb.Entry))); updateErr != nil {
						t.Fatalf("replace stored entry: %v", updateErr)
					}
					return fs.UpdateEntry(ctx, r.(*filer_pb.UpdateEntryRequest))
				})
			if status.Code(err) != codes.PermissionDenied || !called {
				t.Fatalf("moved stale update err=%v called=%v, want the owner's retention recheck to refuse", err, called)
			}
			got, findErr := store.FindEntry(context.Background(), util.FullPath(path))
			if findErr != nil || !retentionEntryDataEqual(got, tc.replacement) {
				t.Fatalf("moved stale update overwrote retained data: got=%v err=%v", got, findErr)
			}
		})
	}
}
