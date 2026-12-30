package weed_server

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func lockNameServedBy(t *testing.T, ring *lock_manager.LockRing, primary pb.ServerAddress) string {
	t.Helper()
	for i := 0; i < 4000; i++ {
		name := fmt.Sprintf("s3tables.table.%d.1", i)
		if ring.GetPrimary(name) == primary {
			return name
		}
	}
	t.Fatalf("no lock name served by %s", primary)
	return ""
}

func lockedCreate(p util.FullPath, lockName, token string) *filer_pb.CreateEntryRequest {
	dir, name := p.DirAndName()
	return &filer_pb.CreateEntryRequest{
		Directory:                dir,
		SkipCheckParentDirectory: true,
		LockName:                 lockName,
		LockToken:                token,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS},
		}},
		Entry: &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, FileMode: 0644, Inode: 1},
		},
	}
}

func (c *twoFilers) lock(t *testing.T, fs *FilerServer, name, token string, seconds int64) string {
	t.Helper()
	resp, err := fs.DistributedLock(context.Background(), &filer_pb.LockRequest{Name: name, RenewToken: token, SecondsToLock: seconds, Owner: "writer"})
	if err != nil || resp.Error != "" || resp.RenewToken == "" {
		t.Fatalf("lock %s: resp=%v err=%v", name, resp, err)
	}
	return resp.RenewToken
}

func (c *twoFilers) create(addr pb.ServerAddress, req *filer_pb.CreateEntryRequest) (resp *filer_pb.CreateEntryResponse, err error) {
	err = pb.WithFilerClient(false, 0, addr, c.dial, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		resp, err = client.CreateEntry(ctx, req)
		return err
	})
	return
}

// noteStores gives each filer a metadata aggregator that has seen the other
// filer's store signature, matching its own or not, and that it takes renames
// by their target.
func (c *twoFilers) noteStores(t *testing.T, shared bool) {
	t.Helper()
	for _, pair := range []struct {
		fs   *FilerServer
		self pb.ServerAddress
		peer pb.ServerAddress
	}{{c.fsA, c.addrA, c.addrB}, {c.fsB, c.addrB, c.addrA}} {
		ma := pair.fs.filer.MetaAggregator
		if ma == nil {
			ma = filer.NewMetaAggregator(pair.fs.filer, pair.self, c.dial)
			pair.fs.filer.MetaAggregator = ma
			t.Cleanup(ma.Shutdown)
		}
		ma.NotePeerStoreForTesting(pair.peer, shared, filer_pb.CapabilityRenameByTarget)
	}
}

// aloneAggregator gives fs a metadata aggregator that follows only fs itself,
// as after the master lists no other filer in its group.
func aloneAggregator(t *testing.T, fs *FilerServer) *filer.MetaAggregator {
	t.Helper()
	ma := filer.NewMetaAggregator(fs.filer, fs.option.Host, fs.grpcDialOption)
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(fs.option.Host)
	fs.filer.MetaAggregator = ma
	return ma
}

func (c *twoFilers) exists(p util.FullPath) bool {
	_, err := c.store.FindEntry(context.Background(), p)
	return err == nil
}

func TestCreateEntryUnderLockChecksToken(t *testing.T) {
	c := newTwoFilers(t)
	servers := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, servers)
	setRing(c.fsB, 0, servers)
	c.noteStores(t, true)
	name := lockNameServedBy(t, c.fsA.filer.Dlm.LockRing, c.addrA)
	ctx := context.Background()
	token := c.lock(t, c.fsA, name, "", 60)
	renewed := c.lock(t, c.fsA, name, token, 60)

	for i, presented := range []string{renewed, token} {
		p := util.FullPath(fmt.Sprintf("/held-%d", i))
		resp, err := c.fsA.CreateEntry(ctx, lockedCreate(p, name, presented))
		if err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !c.exists(p) {
			t.Fatalf("token %d of the held acquisition: resp=%v err=%v", i, resp, err)
		}
	}

	resp, err := c.fsA.CreateEntry(ctx, lockedCreate("/held-0", name, renewed))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("a failed condition under a held lock: resp=%v err=%v, want PRECONDITION_FAILED", resp, err)
	}

	refused := map[string]*filer_pb.CreateEntryRequest{
		"unknown lock":        lockedCreate("/unknown-lock", "s3tables.table.none.1", renewed),
		"another acquisition": lockedCreate("/other-token", name, "other-id/secret"),
		"token without lock":  lockedCreate("/no-name", "", renewed),
		"lock without token":  lockedCreate("/no-token", name, ""),
	}
	for what, req := range refused {
		p := util.NewFullPath(req.Directory, req.Entry.Name)
		existed := c.exists(p)
		resp, err := c.fsA.CreateEntry(ctx, req)
		if err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
			t.Fatalf("%s: resp=%v err=%v, want LOCK_NOT_HELD", what, resp, err)
		}
		if !existed && c.exists(p) {
			t.Fatalf("%s: a refused create was stored", what)
		}
	}
	_, err = filer_pb.CreateEntryWithResponse(ctx, directCreateClient{fs: c.fsA}, lockedCreate("/client", name, "other-id/secret"))
	if !errors.Is(err, filer_pb.ErrLockNotHeld) || errors.Is(err, filer_pb.ErrPreconditionFailed) {
		t.Fatalf("client error %v, want ErrLockNotHeld only", err)
	}

	if unlock, err := c.fsA.DistributedUnlock(ctx, &filer_pb.UnlockRequest{Name: name, RenewToken: renewed}); err != nil || unlock.Error != "" {
		t.Fatalf("unlock: %v %v", unlock, err)
	}
	if resp, err := c.fsA.CreateEntry(ctx, lockedCreate("/released", name, renewed)); err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD || c.exists("/released") {
		t.Fatalf("released lock: resp=%v err=%v, want LOCK_NOT_HELD", resp, err)
	}

	short := c.lock(t, c.fsA, name, "", 1)
	time.Sleep(1100 * time.Millisecond)
	if resp, err := c.fsA.CreateEntry(ctx, lockedCreate("/expired", name, short)); err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD || c.exists("/expired") {
		t.Fatalf("expired lock: resp=%v err=%v, want LOCK_NOT_HELD", resp, err)
	}
	c.lock(t, c.fsA, name, "", 60)
	if resp, err := c.fsA.CreateEntry(ctx, lockedCreate("/regranted", name, short)); err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD || c.exists("/regranted") {
		t.Fatalf("lock granted to another holder: resp=%v err=%v, want LOCK_NOT_HELD", resp, err)
	}
}

// A create naming a lock goes to the lock's primary, not the path's write
// owner; the primary answers for the token either way.
func TestCreateEntryUnderLockForwardedToPrimary(t *testing.T) {
	c := newTwoFilers(t)
	servers := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, servers)
	setRing(c.fsB, 0, servers)
	c.noteStores(t, true)
	name := lockNameServedBy(t, c.fsA.filer.Dlm.LockRing, c.addrB)
	token := c.lock(t, c.fsB, name, "", 60)
	ownedByA := c.keyOwnedBy(t, c.addrA, c.addrA)

	resp, err := c.create(c.addrA, lockedCreate(ownedByA, name, token))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !c.exists(ownedByA) {
		t.Fatalf("create through A: resp=%v err=%v, want it applied by B", resp, err)
	}
	if _, found := c.fsA.filer.Dlm.GetLock(name); found {
		t.Fatal("A took a copy of B's lock")
	}
	refused := c.keyOwnedBy(t, c.addrB, c.addrB)
	resp, err = c.create(c.addrA, lockedCreate(refused, name, "other-id/secret"))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD || c.exists(refused) {
		t.Fatalf("stale token through A: resp=%v err=%v, want LOCK_NOT_HELD from B", resp, err)
	}

	// A forward reaching a filer that is not the primary is not forwarded
	// again; the rings disagree, so the sender may retry.
	moved := lockedCreate(refused, name, token)
	moved.IsMoved = true
	resp, err = c.fsA.CreateEntry(ringPeerCtx(), moved)
	if !filer_pb.IsLockUnsettled(err) || c.exists(refused) {
		t.Fatalf("forwarded create on a non-primary: resp=%v err=%v, want a lock-unsettled Unavailable", resp, err)
	}
}

func TestCreateEntryUnderLockPrimaryUnreachable(t *testing.T) {
	fs, store := createRouteServer(t)
	var peer pb.ServerAddress
	for _, member := range fs.filer.Dlm.LockRing.GetSnapshot() {
		if member != fs.option.Host {
			peer = member
		}
	}
	name := lockNameServedBy(t, fs.filer.Dlm.LockRing, peer)
	aloneAggregator(t, fs).NotePeerStoreForTesting(peer, true)
	p := util.FullPath("/test/unreachable")
	resp, err := fs.CreateEntry(context.Background(), lockedCreate(p, name, "id/secret"))
	if err == nil {
		t.Fatalf("a create naming a lock whose primary is unreachable answered %v, want the transport error", resp)
	}
	if _, found := store.entries[string(p)]; found {
		t.Fatal("the create reached the local store")
	}
}

// A ring change moves the lock to B. A, which still holds the lease, hands
// it over before forwarding the create, and B applies it.
func TestCreateEntryUnderLockMovedByRingChange(t *testing.T) {
	c := newTwoFilers(t, func(fs *FilerServer) {
		fs.SetupDlmReplication()
		t.Cleanup(func() { fs.dlmHandoffCancel() })
	})
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrA})
	both := []pb.ServerAddress{c.addrA, c.addrB}
	next := lock_manager.NewLockRing(0)
	next.SetSnapshot(both, 1)
	name := lockNameServedBy(t, next, c.addrB)
	token := c.lock(t, c.fsA, name, "", 60)

	setRing(c.fsA, 0, both)
	setRing(c.fsB, 0, both)
	c.noteStores(t, true)
	p := util.FullPath("/moved")
	resp, err := c.create(c.addrA, lockedCreate(p, name, token))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !c.exists(p) {
		t.Fatalf("create after the lock moved: resp=%v err=%v", resp, err)
	}
	if lock, found := c.fsB.filer.Dlm.GetLock(name); !found || lock.IsBackup {
		t.Fatalf("B does not serve the moved lock: %+v found=%v", lock, found)
	}
	renewed := c.lock(t, c.fsB, name, token, 60)
	p = "/moved-renewed"
	if resp, err := c.create(c.addrB, lockedCreate(p, name, renewed)); err != nil || resp.ErrorCode != filer_pb.FilerError_OK || !c.exists(p) {
		t.Fatalf("create at B with the renewed token: resp=%v err=%v", resp, err)
	}
}

// A lock-named write compares against the applying filer's store, so it is
// applied only while every lock ring peer is known to share that store.
func TestCreateEntryUnderLockNeedsSharedStore(t *testing.T) {
	c := newTwoFilers(t)
	servers := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, servers)
	setRing(c.fsB, 0, servers)
	name := lockNameServedBy(t, c.fsA.filer.Dlm.LockRing, c.addrA)
	token := c.lock(t, c.fsA, name, "", 60)
	ctx := context.Background()
	expect := func(what string, p util.FullPath, want filer_pb.FilerError) {
		t.Helper()
		resp, err := c.fsA.CreateEntry(ctx, lockedCreate(p, name, token))
		if err != nil || resp.ErrorCode != want {
			t.Fatalf("%s: resp=%v err=%v, want %v", what, resp, err, want)
		}
		if stored := c.exists(p); stored != (want == filer_pb.FilerError_OK) {
			t.Fatalf("%s: stored=%v", what, stored)
		}
	}

	expect("no aggregator", "/no-aggregator", filer_pb.FilerError_STORE_NOT_SHARED)
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.TrackPeerForTesting(c.addrB)
	expect("peer not connected yet", "/not-connected", filer_pb.FilerError_STORE_NOT_SHARED)
	ma.NotePeerStoreForTesting(c.addrB, false)
	expect("peer on another store", "/other-store", filer_pb.FilerError_STORE_NOT_SHARED)
	if _, err := filer_pb.CreateEntryWithResponse(ctx, directCreateClient{fs: c.fsA}, lockedCreate("/client", name, token)); !errors.Is(err, filer_pb.ErrStoreNotShared) || errors.Is(err, filer_pb.ErrLockNotHeld) {
		t.Fatalf("client error %v, want ErrStoreNotShared only", err)
	}
	ma.NotePeerStoreForTesting(c.addrB, true)
	expect("peer on this store", "/shared", filer_pb.FilerError_OK)

	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
	c.fsA.filer.MetaAggregator = nil
	expect("single filer without a filer list", "/single-unlisted", filer_pb.FilerError_STORE_NOT_SHARED)
	aloneAggregator(t, c.fsA)
	expect("single filer", "/single", filer_pb.FilerError_OK)

	// Peers compare the default store's signature only.
	pathStore := newRenameTestStore()
	c.fsA.filer.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/elsewhere/", "elsewhere", pathStore)
	resp, err := c.fsA.CreateEntry(ctx, lockedCreate("/elsewhere/x", name, token))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_STORE_NOT_SHARED {
		t.Fatalf("path-specific store: resp=%v err=%v", resp, err)
	}
	if _, err := pathStore.FindEntry(ctx, "/elsewhere/x"); err == nil {
		t.Fatal("path-specific store: a refused create was stored")
	}
	expect("default store beside a path-specific one", "/beside", filer_pb.FilerError_OK)

	// A ring that has dropped a peer the aggregator still follows is not a
	// single filer.
	followed := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = followed
	t.Cleanup(followed.Shutdown)
	followed.TrackPeerForTesting(c.addrA)
	followed.TrackPeerForTesting(c.addrB)
	followed.NotePeerStoreForTesting(c.addrA, true)
	expect("followed peer outside the ring", "/followed", filer_pb.FilerError_STORE_NOT_SHARED)
	followed.NotePeerStoreForTesting(c.addrB, true)
	expect("followed peer on this store", "/followed-shared", filer_pb.FilerError_OK)
}

// A filer applies a lock-named write only once the master has sent it a lock
// ring and the members of its filer group, and every member is known to
// share its store: before then, or with a member not yet confirmed, it may
// not be alone.
func TestCreateEntryUnderLockNeedsMasterMembership(t *testing.T) {
	c := newTwoFilers(t)
	fs := c.fsA
	fs.filer.Dlm.LockRing = lock_manager.NewLockRing(0)
	fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA}, 0)
	both := lock_manager.NewLockRing(0)
	both.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 1)
	name := lockNameServedBy(t, both, c.addrA)
	token := c.lock(t, fs, name, "", 60)
	ma := aloneAggregator(t, fs)
	expect := func(what string, p util.FullPath, want filer_pb.FilerError) {
		t.Helper()
		resp, err := fs.CreateEntry(context.Background(), lockedCreate(p, name, token))
		if err != nil || resp.ErrorCode != want {
			t.Fatalf("%s: resp=%v err=%v, want %v", what, resp, err, want)
		}
		if stored := c.exists(p); stored != (want == filer_pb.FilerError_OK) {
			t.Fatalf("%s: stored=%v", what, stored)
		}
	}

	expect("self-seeded ring", "/seeded", filer_pb.FilerError_STORE_NOT_SHARED)
	fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA}, 1)
	expect("master reports this filer alone", "/alone", filer_pb.FilerError_OK)
	ma.TrackPeerForTesting(c.addrB)
	expect("master lists a filer not yet confirmed", "/listed", filer_pb.FilerError_STORE_NOT_SHARED)
	fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 2)
	expect("and puts it in the ring", "/ringed", filer_pb.FilerError_STORE_NOT_SHARED)
	ma.NotePeerStoreForTesting(c.addrB, true)
	expect("once it is confirmed on this store", "/confirmed", filer_pb.FilerError_OK)
	fs.filer.Dlm.LockRing.Reset()
	expect("after a master change, before the new master's ring", "/reset", filer_pb.FilerError_STORE_NOT_SHARED)
}

// The ring-change callback waits for each moved key's lock gate, which a
// lock-named write holds while it checks the ring's members; that check must
// not wait for the callback.
func TestCheckLockPeersShareStoreDuringRingChange(t *testing.T) {
	c := newTwoFilers(t)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
	c.noteStores(t, true)
	ring := c.fsA.filer.Dlm.LockRing
	checked := make(chan error, 1)
	ring.SetTakeSnapshotCallback(func([]pb.ServerAddress) {
		go func() { checked <- c.fsA.checkLockPeersShareStore() }()
		select {
		case err := <-checked:
			if err != nil {
				t.Errorf("check during a ring change: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("checkLockPeersShareStore waited for the ring change in progress")
		}
	})
	ring.SetSnapshot([]pb.ServerAddress{c.addrA}, 2)
}

// The callback of a ring update waits for each held lock's gate. A lock-named
// write holding that gate must not then wait for the ring update.
func TestCreateEntryUnderLockDuringRingUpdates(t *testing.T) {
	c := newTwoFilers(t)
	fs := c.fsA
	ring := fs.filer.Dlm.LockRing
	ring.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 1)
	name := lockNameServedBy(t, ring, c.addrA)
	ring.SetSnapshot([]pb.ServerAddress{c.addrA}, 2)
	if ring.GetPrimary(name) != c.addrA {
		t.Fatalf("lock %s moved", name)
	}
	token := c.lock(t, fs, name, "", 60)
	aloneAggregator(t, fs).NotePeerStoreForTesting(c.addrB, true)
	ring.SetTakeSnapshotCallback(func([]pb.ServerAddress) {
		_ = fs.filer.Dlm.TransferLockToOwner(name)
	})

	stop := make(chan struct{})
	updated := make(chan struct{})
	go func() {
		defer close(updated)
		for v := int64(3); ; v++ {
			select {
			case <-stop:
				return
			default:
			}
			members := []pb.ServerAddress{c.addrA}
			if v%2 == 0 {
				members = append(members, c.addrB)
			}
			ring.SetSnapshot(members, v)
		}
	}()
	written := make(chan error, 1)
	go func() {
		for i := 0; i < 300; i++ {
			resp, err := fs.CreateEntry(context.Background(), lockedCreate(util.FullPath(fmt.Sprintf("/during-%d", i)), name, token))
			if err == nil && resp.ErrorCode != filer_pb.FilerError_OK {
				err = errors.New(resp.Error)
			}
			if err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()
	select {
	case err := <-written:
		close(stop)
		<-updated
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("lock-named writes stopped while the ring was updated")
	}
}

// A lease whose move to the new primary has not completed is not a refusal
// of the token: the write fails with a retryable status.
func TestCreateEntryUnderLockDuringHandoff(t *testing.T) {
	fs, store := createRouteServer(t)
	members := fs.filer.Dlm.LockRing.GetSnapshot()
	var peer pb.ServerAddress
	for _, member := range members {
		if member != fs.option.Host {
			peer = member
		}
	}
	name := lockNameServedBy(t, fs.filer.Dlm.LockRing, fs.option.Host)
	locked, err := fs.DistributedLock(context.Background(), &filer_pb.LockRequest{Name: name, SecondsToLock: 60, Owner: "writer"})
	if err != nil || locked.Error != "" {
		t.Fatalf("lock: %v %v", locked, err)
	}
	fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{peer}, 2)
	aloneAggregator(t, fs).NotePeerStoreForTesting(peer, true)

	p := util.FullPath("/test/handoff")
	resp, err := fs.CreateEntry(context.Background(), lockedCreate(p, name, locked.RenewToken))
	if !filer_pb.IsLockUnsettled(err) {
		t.Fatalf("create during a handoff: resp=%v err=%v, want a lock-unsettled Unavailable", resp, err)
	}
	if _, found := store.entries[string(p)]; found {
		t.Fatal("the create reached the local store")
	}

	fs.filer.Dlm.LockRing.SetSnapshot(nil, 3)
	resp, err = fs.CreateEntry(context.Background(), lockedCreate(p, name, locked.RenewToken))
	if !filer_pb.IsLockUnsettled(err) {
		t.Fatalf("create with an empty ring: resp=%v err=%v, want a lock-unsettled Unavailable", resp, err)
	}
	if _, found := store.entries[string(p)]; found {
		t.Fatal("the create reached the local store")
	}
}

func TestCreateEntryUnderLockInAnOwnedBucket(t *testing.T) {
	c := newTwoFilers(t, func(*FilerServer) {})
	both := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, both)
	setRing(c.fsB, 0, both)
	c.noteStores(t, true)
	next := lock_manager.NewLockRing(0)
	next.SetSnapshot(both, 1)
	name := lockNameServedBy(t, next, c.addrB)
	token := c.lock(t, c.fsB, name, "", 60)
	c.fsA.filer.DirBucketsPath = "/buckets"
	c.fsA.bucketShards.leaseEnd = time.Now().Add(time.Minute)
	c.fsA.bucketShards.shards = map[string]*master_pb.BucketShard{"b": {Bucket: "b", Version: 1, Owner: string(c.addrA)}}
	resp, err := c.fsA.CreateEntry(context.Background(), lockedCreate("/buckets/b/f", name, token))
	if err != nil || resp.ErrorCode != filer_pb.FilerError_STORE_NOT_SHARED {
		t.Fatalf("lock of another filer: resp=%v err=%v", resp, err)
	}
}

// A filer hands its locks to a filer that joined one by one, each with a call that can take
// seconds. Writes to it go on meanwhile, also those that one filer must arbitrate.
func TestWritesDuringSlowLockHandoff(t *testing.T) {
	c := newTwoFilers(t)
	fs := c.fsA
	setRing(fs, time.Minute, []pb.ServerAddress{c.addrA})
	next := lock_manager.NewHashRing(lock_manager.DefaultVnodeCount)
	next.SetServers([]pb.ServerAddress{c.addrA, c.addrB})
	key := ""
	for i := 0; next.GetPrimary(key) != c.addrB; i++ {
		key = fmt.Sprintf("lock-%d", i)
	}
	c.lock(t, fs, key, "", 60)

	create := func(name string, exclusive bool) func() error {
		return func() error {
			resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/", OExcl: exclusive,
				Entry: &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileMode: 0644}}})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		}
	}
	for _, name := range []string{"updated", "transacted", "deleted"} {
		c.seed(t, util.FullPath("/"+name))
	}

	started, release, installed := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fs.filer.Dlm.TransferFn = func(pb.ServerAddress, *lock_manager.Lock) error {
		close(started)
		<-release
		return nil
	}
	ring := fs.filer.Dlm.LockRing
	ring.SetTakeSnapshotCallback(fs.OnDlmChangeSnapshot)
	go func() {
		defer close(installed)
		ring.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 2)
	}()
	<-started
	defer func() {
		close(release)
		<-installed
	}()

	for name, write := range map[string]func() error{
		"plain create":     create("created", false),
		"exclusive create": create("created-once", true),
		"conditional update": func() error {
			_, err := fs.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: "/",
				Entry:            &filer_pb.Entry{Name: "updated", Attributes: &filer_pb.FuseAttributes{FileMode: 0644}},
				ExpectedExtended: map[string][]byte{"v": []byte("seed")}})
			return err
		},
		"object transaction": func() error {
			resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{LockKey: "/transacted", RouteKey: "/transacted",
				Mutations: []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: "/", Name: "transacted"}}})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		},
		"delete": func() error {
			resp, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/", Name: "deleted"})
			if err == nil && resp.Error != "" {
				err = errors.New(resp.Error)
			}
			return err
		},
	} {
		written := make(chan error, 1)
		go func() { written <- write() }()
		select {
		case err := <-written:
			if err != nil {
				t.Errorf("%s: %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("%s waited for the lock handoff", name)
		}
	}
}
