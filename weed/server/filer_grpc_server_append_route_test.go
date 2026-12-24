package weed_server

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// newOwnStoreFilers starts two gRPC-serving filers, each on its own store,
// with the same two-member ring.
func newOwnStoreFilers(t *testing.T) (owner, other *FilerServer, ownerStore, otherStore *renameTestStore) {
	t.Helper()
	newServer := func() (*FilerServer, *renameTestStore, net.Listener) {
		store := newRenameTestStore()
		store.entries["/"] = newDirectoryEntry("/", 1)
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		return &FilerServer{
			filer:          newRenameTestFiler(t, store),
			option:         &FilerOption{},
			entryLockTable: util.NewLockTable[util.FullPath](),
			grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		}, store, lis
	}
	owner, ownerStore, ownerLis := newServer()
	other, otherStore, otherLis := newServer()
	addr := func(lis net.Listener) pb.ServerAddress {
		return pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	}
	ring := []pb.ServerAddress{addr(ownerLis), addr(otherLis)}
	for _, s := range []struct {
		fs  *FilerServer
		lis net.Listener
	}{{owner, ownerLis}, {other, otherLis}} {
		withRing(s.fs, addr(s.lis), ring...)
		srv := grpc.NewServer()
		filer_pb.RegisterSeaweedFilerServer(srv, s.fs)
		go srv.Serve(s.lis)
		t.Cleanup(srv.Stop)
		pb.InvalidateGrpcConnection(addr(s.lis).ToGrpcAddress())
	}
	return owner, other, ownerStore, otherStore
}

// An append on a filer that keeps its own store is decided by the entry's
// write owner: this filer may not have replayed an append the owner made yet,
// and extending its own copy would drop that append when written back.
func TestAppendToEntryOnNonOwnerAppendsThroughOwner(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	attr := filer.Attr{Mtime: time.Unix(1, 0), Crtime: time.Unix(1, 0), Mode: 0644}
	require.NoError(t, ownerStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}}}))
	require.NoError(t, otherStore.InsertEntry(ctx, &filer.Entry{FullPath: p, Attr: attr}))

	resp, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist: true,
	})
	require.NoError(t, err)
	require.True(t, resp.ConditionsChecked)
	require.NotZero(t, resp.LogTsNs)

	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 2)
	require.Equal(t, "3,02637037d6", got.GetChunks()[1].GetFileIdString())
	require.Equal(t, int64(10), got.GetChunks()[1].Offset)
	stale, err := otherStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, stale.GetChunks(), "the non-owner wrote the append to its own store")
}

// A refused condition on the owner reaches the caller with its code, not as
// an unknown outcome.
func TestAppendToEntryOnNonOwnerKeepsOwnerRefusal(t *testing.T) {
	owner, other, _, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	require.NoError(t, otherStore.InsertEntry(context.Background(), &filer.Entry{FullPath: p, Attr: filer.Attr{Mode: 0644}}))

	_, err := other.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist: true,
	})
	require.Equal(t, codes.NotFound, status.Code(err), "%v", err)
	require.Empty(t, otherStore.entries[string(p)].GetChunks())
}

// A plain create applies on the filer that takes it: an append right after it
// is refused by an owner that has not replayed the create yet, and goes
// through once the owner has.
func TestAppendToEntryOnNonOwnerWaitsForOwnerToReplayCreate(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	created := &filer.Entry{FullPath: p, Attr: filer.Attr{Mode: 0644, Inode: 7}}
	require.NoError(t, otherStore.InsertEntry(ctx, created))
	replay := time.AfterFunc(200*time.Millisecond, func() { _ = ownerStore.InsertEntry(ctx, created) })
	defer replay.Stop()

	_, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{
		Directory:     dir,
		EntryName:     name,
		Chunks:        []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist:     true,
		ExpectedInode: 7,
	})
	require.NoError(t, err)
	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 1)
	require.Equal(t, "3,02637037d6", got.GetChunks()[0].GetFileIdString())
}

// A file retained on this filer is refused here, even when the owner on
// another store has not replayed it yet and would create it on a miss.
func TestAppendToEntryOnNonOwnerChecksItsWorm(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	require.NoError(t, other.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: dir, Worm: proto.Bool(true),
	}))
	require.NoError(t, otherStore.InsertEntry(context.Background(), &filer.Entry{FullPath: p,
		Attr: filer.Attr{Mode: 0644}, WORMEnforcedAtTsNs: time.Now().UnixNano()}))

	_, err := other.AppendToEntry(withScopeKeepOnly(context.Background()), &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
	})
	require.Equal(t, codes.PermissionDenied, status.Code(err), "%v", err)
	_, err = ownerStore.FindEntry(context.Background(), p)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}

// A replacement acknowledged on the receiving filer refuses an append to the
// file it replaced, even before the owner has replayed it.
func TestAppendToEntryOnNonOwnerChecksItsOwnCopy(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	require.NoError(t, ownerStore.InsertEntry(ctx, newFileEntry(string(p), 7)))
	require.NoError(t, otherStore.InsertEntry(ctx, newFileEntry(string(p), 8)))

	_, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{
		Directory:     dir,
		EntryName:     name,
		Chunks:        []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist:     true,
		ExpectedInode: 7,
	})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, got.GetChunks(), "the owner appended to the file the other filer replaced")
}

// A receiving filer that cannot read its copy cannot check the conditions on
// it: the append is not sent on to the owner.
func TestAppendToEntryOnNonOwnerStopsWhenItsLookupFails(t *testing.T) {
	owner, other, ownerStore, otherStore := newOwnStoreFilers(t)
	p := util.FullPath(ownerPath(t, owner, other))
	dir, name := p.DirAndName()
	ctx := context.Background()
	require.NoError(t, ownerStore.InsertEntry(ctx, newFileEntry(string(p), 7)))
	otherStore.findErr = status.Error(codes.NotFound, "store connection lost")

	_, err := other.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{
		Directory:     dir,
		EntryName:     name,
		Chunks:        []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist:     true,
		ExpectedInode: 7,
	})
	require.Equal(t, codes.Aborted, status.Code(err), "%v", err)
	got, err := ownerStore.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, got.GetChunks(), "the owner appended without the receiving filer's check")
}

// refusedAppendFilers gives A an entry it routes to B, which keeps its own
// store and gives the entry back to A until its cooling-off window closes.
func refusedAppendFilers(t *testing.T) (*twoFilers, *filer_pb.AppendToEntryRequest) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	c := newTwoFilers(t)
	separateStores(c)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
	setRing(c.fsB, time.Minute, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrB, c.addrA)
	require.NoError(t, c.store.InsertEntry(context.Background(), newFileEntry(string(p), 7)))
	dir, name := p.DirAndName()
	return c, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true, ExpectedInode: 7}
}

// While A's ring still gives the entry to a filer on another store, A does
// not apply a refused append to its own copy, which may lack appends made
// there.
func TestAppendToEntryRefusedWhileRingsDisagree(t *testing.T) {
	c, req := refusedAppendFilers(t)

	_, err := c.fsA.AppendToEntry(context.Background(), req)
	require.True(t, filer_pb.IsNotWriteOwner(err), "%v", err)
	got, err := c.store.FindEntry(context.Background(), util.NewFullPath(req.Directory, req.EntryName))
	require.NoError(t, err)
	require.Empty(t, got.GetChunks(), "A appended to its own copy while its ring gave the entry to B")
}

// Once A's ring gives the entry to A, A applies the append B refused: nothing
// was applied on B.
func TestAppendToEntryAppliedOnceRingGivesItHere(t *testing.T) {
	c, req := refusedAppendFilers(t)
	time.AfterFunc(50*time.Millisecond, func() {
		c.fsA.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA}, 2)
	})

	resp, err := c.fsA.AppendToEntry(context.Background(), req)
	require.NoError(t, err)
	require.True(t, resp.ConditionsChecked)
	got, err := c.store.FindEntry(context.Background(), util.NewFullPath(req.Directory, req.EntryName))
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 1)
}

// An append that waited for its locks while the ring moved the entry to a
// filer on another store is applied there, not to this filer's copy, which may
// lack appends the new owner made in the meantime.
func TestAppendToEntryFollowsOwnerThatMovedDuringLockWait(t *testing.T) {
	c := newTwoFilers(t)
	storeB := separateStores(c)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrA, c.addrB)
	ctx := context.Background()
	require.NoError(t, c.store.InsertEntry(ctx, newFileEntry(string(p), 7)))
	require.NoError(t, storeB.InsertEntry(ctx, newFileEntry(string(p), 7)))
	dir, name := p.DirAndName()

	unlock, _ := c.fsA.lockEntryWrite("test", p)
	done := make(chan error, 1)
	go func() {
		_, err := c.fsA.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
			Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true})
		done <- err
	}()
	require.Eventually(t, func() bool {
		owner, _, err := c.fsA.filer.Dlm.FindLockOwner(string(p))
		return err == nil && owner != ""
	}, 5*time.Second, 5*time.Millisecond, "the append never took the cluster lock")
	c.fsA.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 2)
	unlock()

	require.NoError(t, <-done)
	stale, err := c.store.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, stale.GetChunks(), "A appended to its own copy after the entry moved to B")
	got, err := storeB.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 1)
}

// An append that finds after its lock wait that the entry moved to a filer on
// another store still answers to a replacement this filer acknowledged, which
// the new owner may not have replayed yet.
func TestAppendToEntryMovedDuringLockWaitChecksThisCopy(t *testing.T) {
	c := newTwoFilers(t)
	storeB := separateStores(c)
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrA, c.addrB)
	ctx := context.Background()
	require.NoError(t, c.store.InsertEntry(ctx, newFileEntry(string(p), 8)))
	require.NoError(t, storeB.InsertEntry(ctx, newFileEntry(string(p), 7)))
	dir, name := p.DirAndName()

	unlock, _ := c.fsA.lockEntryWrite("test", p)
	done := make(chan error, 1)
	go func() {
		_, err := c.fsA.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
			Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true, ExpectedInode: 7})
		done <- err
	}()
	require.Eventually(t, func() bool {
		owner, _, err := c.fsA.filer.Dlm.FindLockOwner(string(p))
		return err == nil && owner != ""
	}, 5*time.Second, 5*time.Millisecond, "the append never took the cluster lock")
	c.fsA.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{c.addrA, c.addrB}, 2)
	unlock()

	err := <-done
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	got, err := storeB.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Empty(t, got.GetChunks(), "B appended to the file A replaced")
}

// The master removes a filer that crashed from this filer's peers at once,
// while the lock ring names it as a write owner until its cooling-off window
// ends. An append in between is made here when that filer ran on this filer's
// store. Sent there it would fail, and a mount gives the bytes of such an
// append up.
func TestAppendToEntryWhoseOwnerLeftStaysOnTheSharedStore(t *testing.T) {
	c := newTwoFilers(t)
	c.fsA.filer.Signature = 41
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, &fakeOwner{signature: c.fsA.filer.Signature})
	go srv.Serve(lis)
	gone := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	t.Cleanup(func() {
		srv.Stop()
		pb.InvalidateGrpcConnection(gone.ToGrpcAddress())
	})
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(gone), IsAdd: true}, time.Now())
	require.Eventually(t, func() bool { return ma.SharesStore(gone) }, 10*time.Second, 10*time.Millisecond)

	srv.Stop()
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(gone)}, time.Now())
	setRing(c.fsA, time.Minute, []pb.ServerAddress{c.addrA, gone}, []pb.ServerAddress{c.addrA})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrB})
	p := c.keyOwnedBy(t, gone, c.addrB)
	c.seed(t, p)
	dir, name := p.DirAndName()
	_, err = c.fsA.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
		Directory: dir,
		EntryName: name,
		Chunks:    []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}},
		MustExist: true,
	})
	require.NoError(t, err)
	got, err := c.store.FindEntry(context.Background(), p)
	require.NoError(t, err)
	chunks := got.GetChunks()
	require.NotEmpty(t, chunks)
	require.Equal(t, "3,02637037d6", chunks[len(chunks)-1].GetFileIdString())
}
