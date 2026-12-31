package weed_server

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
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
	owner.filer.Signature, other.filer.Signature = 41, 42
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
	require.True(t, proto.Equal(lookedUp(t, got), resp.Entry), "the reply has %v, the owner stored %v", resp.Entry, got.ToProtoEntry())
	require.Equal(t, int32(41), resp.LogSignature, "the owner stamped the log position")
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

// newFollowedFilers is newTwoFilers with A following B, so that A knows that B
// runs on its store. configure runs before A starts following.
func newFollowedFilers(t *testing.T, configure ...func(*twoFilers)) *twoFilers {
	c := newTwoFilers(t, func(fs *FilerServer) {
		fs.filer.Signature = 41
		fs.option.Masters = pb.NewServiceDiscoveryFromMap(nil)
	})
	for _, config := range configure {
		config(c)
	}
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(c.addrB), IsAdd: true}, time.Now())
	require.Eventually(t, func() bool { return ma.SharesStore(c.addrB) }, 10*time.Second, 10*time.Millisecond)
	return c
}

// lockedByB reports whether B holds p's cluster lock, which an append takes
// before the path lock. Either filer can keep that lock, and these two hand
// none over when a ring changes: A may still list the one of its own append.
func (c *twoFilers) lockedByB(p util.FullPath) bool {
	for _, fs := range []*FilerServer{c.fsA, c.fsB} {
		if owner, _, err := fs.filer.Dlm.FindLockOwner(string(p)); err == nil && owner == string(c.addrB) {
			return true
		}
	}
	return false
}

// refusedAppendFilers gives A an entry it routes to B, which keeps its own
// store, or shares A's, and gives the entry back to A until its cooling-off
// window closes.
func refusedAppendFilers(t *testing.T, shared bool) (*twoFilers, *filer_pb.AppendToEntryRequest) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	var c *twoFilers
	if shared {
		c = newFollowedFilers(t)
	} else {
		c = newTwoFilers(t)
		separateStores(c)
	}
	setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
	setRing(c.fsB, time.Minute, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
	p := c.keyOwnedBy(t, c.addrB, c.addrA)
	require.NoError(t, c.store.InsertEntry(context.Background(), newFileEntry(string(p), 7)))
	dir, name := p.DirAndName()
	return c, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true, ExpectedInode: 7}
}

// While A's ring still gives the entry to B, A does not apply a refused append
// itself. Its own copy may lack appends made on B's store, and on a store they
// share another filer may be updating the entry.
func TestAppendToEntryRefusedWhileRingsDisagree(t *testing.T) {
	for name, shared := range map[string]bool{"two stores": false, "one store": true} {
		t.Run(name, func(t *testing.T) {
			c, req := refusedAppendFilers(t, shared)

			_, err := c.fsA.AppendToEntry(context.Background(), req)
			require.True(t, filer_pb.IsNotWriteOwner(err), "%v", err)
			got, err := c.store.FindEntry(context.Background(), util.NewFullPath(req.Directory, req.EntryName))
			require.NoError(t, err)
			require.Empty(t, got.GetChunks(), "A appended while its ring gave the entry to B")
		})
	}
}

// Once A's ring gives the entry to A, A applies the append B refused: nothing
// was applied on B.
func TestAppendToEntryAppliedOnceRingGivesItHere(t *testing.T) {
	c, req := refusedAppendFilers(t, false)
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

	unlock, _, _ := c.fsA.lockEntryWrite("test", p)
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

	unlock, _, _ := c.fsA.lockEntryWrite("test", p)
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

// Conditional updates of an entry are made by its write owner, under that
// filer's path lock. An append that comes to another filer on the same store is
// made there as well. Stored from here while the owner is between its read of
// the entry and its write, it would be gone with that write.
func TestAppendToEntryWaitsForTheOwnersUpdateOnASharedStore(t *testing.T) {
	for name, moved := range map[string]bool{"the owner as it was": false, "the owner changed during the append's lock wait": true} {
		t.Run(name, func(t *testing.T) {
			c := newFollowedFilers(t, func(c *twoFilers) {
				c.fsB.filer.Store = filer.NewFilerStoreWrapper(&racingStore{c.store})
			})
			both := []pb.ServerAddress{c.addrA, c.addrB}
			setRing(c.fsA, 0, both)
			setRing(c.fsB, 0, both)
			p := c.keyOwnedBy(t, c.addrB, c.addrB)
			next := c.seed(t, p)
			next.Extended = map[string][]byte{"v": []byte("updated")}
			dir, name := p.DirAndName()
			ctx := context.Background()

			pause := newPausePoint(p, nil)
			updated, appended := make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := c.fsB.UpdateEntry(context.WithValue(ctx, pauseKey{}, pause), &filer_pb.UpdateEntryRequest{
					Directory: dir, Entry: next, ExpectedExtended: map[string][]byte{"v": []byte("seed")}})
				updated <- err
			}()
			<-pause.reached

			unlock := func() {}
			if moved {
				setRing(c.fsA, 0, []pb.ServerAddress{c.addrA})
				unlock, _, _ = c.fsA.lockEntryWrite("test", p)
			}
			go func() {
				_, err := c.fsA.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
					Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true})
				appended <- err
			}()
			if moved {
				require.Eventually(t, func() bool {
					owner, _, err := c.fsA.filer.Dlm.FindLockOwner(string(p))
					return err == nil && owner != ""
				}, 5*time.Second, 5*time.Millisecond, "the append never took the cluster lock")
				c.fsA.filer.Dlm.LockRing.SetSnapshot(both, 2)
				unlock()
			}
			// On B it takes the cluster lock, and then waits for the update.
			require.Eventually(t, func() bool {
				return c.lockedByB(p) || len(appended) > 0
			}, 5*time.Second, 5*time.Millisecond, "the append never reached B")
			select {
			case err := <-appended:
				t.Errorf("the append was made during the owner's update: %v", err)
				appended <- err
			case <-time.After(200 * time.Millisecond):
			}
			close(pause.resume)
			require.NoError(t, <-updated)
			require.NoError(t, <-appended)
			require.Equal(t, "updated", c.stored(t, p))
			got, err := c.store.FindEntry(ctx, p)
			require.NoError(t, err)
			require.Len(t, got.GetChunks(), 1, "the owner's update took the append out")
		})
	}
}

// An owner on this filer's store checks an append's conditions on the same copy
// as this one would: its refusal is the answer, and is not asked for again.
func TestAppendToEntryRefusedAtOnceByAnOwnerOnASharedStore(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 10 * time.Second
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	c := newFollowedFilers(t)
	both := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, both)
	setRing(c.fsB, 0, both)
	p := c.keyOwnedBy(t, c.addrB, c.addrB)
	c.seed(t, p) // inode 7
	dir, name := p.DirAndName()

	start := time.Now()
	_, err := c.fsA.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}, MustExist: true, ExpectedInode: 8})
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
	require.Less(t, time.Since(start), 5*time.Second, "the refused append was sent again")
}

// Peers compare the default store's signature only, so an entry that a
// path-specific store keeps is appended to on the filer that receives it.
func TestAppendToEntryInAPathSpecificStoreStaysHere(t *testing.T) {
	c := newFollowedFilers(t)
	both := []pb.ServerAddress{c.addrA, c.addrB}
	setRing(c.fsA, 0, both)
	setRing(c.fsB, 0, both)
	pathStore := newRenameTestStore()
	c.fsA.filer.Store.(*filer.FilerStoreWrapper).AddPathSpecificStore("/elsewhere/", "elsewhere", pathStore)
	var p util.FullPath
	for i := 0; p == "" && i < 4000; i++ {
		candidate := util.FullPath(fmt.Sprintf("/elsewhere/f-%d", i))
		key := entryRouteKey(candidate)
		if c.fsA.filer.Dlm.LockRing.WriteOwner(key) == c.addrB && c.fsB.filer.Dlm.LockRing.WriteOwner(key) == c.addrB {
			p = candidate
		}
	}
	require.NotEmpty(t, p)
	dir, name := p.DirAndName()
	ctx := context.Background()
	_, err := c.fsA.AppendToEntry(ctx, &filer_pb.AppendToEntryRequest{Directory: dir, EntryName: name,
		Chunks: []*filer_pb.FileChunk{{FileId: "3,02637037d6", Size: 5}}})
	require.NoError(t, err)
	got, err := c.fsA.filer.FindEntry(ctx, p)
	require.NoError(t, err)
	require.Len(t, got.GetChunks(), 1)
	_, err = c.store.FindEntry(ctx, p)
	require.ErrorIs(t, err, filer_pb.ErrNotFound, "the append was made on the owner's default store")
}

// While the filer an append went to refuses it as not its own, the ring can
// give the entry to a third one, and what that one needs differs: a filer on
// this store whose version does not take appends gets none, and before one on
// another store gets it, the conditions are checked on this filer's copy.
func TestAppendToEntryAsksWhatItsNextOwnerNeeds(t *testing.T) {
	appendWhileOwnerChanges := func(c *twoFilers, req *filer_pb.AppendToEntryRequest, next pb.ServerAddress) error {
		notWriteOwnerRetrySlack = 10 * time.Second // refusedAppendFilers puts it back
		time.AfterFunc(50*time.Millisecond, func() {
			c.fsA.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{next}, 2)
		})
		_, err := c.fsA.AppendToEntry(context.Background(), req)
		return err
	}
	t.Run("an older filer on this store", func(t *testing.T) {
		c, req := refusedAppendFilers(t, false)
		next, addr, _ := serveAppendOwner(t)
		c.followOnThisStore(t, addr)

		require.NoError(t, appendWhileOwnerChanges(c, req, addr))
		require.Zero(t, next.appends.Load(), "an older filer got the append")
		got, err := c.store.FindEntry(context.Background(), util.NewFullPath(req.Directory, req.EntryName))
		require.NoError(t, err)
		require.Len(t, got.GetChunks(), 1)
	})
	t.Run("a filer on another store", func(t *testing.T) {
		c, req := refusedAppendFilers(t, true)
		next, addr, _ := serveAppendOwner(t)
		// The file was replaced through this filer. The next owner may not have
		// replayed that yet, and would append to the replaced one.
		p := util.NewFullPath(req.Directory, req.EntryName)
		require.NoError(t, c.store.InsertEntry(context.Background(), newFileEntry(string(p), 8)))

		err := appendWhileOwnerChanges(c, req, addr)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "%v", err)
		require.Zero(t, next.appends.Load(), "the append was sent without the check on this filer's copy")
	})
}

// appendOwner is a filer that takes any append and does not say that it knows
// a resent one. It grants any cluster lock.
type appendOwner struct {
	fakeOwner
	appends atomic.Int32
}

func (o *appendOwner) AppendToEntry(context.Context, *filer_pb.AppendToEntryRequest) (*filer_pb.AppendToEntryResponse, error) {
	o.appends.Add(1)
	return &filer_pb.AppendToEntryResponse{}, nil
}

func (o *appendOwner) DistributedLock(_ context.Context, req *filer_pb.LockRequest) (*filer_pb.LockResponse, error) {
	return &filer_pb.LockResponse{RenewToken: "granted", LockOwner: req.Owner, Generation: 1}, nil
}

func (o *appendOwner) DistributedUnlock(context.Context, *filer_pb.UnlockRequest) (*filer_pb.UnlockResponse, error) {
	return &filer_pb.UnlockResponse{}, nil
}

// serveAppendOwner starts an appendOwner on the store with signature 41.
func serveAppendOwner(t *testing.T) (*appendOwner, pb.ServerAddress, *grpc.Server) {
	t.Helper()
	owner := &appendOwner{fakeOwner: fakeOwner{signature: 41}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, owner)
	go srv.Serve(lis)
	addr := pb.NewServerAddressWithGrpcPort(lis.Addr().String(), lis.Addr().(*net.TCPAddr).Port)
	pb.InvalidateGrpcConnection(addr.ToGrpcAddress())
	t.Cleanup(func() {
		srv.Stop()
		pb.InvalidateGrpcConnection(addr.ToGrpcAddress())
	})
	return owner, addr, srv
}

// followOnThisStore has A follow the filer at addr, which reports A's store.
func (c *twoFilers) followOnThisStore(t *testing.T, addr pb.ServerAddress) {
	t.Helper()
	c.fsA.filer.Signature = 41
	ma := filer.NewMetaAggregator(c.fsA.filer, c.addrA, c.dial)
	c.fsA.filer.MetaAggregator = ma
	t.Cleanup(ma.Shutdown)
	ma.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(addr), IsAdd: true}, time.Now())
	require.Eventually(t, func() bool { return ma.SharesStore(addr) }, 10*time.Second, 10*time.Millisecond)
}

// An append to an entry whose write owner ran on this filer's store is made
// here when that filer has left: the master removes one that crashed from this
// filer's peers at once, while the lock ring names it as a write owner until
// its cooling-off window ends. Sent there it would fail, and a mount gives the
// bytes of such an append up. It is made here, too, when the owner is of a
// version that would place a resent append twice.
func TestAppendToEntryStaysOnTheSharedStore(t *testing.T) {
	t.Run("the owner left", func(t *testing.T) { testAppendToEntryStaysOnTheSharedStore(t, true) })
	t.Run("the owner is older", func(t *testing.T) { testAppendToEntryStaysOnTheSharedStore(t, false) })
}

func testAppendToEntryStaysOnTheSharedStore(t *testing.T, left bool) {
	c := newTwoFilers(t)
	_, owner, srv := serveAppendOwner(t)
	c.followOnThisStore(t, owner)
	if left {
		srv.Stop()
		c.fsA.filer.MetaAggregator.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(owner)}, time.Now())
	}
	setRing(c.fsA, time.Minute, []pb.ServerAddress{c.addrA, owner}, []pb.ServerAddress{c.addrA})
	setRing(c.fsB, 0, []pb.ServerAddress{c.addrB})
	p := c.keyOwnedBy(t, owner, c.addrB)
	c.seed(t, p)
	dir, name := p.DirAndName()
	_, err := c.fsA.AppendToEntry(context.Background(), &filer_pb.AppendToEntryRequest{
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
