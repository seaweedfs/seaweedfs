package weed_server

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Renames that must not replace their target (fail_if_target_exists, the
// mount's RENAME_NOREPLACE) reach two filers on one store. Of those onto one
// name one is made; the others are refused and keep their sources.

// noReplaceRename is one of the two rename RPCs, asked not to replace when
// noReplace.
type noReplaceRename struct {
	name   string
	rename func(server *FilerServer, from, to util.FullPath, moved, noReplace bool) error
}

var noReplaceRenames = []noReplaceRename{
	{"stream", func(server *FilerServer, from, to util.FullPath, moved, noReplace bool) error {
		oldDir, oldName := from.DirAndName()
		newDir, newName := to.DirAndName()
		return server.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
			OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: noReplace, IsMoved: moved,
		}, &renameTestStream{})
	}},
	{"atomic", func(server *FilerServer, from, to util.FullPath, moved, noReplace bool) error {
		oldDir, oldName := from.DirAndName()
		newDir, newName := to.DirAndName()
		_, err := server.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: noReplace, IsMoved: moved,
		})
		return err
	}},
}

// networkLookup is what a lookup takes in the test stores, as one over the
// network takes time: it is what lets two filers' checks pass each other.
const networkLookup = 100 * time.Microsecond

// twoFilersSharing is two filers in one write ring that have seen each other
// run on one store: store, or the harness's own when store is nil.
func twoFilersSharing(t *testing.T, store filer.FilerStore) (*twoFilers, filer.FilerStore) {
	t.Helper()
	c := newTwoFilers(t)
	if store == nil {
		store = c.store
	} else {
		c.fsA.filer.Store = filer.NewFilerStoreWrapper(store)
		c.fsB.filer.Store = filer.NewFilerStoreWrapper(store)
	}
	sharedWriteRing(c)
	c.noteStores(t, true)
	return c, store
}

// raceOntoOneName runs the racers at one moment and returns the one that won.
// Every other one must have been refused for the name being taken, in the
// words a mount turns into EEXIST.
func raceOntoOneName(t *testing.T, target util.FullPath, racers []func() error) (winner int) {
	t.Helper()
	errs := make([]error, len(racers))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, racer := range racers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs[i] = racer()
		}()
	}
	close(start)
	wg.Wait()

	var won []int
	for i, err := range errs {
		switch {
		case err == nil:
			won = append(won, i)
		case !strings.Contains(err.Error(), string(target)+": "+filer_pb.ErrEntryAlreadyExists.Error()):
			t.Errorf("racer %d onto %s: %v, want it made or refused as already existing", i, target, err)
		}
	}
	if len(won) != 1 {
		t.Fatalf("racers %v all took %s, want exactly one", won, target)
	}
	return won[0]
}

// checkNoReplaceRenamesLetOneThrough races, round after round, renames of
// different files onto one new name through both filers, with exclusive
// creates of that name when asked, and checks what the store holds after.
func checkNoReplaceRenamesLetOneThrough(t *testing.T, c *twoFilers, store filer.FilerStore, rounds int, rpc noReplaceRename, withCreates bool) {
	t.Helper()
	const renames = 6
	const createdInode = 9000
	ctx := context.Background()
	servers := []*FilerServer{c.fsA, c.fsB}
	base := util.FullPath("/noreplace-" + rpc.name)
	if err := store.InsertEntry(ctx, newDirectoryEntry(string(base), 2)); err != nil {
		t.Fatalf("seed %s: %v", base, err)
	}
	for round := 0; round < rounds; round++ {
		dir := base.Child(fmt.Sprintf("round%d", round))
		if err := store.InsertEntry(ctx, newDirectoryEntry(string(dir), 3)); err != nil {
			t.Fatalf("seed %s: %v", dir, err)
		}
		target := dir.Child("t")
		var sources []util.FullPath
		var racers []func() error
		for i := 0; i < renames; i++ {
			source := dir.Child(fmt.Sprintf("src%d", i))
			if err := store.InsertEntry(ctx, newFileEntry(string(source), uint64(1000+i))); err != nil {
				t.Fatalf("seed %s: %v", source, err)
			}
			sources = append(sources, source)
			server := servers[i%len(servers)]
			racers = append(racers, func() error { return rpc.rename(server, source, target, false, true) })
		}
		if withCreates {
			// A create reaches its write in fewer lookups than a rename reaches
			// its check. It is held back, longer from round to round, so that
			// some creates land between a rename's check and its move.
			hold := time.Duration(round%8) * networkLookup
			for _, server := range servers {
				racers = append(racers, func() error {
					time.Sleep(hold)
					resp, err := server.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: string(dir), OExcl: true, Entry: &filer_pb.Entry{
						Name: "t", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000000, FileMode: 0644, Inode: createdInode},
					}})
					switch {
					case err != nil:
						return err
					case resp.ErrorCode == filer_pb.FilerError_ENTRY_ALREADY_EXISTS:
						return fmt.Errorf("%s: %w", target, filer_pb.ErrEntryAlreadyExists)
					case resp.Error != "":
						return errors.New(resp.Error)
					}
					return nil
				})
			}
		}

		winner := raceOntoOneName(t, target, racers)

		wantInode := uint64(createdInode)
		if winner < renames {
			wantInode = uint64(1000 + winner)
		}
		if got, err := store.FindEntry(ctx, target); err != nil || got.Attr.Inode != wantInode {
			t.Fatalf("round %d: %s holds %v (%v), want racer %d's file, inode %d", round, target, got, err, winner, wantInode)
		}
		for i, source := range sources {
			got, err := store.FindEntry(ctx, source)
			if i == winner {
				if !errors.Is(err, filer_pb.ErrNotFound) {
					t.Fatalf("round %d: the renamed %s is still there: %v, %v", round, source, got, err)
				}
				continue
			}
			if err != nil || got.Attr.Inode != uint64(1000+i) {
				t.Fatalf("round %d: racer %d was refused and its %s is lost: %v, %v", round, i, source, got, err)
			}
		}
	}
	checkNoStampInFlight(t, servers...)
}

// On a store that refuses a commit over a key another writer committed
// meanwhile, the store decides: each filer renames what it receives, both
// transactions write the target, and the one refused runs again and finds it.
func TestNoReplaceRenamesThroughTwoFilersOnConflictRefusingStore(t *testing.T) {
	for _, rpc := range noReplaceRenames {
		for _, withCreates := range []bool{false, true} {
			name := rpc.name
			if withCreates {
				name += " against exclusive creates"
			}
			t.Run(name, func(t *testing.T) {
				store := newVersionedTxnStore()
				store.findDelay = networkLookup
				c, _ := twoFilersSharing(t, store)

				checkNoReplaceRenamesLetOneThrough(t, c, store, 20, rpc, withCreates)

				if store.conflicts.Load() == 0 {
					t.Fatal("no commit was refused in 20 rounds: the two filers' renames never overlapped")
				}
			})
		}
	}
}

// On a shared store that takes every commit, as the Redis stores do, nothing
// in the store decides between two filers: the renames have to meet on one.
func TestNoReplaceRenamesThroughTwoFilersOnSharedStore(t *testing.T) {
	for _, rpc := range noReplaceRenames {
		for _, withCreates := range []bool{false, true} {
			name := rpc.name
			if withCreates {
				name += " against exclusive creates"
			}
			t.Run(name, func(t *testing.T) {
				c, store := twoFilersSharing(t, nil)
				c.store.findDelay = networkLookup

				checkNoReplaceRenamesLetOneThrough(t, c, store, 20, rpc, withCreates)
			})
		}
	}
}

// pathOwnedBy returns a path under dir whose write owner, in both rings, is
// owner.
func (c *twoFilers) pathOwnedBy(t *testing.T, dir util.FullPath, owner pb.ServerAddress) util.FullPath {
	t.Helper()
	for i := 0; i < 4000; i++ {
		p := dir.Child(fmt.Sprintf("f%d", i))
		key := entryRouteKey(p)
		if c.fsA.filer.Dlm.LockRing.WriteOwner(key) == owner && c.fsB.filer.Dlm.LockRing.WriteOwner(key) == owner {
			return p
		}
	}
	t.Fatalf("no path under %s that both rings give to %s", dir, owner)
	return ""
}

// waitForPathLockWaiter returns once a writer is queued behind the shared
// path lock the test holds on path.
func waitForPathLockWaiter(t *testing.T, table *util.LockTable[util.FullPath], path util.FullPath) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		probe, free := table.TryAcquireLock("probe", path, util.SharedLock)
		if !free {
			return
		}
		table.ReleaseLock(path, probe)
		if time.Now().After(deadline) {
			t.Fatalf("nothing waited for the path lock on %s", path)
		}
	}
}

// A rename that must not replace its target is made by the target's write
// owner, under the path lock an exclusive create of that name takes there,
// when the filers share a store that takes every commit. Any other rename is
// made by the filer that received it.
func TestNoReplaceRenameIsMadeByTheTargetsOwner(t *testing.T) {
	for _, tc := range []struct {
		name      string
		setup     func(t *testing.T, c *twoFilers)
		noReplace bool
		onOwner   bool
	}{
		{"shared store", func(t *testing.T, c *twoFilers) { c.noteStores(t, true) }, true, true},
		{"shared store, may replace", func(t *testing.T, c *twoFilers) { c.noteStores(t, true) }, false, false},
		{"shared store that refuses conflicting commits", func(t *testing.T, c *twoFilers) {
			store := conflictRefusingStore{&txnRenameStore{renameTestStore: c.store}}
			c.fsA.filer.Store = filer.NewFilerStoreWrapper(store)
			c.fsB.filer.Store = filer.NewFilerStoreWrapper(store)
			c.noteStores(t, true)
		}, true, false},
		{"a store for each filer", func(t *testing.T, c *twoFilers) {
			separateStores(c)
			c.noteStores(t, false)
		}, true, false},
		{"peer's store not seen yet", func(t *testing.T, c *twoFilers) {}, true, false},
		{"owner that takes renames by their source only", func(t *testing.T, c *twoFilers) {
			c.noteStores(t, true)
			c.fsA.filer.MetaAggregator.NotePeerStoreForTesting(c.addrB, true, filer_pb.CapabilityRenameNoReplace)
		}, true, false},
	} {
		for _, rpc := range noReplaceRenames {
			t.Run(tc.name+"/"+rpc.name, func(t *testing.T) {
				c := newTwoFilers(t)
				sharedWriteRing(c)
				tc.setup(t, c)
				// the source is A's by the ring, the target B's
				source := c.pathOwnedBy(t, "/", c.addrA)
				target := c.pathOwnedBy(t, "/", c.addrB)
				if err := c.store.InsertEntry(context.Background(), newFileEntry(string(source), 7)); err != nil {
					t.Fatalf("seed %s: %v", source, err)
				}

				// shared, so a probe can see a rename queue behind it
				held := c.fsB.entryLockTable.AcquireLock("test", target, util.SharedLock)
				unlock := func() { c.fsB.entryLockTable.ReleaseLock(target, held) }
				released := false
				defer func() {
					if !released {
						unlock()
					}
				}()
				forwarded := make(chan struct{})
				var once sync.Once
				c.callsB.onRename(func() { once.Do(func() { close(forwarded) }) })
				done := make(chan error, 1)
				go func() {
					done <- rpc.rename(c.fsA, source, target, false, tc.noReplace)
				}()
				if tc.onOwner {
					select {
					case <-forwarded:
					case err := <-done:
						t.Fatalf("renamed without the target's owner: %v", err)
					case <-time.After(10 * time.Second):
						t.Fatal("the rename never reached the target's owner")
					}
					waitForPathLockWaiter(t, c.fsB.entryLockTable, target)
					select {
					case err := <-done:
						t.Fatalf("renamed while the target's owner held the target's path lock: %v", err)
					default:
					}
					if c.exists(target) {
						t.Fatalf("%s was written while its owner held its path lock", target)
					}
					unlock()
					released = true
				}
				select {
				case err := <-done:
					if err != nil {
						t.Fatalf("rename via A: %v", err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("rename via A is waiting for a path lock of another filer")
				}
				if got, err := c.store.FindEntry(context.Background(), target); err != nil || got.Attr.Inode != 7 {
					t.Fatalf("%s after the rename: %v, %v", target, got, err)
				}
				if c.exists(source) {
					t.Fatalf("%s is still there after the rename", source)
				}
				select {
				case <-forwarded:
					if !tc.onOwner {
						t.Fatalf("the rename was sent to the target's owner")
					}
				default:
				}
			})
		}
	}
}

// A rename routed by its target is not sent to an owner not known to run on
// this filer's store, whether that owner is the first one picked or one picked
// again after a refusal: the rename is made here.
func TestNoReplaceRenameIsNotForwardedToAnOwnerOnAnotherStore(t *testing.T) {
	c := newTwoFilers(t)
	sharedWriteRing(c)
	c.noteStores(t, false)
	source := c.pathOwnedBy(t, "/", c.addrA)
	target := c.pathOwnedBy(t, "/", c.addrB)
	oldDir, oldName := source.DirAndName()
	newDir, newName := target.DirAndName()

	_, handled, err := c.fsA.forwardAtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: true,
	}, target)
	if handled || err != nil {
		t.Errorf("atomic: forwarded to %s: %v", c.addrB, err)
	}
	handled, err = c.fsA.forwardStreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
		OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: true,
	}, &renameTestStream{}, target)
	if handled || err != nil {
		t.Errorf("stream: forwarded to %s: %v", c.addrB, err)
	}
}

// A rename routed by its target leaves the target to its owner: the filer that
// received it does not look the target up, which would remove an expired one
// outside the owner's lock even when there is no source to move.
func TestNoReplaceRenameRoutedByTargetLeavesTheTargetToItsOwner(t *testing.T) {
	for _, rpc := range noReplaceRenames {
		t.Run(rpc.name, func(t *testing.T) {
			c, _ := twoFilersSharing(t, nil)
			source := c.pathOwnedBy(t, "/", c.addrA)
			target := c.pathOwnedBy(t, "/", c.addrB)
			expired := newFileEntry(string(target), 7)
			expired.TtlSec = 60
			expired.Extended = map[string][]byte{s3_constants.SeaweedFSExpiresS3: []byte("true")}
			if err := c.store.InsertEntry(context.Background(), expired); err != nil {
				t.Fatalf("seed %s: %v", target, err)
			}

			if err := rpc.rename(c.fsA, source, target, false, true); err == nil {
				t.Fatalf("renamed the missing %s", source)
			}
			if !c.exists(target) {
				t.Fatalf("%s was removed by a rename with no source", target)
			}
		})
	}
}

// When the target's owner refuses a forward and the owner picked next is not
// known to run on this filer's store, the rename is made here as the one it
// received, not as a forwarded one.
func TestNoReplaceRenameMadeHereAfterARefusalWhenTheOwnerLeavesTheStore(t *testing.T) {
	for _, rpc := range []string{"stream", "atomic"} {
		t.Run(rpc, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
			setRing(c.fsB, time.Minute, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
			c.noteStores(t, true)
			target := c.keyOwnedBy(t, c.addrB, c.addrA)
			source := target + ".src"
			if err := c.store.InsertEntry(context.Background(), newFileEntry(string(source), 7)); err != nil {
				t.Fatalf("seed %s: %v", source, err)
			}
			// once B has refused, A stops counting B on its store
			refused := make(chan struct{})
			var once sync.Once
			c.callsB.onRefusal(func() {
				once.Do(func() {
					c.fsA.filer.MetaAggregator.NotePeerStoreForTesting(c.addrB, false)
					close(refused)
				})
			})

			oldDir, oldName := source.DirAndName()
			newDir, newName := target.DirAndName()
			if rpc == "stream" {
				stream := &renameTestStream{}
				if err := c.fsA.StreamRenameEntry(&filer_pb.StreamRenameEntryRequest{
					OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: true,
				}, stream); err != nil {
					t.Fatalf("rename via A: %v", err)
				}
				for _, resp := range stream.sent {
					if resp.EventNotification == nil {
						t.Fatalf("A answered its client as a forwarding filer: %v", resp)
					}
				}
			} else {
				resp, err := c.fsA.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
					OldDirectory: oldDir, OldName: oldName, NewDirectory: newDir, NewName: newName, FailIfTargetExists: true,
				})
				if err != nil {
					t.Fatalf("rename via A: %v", err)
				}
				if resp.TsNs != 0 {
					t.Fatalf("A answered its client as a forwarding filer: %v", resp)
				}
			}
			select {
			case <-refused:
			default:
				t.Fatal("A made the rename without forwarding it to B first")
			}
			if c.exists(source) || !c.exists(target) {
				t.Fatalf("%s was not moved onto %s", source, target)
			}
		})
	}
}

// The target's owner takes a forwarded rename that must not replace; the
// source's owner, whose path lock creates of the target do not take, refuses.
func TestForwardedNoReplaceRenameIsAdmittedByTheTargetsOwnerOnly(t *testing.T) {
	for _, rpc := range noReplaceRenames {
		t.Run(rpc.name, func(t *testing.T) {
			c, _ := twoFilersSharing(t, nil)
			ownedByA := c.pathOwnedBy(t, "/", c.addrA)
			ownedByB := c.pathOwnedBy(t, "/", c.addrB)
			ctx := context.Background()

			// B owns the source only
			if err := c.store.InsertEntry(ctx, newFileEntry(string(ownedByB), 7)); err != nil {
				t.Fatalf("seed %s: %v", ownedByB, err)
			}
			if err := rpc.rename(c.fsB, ownedByB, ownedByA, true, true); err == nil {
				t.Fatalf("B made a forwarded rename onto %s, which A owns", ownedByA)
			}
			if !c.exists(ownedByB) || c.exists(ownedByA) {
				t.Fatalf("a refused forward moved %s", ownedByB)
			}

			// B owns the target only
			if err := c.store.DeleteEntry(ctx, ownedByB); err != nil {
				t.Fatalf("remove %s: %v", ownedByB, err)
			}
			if err := c.store.InsertEntry(ctx, newFileEntry(string(ownedByA), 8)); err != nil {
				t.Fatalf("seed %s: %v", ownedByA, err)
			}
			if err := rpc.rename(c.fsB, ownedByA, ownedByB, true, true); err != nil {
				t.Fatalf("B refused a forwarded rename onto %s, which it owns: %v", ownedByB, err)
			}
			if got, err := c.store.FindEntry(ctx, ownedByB); err != nil || got.Attr.Inode != 8 {
				t.Fatalf("%s after the rename: %v, %v", ownedByB, got, err)
			}
		})
	}
}

// While B's ring still gives the target to A, B refuses the rename A forwards
// rather than check the target under a second filer's lock.
func TestForwardedNoReplaceRenameRefusedWhileRingsDisagree(t *testing.T) {
	slack := notWriteOwnerRetrySlack
	notWriteOwnerRetrySlack = 200 * time.Millisecond
	t.Cleanup(func() { notWriteOwnerRetrySlack = slack })

	for _, rpc := range noReplaceRenames {
		t.Run(rpc.name, func(t *testing.T) {
			c := newTwoFilers(t)
			setRing(c.fsA, 0, []pb.ServerAddress{c.addrA, c.addrB})
			setRing(c.fsB, time.Minute, []pb.ServerAddress{c.addrA}, []pb.ServerAddress{c.addrA, c.addrB})
			c.noteStores(t, true)
			target := c.keyOwnedBy(t, c.addrB, c.addrA)
			source := target + ".src"
			if err := c.store.InsertEntry(context.Background(), newFileEntry(string(source), 7)); err != nil {
				t.Fatalf("seed %s: %v", source, err)
			}

			err := rpc.rename(c.fsA, source, target, false, true)

			if !filer_pb.IsNotWriteOwner(err) {
				t.Fatalf("a rename onto a name whose owner the rings disagree on: %v, want it refused as not the write owner's", err)
			}
			if !c.exists(source) || c.exists(target) {
				t.Fatalf("a refused forward moved %s", source)
			}
		})
	}
}
