package weed_server

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/notification"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newLinkingFiler is one filer that has its store to itself.
func newLinkingFiler(t *testing.T, store filer.FilerStore) *linkingFilers {
	h := newLinkingFilers(t, store)
	h.fsA.filer.Store = filer.NewFilerStoreWrapper(store) // the gate hides OverwritesAtOnce
	filer.CountLinksForTesting(h.fsA.filer)
	setRing(h.fsA, 0, []pb.ServerAddress{h.addrA})
	return h
}

func (r *linkedRound) rename(from, to string) error {
	return r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{OldDirectory: r.dir, OldName: from, NewDirectory: r.dir, NewName: to})
		return err
	})
}

// touch is a change of the file that the filer takes only over what was read.
func (r *linkedRound) touch(name string) error {
	stored, err := r.lookup(r.h.addrA, name)
	if err != nil {
		return err
	}
	touched := proto.Clone(stored).(*filer_pb.Entry)
	touched.Attributes.Mtime++
	return r.call(r.h.addrA, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: r.dir, Entry: touched,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
				{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored},
			}},
		})
		return err
	})
}

func (r *linkedRound) dataDeleted() bool {
	return slices.Contains(queuedDeletions(r.h.fsA.filer), r.fileId)
}

// A rename over another name of the same file leaves one name less, and the
// file goes with the last one.
func TestRenameOverAnotherNameOfTheFile(t *testing.T) {
	for _, atOnce := range []bool{false, true} {
		t.Run(fmt.Sprintf("overwrites at once %v", atOnce), func(t *testing.T) {
			store := newMapStore(t).(*renameTestStore)
			store.overwritesAtOnce = atOnce
			h := newLinkingFiler(t, store)
			r := h.newRound()
			if err := r.link(h.addrA, "x", "z"); err != nil {
				t.Fatal(err)
			}
			for i, from := range []string{"x", "y"} {
				if err := r.rename(from, "z"); err != nil {
					t.Fatal(err)
				}
				if _, err := r.lookup(h.addrA, from); err == nil {
					t.Fatalf("%s renamed to z is still there", from)
				}
				events := notification.Queue.(*captureQueue).snapshot()
				if last := events[len(events)-1].notification.GetNewEntry(); last.GetName() != "z" || last.GetHardLinkCounter() != int32(2-i) {
					t.Fatalf("%s renamed to z: the last event has %v, want z with %d links", from, last, 2-i)
				}
				if count, want := r.recordedCount(), int32(2-i); count != want {
					t.Fatalf("%s renamed to z: the record counts %d, want %d", from, count, want)
				}
			}
			if r.dataDeleted() {
				t.Fatal("the data went before the last name")
			}
			if err := r.unlink(h.addrA, "z"); err != nil {
				t.Fatal(err)
			}
			if count := r.recordedCount(); count != 0 || !r.dataDeleted() {
				t.Errorf("without a name the record counts %d, data deleted %v", count, r.dataDeleted())
			}
		})
	}
}

// Links, unlinks, renames and writes of the same few names, all at once.
func TestLinkCountAfterChangesAtOnce(t *testing.T) {
	for _, atOnce := range []bool{false, true} {
		t.Run(fmt.Sprintf("overwrites at once %v", atOnce), func(t *testing.T) { checkLinkCountAfterChangesAtOnce(t, atOnce) })
	}
}

func checkLinkCountAfterChangesAtOnce(t *testing.T, atOnce bool) {
	store := newMapStore(t).(*renameTestStore)
	store.overwritesAtOnce = atOnce
	h := newLinkingFiler(t, store)
	names := []string{"a", "b", "c", "d", "e", "f"}
	for range 60 {
		r := h.newFile(77)
		var wg sync.WaitGroup
		for range 6 {
			wg.Go(func() {
				for range 25 {
					from, to := names[rand.Intn(len(names))], names[rand.Intn(len(names))]
					switch rand.Intn(5) { // whatever fails, fails for a name that is not there
					case 0:
						_, _ = r.linkEntry(h.addrA, 0, from, to)
					case 1:
						_, _ = r.linkEntry(h.addrA, 0, "x", to)
					case 2:
						_ = r.unlink(h.addrA, from)
					case 3:
						_ = r.rename(from, to)
					case 4:
						_ = r.touch(from)
					}
				}
			})
		}
		wg.Wait()

		var held []string
		for _, name := range append(names, "x") {
			if entry, err := h.shared.FindEntry(context.Background(), util.NewFullPath(r.dir, name)); err == nil {
				held, r.linkId = append(held, name), entry.HardLinkId
			}
		}
		if count := r.recordedCount(); len(r.linkId) > 0 && count != int32(len(held)) {
			t.Fatalf("%s has the names %v, its record counts %d", r.dir, held, count)
		}
		for _, name := range held {
			if r.dataDeleted() {
				t.Fatalf("%s: the data went before %s", r.dir, name)
			}
			if err := r.unlink(h.addrA, name); err != nil {
				t.Fatal(err)
			}
		}
		if !r.dataDeleted() {
			t.Fatalf("%s: the data outlived the names", r.dir)
		}
		for key := range store.kv {
			if filer.IsHardLinkId([]byte(key)) {
				t.Fatalf("%s: a record outlived the names", r.dir)
			}
		}
	}
}

// fullStore overwrites at once, and takes no entry while full.
type fullStore struct {
	*renameTestStore
	full atomic.Bool
}

func (s *fullStore) InsertEntry(ctx context.Context, entry *filer.Entry) error {
	if s.full.Load() {
		return errors.New("full")
	}
	return s.renameTestStore.InsertEntry(ctx, entry)
}

// The store has the file under the new name already, but refuses the write of
// it. However the rename ends, the names left are those counted.
func TestRefusedRenameOverAnotherNameKeepsTheCount(t *testing.T) {
	store := &fullStore{renameTestStore: newMapStore(t).(*renameTestStore)}
	store.overwritesAtOnce = true
	h := newLinkingFiler(t, store)
	r := h.newRound()
	store.full.Store(true)
	if err := r.rename("x", "y"); err == nil {
		t.Fatal("the store took the name")
	}
	if _, err := r.lookup(h.addrA, "y"); err != nil {
		t.Errorf("y: %v", err)
	}
	names := int32(1)
	if _, err := r.lookup(h.addrA, "x"); err == nil {
		names++
	}
	if count := r.recordedCount(); count != names {
		t.Errorf("the file has %d names, its record counts %d", names, count)
	}
}

// overtakenStore overwrites at once. Another filer replaces what is at a path
// after the read-th read of it from now on.
type overtakenStore struct {
	*renameTestStore
	mu      sync.Mutex
	path    util.FullPath
	reads   int
	replace func()
}

func (s *overtakenStore) FindEntry(ctx context.Context, p util.FullPath) (*filer.Entry, error) {
	entry, err := s.renameTestStore.FindEntry(ctx, p)
	s.mu.Lock()
	replace := s.replace
	if p == s.path {
		s.reads--
	}
	if p != s.path || s.reads != 0 {
		replace = nil
	}
	s.mu.Unlock()
	if replace != nil {
		replace()
	}
	return entry, err
}

// Another filer writes another file at y while x is renamed over it, and takes
// y off the file once the rename is through. y is a name of the file by then.
func TestRenameOverNameReplacedMeanwhile(t *testing.T) {
	for reads := 1; reads <= 3; reads++ {
		for _, others := range [][]string{nil, {"z"}} {
			t.Run(fmt.Sprintf("after read %d, other names %v", reads, others), func(t *testing.T) {
				store := &overtakenStore{renameTestStore: newMapStore(t).(*renameTestStore)}
				store.overwritesAtOnce = true
				h := newLinkingFiler(t, store)
				r := h.newRound()
				for _, name := range others {
					if err := r.link(h.addrA, "x", name); err != nil {
						t.Fatal(err)
					}
				}
				y := util.NewFullPath(r.dir, "y")
				replaced := false
				store.mu.Lock()
				store.path, store.reads = y, reads
				store.replace = func() {
					replaced = true
					if err := store.InsertEntry(context.Background(), &filer.Entry{FullPath: y}); err != nil {
						t.Error(err)
					}
				}
				store.mu.Unlock()
				if err := r.rename("x", "y"); err != nil {
					t.Fatal(err)
				}
				if !replaced {
					t.Fatal("y was not replaced")
				}
				wrapper := h.fsA.filer.Store.(*filer.FilerStoreWrapper)
				if err := wrapper.DeleteHardLink(context.Background(), y, r.linkId); err != nil {
					t.Fatal(err)
				}
				// the rename itself reads y again after the first read
				if count, want := r.recordedCount(), int32(1+len(others)); reads == 1 && count != want {
					t.Errorf("the record counts %d, want %d", count, want)
				}
				for _, name := range others {
					if err := r.unlink(h.addrA, name); err != nil {
						t.Fatal(err)
					}
				}
				if entry, err := h.shared.FindEntry(context.Background(), y); err != nil || string(entry.HardLinkId) != string(r.linkId) {
					t.Fatalf("y: %v, %v", entry, err)
				}
				if count := r.recordedCount(); count < 1 || r.dataDeleted() {
					t.Errorf("y is left, the record counts %d, data deleted %v", count, r.dataDeleted())
				}
			})
		}
	}
}
