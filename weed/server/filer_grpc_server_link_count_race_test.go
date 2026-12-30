package weed_server

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// newLinkingFiler is one filer that has its store to itself.
func newLinkingFiler(t *testing.T, store filer.FilerStore) *linkingFilers {
	h := newLinkingFilers(t, store)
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
	store := newMapStore(t).(*renameTestStore)
	h := newLinkingFiler(t, store)
	names := []string{"a", "b", "c", "d", "e", "f"}
	for range 100 {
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

// A mount writes the file back as it read it before another client's unlink.
func TestCreateOverANameWithAnOldLinkCount(t *testing.T) {
	h := newLinkingFiler(t, newMapStore(t))
	r := h.newRound()
	read, err := r.lookup(h.addrA, "x")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.unlink(h.addrA, "y"); err != nil {
		t.Fatal(err)
	}
	if err := r.create(h.addrA, read, false); err != nil {
		t.Fatal(err)
	}
	if count := r.recordedCount(); count != 1 {
		t.Errorf("the file has one name, its record counts %d", count)
	}
	if err := r.unlink(h.addrA, "x"); err != nil {
		t.Fatal(err)
	}
	if count := r.recordedCount(); count != 0 || !r.dataDeleted() {
		t.Errorf("without a name the record counts %d, data deleted %v", count, r.dataDeleted())
	}
}
