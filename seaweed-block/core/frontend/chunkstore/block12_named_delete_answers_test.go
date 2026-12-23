package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// What ONE call of a named delete did, kept apart.

// recordWriteHook runs before the nth record write of the catalog built on
// it, and may replace that write's reply. What a hook does through another
// catalog on the store below is not counted.
type recordWriteHook struct {
	Filer
	seen   int
	before map[int]func()
	after  map[int]func(error) error
}

func (f *recordWriteHook) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if !isRecordPath(path.Join(dir, e.Name)) {
		return f.Filer.UpdateEntry(ctx, dir, e, expected)
	}
	f.seen++
	n := f.seen
	if b := f.before[n]; b != nil {
		b()
	}
	err := f.Filer.UpdateEntry(ctx, dir, e, expected)
	if a := f.after[n]; a != nil {
		err = a(err)
	}
	return err
}

// hookedNamed is a Detached named volume "n" with three objects under its
// id, a catalog whose record writes pass the hook, and a second catalog on
// the same store (another call, another process).
func hookedNamed(t *testing.T) (ctx context.Context, ff *fakeFiler, hook *recordWriteHook, cat, other *BCatalog, v VolumeRef, at layout.At, own string) {
	t.Helper()
	ctx, ff = context.Background(), newFakeFiler()
	hook = &recordWriteHook{Filer: ff, before: map[int]func(){}, after: map[int]func(error) error{}}
	var err error
	if cat, err = NewBCatalog(hook, newFakeBlobs(), "/blocks"); err != nil {
		t.Fatal(err)
	}
	if other, err = NewBCatalog(ff, newFakeBlobs(), "/blocks"); err != nil {
		t.Fatal(err)
	}
	v = plantDetachedNamed(t, ctx, ff, cat, "n")
	at = delAt(t, ctx, cat, v)
	own = "/blocks/ids/" + v.ID.String() + "/"
	for _, rel := range []string{"pool/0/a", "pool/1/b", "seg/s"} {
		plantFile(ff, own+rel)
	}
	return
}

func TestANamedDeleteSaysWhatThisCallWrote(t *testing.T) {
	t.Run("its own mark, its own sweep, its own Deleted write", func(t *testing.T) {
		ctx, ff, _, cat, _, v, at, own := hookedNamed(t)
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if err != nil {
			t.Fatal(err)
		}
		if !res.WroteMark || !res.WroteDeleted || len(res.Removed) != 3 {
			t.Fatalf("wrote mark %t, wrote Deleted %t, removed %v; want both writes its own and three removals", res.WroteMark, res.WroteDeleted, res.Removed)
		}
		if res.Record.VolumeID != v.ID || res.Record.State != layout.StateDeleted || res.Record.Gen != at.Gen+2 {
			t.Fatalf("the Deleted record of its own write: id %s state %q gen %d; want %s deleted %d", res.Record.VolumeID, res.Record.State, res.Record.Gen, v.ID, at.Gen+2)
		}
		if left := entriesUnder(ff, own); len(left) != 0 {
			t.Fatalf("left under the id: %v", left)
		}
	})
	t.Run("found Deleting: it sweeps and writes Deleted, the mark is not its own", func(t *testing.T) {
		ctx, ff, _, cat, other, v, at, own := hookedNamed(t)
		s, err := other.Store(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, err := layout.RunMarkDeletingDetachedAt(ctx, s, at); err != nil { // a delete that died after its mark
			t.Fatal(err)
		}
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if err != nil {
			t.Fatal(err)
		}
		if res.WroteMark || !res.WroteDeleted || len(res.Removed) != 3 {
			t.Fatalf("wrote mark %t, wrote Deleted %t, removed %v; want only the Deleted write its own", res.WroteMark, res.WroteDeleted, res.Removed)
		}
		if res.Record.State != layout.StateDeleted || res.Record.Gen != at.Gen+2 {
			t.Fatalf("record %q at %d", res.Record.State, res.Record.Gen)
		}
		if left := entriesUnder(ff, own); len(left) != 0 {
			t.Fatalf("left under the id: %v", left)
		}
	})
	t.Run("found Deleted: nothing written, swept again", func(t *testing.T) {
		ctx, ff, hook, cat, other, v, at, own := hookedNamed(t)
		if _, err := other.DeleteNamedVolume(ctx, v, at); err != nil {
			t.Fatal(err)
		}
		plantFile(ff, own+"pool/9/late")
		record := recordBytes(ff, "n")
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if err != nil {
			t.Fatal(err)
		}
		if res.WroteMark || res.WroteDeleted || hook.seen != 0 || !bytes.Equal(record, recordBytes(ff, "n")) {
			t.Fatalf("wrote mark %t, wrote Deleted %t, %d record writes sent; want none", res.WroteMark, res.WroteDeleted, hook.seen)
		}
		if res.Record.State != layout.StateDeleted || res.Record.Gen != at.Gen+2 || res.Record.VolumeID != v.ID {
			t.Fatalf("record %q at %d", res.Record.State, res.Record.Gen)
		}
		if len(res.Removed) != 1 || res.Removed[0] != "pool/9/late" {
			t.Fatalf("removed %v; want the object that landed since", res.Removed)
		}
	})
}

// THREE FAILURES KEPT APART. A definite refusal of the mark: final, nothing
// swept. A lost reply of the mark: unknown, nothing swept by this call, and a
// repeat with the same version finishes. A conflict after the sweep has run:
// today only another call of the SAME delete can cause it; it is never
// "nothing deleted".
func TestANamedDeleteKeepsItsThreeFailuresApart(t *testing.T) {
	t.Run("a claim wins between the read and the mark: refused, zero sweep", func(t *testing.T) {
		ctx, ff, hook, cat, other, v, at, own := hookedNamed(t)
		hook.before[1] = func() {
			s, err := other.Store(v)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err != nil {
				t.Errorf("the claim: %v", err)
			}
		}
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if !errors.Is(err, layout.ErrPrecondition) || errors.Is(err, layout.ErrWriteUnknown) || errors.Is(err, ErrNamedDeleteUnfinished) {
			t.Fatalf("the mark lost to a claim: %v; want a definite refusal, neither unknown nor past the mark", err)
		}
		if res.WroteMark || res.WroteDeleted || len(res.Removed) != 0 || len(entriesUnder(ff, own)) != 3 {
			t.Fatalf("after the refusal: wrote %t/%t, removed %v, %d objects left of 3", res.WroteMark, res.WroteDeleted, res.Removed, len(entriesUnder(ff, own)))
		}
		if _, h, err := cat.OpenNamed(ctx, "n"); err != nil || h.State != layout.StateLive || h.Holder != "a" {
			t.Fatalf("the record: %q held by %q, %v; want the claim's", h.State, h.Holder, err)
		}
	})
	t.Run("the mark's reply is lost: unknown, zero sweep by this call; the repeat finishes", func(t *testing.T) {
		ctx, ff, hook, cat, _, v, at, own := hookedNamed(t)
		lost := errors.New("the reply was lost")
		hook.after[1] = func(error) error { return lost } // the write landed
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if !errors.Is(err, layout.ErrWriteUnknown) || errors.Is(err, ErrNamedDeleteUnfinished) {
			t.Fatalf("the mark's lost reply: %v; want unknown", err)
		}
		if res.WroteMark || len(res.Removed) != 0 || len(entriesUnder(ff, own)) != 3 {
			t.Fatalf("after the unknown mark: wrote mark %t, removed %v, %d objects left of 3", res.WroteMark, res.Removed, len(entriesUnder(ff, own)))
		}
		delete(hook.after, 1)
		res, err = cat.DeleteNamedVolume(ctx, v, at) // the same version, perhaps another process
		if err != nil || res.WroteMark || !res.WroteDeleted || len(res.Removed) != 3 || len(entriesUnder(ff, own)) != 0 {
			t.Fatalf("the repeat: %v, wrote %t/%t, removed %v", err, res.WroteMark, res.WroteDeleted, res.Removed)
		}
	})
	t.Run("another call of the same delete writes Deleted after this call swept", func(t *testing.T) {
		ctx, ff, hook, cat, other, v, at, own := hookedNamed(t)
		hook.before[2] = func() { // this call's Deleted write is about to be sent
			if _, err := other.DeleteNamedVolume(ctx, v, at); err != nil {
				t.Errorf("the other call: %v", err)
			}
		}
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if !errors.Is(err, ErrNamedDeleteUnfinished) || !errors.Is(err, layout.ErrPrecondition) {
			t.Fatalf("the Deleted write lost to another call: %v; want past-the-mark and refused", err)
		}
		if !res.WroteMark || res.WroteDeleted || len(res.Removed) != 3 {
			t.Fatalf("wrote %t/%t, removed %v; want its own mark, its three removals reported, no Deleted write", res.WroteMark, res.WroteDeleted, res.Removed)
		}
		if _, h, err := cat.OpenNamed(ctx, "n"); err != nil || h.State != layout.StateDeleted || len(entriesUnder(ff, own)) != 0 {
			t.Fatalf("the record %q, %v", h.State, err)
		}
	})
	t.Run("the sweep fails: past the mark, a repeat finishes", func(t *testing.T) {
		ctx, ff, hook, cat, _, v, at, own := hookedNamed(t)
		fail := errors.New("the store went away")
		hook.before[1] = func() {} // the mark goes through
		ff.failDelete = func(p string) error {
			if strings.HasSuffix(p, "/seg/s") {
				return fail
			}
			return nil
		}
		res, err := cat.DeleteNamedVolume(ctx, v, at)
		if !errors.Is(err, ErrNamedDeleteUnfinished) || !errors.Is(err, fail) || !res.WroteMark {
			t.Fatalf("a failed sweep: %v, wrote mark %t; want past the mark", err, res.WroteMark)
		}
		ff.failDelete = nil
		if res, err = cat.DeleteNamedVolume(ctx, v, at); err != nil || res.WroteMark || !res.WroteDeleted || len(entriesUnder(ff, own)) != 0 {
			t.Fatalf("the repeat: %v, wrote %t/%t, %d left", err, res.WroteMark, res.WroteDeleted, len(entriesUnder(ff, own)))
		}
	})
}

// Premise (ii) of the delete: today no code creates a reference from one
// record to objects under another id, and a publish keeps the record's own
// id: the image's objects stay under ids/<that id>/. So a delete AT EVERY
// (id, generation) the published record ever had is refused, nothing swept.
func TestAPublishedImageIsDeletedAtNoVersionItEverHad(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	v := res.Ref
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	gens := []uint64{res.Gen} // every generation the record has had
	claimed, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"})
	if err != nil {
		t.Fatal(err)
	}
	gens = append(gens, claimed.Gen)
	detached := claimed
	detached.State = layout.StateDetached
	cut := layout.RootName{Hash: layout.Sum([]byte("cut")), SessionGen: 2}
	// A cut ran before the detach: a never-cut record is not published.
	detached.Current = &cut
	plantRecordAt(t, ff, "/blocks/names", "n", detached, claimed.Gen+1) // the holder's drained Detached write
	gens = append(gens, claimed.Gen+1)
	published, err := layout.RunPublish(ctx, s, v.ID, claimed.Gen+1)
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	gens = append(gens, published.Gen)
	own := "/blocks/ids/" + v.ID.String() + "/"
	plantFile(ff, own+"pool/0/image")
	record := recordBytes(ff, "n")
	another, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	// EVERY (id, generation) the delete could be given: each generation the
	// record had, one it never had, generation 0, and another id at each.
	// A refused delete does not even walk the image's directory: ZERO list
	// calls, as well as zero record writes and zero object deletes.
	lists := &listCounter{Filer: w}
	lcat, err := NewBCatalog(lists, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range append(append([]uint64{0}, gens...), published.Gen+1) {
		for _, id := range []layout.VolumeID{v.ID, another} {
			w.reset() // counts every request: creates, record writes, object deletes
			lists.n = 0
			dres, err := lcat.DeleteNamedVolume(ctx, v, layout.At{VolumeID: id, Gen: g})
			if lists.n != 0 {
				t.Fatalf("delete at (%s, %d) listed a directory %d times; a refused delete lists nothing", id, g, lists.n)
			}
			if id == v.ID && (!errors.Is(err, ErrNotAdmitted) || !strings.Contains(err.Error(), "published")) {
				t.Fatalf("delete of the published image at (its id, %d): %v; want refused as published", g, err)
			}
			if id != v.ID && !errors.Is(err, layout.ErrNotAtVersion) {
				t.Fatalf("delete of the published image at (another id, %d): %v; want refused", g, err)
			}
			if got := w.sent(); len(got) != 0 || len(dres.Removed) != 0 || dres.WroteMark || dres.WroteDeleted {
				t.Fatalf("delete at (%s, %d) sent %v (want zero record writes and zero object deletes), removed %v, wrote %t/%t", id, g, got, dres.Removed, dres.WroteMark, dres.WroteDeleted)
			}
			if !bytes.Equal(record, recordBytes(ff, "n")) || len(entriesUnder(ff, own)) != 1 {
				t.Fatalf("delete at (%s, %d) changed the record or removed the image's object", id, g)
			}
		}
	}
	if len(gens) != 4 {
		t.Fatalf("the record had %d generations in this test, want 4 (born, claimed, detached, published)", len(gens))
	}
}

// listCounter counts the directory listings of the catalog built on it.
type listCounter struct {
	Filer
	n int
}

func (l *listCounter) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	l.n++
	return l.Filer.ListEntries(ctx, dir, prefix, startAfter, limit)
}

// (C2) THE SWEEP REMOVES NOTHING OUTSIDE THE DELETED RECORD'S OWN ID. Two
// named volumes with objects; one is deleted; the other's objects are counted
// before and after and read back, and its record is byte for byte as it was.
// THE LISTING IS EXACT because the sweep lists the DIRECTORY ids/<id> (not a
// string prefix), and an id's text is always exactly 32 hex digits: no id is
// a prefix of another. So entries whose directory name merely STARTS WITH
// the deleted id (one character longer; with a suffix) survive too, and the
// id's form check refuses an id of any other length.
func TestANamedDeleteLeavesEveryNeighbourAlone(t *testing.T) {
	ctx, ff, _, cat := namedCreateFixture(t)
	a := plantDetachedNamed(t, ctx, ff, cat, "a")
	b := plantDetachedNamed(t, ctx, ff, cat, "b")
	put := func(p, content string) {
		t.Helper()
		ff.mu.Lock()
		ff.entries[p] = &filerpb.Entry{Name: p[strings.LastIndexByte(p, '/')+1:], Content: []byte(content)}
		ff.mu.Unlock()
	}
	read := func(p string) string {
		ff.mu.Lock()
		defer ff.mu.Unlock()
		if e := ff.entries[p]; e != nil {
			return string(e.Content)
		}
		return "<gone>"
	}
	ida, idb := a.ID.String(), b.ID.String()
	neighbours := map[string]string{}
	for _, rel := range []string{"pool/0/c1", "pool/1/c2", "seg/s", "root/r"} {
		put("/blocks/ids/"+ida+"/"+rel, "a:"+rel)
		neighbours["/blocks/ids/"+idb+"/"+rel] = "b:" + rel
	}
	// Not volumes: directory names that have a's id as a text prefix.
	neighbours["/blocks/ids/"+ida+"0/pool/0/x"] = "one character longer"
	neighbours["/blocks/ids/"+ida+"-copy/pool/0/x"] = "a suffix"
	neighbours["/blocks/ids/"+ida[:31]+"/pool/0/x"] = "one character shorter"
	for p, c := range neighbours {
		put(p, c)
	}
	before := len(entriesUnder(ff, "/blocks/ids/"+idb+"/"))
	recordB := recordBytes(ff, "b")
	res, err := cat.DeleteNamedVolume(ctx, a, delAt(t, ctx, cat, a))
	if err != nil || len(res.Removed) != 4 {
		t.Fatalf("delete of a: %v, removed %v; want its four objects", err, res.Removed)
	}
	if left := entriesUnder(ff, "/blocks/ids/"+ida+"/"); len(left) != 0 {
		t.Fatalf("under a's id: %v", left)
	}
	if after := len(entriesUnder(ff, "/blocks/ids/"+idb+"/")); before != 4 || after != before {
		t.Fatalf("the neighbour's objects: %d before, %d after; want 4 and 4", before, after)
	}
	for p, want := range neighbours {
		if got := read(p); got != want {
			t.Errorf("%s reads %q after the delete; want %q", p, got, want)
		}
	}
	if !bytes.Equal(recordB, recordBytes(ff, "b")) {
		t.Fatal("the neighbour's record changed")
	}
	for _, bad := range []string{ida + "0", ida[:31], ida + "-copy", ida + "00", ida[:30]} {
		if _, err := layout.ParseVolumeID(bad); err == nil {
			t.Errorf("the id's form check accepted %q (%d characters): an id could then be a prefix of another", bad, len(bad))
		}
	}
}
