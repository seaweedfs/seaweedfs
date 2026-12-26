package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

// The legacy writers are unreachable on a named volume: each is refused at
// its entry, typed, with NO write. The signed model does not carry create,
// the two delete writes or these writers; they stand on the text and on
// these tests. (The holder's legacy cleaning batch has its own test,
// TestOldCleaningBatchRefusesANamedVolume.)
func TestEveryLegacyWriterRefusesANamedVolume(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	res, err := cat.CreateNamed(ctx, "n", namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	n := res.Ref
	u := newRef(t, "u")
	if _, err := cat.CreateVolume(ctx, u, namedOpenGeo); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(n)
	if err != nil {
		t.Fatal(err)
	}
	holder := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}
	sites := []struct {
		name string
		run  func() error
	}{
		{"legacy clean", func() error { _, err := cat.RemoveUnreachableAll(ctx, n, holder, "c-1"); return err }},
		{"dependent registration, named source", func() error { _, err := cat.Restore(ctx, n, "s", newRef(t, "t")); return err }},
		{"dependent registration, named target", func() error { _, err := cat.Restore(ctx, u, "s", n); return err }},
		{"legacy release, named source", func() error { _, err := cat.ReleaseTarget(ctx, n, u); return err }},
		{"legacy release, named target", func() error { _, err := cat.ReleaseTarget(ctx, u, n); return err }},
		{"tombstone write", func() error {
			return st.CreateDeletedHead(ctx, layout.Head{VolumeID: n.ID, Activity: layout.Activity{Kind: layout.ActIdle}, State: layout.StateDeleted}, layout.CauseTombstone)
		}},
		{"first record by the legacy create", func() error { return st.CreateHead(ctx, layout.Unclaimed(n.ID, nil), layout.CauseCreate) }},
		{"volume object", func() error {
			return st.CreateVolumeRecord(ctx, layout.Volume{ID: n.ID, Name: "n", Format: layout.VolumeFormat, Geometry: namedOpenGeo})
		}},
		{"legacy create over the named ref", func() error { _, err := cat.CreateVolume(ctx, n, namedOpenGeo); return err }},
		{"lists: snapshot delete", func() error { _, err := cat.DeleteSnapshot(ctx, n, "s"); return err }},
		{"lists: snapshot delete operation", func() error {
			_, err := cat.RunSnapshotDeleteOperation(ctx, n, SnapshotOperation{VolumeID: n.ID, Verb: "delete"}, nil)
			return err
		}},
		{"lists: delete admission", func() error {
			_, err := st.AdmitSnapshotDeleteOperation(ctx, "req-1", "s", func(context.Context) (uint64, error) { return 0, nil })
			return err
		}},
		{"lists: intent consumer", func() error { _, err := cat.CleanSnapshotDeletePage(ctx, n); return err }},
		{"legacy volume delete", func() error { _, err := cat.DeleteVolume(ctx, n, okDeleteAuthority{}); return err }},
		{"retention write", func() error { return cat.SetRetention(ctx, n, retain.Policy{KeepNewest: 1}) }},
		{"usage", func() error { _, err := cat.Usage(ctx, n); return err }},
	}
	for _, site := range sites {
		t.Run(site.name, func(t *testing.T) {
			before := entriesUnder(ff, "/")
			record := recordBytes(ff, "n")
			w.reset()
			err := site.run()
			if !errors.Is(err, ErrNamedVolume) {
				t.Fatalf("%s on a named volume: %v, want ErrNamedVolume", site.name, err)
			}
			if got := w.sent(); len(got) != 0 {
				t.Fatalf("%s sent %v", site.name, got)
			}
			if after := entriesUnder(ff, "/"); len(after) != len(before) || !bytes.Equal(record, recordBytes(ff, "n")) {
				t.Fatalf("%s changed the store: %d entries, were %d", site.name, len(after), len(before))
			}
		})
	}
}

// A delete's final write whose reply is lost: the record is Deleted once.
// The command does not know; its rerun reads Deleted, writes no record,
// sweeps again and reports what it removed.
func TestANamedDeleteWhoseLastWriteLostItsReplyEndsDeletedOnce(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	v := plantDetachedNamed(t, ctx, ff, cat, "n")
	own := "/blocks/ids/" + v.ID.String() + "/"
	plantFile(ff, own+"pool/0/a")
	lost := errors.New("the reply was lost")
	writes := 0
	ff.failUpdateAfterApply = func(p string) error {
		if isRecordPath(p) {
			if writes++; writes == 2 { // Deleting -> Deleted landed
				return lost
			}
		}
		return nil
	}
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); !errors.Is(err, lost) {
		t.Fatalf("delete whose last reply was lost: %v", err)
	}
	ff.failUpdateAfterApply = nil
	_, h, err := cat.OpenNamed(ctx, "n")
	if err != nil || h.State != layout.StateDeleted {
		t.Fatalf("the record after the lost reply: %q %v, want deleted (the write landed)", h.State, err)
	}
	gen, record := h.Gen, recordBytes(ff, "n")
	plantFile(ff, own+"pool/1/late")
	w.reset()
	dres, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v))
	removed := dres.Removed
	if err != nil || len(removed) != 1 || removed[0] != "pool/1/late" {
		t.Fatalf("the rerun: removed %v, %v; want it to report pool/1/late", removed, err)
	}
	if _, h, _ := cat.OpenNamed(ctx, "n"); h.Gen != gen || !bytes.Equal(record, recordBytes(ff, "n")) {
		t.Fatalf("the rerun wrote the record: generation %d, was %d", h.Gen, gen)
	}
	if left := entriesUnder(ff, own); len(left) != 0 {
		t.Fatalf("the rerun left %v", left)
	}
}

// A delete and a claim prepared on the SAME generation of a Detached record:
// both are conditional on it, exactly one lands, in either order. (The claim's
// own side is the claim's slice; this is the delete's.)
func TestANamedDeleteAndAClaimPreparedAtTheSameGenerationOneLands(t *testing.T) {
	me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}
	t.Run("the claim lands first", func(t *testing.T) {
		ff := newFakeFiler()
		race := &raceFiler{Filer: ff}
		cat, err := NewBCatalog(race, newFakeBlobs(), "/blocks")
		if err != nil {
			t.Fatal(err)
		}
		ctx := context.Background()
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		own := "/blocks/ids/" + v.ID.String() + "/"
		plantFile(ff, own+"pool/0/a")
		other, err := NewBCatalog(ff, newFakeBlobs(), "/blocks") // the claimer, on the same store
		if err != nil {
			t.Fatal(err)
		}
		race.before = func() { // between the delete's read and its write on that generation
			s, err := other.Store(v)
			if err != nil {
				t.Error(err)
				return
			}
			if _, err := layout.RunClaim(ctx, s, okClaimLease{}, me); err != nil {
				t.Errorf("the claim: %v", err)
			}
		}
		if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err == nil {
			t.Fatal("the delete landed over a claim on the same generation")
		}
		_, h, err := cat.OpenNamed(ctx, "n")
		if err != nil || h.State != layout.StateLive || h.Holder != "a" {
			t.Fatalf("the record: state %q holder %q, %v; want the claim's", h.State, h.Holder, err)
		}
		if len(entriesUnder(ff, own)) != 1 {
			t.Fatal("the refused delete removed an object")
		}
	})
	t.Run("the delete lands first", func(t *testing.T) {
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		s, err := cat.Store(v)
		if err != nil {
			t.Fatal(err)
		}
		h, _, _, err := s.ReadHeadObserved(ctx)
		if err != nil {
			t.Fatal(err)
		}
		claim, _, err := h.Claim(me) // prepared on the generation the delete is about to move
		if err != nil {
			t.Fatal(err)
		}
		if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err != nil {
			t.Fatal(err)
		}
		record := recordBytes(ff, "n")
		w.reset()
		if err := s.UpdateHead(ctx, h.Gen, claim, layout.CauseClaim); err == nil {
			t.Fatal("the claim landed over a delete on the same generation")
		}
		if !bytes.Equal(record, recordBytes(ff, "n")) || recordState(t, ctx, cat, "n") != layout.StateDeleted {
			t.Fatal("the refused claim changed the record")
		}
	})
}

// A DELETE NAMES ITS TARGET AS A CLAIM DOES: (name, id, generation). A delete
// authorised for one version that meets anything else sends ZERO mutations,
// after both histories: the volume was claimed, written and detached again
// at a later generation; and the name holds another volume. (A delete by name
// alone, which re-read the generation, erased the newer image.)
func TestAStaleNamedDeleteSendsNothing(t *testing.T) {
	later := func(t *testing.T, name string, id layout.VolumeID) layout.Head {
		h, err := layout.NamedBirth(id, namedOpenGeo)
		if err != nil {
			t.Fatal(err)
		}
		h.State, h.Current = layout.StateDetached, &layout.RootName{Hash: layout.Sum([]byte("the newer image of " + name)), SessionGen: 2}
		return h
	}
	check := func(t *testing.T, ctx context.Context, ff *fakeFiler, w *writeLog, cat *BCatalog, v VolumeRef, at layout.At, keep []string) {
		t.Helper()
		record := recordBytes(ff, v.Name)
		w.reset()
		dres, err := cat.DeleteNamedVolume(ctx, v, at)
		removed := dres.Removed
		if err == nil || len(removed) != 0 {
			t.Fatalf("a stale delete: removed %v, %v; want refused", removed, err)
		}
		if !errors.Is(err, layout.ErrNotAtVersion) && !errors.Is(err, layout.ErrIdentity) {
			t.Fatalf("a stale delete's refusal: %v; want it to say the record is not at the version named", err)
		}
		if got := w.sent(); len(got) != 0 {
			t.Fatalf("a stale delete sent %v", got)
		}
		if !bytes.Equal(record, recordBytes(ff, v.Name)) {
			t.Fatal("a stale delete changed the record")
		}
		for _, p := range keep {
			if len(entriesUnder(ff, p)) != 1 {
				t.Fatalf("a stale delete removed %s", p)
			}
		}
	}
	t.Run("claimed, written and detached again at a later generation", func(t *testing.T) {
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		at := delAt(t, ctx, cat, v) // authorised here
		plantRecordAt(t, ff, "/blocks/names", "n", later(t, "n", v.ID), 4)
		obj := "/blocks/ids/" + v.ID.String() + "/pool/0/newer"
		plantFile(ff, obj)
		check(t, ctx, ff, w, cat, v, at, []string{obj})
	})
	t.Run("the name holds another volume", func(t *testing.T) {
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		at := delAt(t, ctx, cat, v)
		newID, _ := layout.NewVolumeID()
		plantRecordAt(t, ff, "/blocks/names", "n", later(t, "n", newID), 1)
		oldObj := "/blocks/ids/" + v.ID.String() + "/pool/0/old"
		newObj := "/blocks/ids/" + newID.String() + "/pool/0/new"
		plantFile(ff, oldObj)
		plantFile(ff, newObj)
		check(t, ctx, ff, w, cat, v, at, []string{oldObj, newObj})
	})
	t.Run("a repeat that names another id over a volume already deleted", func(t *testing.T) {
		// A repeat resumes only THAT volume: the sweep must not run for a
		// version that names another id, though the record is Deleted.
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err != nil {
			t.Fatal(err)
		}
		late := "/blocks/ids/" + v.ID.String() + "/pool/0/late"
		plantFile(ff, late)
		other, _ := layout.NewVolumeID()
		check(t, ctx, ff, w, cat, v, layout.At{VolumeID: other, Gen: 1}, []string{late})
	})
	t.Run("the version names another id than the volume opened", func(t *testing.T) {
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		other, _ := layout.NewVolumeID()
		check(t, ctx, ff, w, cat, v, layout.At{VolumeID: other, Gen: 1}, nil)
	})
}

// The states a delete meets: only a record Detached
// at exactly the version named is deleted. A LIVE record is refused outright
// ("pause it first"); a PUBLISHED image is not deleted; each with no write.
func TestANamedDeleteRefusesALiveAndAPublishedRecord(t *testing.T) {
	t.Run("live", func(t *testing.T) {
		ctx, ff, w, cat := namedCreateFixture(t)
		v := plantDetachedNamed(t, ctx, ff, cat, "n")
		s, err := cat.Store(v)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err != nil {
			t.Fatal(err)
		}
		at := delAt(t, ctx, cat, v)
		record := recordBytes(ff, "n")
		w.reset()
		_, err = cat.DeleteNamedVolume(ctx, v, at)
		if !errors.Is(err, layout.ErrHolderActive) || !strings.Contains(err.Error(), "pause it first") {
			t.Fatalf("delete of a live record: %v; want refused with 'pause it first'", err)
		}
		if got := w.sent(); len(got) != 0 || !bytes.Equal(record, recordBytes(ff, "n")) {
			t.Fatalf("the refused delete sent %v", got)
		}
	})
	t.Run("published", func(t *testing.T) {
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
		born, _, err := s.ReadHead(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cut := layout.RootName{Hash: layout.Sum([]byte("cut")), SessionGen: 2}
		born.Current = &cut // a cut ran: a never-cut record is not published
		plantRecordAt(t, ff, "/blocks/names", "n", born, 2)
		if _, err := layout.RunPublish(ctx, s, v.ID, 2); err != nil {
			t.Fatalf("publish: %v", err)
		}
		at := delAt(t, ctx, cat, v)
		record := recordBytes(ff, "n")
		w.reset()
		if _, err := cat.DeleteNamedVolume(ctx, v, at); !errors.Is(err, ErrNotAdmitted) || !strings.Contains(err.Error(), "published") {
			t.Fatalf("delete of a published image: %v; want refused", err)
		}
		if got := w.sent(); len(got) != 0 || !bytes.Equal(record, recordBytes(ff, "n")) {
			t.Fatalf("the refused delete sent %v", got)
		}
	})
}
