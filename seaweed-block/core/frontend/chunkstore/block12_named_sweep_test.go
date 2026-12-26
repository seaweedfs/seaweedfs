package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Block 1.2: a named delete removes EVERYTHING under ids/<id>/, by
// listing that directory, not by kinds of object: the path is the identity
// and nothing of another volume lives under it. A rerun on a Deleted record
// sweeps again and reports what it removed (a write delayed past Deleted
// leaves bytes there; "empty after Deleted" holds for quiescent writers only).

// plantDetachedNamed plants a Detached, unheld named record and opens it.
func plantDetachedNamed(t *testing.T, ctx context.Context, ff *fakeFiler, cat *BCatalog, name string) VolumeRef {
	t.Helper()
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	h, err := layout.NamedBirth(id, namedOpenGeo)
	if err != nil {
		t.Fatal(err)
	}
	if h.Current == nil { // the codec's first record before it carries an image
		h.State, h.Current = layout.StateDetached, &layout.RootName{Hash: layout.Sum([]byte(name)), SessionGen: 1}
	}
	plantRecord(t, ff, "/blocks/names", name, h)
	ref, _, err := cat.OpenNamed(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

// delAt is the version a test's delete is authorised for: v's id and the
// generation its record shows now, read through cat.
func delAt(t *testing.T, ctx context.Context, cat *BCatalog, v VolumeRef) layout.At {
	t.Helper()
	h, found, err := cat.ReadHead(ctx, v)
	if err != nil || !found {
		t.Fatalf("delAt: read %s: found %t, %v", v.Name, found, err)
	}
	return layout.At{VolumeID: v.ID, Gen: h.Gen}
}

func plantFile(ff *fakeFiler, p string) {
	ff.mu.Lock()
	ff.entries[p] = &filerpb.Entry{Name: p[strings.LastIndexByte(p, '/')+1:], Content: []byte("x")}
	ff.mu.Unlock()
}

func entriesUnder(ff *fakeFiler, prefix string) []string {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	var out []string
	for p := range ff.entries {
		if strings.HasPrefix(p, prefix) {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func recordState(t *testing.T, ctx context.Context, cat *BCatalog, name string) string {
	t.Helper()
	_, h, err := cat.OpenNamed(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	return h.State
}

func TestANamedDeleteSweepsEverythingUnderItsID(t *testing.T) {
	ctx, ff, _, cat := namedCreateFixture(t)
	v := plantDetachedNamed(t, ctx, ff, cat, "n")
	other := plantDetachedNamed(t, ctx, ff, cat, "other")
	own := "/blocks/ids/" + v.ID.String() + "/"
	planted := []string{ // one object of every kind this head writes, and one it does not know
		own + "pool/0/chunk", own + "seg/segment", own + "root/root", own + "list/page",
		own + retentionName,
		own + "operations/" + v.ID.String() + "-0000000000000001/op-0000000000000001",
		own + "operations/" + v.ID.String() + "-0000000000000001/" + operationIndexName,
		own + "unknown-kind/deeper/object",
	}
	for _, p := range planted {
		plantFile(ff, p)
	}
	if err := ff.CreateEntry(ctx, own+"pool", &filerpb.Entry{Name: "7", IsDirectory: true}, false); err != nil { // an empty directory
		t.Fatal(err)
	}
	keep := []string{"/blocks/ids/" + other.ID.String() + "/pool/0/chunk", "/blocks/" + layout.VolumeDir("n", v.ID) + "/pool/0/chunk"}
	for _, p := range keep {
		plantFile(ff, p)
	}
	dres, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v))
	removed := dres.Removed
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	if left := entriesUnder(ff, own); len(left) != 0 {
		t.Fatalf("after Deleted, ids/<id>/ still holds %v", left)
	}
	sort.Strings(removed)
	want := append([]string(nil), planted...)
	sort.Strings(want)
	for _, p := range want {
		if i := sort.SearchStrings(removed, strings.TrimPrefix(p, own)); i == len(removed) || removed[i] != strings.TrimPrefix(p, own) {
			t.Errorf("the delete did not report %s; reported %v", strings.TrimPrefix(p, own), removed)
		}
	}
	for _, p := range keep {
		if len(entriesUnder(ff, p)) != 1 {
			t.Errorf("the delete removed %s, which is not under its id", p)
		}
	}
	if st := recordState(t, ctx, cat, "n"); st != layout.StateDeleted {
		t.Fatalf("record is %q, want deleted, kept at its name", st)
	}
	if st := recordState(t, ctx, cat, "other"); st != layout.StateDetached {
		t.Fatalf("the other volume's record is %q", st)
	}
}

func TestANamedDeleteRerunOnDeletedSweepsAgain(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	v := plantDetachedNamed(t, ctx, ff, cat, "n")
	own := "/blocks/ids/" + v.ID.String() + "/"
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err != nil {
		t.Fatal(err)
	}
	before := recordBytes(ff, "n")
	plantFile(ff, own+"pool/3/late") // a write that landed after Deleted
	w.reset()
	dres, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v))
	removed := dres.Removed
	if err != nil {
		t.Fatalf("rerun on Deleted: %v", err)
	}
	if len(removed) == 0 || removed[0] != "pool/3/late" {
		t.Fatalf("the rerun reported %v, want pool/3/late", removed)
	}
	if left := entriesUnder(ff, own); len(left) != 0 {
		t.Fatalf("the rerun left %v", left)
	}
	if !bytes.Equal(before, recordBytes(ff, "n")) {
		t.Fatal("the rerun wrote the record")
	}
	for _, s := range w.sent() {
		if !strings.HasPrefix(s, "delete "+strings.TrimSuffix(own, "/")) {
			t.Fatalf("the rerun sent %q", s)
		}
	}
}

func TestANamedDeleteInterruptedResumesAtTheSweep(t *testing.T) {
	ctx, ff, _, cat := namedCreateFixture(t)
	v := plantDetachedNamed(t, ctx, ff, cat, "n")
	own := "/blocks/ids/" + v.ID.String() + "/"
	for _, p := range []string{own + "pool/0/a", own + "root/b", own + "seg/c"} {
		plantFile(ff, p)
	}
	fail := errors.New("store went away")
	n := 0
	ff.failDelete = func(string) error { // the second delete of the sweep fails
		if n++; n == 2 {
			return fail
		}
		return nil
	}
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); !errors.Is(err, fail) {
		t.Fatalf("interrupted delete: %v", err)
	}
	if st := recordState(t, ctx, cat, "n"); st != layout.StateDeleting {
		t.Fatalf("after an interrupted sweep the record is %q, want deleting", st)
	}
	ff.failDelete = nil
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err != nil {
		t.Fatalf("rerun: %v", err)
	}
	if left := entriesUnder(ff, own); len(left) != 0 || recordState(t, ctx, cat, "n") != layout.StateDeleted {
		t.Fatalf("after the rerun: left %v", left)
	}
}

func TestANamedDeleteRefusesALiveRecordWithNoWrite(t *testing.T) {
	ctx, ff, w, cat := namedCreateFixture(t)
	v := plantDetachedNamed(t, ctx, ff, cat, "n")
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunClaim(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}); err != nil {
		t.Fatal(err)
	}
	own := "/blocks/ids/" + v.ID.String() + "/"
	plantFile(ff, own+"pool/0/a")
	w.reset()
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); !errors.Is(err, layout.ErrHolderActive) {
		t.Fatalf("delete of a Live, held record: %v, want ErrHolderActive", err)
	}
	if got := w.sent(); len(got) != 0 {
		t.Fatalf("a refused delete sent %v", got)
	}
	if len(entriesUnder(ff, own)) != 1 {
		t.Fatal("a refused delete removed an object")
	}
}
