package durable

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// refusedRestore: a restore on root, under the host name host, is refused
// for good with zero record writes and no service, by the named check, the
// refusal showing the record's copy id.
func refusedRestore(t *testing.T, f *openAtFiler, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, root, host string, r layout.Restore, want error, branch, recordsCopy string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	before := sentCount(f)
	p := openAtProvider(t, root, cat, ref, host, noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	err := p.RecoverAt(ctx, "v1", r)
	if !errors.Is(err, ErrNamedOpeningRefused) || !errors.Is(err, want) {
		t.Fatalf("the restore on %s as %s: %v; want refused for good by %v", root, host, err, want)
	}
	if n := sentCount(f) - before; n != 0 {
		t.Fatalf("the refused restore sent %d record writes; want none", n)
	}
	if !strings.Contains(err.Error(), branch) || !strings.Contains(err.Error(), recordsCopy) {
		t.Fatalf("the refusal does not say which check refused (%q) or the record's copy id (%s): %v", branch, recordsCopy, err)
	}
	if aerr := p.Backend("v1").AdmitsIO(); aerr == nil {
		t.Fatal("the refused restore admits I/O: it serves")
	}
	_ = p.Close()
	return err
}

// sameCopyText: a refusal shown to a root that IS the copy the record names
// identifies the record's host and gives none of the advice for ANOTHER
// copy ("not that copy", the rule not to start from this root, writes "given up"): the same copy
// under another host name has lost nothing.
func sameCopyText(t *testing.T, what string, err error, recordsHost string) {
	t.Helper()
	if !strings.Contains(err.Error(), `host "`+recordsHost+`"`) {
		t.Fatalf("%s: the refusal does not identify the record's host %s: %v", what, recordsHost, err)
	}
	for _, wrong := range []string{"not that copy", "do not start the volume from this root", "are given up"} {
		if strings.Contains(err.Error(), wrong) {
			t.Fatalf("%s: the refusal of the SAME copy carries the other copy's advice %q: %v", what, wrong, err)
		}
	}
}

// THE COPY THE RECORD NAMES IS NEVER RESTORED ON (keyed
// on the copy id alone, whatever the host, checked
// first). A is fenced and its record is Live at (u, g, h). The restore run:
//
//	on A with its original root        refused, zero writes, no service: it
//	                                   would restart and serve the bytes after
//	                                   P under the old history and token;
//	on A's root under ANOTHER host     refused the same way: with "this host"
//	name (the root carried to another  in the test it would fall to "unchanged"
//	machine, or the host renamed)      and send a restore with the old copy id;
//	on a copy whose claim landed but   THE DECIDING FORM: the copy is fresh and
//	which crashed before its mark,     unmarked at the record's position, so
//	under another host name            only the copy check stops it;
//	on a FRESH root under A's NAME     lands at P with a new copy id (a
//	                                   replaced disk); A's old root is then
//	                                   refused for good and told what the
//	                                   record shows.
func TestBlock12ARestoreIsNeverRunOnTheCopyTheRecordNames(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	t.Run("the original root, on the old host and under another host name", func(t *testing.T) {
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, r, shown, _, rootA := deadLiveOn(t, f)
		for _, host := range []string{"srv-a", "srv-b"} {
			err := refusedRestore(t, f, cat, ref, rootA, host, r, layout.ErrRestoreOnRecordsCopy, "the restore's copy check", shown.ClaimID)
			sameCopyText(t, "the restore on the original root as "+host, err, "srv-a")
		}
		// The same root under another host name, STARTED BY NAME: refused, zero
		// writes, and told that it IS the record's copy and which host to start
		// it as; not that its writes are given up.
		before := sentCount(f)
		moved := openAtProvider(t, rootA, cat, ref, "srv-b", noMaster)
		if _, err := moved.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		err := moved.OpenAt(ctx, "v1", r.At)
		if !errors.Is(err, ErrNamedOpeningRefused) || sentCount(f) != before {
			t.Fatalf("the original root started by name as srv-b: %v, %d record writes; want refused for good and none", err, sentCount(f)-before)
		}
		if !strings.Contains(err.Error(), "IS the copy the record names") || !strings.Contains(err.Error(), `start the volume by name as host "srv-a"`) {
			t.Fatalf("the original root started by name as srv-b is not told it is the record's copy and where to start it: %v", err)
		}
		sameCopyText(t, "the original root started by name as srv-b", err, "srv-a")
		_ = moved.Close()
		if h, _, _ := cat.ReadHead(ctx, ref); h.Gen != shown.Gen || h.History() != shown.History() || h.Holder != "srv-a" {
			t.Fatalf("the record after the refused restores: gen %d history %d holder %q; want unchanged", h.Gen, h.History(), h.Holder)
		}
	})

	t.Run("a copy whose claim landed and which crashed before its mark, under another host name", func(t *testing.T) {
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, _, at, _ := movedNamed(t, f)
		rootX := t.TempDir()
		x := openAtProvider(t, rootX, cat, ref, "srv-x", noMaster)
		if _, err := x.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		f.armed.Store(true) // the claim lands, its answer is lost: X stops before it marks its store
		if err := x.OpenAt(ctx, "v1", at); err == nil {
			t.Fatal("setup: the claim whose answer is lost reported success")
		}
		x.mu.Lock()
		ws := x.volumes["v1"].storage.(*storage.WALStore)
		cx, fresh, _ := ws.LayoutIdentity()
		marked, _ := ws.ChunkStateMarker()
		pos, _, _ := ws.Boundaries()
		x.mu.Unlock()
		_ = x.Close()
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil || h.State != layout.StateLive || h.Holder != "srv-x" || h.ClaimID != cx {
			t.Fatalf("setup: the record %+v (%v); want Live, held by srv-x with this copy", h, err)
		}
		if !fresh || marked || pos != h.Position {
			t.Fatalf("setup: X's copy is fresh=%t marked=%t at %d (the record at %d); want fresh, unmarked, at the record's position: the deciding form", fresh, marked, pos, h.Position)
		}
		r := layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History(), OldHolder: "srv-x", Fenced: layout.FencedLinks}
		err = refusedRestore(t, f, cat, ref, rootX, "srv-b", r, layout.ErrRestoreOnRecordsCopy, "the restore's copy check", cx)
		sameCopyText(t, "the restore on the unmarked copy as srv-b", err, "srv-x")
		if n, _, _ := cat.ReadHead(ctx, ref); n.Gen != h.Gen || n.ClaimID != cx || n.History() != h.History() {
			t.Fatalf("the record after the refused restore: gen %d copy %q history %d; want unchanged", n.Gen, n.ClaimID, n.History())
		}
	})

	t.Run("a fresh root under the old host's name", func(t *testing.T) {
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, r, shown, data, rootA := deadLiveOn(t, f)
		root := t.TempDir()
		p := openAtProvider(t, root, cat, ref, "srv-a", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.RecoverAt(ctx, "v1", r); err != nil {
			t.Fatalf("the restore on a fresh root under the old host's name: %v", err)
		}
		p.mu.Lock()
		y, _, _ := p.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
		p.mu.Unlock()
		if y == shown.ClaimID {
			t.Fatal("the fresh root has the old copy's id")
		}
		restoredAndServing(t, p, cat, ref, shown, "srv-a", y, data)
		_ = p.Close()
		// A's old root coming back, started by name at the version it knew: told what the record shows.
		before := sentCount(f)
		old := openAtProvider(t, rootA, cat, ref, "srv-a", noMaster)
		if _, err := old.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		err := old.OpenAt(ctx, "v1", r.At)
		if !errors.Is(err, ErrNamedOpeningRefused) || sentCount(f) != before {
			t.Fatalf("the old root after the restore: %v, %d record writes; want refused for good and none", err, sentCount(f)-before)
		}
		for _, shownText := range []string{"copy id " + y, "history 1", layout.WhereACopyMayBe, "THE OPERATOR RULE: do not start the volume from this root again", "given up"} {
			if !strings.Contains(err.Error(), shownText) {
				t.Fatalf("the old root's refusal does not say %q: %v", shownText, err)
			}
		}
		// It states a rule for the operator, not an impossibility: the product
		// refuses a copy it can tell has served, not every old copy (an old copy
		// that never attached is admitted once the volume is paused:
		// TestBlock12AfterARestoreAnUnmarkedOldCopyReadsTheRecordsBytes).
		if strings.Contains(err.Error(), "never reused") || strings.Contains(err.Error(), "only by the operator's recovery") {
			t.Fatalf("the old root's refusal states an impossibility the product does not enforce: %v", err)
		}
		// WHAT THIS COPY LOST IS NOT TIED TO THE RECORD's POSITION NOW:
		// the old holder lost its writes from the
		// takeover position on, and the record's position has moved since (X
		// loses 11, Y advances to 20). And another holder alone never justifies
		// a restore: the text names it only for a holder that is gone and fenced.
		if strings.Contains(err.Error(), "after the record's position") {
			t.Fatalf("the old root's refusal ties what it lost to the record's current position: %v", err)
		}
		if !strings.Contains(err.Error(), "Any writes that only this copy holds are given up") || !strings.Contains(err.Error(), "only when the holder the record names is gone and fenced") {
			t.Fatalf("the old root's refusal does not state the loss without a position, or offers a restore without its condition: %v", err)
		}
	})
}

// THE SECOND RESTORE (text-and-tests, outside the model's signed
// rows: the module checks one restore per run). The record is stranded as the
// rerun test's control strands it: the first root's restore landed (history
// h+1, naming copy x) and its process never attached. The cure when that root
// is believed gone is a second restore from a fresh root: it lands at history
// h+2 naming copy z. Then the first root comes back and is started with that
// second restore's arguments: to it the record reads "id u, history (h+1)+1,
// Live, this host": everything of "its own result" but the copy id. It is
// REFUSED BY THE DISPATCH's VERSION CHECK, final, zero writes, the refusal
// naming the record's copy z.
func TestBlock12ASecondRestoreDoesNotReopenTheFirstRoot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, r, shown, data := deadLive(t, f)

	// The first restore lands, its answer lost; its process never attaches.
	root1 := t.TempDir()
	rel, done := holdNext(f)
	p := openAtProvider(t, root1, cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.RecoverAt(ctx, "v1", r); err == nil || !errors.Is(err, ErrOpeningStopped) {
		t.Fatalf("setup: the first restore: %v; want the opening stopped", err)
	}
	p.mu.Lock()
	x, _, _ := p.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
	p.mu.Unlock()
	_ = p.Close()
	if err := landed(t, rel, done); err != nil {
		t.Fatalf("setup: the first restore did not land: %v", err)
	}
	h1, _, err := cat.ReadHead(ctx, ref)
	if err != nil || h1.ClaimID != x || h1.History() != shown.History()+1 || h1.Holder != "srv-t" {
		t.Fatalf("setup: the stranded record %+v (%v); want srv-t, copy %s, history %d", h1, err, x, shown.History()+1)
	}

	// The second restore, from the stranded record, on a fresh root.
	r2 := layout.Restore{At: layout.At{VolumeID: h1.VolumeID, Gen: h1.Gen}, History: h1.History(), OldHolder: "srv-t", Fenced: layout.FencedOff}
	root3 := t.TempDir()
	q := openAtProvider(t, root3, cat, ref, "srv-t", noMaster)
	if _, err := q.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := q.RecoverAt(ctx, "v1", r2); err != nil {
		t.Fatalf("the second restore from the stranded record: %v", err)
	}
	q.mu.Lock()
	z, _, _ := q.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
	q.mu.Unlock()
	restoredAndServing(t, q, cat, ref, h1, "srv-t", z, data)
	_ = q.Close()
	if h2, _, _ := cat.ReadHead(ctx, ref); h2.History() != shown.History()+2 || h2.ClaimID != z {
		t.Fatalf("after the second restore: history %d copy %q; want history %d, copy %s", h2.History(), h2.ClaimID, shown.History()+2, z)
	}

	// The first root, started with the second restore's arguments.
	err = refusedRestore(t, f, cat, ref, root1, "srv-t", r2, layout.ErrNotAtRestore, "the restore's version check", z)
	if !strings.Contains(err.Error(), "this local copy is not that copy") {
		t.Fatalf("the first root, ANOTHER copy than the record's, is not told so: %v", err)
	}
}

// "ITS OWN RESULT" NEEDS A REAL EARLIER RESTORE, with the real provider:
// the two retries that cannot be are
// refused with ZERO record writes and NO SERVICE; a genuine landed retry
// still restarts after the restored holder cut again.
//
//	wrap     the dead holder's original marked root, the history number typed
//	         as the largest number (plus one would wrap to the record's 0);
//	same g   the restored copy, the record's CURRENT generation typed with
//	         the history number one below the record's: no restore from that
//	         generation has landed.
func TestBlock12ARestoreRetryNeedsARealEarlierRestore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	t.Run("wrap", func(t *testing.T) {
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, r, shown, _, rootA := deadLiveOn(t, f)
		r.History = ^uint64(0)
		_ = refusedRestore(t, f, cat, ref, rootA, "srv-a", r, layout.ErrRestoreOnRecordsCopy, "the restore's copy check", shown.ClaimID)
		// An OLDER generation typed: only the history test (compared without
		// adding) stands between the original copy and a restart.
		r.At.Gen--
		_ = refusedRestore(t, f, cat, ref, rootA, "srv-a", r, layout.ErrRestoreOnRecordsCopy, "the restore's copy check", shown.ClaimID)
		if h, _, _ := cat.ReadHead(ctx, ref); h.Gen != shown.Gen || h.History() != shown.History() {
			t.Fatalf("the record after the refused retry: gen %d history %d; want unchanged", h.Gen, h.History())
		}
	})

	restored := func(t *testing.T) (*openAtFiler, *chunkstore.BCatalog, chunkstore.VolumeRef, layout.Restore, layout.Head, []byte, string, string, *DurableProvider) {
		t.Helper()
		f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
		cat, ref, r, shown, data := deadLive(t, f)
		root := t.TempDir()
		p := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := p.RecoverAt(ctx, "v1", r); err != nil {
			t.Fatalf("setup: the restore: %v", err)
		}
		p.mu.Lock()
		x, _, _ := p.volumes["v1"].storage.(*storage.WALStore).LayoutIdentity()
		p.mu.Unlock()
		return f, cat, ref, r, shown, data, root, x, p
	}

	t.Run("same g", func(t *testing.T) {
		f, cat, ref, _, _, _, root, x, p := restored(t)
		_ = p.Close()
		h, _, err := cat.ReadHead(ctx, ref)
		if err != nil || h.History() == 0 {
			t.Fatalf("setup: the restored record %+v (%v)", h, err)
		}
		typed := layout.Restore{At: layout.At{VolumeID: h.VolumeID, Gen: h.Gen}, History: h.History() - 1, OldHolder: "srv-a", Fenced: layout.FencedOff}
		_ = refusedRestore(t, f, cat, ref, root, "srv-t", typed, layout.ErrRestoreOnRecordsCopy, "the restore's copy check", x)
		if n, _, _ := cat.ReadHead(ctx, ref); n.Gen != h.Gen {
			t.Fatalf("the record after the refused retry: gen %d; want %d", n.Gen, h.Gen)
		}
	})

	t.Run("a genuine landed retry after later cuts", func(t *testing.T) {
		f, cat, ref, r, shown, data, root, x, p := restored(t)
		later := bytes.Repeat([]byte{0x3c}, 4096)
		if _, err := p.Backend("v1").Write(ctx, 8192, later); err != nil {
			t.Fatal(err)
		}
		if _, err := p.CutVolume(ctx, "v1", 0); err != nil {
			t.Fatalf("setup: the restored holder's cut: %v", err)
		}
		_ = p.Close()
		cutAt, _, _ := cat.ReadHead(ctx, ref)
		if cutAt.Gen <= r.At.Gen+1 || cutAt.Position == shown.Position {
			t.Fatalf("setup: the record after the later cut: gen %d position %d; want it moved on since the restore", cutAt.Gen, cutAt.Position)
		}
		before := sentCount(f)
		q := openAtProvider(t, root, cat, ref, "srv-t", noMaster)
		if _, err := q.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		if err := q.RecoverAt(ctx, "v1", r); err != nil {
			t.Fatalf("the rerun of the landed restore after a later cut: %v; want rule 4's restart", err)
		}
		h, _, _ := cat.ReadHead(ctx, ref)
		if n := sentCount(f) - before; n != 1 || h.History() != shown.History()+1 || h.ClaimID != x || h.Gen != cutAt.Gen+1 {
			t.Fatalf("the rerun: %d record writes, history %d, copy %q, gen %d; want one restart write, history %d, copy %s, gen %d", n, h.History(), h.ClaimID, h.Gen, shown.History()+1, x, cutAt.Gen+1)
		}
		got := make([]byte, 4096)
		if _, err := q.Backend("v1").Read(ctx, 0, got); err != nil || !bytes.Equal(got, data) {
			t.Fatalf("block 0 after the rerun: %v", err)
		}
		if _, err := q.Backend("v1").Read(ctx, 8192, got); err != nil || !bytes.Equal(got, later) {
			t.Fatalf("the restored holder's own later block after the rerun: %v; want its bytes", err)
		}
	})
}

// THE FENCE STATEMENT IS CHECKED BEFORE ANY READ, at the provider's entry too
// (the provider's opening reads the
// record and can seed before the kernel's own check). The store here answers
// NO record read: a restore with no fence statement, or another word, is
// still refused FOR GOOD by the fence check (not stopped by a failed read),
// nothing is seeded, nothing is written, nothing serves. With the statement
// the same store stops the opening at its first read.
func TestBlock12ARestoreChecksTheFenceStatementBeforeAnyRead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	f := &openAtFiler{MemFiler: chunkstore.NewMemFiler()}
	cat, ref, r, _, _ := deadLive(t, f)
	f.readsFailing.Store(true) // from here no record read is answered
	for _, word := range []string{"", "yes", "OFF", "off "} {
		p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
		if _, err := p.EnsureStorage("v1"); err != nil {
			t.Fatal(err)
		}
		bad := r
		bad.Fenced = word
		before := sentCount(f)
		err := p.RecoverAt(ctx, "v1", bad)
		if !errors.Is(err, layout.ErrRestoreUnfenced) || !errors.Is(err, ErrNamedOpeningRefused) || sentCount(f) != before {
			t.Fatalf("a restore with the fence statement %q on a store that answers no read: %v, %d record writes; want refused for good by the fence check, before any read, and none", word, err, sentCount(f)-before)
		}
		p.mu.Lock()
		pos, _, _ := p.volumes["v1"].storage.(*storage.WALStore).Boundaries()
		p.mu.Unlock()
		if pos != 0 {
			t.Fatalf("the unfenced restore seeded its copy to %d", pos)
		}
		if aerr := p.Backend("v1").AdmitsIO(); aerr == nil {
			t.Fatal("the unfenced restore admits I/O")
		}
		_ = p.Close()
	}
	// The control: with the statement, this store's first read is reached and fails.
	p := openAtProvider(t, t.TempDir(), cat, ref, "srv-t", noMaster)
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.RecoverAt(ctx, "v1", r); err == nil || errors.Is(err, layout.ErrRestoreUnfenced) || errors.Is(err, ErrNamedOpeningRefused) {
		t.Fatalf("a fenced restore on a store that answers no read: %v; want the failed read, not a final refusal", err)
	}
}
