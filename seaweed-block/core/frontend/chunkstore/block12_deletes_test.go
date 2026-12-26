package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The text's two deletes on an object-named volume.

// writeCounts is every filer write by kind, from now on.
type writeCounts struct {
	mu                   sync.Mutex
	head, other, deletes int
	outside              []string // lookups outside the volume's directory
	dir                  string
}

func (w *writeCounts) install(ff *fakeFiler, dir string) {
	w.dir = dir
	ff.failUpdate = func(p string) error {
		w.mu.Lock()
		defer w.mu.Unlock()
		if isRecordPath(p) {
			w.head++
		} else {
			w.other++
		}
		return nil
	}
	ff.beforeCreate = func(p string) {
		w.mu.Lock()
		defer w.mu.Unlock()
		if isRecordPath(p) {
			w.head++
		} else {
			w.other++
		}
	}
	ff.failDelete = func(p string) error {
		w.mu.Lock()
		w.deletes++
		w.mu.Unlock()
		return nil
	}
	ff.failLookup = func(p string) error {
		w.mu.Lock()
		if !strings.HasPrefix(p, dir) && !isRecordPath(p) { // the record is at names/<name>
			w.outside = append(w.outside, p)
		}
		w.mu.Unlock()
		return nil
	}
}

func (w *writeCounts) get() (head, other, deletes int, outside []string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.head, w.other, w.deletes, append([]string(nil), w.outside...)
}

// holderSnapshotDelete is a named volume's snapshot delete AS THE HOLDER'S
// ENTRY RUNS IT (core/host/volume, chunkControl.DeleteSnapshotAt): the
// kernel's one conditional write on the holder's store. There is no other
// path to that step.
func holderSnapshotDelete(ctx context.Context, cat *BCatalog, v VolumeRef, name string, gen uint64) (layout.Head, error) {
	st, err := cat.HolderStore(v)
	if err != nil {
		return layout.Head{}, err
	}
	return layout.RunDeleteNamedSnapshotAt(ctx, st, name, gen)
}

// At the catalog: the right g removes the name with ZERO store deletes and ZERO
// non-record writes; the next CleanNamed removes the snapshot-only objects;
// the current image reads back.
func TestDeleteNamedSnapshotLeavesTheStoreToCleaning(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	old := namedPut(t, ctx, r, 1, "snapshot-only")
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &old}); err != nil {
		t.Fatal(err)
	}
	cur := namedPut(t, ctx, r, 1, "current")
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &cur}); err != nil {
		t.Fatal(err)
	}
	h, _, _ := cat.ReadHead(ctx, v)
	g := h.Snapshots["s"].Gen
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	after, err := holderSnapshotDelete(ctx, cat, v, "s", g)
	heads, other, deletes, _ := w.get()
	if _, still := after.Snapshots["s"]; err != nil || still || heads != 1 || other != 0 || deletes != 0 {
		t.Fatalf("snapshot delete: %v, still %t, %d record writes, %d other writes, %d store deletes; want one record write only", err, still, heads, other, deletes)
	}
	if !objectPresent(t, cat, v, objectOf(t, old)) {
		t.Fatal("the snapshot delete removed an object itself")
	}
	ff.failUpdate, ff.beforeCreate, ff.failDelete, ff.failLookup = nil, nil, nil, nil
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	if objectPresent(t, cat, v, objectOf(t, old)) {
		t.Fatal("the snapshot-only object survived the next clean")
	}
	readBackAll(t, cat, v, map[uint64]string{1: "current"})
}

// The holder's snapshot delete goes through its binding: a stale holder (the
// record moved past it) is refused with no write.
func TestDeleteNamedSnapshotThroughTheBinding(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	a := namedPut(t, ctx, r, 1, "a")
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	h, _, _ := cat.ReadHead(ctx, v)
	g := h.Snapshots["s"].Gen
	// Another writer moves the record (a takeover) behind this holder's back.
	other, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	os, _ := other.Store(v)
	moved := h
	moved.Epoch, moved.Holder, moved.ClaimID = 2, "b", "k-b"
	if err := os.UpdateHead(ctx, h.Gen, moved, layout.CauseClaim); err != nil {
		t.Fatal(err)
	}
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	_, err = holderSnapshotDelete(ctx, cat, v, "s", g)
	heads, _, _, _ := w.get()
	got, _, _ := other.ReadHead(ctx, v) // a raw read: the stale holder's binding is lost
	if err == nil || got.Snapshots["s"].Gen != g || heads > 1 {
		t.Fatalf("a stale holder's snapshot delete: %v, snapshot kept %t, %d record writes; want refused, kept", err, got.Snapshots["s"].Gen == g, heads)
	}
}

// Refused busy while this holder has a session open, no write.
func TestDeleteNamedSnapshotBusyWithASessionOpen(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	a := namedPut(t, ctx, r, 1, "a")
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	h, _, _ := cat.ReadHead(ctx, v)
	g := h.Snapshots["s"].Gen
	namedPut(t, ctx, r, 2, "open") // a session is open
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	_, err := holderSnapshotDelete(ctx, cat, v, "s", g)
	heads, _, _, _ := w.get()
	if !errors.Is(err, layout.ErrBusy) || heads != 0 {
		t.Fatalf("snapshot delete with a session open: %v, %d record writes; want ErrBusy, none", err, heads)
	}
}

// detachNamed commits the volume Detached (the holder's clean stop).
func detachNamed(t *testing.T, ctx context.Context, r *LayoutRemote, lsn uint64) {
	t.Helper()
	h, err := r.GetHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exp := storage.ChunkHeadVersion{Gen: h.Gen, Epoch: 1}
	next := storage.ChunkHead{Epoch: 1, RemoteLSN: lsn, State: "detached"}
	none := map[uint64]*storage.ChunkRef{}
	if err := r.CheckCommitDelta(ctx, exp, next, none); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CASHeadDelta(ctx, exp, next, none); err != nil {
		t.Fatal(err)
	}
}

func listedObjects(t *testing.T, cat *BCatalog, v VolumeRef) []string {
	t.Helper()
	out, err := cat.listObjects(context.Background(), v)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// From Detached: Deleting, the sweep, Deleted; every object gone; HEAD and
// VOLUME kept; nothing outside the volume's directory is read (no master, no
// foreign owner, no intent or operation file).
func TestDeleteNamedVolumeFromDetached(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	detachNamed(t, ctx, r, 2)
	cli, err := NewBCatalog(ff, newFakeBlobs(), "/blocks") // not a holder
	if err != nil {
		t.Fatal(err)
	}
	cli.RefuseLiveWritesOfOthers()
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	_, err = cli.DeleteNamedVolume(ctx, v, delAt(t, ctx, cli, v))
	heads, _, _, outside := w.get()
	h, found, _ := cli.ReadHead(ctx, v) // a raw read (the holder's bound read answers from memory)
	if err != nil || !found || h.State != layout.StateDeleted || heads != 2 {
		t.Fatalf("delete from Detached: %v, record %q (found %t), %d record writes; want Deleted, two record writes, the record kept", err, h.State, found, heads)
	}
	if left := listedObjects(t, cat, v); len(left) != 0 {
		t.Fatalf("objects left after the sweep: %v", left)
	}
	if len(outside) != 0 {
		t.Fatalf("the delete read outside the volume's directory: %v", outside)
	}
}

// A Live record is refused, whether this process holds it or another
// does, with no write and no delete; the holder keeps serving (delete
// from Detached only; hand a served volume over first).
func TestDeleteNamedVolumeRefusesLive(t *testing.T) {
	for _, holder := range []bool{true, false} {
		t.Run(map[bool]string{true: "its own holder", false: "another process"}[holder], func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			a := namedPut(t, ctx, r, 1, "a")
			if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
				t.Fatal(err)
			}
			by := cat
			if !holder {
				cli, err := NewBCatalog(ff, newFakeBlobs(), "/blocks")
				if err != nil {
					t.Fatal(err)
				}
				cli.RefuseLiveWritesOfOthers()
				by = cli
			}
			w := &writeCounts{}
			w.install(ff, path.Join("/blocks", v.Dir()))
			_, err := by.DeleteNamedVolume(ctx, v, delAt(t, ctx, by, v))
			heads, other, deletes, _ := w.get()
			ff.failUpdate, ff.beforeCreate, ff.failDelete, ff.failLookup = nil, nil, nil, nil
			if !errors.Is(err, layout.ErrHolderActive) || heads != 0 || other != 0 || deletes != 0 {
				t.Fatalf("delete of a Live volume: %v, %d record writes, %d other writes, %d deletes; want ErrHolderActive, none", err, heads, other, deletes)
			}
			b := namedPut(t, ctx, r, 2, "after") // the holder goes on serving and cutting
			if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{2: &b}); err != nil {
				t.Fatalf("the holder after the refused delete: %v", err)
			}
		})
	}
}

// An interrupted sweep resumes from Deleting; a delete after Deleted is a
// replay (no write); a create landing after the sweep stays (a leak) and the
// record stays Deleted.
func TestDeleteNamedVolumeResumesAndReplays(t *testing.T) {
	ctx, ff, _, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	refs := map[uint64]*storage.ChunkRef{}
	for i := uint64(0); i < 4; i++ {
		ref := namedPut(t, ctx, r, i, string(rune('a'+i)))
		refs[i] = &ref
	}
	if err := namedCommit(ctx, r, 1, refs); err != nil {
		t.Fatal(err)
	}
	detachNamed(t, ctx, r, 2)
	cli, _ := NewBCatalog(ff, newFakeBlobs(), "/blocks")
	cli.RefuseLiveWritesOfOthers()
	n := 0
	ff.failDelete = func(p string) error {
		if n++; n > 2 {
			return errors.New("store unavailable")
		}
		return nil
	}
	if _, err := cli.DeleteNamedVolume(ctx, v, delAt(t, ctx, cli, v)); err == nil {
		t.Fatal("an interrupted sweep reported success")
	}
	ff.failDelete = nil
	if h, _, _ := cli.ReadHead(ctx, v); h.State != layout.StateDeleting {
		t.Fatalf("after the interruption HEAD is %q; want Deleting", h.State)
	}
	if _, err := cli.DeleteNamedVolume(ctx, v, delAt(t, ctx, cli, v)); err != nil {
		t.Fatalf("the rerun from Deleting: %v", err)
	}
	if h, _, _ := cli.ReadHead(ctx, v); h.State != layout.StateDeleted {
		t.Fatalf("after the rerun HEAD is %q; want Deleted", h.State)
	}
	if left := listedObjects(t, cli, v); len(left) != 0 {
		t.Fatalf("objects left: %v", left)
	}
	pool0 := path.Join("/blocks", v.Dir(), layout.PoolDir, "0")
	if err := ff.CreateEntry(ctx, pool0, &filerpb.Entry{Name: "late", Content: []byte("x")}, true); err != nil {
		t.Fatal(err)
	}
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	_, err := cli.DeleteNamedVolume(ctx, v, delAt(t, ctx, cli, v))
	heads, _, _, _ := w.get()
	if err != nil || heads != 0 {
		t.Fatalf("a delete after Deleted: %v, %d record writes; want no record write", err, heads)
	}
	// The rerun sweeps again, so an object that landed after Deleted goes.
	if left := listedObjects(t, cli, v); len(left) != 0 {
		t.Fatalf("a delete after Deleted left %v", left)
	}
}

// The sweep's licence: against a record that is Live, Detached or Deleted,
// or under another id, it deletes nothing.
func TestSweepNamedNeedsADeletingRecordOfItsId(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	if n, err := cat.sweepNamed(ctx, v); !errors.Is(err, ErrSweepLicence) || len(n) != 0 {
		t.Fatalf("sweep of a Live record: %v deleted, %v; want ErrSweepLicence, none", n, err)
	}
	otherID := v
	otherID.ID = newRef(t, "v").ID // the same name, another life
	if n, err := cat.sweepNamed(ctx, otherID); err == nil || len(n) != 0 {
		t.Fatalf("sweep under another id: %v deleted, %v; want refused, none", n, err)
	}
	if !objectPresent(t, cat, v, objectOf(t, a)) {
		t.Fatal("a refused sweep deleted an object")
	}
}

// After Deleted, an attach of the volume is refused, typed, with no record
// write and no store write.
func TestDeletedNamedVolumeAttachRefused(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	detachNamed(t, ctx, r, 2)
	if _, err := cat.DeleteNamedVolume(ctx, v, delAt(t, ctx, cat, v)); err != nil {
		t.Fatal(err)
	}
	s, _ := cat.Store(v)
	w := &writeCounts{}
	w.install(ff, path.Join("/blocks", v.Dir()))
	geo := layout.Geometry{SizeBytes: 2 * layout.ShardSize * 4096, BlockSize: 4096, ChunkBytes: 4096}
	// The birth decides the path: a named volume's attach is StartAt at a
	// version; a Deleted record is at no version it can open.
	h, _, _ := s.ReadHead(ctx)
	_, err := layout.StartAt(ctx, s, "c", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k-c", Fresh: true, CanStartFrom: anyStart}, layout.At{VolumeID: h.VolumeID, Gen: h.Gen})
	heads, other, deletes, _ := w.get()
	if err == nil || heads != 0 || other != 0 || deletes != 0 {
		t.Fatalf("attach of a Deleted volume: %v, %d record writes, %d other writes, %d deletes; want refused, none", err, heads, other, deletes)
	}
}

// Retention on a named volume: an expired, unpinned
// snapshot with no session open is retired by name and g (the same one
// record write), and the next CleanNamed removes its objects; with a session
// open it is kept (busy).
func TestRetainRetiresAnExpiredNamedSnapshot(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	// Two scheduled snapshots whose schedule keeps 1: the older one is past
	// its schedule's count. (A named volume's policy cannot be set and a
	// stray RETENTION entry is not read: the pass runs on the named rule.)
	keep1 := map[string]string{retain.LabelScheduleKeep: "1"}
	old := namedPut(t, ctx, r, 1, "expired-only")
	r.SetSnapshot("old", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassScheduled, Labels: keep1}, 0)
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &old}); err != nil {
		t.Fatal(err)
	}
	cur := namedPut(t, ctx, r, 1, "current")
	r.SetSnapshot("new", layout.SnapshotMeta{CreatedNs: 2, Class: layout.ClassScheduled, Labels: keep1}, 0)
	if err := namedCommit(ctx, r, 2, map[uint64]*storage.ChunkRef{1: &cur}); err != nil {
		t.Fatal(err)
	}
	namedPut(t, ctx, r, 3, "open") // a session open: retention keeps it
	if res, err := cat.Retain(ctx, v, time.Unix(0, 10), false); err != nil || len(res.Deleted) != 0 {
		t.Fatalf("retention with a session open: %+v %v; want nothing retired", res.Deleted, err)
	}
	abort(t, ctx, r)
	res, err := cat.Retain(ctx, v, time.Unix(0, 10), false)
	if err != nil || len(res.Deleted) != 1 || res.Deleted[0] != "old" {
		t.Fatalf("retention of a scheduled snapshot past its schedule's count: %+v %v; want old retired", res, err)
	}
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	if objectPresent(t, cat, v, objectOf(t, old)) {
		t.Fatal("the retired snapshot's object survived the next clean")
	}
	readBackAll(t, cat, v, map[uint64]string{1: "current"})
}
