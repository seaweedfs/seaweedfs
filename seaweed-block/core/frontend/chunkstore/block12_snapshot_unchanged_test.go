package chunkstore

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A snapshot with no guest write since the last cut, on a named volume,
// commits ONE FRESH root written by its own session: not the root the base
// already was. Position and content are unchanged by it; cleaning keeps it
// and it reads back cold. HEAD's manifest size stays, known (v1.1 sizes) or
// unknown (the fresh root has the base's bytes).
func TestNamedUnchangedSnapshotWritesOneFreshRoot(t *testing.T) {
	for _, sizes := range []bool{false, true} {
		t.Run(map[bool]string{false: "size-unknown", true: "size-known"}[sizes], func(t *testing.T) {
			manifestSizesTestOverride = func() bool { return sizes }
			t.Cleanup(func() { manifestSizesTestOverride = nil })
			unchangedSnapshot(t, sizes)
		})
	}
}

func unchangedSnapshot(t *testing.T, sizes bool) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	a := namedPut(t, ctx, r, 1, "a")
	if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
		t.Fatal(err)
	}
	before, _, err := cat.ReadHead(ctx, v)
	if err != nil || before.Current == nil {
		t.Fatalf("HEAD after the cut: %v %v", before.Current, err)
	}
	w := &recordWrites{}
	w.install(ff)
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := r.CommitPendingSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	_, creates := w.counts()
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	s := h.Snapshots["s"]
	if s.Root == *before.Current || s.Root.SessionGen == 0 || s.Root.Hash != before.Current.Hash || *h.Current != s.Root || creates != 1 {
		t.Fatalf("unchanged snapshot: root %s, current %s, %d objects created; want one fresh session root of %s's bytes, also current", s.Root, *h.Current, creates, *before.Current)
	}
	if h.Position != before.Position {
		t.Fatalf("snapshot moved the position %d -> %d", before.Position, h.Position)
	}
	if sizes != (before.CurrentBytes != nil) || (h.CurrentBytes == nil) != (before.CurrentBytes == nil) || h.CurrentBytes != nil && *h.CurrentBytes != *before.CurrentBytes {
		t.Fatalf("current manifest size %v, before %v; want kept", h.CurrentBytes, before.CurrentBytes)
	}
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	readSnapshotBack(t, cat, v, "s", map[uint64]string{1: "a"})
}

// The same before the first cut: the snapshot names a session-named empty
// root, which cleaning keeps and a cold reader opens.
func TestNamedSnapshotBeforeTheFirstCutNamesASessionRoot(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
	if err := r.CommitPendingSnapshot(ctx); err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	s := h.Snapshots["s"]
	if s.Root.SessionGen == 0 || h.Current == nil || *h.Current != s.Root {
		t.Fatalf("snapshot before the first cut: root %s (current %v); want a session-named root, also current", s.Root, h.Current)
	}
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	readSnapshotBack(t, cat, v, "s", map[uint64]string{})
}

// readSnapshotBack reads, through a cold reader, every chunk the snapshot
// names and checks it is exactly want.
func readSnapshotBack(t *testing.T, cat *BCatalog, v VolumeRef, name string, want map[uint64]string) {
	t.Helper()
	ctx := t.Context()
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	rd, err := readerOf(v, s)
	if err != nil {
		t.Fatal(err)
	}
	got := map[uint64]string{}
	var readErr error
	if err := rd.EachRef(ctx, h.Snapshots[name].Root, layout.AllShards, func(i uint64, ref layout.Ref) bool {
		b, err := rd.ReadRef(ctx, ref)
		if err != nil {
			readErr = err
			return false
		}
		got[i] = string(b)
		return true
	}); err != nil || readErr != nil {
		t.Fatalf("cold read of snapshot %s: %v %v", name, err, readErr)
	}
	if len(got) != len(want) {
		t.Fatalf("snapshot %s reads %v; want %v", name, got, want)
	}
	for i, d := range want {
		if got[i] != d {
			t.Fatalf("snapshot %s reads %v; want %v", name, got, want)
		}
	}
}
