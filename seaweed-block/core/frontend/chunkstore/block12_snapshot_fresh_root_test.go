package chunkstore

import (
	"context"
	"errors"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A snapshot of a named volume born by the create, before any cut, writes
// exactly one object (its session's empty root) and never names the birth's
// empty image; a cold reader reads it before and after cleaning.
func TestNamedSnapshotOfABornVolumeWritesOneFreshRoot(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	before, _, err := cat.ReadHead(ctx, v)
	if err != nil || before.Current == nil || *before.Current != layout.EmptyRoot {
		t.Fatalf("born record: current %v %v; want the birth's empty image", before.Current, err)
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
	if creates != 1 || s.Root == layout.EmptyRoot || s.Root.SessionGen == 0 || h.Position != before.Position {
		t.Fatalf("snapshot of a born volume: root %s, %d objects created, position %d -> %d; want one fresh session root, position kept", s.Root, creates, before.Position, h.Position)
	}
	readSnapshotBack(t, cat, v, "s", map[uint64]string{}) // a cold reader, before cleaning
	if _, err := cat.CleanNamed(ctx, v); err != nil {
		t.Fatal(err)
	}
	readSnapshotBack(t, cat, v, "s", map[uint64]string{}) // and after it: cleaning kept the root
}

// The released line's refusal survives: a snapshot requested after a write
// was acknowledged, while HEAD's image is still older (no cut has carried the
// write), is refused; it never names the older image. HEAD is unchanged.
func TestNamedSnapshotNeverNamesAnImageOlderThanItsRequest(t *testing.T) {
	ctx, ff, cat, v, r := namedVolume(t)
	poolDirs(t, ff, v)
	before, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, before.Position+1)
	if err := r.CommitPendingSnapshot(ctx); !errors.Is(err, storage.ErrChunkHeadPrecondition) {
		t.Fatalf("snapshot requested after an acknowledged write, HEAD older: %v; want ErrChunkHeadPrecondition", err)
	}
	h, _, err := cat.ReadHead(ctx, v)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Snapshots["s"]; ok || h.Position != before.Position || *h.Current != *before.Current {
		t.Fatalf("refused snapshot changed HEAD: %+v", h)
	}
}

// The snapshot's root is a real object: with it missing, the snapshot's
// reader (a cold named reader) fails closed; it is never derived as empty.
func TestNamedSnapshotWithItsRootMissingFailsTheRead(t *testing.T) {
	for _, written := range []bool{false, true} {
		t.Run(map[bool]string{false: "born", true: "written"}[written], func(t *testing.T) {
			ctx, ff, cat, v, r := namedVolume(t)
			poolDirs(t, ff, v)
			if written {
				a := namedPut(t, ctx, r, 1, "a")
				if err := namedCommit(ctx, r, 1, map[uint64]*storage.ChunkRef{1: &a}); err != nil {
					t.Fatal(err)
				}
			}
			r.SetSnapshot("s", layout.SnapshotMeta{CreatedNs: 1, Class: layout.ClassSemantic}, 0)
			if err := r.CommitPendingSnapshot(ctx); err != nil {
				t.Fatal(err)
			}
			h, _, err := cat.ReadHead(ctx, v)
			if err != nil {
				t.Fatal(err)
			}
			root := h.Snapshots["s"].Root
			removeObject(t, ff, root.String())
			s, err := cat.Store(v)
			if err != nil {
				t.Fatal(err)
			}
			rd, err := readerOf(v, s)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := rd.Open(context.Background(), root); err == nil {
				t.Fatalf("snapshot root %s missing, yet its reader opened it", root)
			}
		})
	}
}

// removeObject deletes the one store entry whose name is name.
func removeObject(t *testing.T, ff *fakeFiler, name string) {
	t.Helper()
	ff.mu.Lock()
	var hits []string
	for p := range ff.entries {
		if path.Base(p) == name && !strings.Contains(p, layout.NamedRecordDir) {
			hits = append(hits, p)
		}
	}
	ff.mu.Unlock()
	if len(hits) != 1 {
		t.Fatalf("entries named %s: %v; want one", name, hits)
	}
	if err := ff.DeleteEntry(context.Background(), path.Dir(hits[0]), path.Base(hits[0]), nil); err != nil {
		t.Fatal(err)
	}
}
