package chunkstore

// A delete releases the volume from the restore source its durable record
// names, whatever its roots still reference: a target restored from a
// snapshot with no data references no chunk of the source.

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// recordedAuthority is a delete authority whose record names src.
type recordedAuthority struct {
	okDeleteAuthority
	src VolumeRef
}

func (a recordedAuthority) RecordedSource(context.Context) (VolumeRef, bool, error) {
	return a.src, true, nil
}

// commitEmptySnapshot makes v's image empty and names a snapshot of it.
func commitEmptySnapshot(t *testing.T, c *BCatalog, v VolumeRef, name string) {
	t.Helper()
	ctx := context.Background()
	s, err := c.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	if _, err := layout.Start(ctx, s, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "s/r"}, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k", Fresh: true, CanStartFrom: anyStart}); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunBegin(ctx, s, me, "s1"); err != nil {
		t.Fatal(err)
	}
	next := map[uint64]layout.Ref{}
	root, segs, err := layout.Build(next)
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range segs {
		if err := layout.EnsureObject(ctx, s, n.Path(), b, "s1"); err != nil {
			t.Fatal(err)
		}
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := layout.EnsureObject(ctx, s, rn.Path(), rb, "s1"); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunCommit(ctx, s, s, v.Name, me, layout.CommitRequest{Session: "s1", Next: next, Position: 1, Snapshot: name}, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
}

// emptyRestore is a source with an empty snapshot and a target restored
// from it.
func emptyRestore(t *testing.T) (*BCatalog, VolumeRef, VolumeRef) {
	t.Helper()
	ctx := context.Background()
	c, err := NewBCatalog(newFakeFiler(), newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	src, tgt := newRef(t, "src"), newRef(t, "t")
	if _, err := c.CreateVolume(ctx, src, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitEmptySnapshot(t, c, src, "empty")
	if _, err := c.Restore(ctx, src, "empty", tgt); err != nil {
		t.Fatalf("restore: %v", err)
	}
	if _, err := c.DeleteSnapshot(ctx, src, "empty"); !errors.Is(err, layout.ErrHasDependents) {
		t.Fatalf("delete the depended-on snapshot: %v; want ErrHasDependents", err)
	}
	return c, src, tgt
}

func TestBCatalog_DeleteReleasesTheRecordedSourceOfAnEmptyRestore(t *testing.T) {
	ctx := context.Background()
	c, src, tgt := emptyRestore(t)
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: src}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	if _, err := c.DeleteSnapshot(ctx, src, "empty"); err != nil {
		t.Fatalf("delete the source's snapshot after its target's delete: %v; want released", err)
	}
}

// A recorded source that no longer has a HEAD has nothing to release: the
// delete goes on.
func TestBCatalog_DeleteGoesOnPastARecordedSourceWithoutHead(t *testing.T) {
	ctx := context.Background()
	c, _, tgt := emptyRestore(t)
	gone := newRef(t, "gone")
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: gone}); err != nil {
		t.Fatalf("delete with a recorded source without HEAD: %v; want deleted", err)
	}
	if h, _, err := c.ReadHead(ctx, tgt); err != nil || h.State != layout.StateDeleted {
		t.Fatalf("target HEAD after delete: %+v %v; want deleted", h, err)
	}
}

// A recorded source that does not list the volume is not written.
func TestBCatalog_DeleteLeavesARecordedSourceThatDoesNotListIt(t *testing.T) {
	ctx := context.Background()
	c, src, tgt := emptyRestore(t)
	other := newRef(t, "other")
	if _, err := c.CreateVolume(ctx, other, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	before, _, err := c.ReadHead(ctx, other)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: other}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	if after, _, err := c.ReadHead(ctx, other); err != nil || after.Gen != before.Gen {
		t.Fatalf("unrelated source HEAD gen %d -> %d (%v); want unwritten", before.Gen, after.Gen, err)
	}
	// The real source keeps its dependent: the record named another volume.
	if _, err := c.DeleteSnapshot(ctx, src, "empty"); !errors.Is(err, layout.ErrHasDependents) {
		t.Fatalf("delete the real source's snapshot: %v; want ErrHasDependents", err)
	}
}

// A target whose every block was overwritten names no chunk of its source
// either; the delete releases it from the recorded source.
func TestBCatalog_DeleteReleasesTheRecordedSourceOfAnOverwrittenRestore(t *testing.T) {
	ctx := context.Background()
	c, err := NewBCatalog(newFakeFiler(), newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	src, tgt := newRef(t, "src"), newRef(t, "t")
	if _, err := c.CreateVolume(ctx, src, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, c, src, []byte("source data"), "daily")
	if _, err := c.Restore(ctx, src, "daily", tgt); err != nil {
		t.Fatalf("restore: %v", err)
	}
	overwriteTarget(t, c, tgt, []byte("target data"))
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: src}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	if _, err := c.DeleteSnapshot(ctx, src, "daily"); err != nil {
		t.Fatalf("delete the source's snapshot after its overwritten target's delete: %v; want released", err)
	}
}

// overwriteTarget replaces tgt's only chunk, restored from its source, with
// one of its own, as a holder's commit does.
func overwriteTarget(t *testing.T, c *BCatalog, tgt VolumeRef, data []byte) {
	t.Helper()
	ctx := context.Background()
	ts, err := c.Store(tgt)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	if _, err := layout.Start(ctx, ts, okClaimLease{}, layout.HolderID{Epoch: 1, Holder: "s/r"}, layout.LocalRoot{Geometry: layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, ClaimID: "k", Fresh: true, CanStartFrom: anyStart}); err != nil {
		t.Fatal(err)
	}
	h, _, err := ts.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunBegin(ctx, ts, me, "s2"); err != nil {
		t.Fatal(err)
	}
	img, err := layout.NewReader("/blocks", tgt.Dir(), ts.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	im, err := img.Open(ctx, *h.Current)
	if err != nil {
		t.Fatal(err)
	}
	ref, _, err := im.Resolve(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	if ref.OwnerID == tgt.ID {
		t.Fatalf("the restored chunk is the target's own; want the source's")
	}
	ch := layout.NameChunk(1, data)
	if err := layout.EnsureObject(ctx, ts, ch.Path(), data, "s2"); err != nil {
		t.Fatal(err)
	}
	prev := map[uint64]layout.Ref{1: ref}
	next := map[uint64]layout.Ref{1: {Owner: tgt.Name, OwnerID: tgt.ID, Chunk: ch}}
	root, segs, err := layout.Build(next)
	if err != nil {
		t.Fatal(err)
	}
	for n, b := range segs {
		if err := layout.EnsureObject(ctx, ts, n.Path(), b, "s2"); err != nil {
			t.Fatal(err)
		}
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := layout.EnsureObject(ctx, ts, rn.Path(), rb, "s2"); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunCommit(ctx, ts, ts, tgt.Name, me, layout.CommitRequest{Session: "s2", Prev: prev, Next: next, Position: 2}, layout.CauseCommit); err != nil {
		t.Fatalf("overwrite the target: %v", err)
	}
}

// A source deleted and created again under its name has a new layout id:
// the target's delete resolves the name to the new volume, which does not
// list the target, and writes nothing to it.
func TestBCatalog_DeleteWritesNothingToASourceCreatedAgainUnderItsName(t *testing.T) {
	ctx := context.Background()
	c, src, tgt := emptyRestore(t)
	if _, err := c.ReleaseTarget(ctx, src, tgt); err != nil {
		t.Fatalf("operator release of the empty target: %v", err)
	}
	if _, err := c.DeleteVolume(ctx, src, okDeleteAuthority{}); err != nil {
		t.Fatalf("delete the old source: %v", err)
	}
	again := newRef(t, src.Name)
	if _, err := c.CreateVolume(ctx, again, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	before, found, err := c.ReadHead(ctx, again)
	if err != nil || !found {
		t.Fatalf("new source HEAD: %v %v", found, err)
	}
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: again}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	after, found, err := c.ReadHead(ctx, again)
	if err != nil || !found || after.Gen != before.Gen || !reflect.DeepEqual(after, before) {
		t.Fatalf("new source HEAD written by the target's delete: gen %d -> %d, %+v -> %+v (%v)", before.Gen, after.Gen, before, after, err)
	}
}

// The source's own delete and the target's, in either order, both finish.
// A source that still lists the target refuses its delete (ErrHasDependents)
// until the target's delete releases it. A source can only be deleting once
// it no longer lists the target: the target's delete then writes nothing to
// it and the source's delete still finishes.
func TestBCatalog_DeleteOfTargetAndSourceInEitherOrder(t *testing.T) {
	ctx := context.Background()
	t.Run("source first", func(t *testing.T) {
		c, src, tgt := emptyRestore(t)
		if _, err := c.DeleteVolume(ctx, src, okDeleteAuthority{}); !errors.Is(err, layout.ErrHasDependents) {
			t.Fatalf("source delete while it lists the target: %v; want ErrHasDependents", err)
		}
		if h, _, err := c.ReadHead(ctx, src); err != nil || h.State != layout.StateLive {
			t.Fatalf("source HEAD after the refused delete: %q %v; want live", h.State, err)
		}
		if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: src}); err != nil {
			t.Fatalf("target delete: %v", err)
		}
		if _, err := c.DeleteVolume(ctx, src, okDeleteAuthority{}); err != nil {
			t.Fatalf("source delete after the target's: %v", err)
		}
	})
	t.Run("source deleting while the target is deleted", func(t *testing.T) {
		c, src, tgt := emptyRestore(t)
		if _, err := c.ReleaseTarget(ctx, src, tgt); err != nil {
			t.Fatalf("operator release of the empty target: %v", err)
		}
		ss, err := c.Store(src)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := layout.RunMarkDeleting(ctx, ss, okDeleteAuthority{}); err != nil {
			t.Fatalf("mark the source deleting: %v", err)
		}
		before, _, err := c.ReadHead(ctx, src)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: src}); err != nil {
			t.Fatalf("target delete while its source is deleting: %v", err)
		}
		after, _, err := c.ReadHead(ctx, src)
		if err != nil || after.Gen != before.Gen || !reflect.DeepEqual(after, before) {
			t.Fatalf("deleting source HEAD written by the target's delete: gen %d -> %d (%v)", before.Gen, after.Gen, err)
		}
		if _, err := c.DeleteVolume(ctx, src, okDeleteAuthority{}); err != nil {
			t.Fatalf("finish the source delete: %v", err)
		}
		if h, _, err := c.ReadHead(ctx, src); err != nil || h.State != layout.StateDeleted {
			t.Fatalf("source HEAD: %q %v; want deleted", h.State, err)
		}
	})
}

// An ordinary restore target both references its source's chunks and has
// it recorded: the delete releases the source once, one HEAD write, and a
// second release of it writes nothing.
func TestBCatalog_DeleteReleasesASourceFoundTwiceOnce(t *testing.T) {
	ctx := context.Background()
	c, err := NewBCatalog(newFakeFiler(), newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	src, tgt := newRef(t, "src"), newRef(t, "t")
	if _, err := c.CreateVolume(ctx, src, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, c, src, []byte("source data"), "daily")
	if _, err := c.Restore(ctx, src, "daily", tgt); err != nil {
		t.Fatalf("restore: %v", err)
	}
	before, _, err := c.ReadHead(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteVolume(ctx, tgt, recordedAuthority{src: src}); err != nil {
		t.Fatalf("delete the target: %v", err)
	}
	h, _, err := c.ReadHead(ctx, src)
	if err != nil {
		t.Fatal(err)
	}
	if h.Gen != before.Gen+1 || len(h.Snapshots["daily"].Dependents) != 0 {
		t.Fatalf("source HEAD gen %d -> %d with dependents %v; want one write releasing the target", before.Gen, h.Gen, h.Snapshots["daily"].Dependents)
	}
}
