package chunkstore

// A delete releases the volume from the restore source its durable record
// names, whatever its roots still reference: a target restored from a
// snapshot with no data references no chunk of the source.

import (
	"context"
	"errors"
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
