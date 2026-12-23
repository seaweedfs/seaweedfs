package chunkstore

import (
	"context"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
)

// WHICH RETIRE RUNS (for the namespace sweep): a
// pre-1.2 volume is retired by the UNNAMED retire, the 1.2 named one only by
// RetireNamedSnapshotAt. The two differ in one state: a snapshot session
// open on the record. The unnamed retire deletes a due snapshot then (a
// legacy holder's retention runs beside its own sessions); the named retire
// refuses it as busy and keeps it. So a legacy volume with an open session
// and due snapshots tells which one ran: deleted, none refused. Routing the
// legacy retire through the named one turns this red (refused busy).
func TestRetainOnALegacyVolumeUsesTheUnnamedRetire(t *testing.T) {
	ctx := context.Background()
	c, err := NewBCatalog(newFakeFiler(), newFakeBlobs(), "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	v := newRef(t, "v")
	if _, err := c.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	commitSnapshot(t, c, v, []byte("data"), "")
	now := time.Unix(10_000_000, 0)
	for i, n := range []string{"newest", "older", "oldest"} {
		snapshotWithMeta(t, c, v, n, layout.SnapshotMeta{CreatedNs: now.Add(-time.Duration(i+1) * time.Hour).UnixNano(), Class: layout.ClassSemantic}, "m"+n, uint64(i+2))
	}
	if err := c.SetRetention(ctx, v, retain.Policy{KeepNewest: 1}); err != nil {
		t.Fatal(err)
	}
	s, _, err := c.open(v)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunBegin(ctx, s, layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}, "left-open"); err != nil {
		t.Fatalf("the open session: %v", err)
	}
	if h, _, _ := c.ReadHead(ctx, v); h.Activity.Kind != layout.ActSnap {
		t.Fatalf("fixture: activity %q, want an open snapshot session", h.Activity.Kind)
	}
	got, err := c.Retain(ctx, v, now, false)
	if err != nil {
		t.Fatal(err)
	}
	if names(got.Deleted) != "older,oldest" || len(got.Refused) != 0 {
		t.Fatalf("retain on a legacy volume with an open session deleted %s and refused %s; want older,oldest deleted, none refused (refused busy = the NAMED retire ran on a legacy volume)", names(got.Deleted), names(got.Refused))
	}
}
