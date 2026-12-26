package main

import (
	"bytes"
	"context"
	"errors"
	"log"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type recordingCleaner struct{ calls int }

func (c *recordingCleaner) Clean(context.Context, func(context.Context, layout.HolderID, string) error) error {
	c.calls++
	return nil
}

// The holder's maintenance cleans an object-named volume with CleanNamed and
// never calls the old batch.
func TestBlock12MaintenanceRoutesANamedVolumeToCleanNamed(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	holdNamedForMaintenance(t, ctx, cat, ref)
	old := &recordingCleaner{}
	pass := newChunkMaintenance(cat, ref, func(context.Context) (layoutCleaner, error) { return old, nil }, true, time.Now)
	if err := pass(ctx, "v1"); err != nil || old.calls != 0 {
		t.Fatalf("maintenance of a named volume: %v, old batch called %d times; want CleanNamed only", err, old.calls)
	}
}

// A refused named retention does not stop the round: the maintenance step
// still runs CleanNamed and returns the retention's refusal (joined with the
// clean's error, if any). A stuck snapshot must not stop garbage collection.
func TestBlock12MaintenanceCleansAfterARefusedNamedRetention(t *testing.T) {
	ctx := context.Background()
	mf := chunkstore.NewMemFiler()
	cat, err := chunkstore.NewBCatalog(mf, mf.Blobs(), defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := st.ReadHead(ctx)
	if err != nil || born.Current == nil {
		t.Fatalf("setup: %+v %v", born, err)
	}
	// The pass is its HOLDER's: this process claims the record first.
	h, err := layout.StartAt(ctx, st, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: res.Geometry, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatalf("setup: claim: %v", err)
	}
	next := h
	next.Snapshots = map[string]layout.Snapshot{"lost-time": {Root: *h.Current, Position: h.Position, Gen: h.Gen, Meta: layout.SnapshotMeta{CreatedNs: 0, Class: layout.ClassSemantic}}}
	next.Gen = h.Gen + 1
	if err := st.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
		t.Fatalf("setup: plant a snapshot with no creation time: %v", err)
	}
	planted, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.BindVolume(ref, planted)() // and is bound at the record as it stands
	var logged bytes.Buffer
	log.SetOutput(&logged)
	defer log.SetOutput(os.Stderr)
	pass := newChunkMaintenance(cat, ref, func(context.Context) (layoutCleaner, error) { return &recordingCleaner{}, nil }, true, time.Now)
	err = pass(ctx, "v1")
	if !errors.Is(err, chunkstore.ErrNamedRetentionRefused) {
		t.Fatalf("maintenance: %v; want the retention's refusal returned", err)
	}
	if !strings.Contains(logged.String(), "clean=named") {
		t.Fatalf("the round stopped at the refused retention: no named clean ran (log: %q)", logged.String())
	}
}

// holdNamedForMaintenance makes this process the holder of the named volume
// ref, as a holder's maintenance pass has it: its claim is accepted and the
// catalog is bound to that record until the test ends (the pass reads
// the record once at its top and runs only on a record this process holds).
func holdNamedForMaintenance(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef) {
	t.Helper()
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	g, _ := born.Birth()
	live, err := layout.StartAt(ctx, st, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: g, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	t.Cleanup(cat.BindVolume(ref, live))
}
