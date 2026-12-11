package main

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// emptySnapshotVolume creates name in cat with an empty image and a snapshot
// snap of it, through the kernel's own steps.
func emptySnapshotVolume(t *testing.T, cat *chunkstore.BCatalog, name, snap string) chunkstore.VolumeRef {
	t.Helper()
	ctx := context.Background()
	id, err := layout.NewVolumeID()
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: name, ID: id}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}
	if _, err := cat.CreateVolume(ctx, v, geo); err != nil {
		t.Fatal(err)
	}
	s, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
	if _, err := layout.Start(ctx, s, okLease{}, layout.HolderID{Epoch: 1, Holder: "s/r"}, layout.LocalRoot{Geometry: geo, ClaimID: "k", Fresh: true, CanStartFrom: anyStart}); err != nil {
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
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	objs := map[string][]byte{rn.Path(): rb}
	for n, b := range segs {
		objs[n.Path()] = b
	}
	for rel, b := range objs {
		if err := layout.EnsureObject(ctx, s, rel, b, "s1"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := layout.RunCommit(ctx, s, s, name, me, layout.CommitRequest{Session: "s1", Next: next, Position: 1, Snapshot: snap}, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	return v
}

// A target the master restored from a snapshot with no data names no chunk
// of its source. ops chunk volume-delete of the target still releases the
// source, from the master's record of the restore, and the source's snapshot
// then deletes.
func TestOpsChunkVolumeDeleteReleasesTheSourceOfAnEmptyRestore(t *testing.T) {
	m, addr := serveRestoreMaster(t)
	m.mu.Lock()
	m.src = emptySnapshotVolume(t, m.cat, "vol-a", "s1")
	m.mu.Unlock()
	if _, err := m.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "vol-r", SourceVolume: "vol-a", SourceSnapshot: "s1", CreateRequestId: "c1"}); err != nil {
		t.Fatalf("restore vol-r: %v", err)
	}
	if got := dependentsOf(t, m); len(got) != 1 || got[0] != "vol-r" {
		t.Fatalf("source dependents after the restore: %v; want [vol-r]", got)
	}
	prev := resolveVolumeID
	resolveVolumeID = testResolve
	t.Cleanup(func() { resolveVolumeID = prev })
	m.mu.Lock()
	target := chunkstore.VolumeRef{Name: "vol-r", ID: m.ids["vol-r"]}
	m.mu.Unlock()
	if code, out, errs := runChunk(cliArgs("volume-delete", volArgs("volume", target), []string{"--master", addr, "--request-id", "del-r"})...); code != 0 {
		t.Fatalf("volume-delete vol-r: exit %d %q %q", code, out, errs)
	}
	if got := dependentsOf(t, m); len(got) != 0 {
		t.Fatalf("source dependents after the target's delete: %v; want none", got)
	}
	if _, err := m.cat.DeleteSnapshot(context.Background(), m.src, "s1"); err != nil {
		t.Fatalf("delete the source's snapshot: %v; want released", err)
	}
}
