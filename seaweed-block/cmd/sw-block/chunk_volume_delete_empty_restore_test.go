package main

import (
	"context"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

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

// getVolumeAnswers makes the master answer GetVolume of the named volume
// with code (every volume when name is empty), as a master without the call
// or with a failing one does.
func getVolumeAnswers(name string, code codes.Code) grpc.ServerOption {
	return grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if q, ok := req.(*control.GetLifecycleVolumeRequest); ok && strings.HasSuffix(info.FullMethod, "/GetVolume") && (name == "" || q.GetVolumeId() == name) {
			return nil, status.Error(code, "test master answer")
		}
		return handler(ctx, req)
	})
}

// restoreWithData restores vol-r from vol-a's s1, whose root names a chunk
// of vol-a, and returns vol-r's ref.
func restoreWithData(t *testing.T, m *restoreMaster) chunkstore.VolumeRef {
	t.Helper()
	if _, err := m.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "vol-r", SourceVolume: "vol-a", SourceSnapshot: "s1", CreateRequestId: "c1"}); err != nil {
		t.Fatalf("restore vol-r: %v", err)
	}
	prev := resolveVolumeID
	resolveVolumeID = testResolve
	t.Cleanup(func() { resolveVolumeID = prev })
	m.mu.Lock()
	defer m.mu.Unlock()
	return chunkstore.VolumeRef{Name: "vol-r", ID: m.ids["vol-r"]}
}

// Without a recorded source (a master older than the lookup, a record that
// names none, or one naming a source the master no longer knows) the delete
// releases the sources its references name, as
// before.
func TestOpsChunkVolumeDeleteFallsBackToTheReferencesFound(t *testing.T) {
	for _, c := range []struct {
		name   string
		option []grpc.ServerOption
		clear  bool
	}{
		{"master without GetVolume", []grpc.ServerOption{getVolumeAnswers("", codes.Unimplemented)}, false},
		{"record without a source", nil, true},
		{"source the master no longer knows", []grpc.ServerOption{getVolumeAnswers("vol-a", codes.NotFound)}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			m, addr := serveRestoreMaster(t, c.option...)
			target := restoreWithData(t, m)
			if c.clear {
				m.mu.Lock()
				m.vols["vol-r"].source, m.vols["vol-r"].snap = "", ""
				m.mu.Unlock()
			}
			if code, out, errs := runChunk(cliArgs("volume-delete", volArgs("volume", target), []string{"--master", addr, "--request-id", "del-r"})...); code != 0 {
				t.Fatalf("volume-delete vol-r: exit %d %q %q", code, out, errs)
			}
			if got := dependentsOf(t, m); len(got) != 0 {
				t.Fatalf("source dependents after the target's delete: %v; want none (released from the references)", got)
			}
		})
	}
}

// A recorded source the master cannot resolve (any answer but not found)
// fails the delete before its reservation, naming the source.
func TestOpsChunkVolumeDeleteNamesASourceItCannotResolve(t *testing.T) {
	m, addr := serveRestoreMaster(t, getVolumeAnswers("vol-a", codes.Unavailable))
	target := restoreWithData(t, m)
	code, out, errs := runChunk(cliArgs("volume-delete", volArgs("volume", target), []string{"--master", addr, "--request-id", "del-r", "--timeout", "2s"})...)
	if body := chunkErrorOut(t, out); code == 0 || !strings.Contains(body.Message, `"vol-a"`) {
		t.Fatalf("volume-delete with an unresolvable source: exit %d answer %+v stderr %q; want a failure naming \"vol-a\"", code, body, errs)
	}
	if got := dependentsOf(t, m); len(got) != 1 || got[0] != "vol-r" {
		t.Fatalf("source dependents after the failed delete: %v; want [vol-r]", got)
	}
	m.mu.Lock()
	deleted := m.vols["vol-r"].deleted
	m.mu.Unlock()
	if deleted {
		t.Fatalf("the failed delete reserved vol-r; want it refused before the reservation")
	}
}
