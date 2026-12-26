package master

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
)

// Fork and restore from a snapshot, from the production entry (the
// master's CreateVolume, which sw-block ops chunk restore calls): a named
// source is refused with its typed, final reason BEFORE anything exists for
// the target: no target record, no store target created, the source's record
// unchanged.
func TestBlock12RestoreFromANamedSourceRefusedBeforeTheTarget(t *testing.T) {
	ctx := context.Background()
	var created int
	h := lifecycleMaster(t)
	h.cfg.LayoutCreateVolume = func(context.Context, lifecycle.VolumeSpec) error { return nil }
	h.cfg.LayoutReadVolume = func(_ context.Context, spec lifecycle.VolumeSpec) (layout.Volume, error) {
		id, _ := layout.ParseVolumeID(spec.LayoutID)
		return layout.Volume{ID: id, Name: spec.VolumeID, Format: layout.VolumeFormatNamed,
			Geometry: layout.Geometry{SizeBytes: spec.SizeBytes, BlockSize: spec.BlockSize, ChunkBytes: spec.ChunkBytes}}, nil
	}
	h.cfg.LayoutReadHead = func(_ context.Context, spec lifecycle.VolumeSpec) (layout.Head, error) {
		id, _ := layout.ParseVolumeID(spec.LayoutID)
		return layout.Head{VolumeID: id, State: layout.StateLive, Snapshots: map[string]layout.Snapshot{"s1": {}}}, nil
	}
	h.cfg.LayoutCreateTarget = func(context.Context, lifecycle.VolumeSpec, lifecycle.VolumeSpec, string) error { created++; return nil }
	rec, err := h.Lifecycle().Volumes.CreateVolume(lifecycle.VolumeSpec{VolumeID: "src", SizeBytes: 1 << 20, BlockSize: 4096, ChunkBytes: 4 << 20, ReplicationFactor: 1})
	if err != nil {
		t.Fatal(err)
	}
	src, err := h.Lifecycle().Volumes.MarkStoreReady("src", rec.Spec.LayoutID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = newServices(h).CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "t", SourceVolume: "src", SourceSnapshot: "s1", CreateRequestId: "restore-t"})
	if status.Code(err) != codes.FailedPrecondition || lifecycleclient.Reason(err) != lifecycleclient.ReasonRestoreSourceNamed {
		t.Fatalf("restore from a named source: %v (reason %q); want FailedPrecondition %s", err, lifecycleclient.Reason(err), lifecycleclient.ReasonRestoreSourceNamed)
	}
	if _, ok := h.Lifecycle().Volumes.GetVolume("t"); ok || created != 0 {
		t.Fatalf("the refusal left a target: record %t, store targets created %d", ok, created)
	}
	if after, ok := h.Lifecycle().Volumes.GetVolume("src"); !ok || after.Spec != src.Spec || after.StoreReady != src.StoreReady {
		t.Fatalf("the source's record changed: %+v -> %+v", src, after)
	}
}
