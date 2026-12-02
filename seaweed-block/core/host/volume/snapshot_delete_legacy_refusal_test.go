package volume

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"testing"
)

// The holder's v1.0 delete by name succeeded but its reply was lost, and the
// name was recreated in a v1.1 HEAD. A new request is a new intent: on the
// version-1 HEAD the holder runs an operation delete of the incarnation the
// name holds now, which removes the replacement, and kicks its cleaning. The
// name-only primitive (an old client's call) refuses that HEAD with nothing
// written.
func TestSnapshotDeleteHolderAfterALostLegacyReplyIsANewIntent(t *testing.T) {
	ctx := context.Background()
	filer := &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(filer, filer, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.NewVolumeID()
	volume := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, volume, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, _ := cat.Store(volume)
	root, segments, err := layout.Build(map[uint64]layout.Ref{})
	if err != nil {
		t.Fatal(err)
	}
	rn, rb, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	objects := map[string][]byte{rn.Path(): rb}
	for name, data := range segments {
		objects[name.Path()] = data
	}
	for name, data := range objects {
		if err := layout.EnsureObject(ctx, st, name, data, "fixture"); err != nil {
			t.Fatal(err)
		}
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original := layout.Snapshot{Root: rn}
	h.Snapshots = map[string]layout.Snapshot{"daily": original}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	provider := &fakeChunkProvider{}
	control := NewChunkControl(provider, cat, volume)
	if _, err := control.DeleteSnapshot(ctx, "v1", "daily"); err != nil {
		t.Fatalf("legacy delete: %v", err)
	}
	// Discard the reply. The recreated name now belongs to another incarnation.
	h, _, err = st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	replacement := original
	replacement.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	if h.Snapshots == nil {
		h.Snapshots = map[string]layout.Snapshot{}
	}
	h.Snapshots["daily"] = replacement
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	before, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := cat.DeleteSnapshot(ctx, volume, "daily"); !errors.Is(err, layout.ErrSnapshotDeleteNeedsOperation) {
		t.Fatalf("the name-only primitive on a version-1 HEAD: %v; want snapshot_delete_requires_operation", err)
	}
	if after, _, err := st.ReadHead(ctx); err != nil || after.Gen != before.Gen {
		t.Fatalf("the refused primitive wrote the HEAD: before gen %d after %+v %v", before.Gen, after, err)
	}
	if _, err := control.DeleteSnapshot(ctx, "v1", "daily"); err != nil {
		t.Fatalf("a new holder delete on the version-1 HEAD: %v; want the replacement deleted", err)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || len(after.Snapshots) != 0 || after.Version != layout.HeadVersion1 {
		t.Fatalf("after the new holder delete: %+v %v; want a version-1 HEAD without daily", after, err)
	}
	if len(provider.kicks) != 2 {
		t.Fatalf("maintenance kicks %v; want one per completed delete", provider.kicks)
	}
}

// These receipt-outcome controls now remove through the admitted target path.
// Their deterministic fixture explicitly stamps legacy entries before admission;
// production stamping remains the holder upgrade's responsibility.
func removeOperationSnapshotFixture(t *testing.T, ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, name string) (layout.Head, error) {
	t.Helper()
	st, err := cat.Store(ref)
	if err != nil {
		return layout.Head{}, err
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if !found {
		return layout.Head{}, layout.ErrHeadAbsent
	}
	next, changed, err := h.StampSnapshotGenerations()
	if err != nil {
		return layout.Head{}, err
	}
	if changed {
		if err := st.UpdateHead(ctx, h.Gen, next, layout.CauseCommit); err != nil {
			return layout.Head{}, err
		}
		h, _, err = st.ReadHead(ctx)
		if err != nil {
			return layout.Head{}, err
		}
	}
	target := h.Snapshots[name].Gen
	id, err := layout.NewVolumeID()
	if err != nil {
		return layout.Head{}, err
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, id.String(), name, func(context.Context) (uint64, error) { return target, nil })
	if err != nil {
		return layout.Head{}, err
	}
	done, err := cat.RunSnapshotDeleteOperation(ctx, ref, op, nil)
	if err != nil {
		return layout.Head{}, err
	}
	if done.State != "succeeded" {
		return layout.Head{}, fmt.Errorf("delete state %s", done.State)
	}
	// This fixture's catalog base is /provider-test. Complete the independent
	// consumer so subsequent create/replay checks are not stopped by a pending list.
	reader, err := layout.NewReader("/provider-test", ref.Dir(), st.Fetch)
	if err != nil {
		return layout.Head{}, err
	}
	return layout.RunConsumeSnapshotDeleteIntent(ctx, st, reader)
}
