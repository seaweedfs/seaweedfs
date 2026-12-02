package volume

import (
	"context"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"net/http"
	"testing"
)

func TestSnapshotDeleteLegacyHostRetryCannotDeleteV11Replacement(t *testing.T) {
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
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original := layout.Snapshot{Root: layout.RootName{Hash: layout.Sum([]byte("original"))}}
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
	original.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	if h.Snapshots == nil {
		h.Snapshots = map[string]layout.Snapshot{}
	}
	h.Snapshots["daily"] = original
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	before, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, err = control.DeleteSnapshot(ctx, "v1", "daily")
	status, code, retry := chunkErrorCode(err)
	if err == nil || status != http.StatusConflict || code != "snapshot_delete_requires_operation" || retry {
		t.Errorf("legacy retry must refuse v1.1: err=%v status=%d code=%s retry=%v", err, status, code, retry)
	}
	after, _, readErr := st.ReadHead(ctx)
	if readErr != nil || after.Gen != before.Gen || after.Snapshots["daily"].Gen != original.Gen {
		t.Fatalf("lost-reply retry deleted replacement: before=%+v after=%+v err=%v", before, after, readErr)
	}
	if len(provider.kicks) != 1 {
		t.Fatalf("refused v1.1 delete kicked maintenance: %v", provider.kicks)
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
