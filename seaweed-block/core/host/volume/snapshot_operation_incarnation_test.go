package volume

import (
	"context"
	"errors"
	"fmt"
	"path"
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type snapshotOperationReadInterleave struct {
	chunkstore.Filer
	afterRead func()
	name      string
}

func (f *snapshotOperationReadInterleave) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	e, err := f.Filer.LookupEntry(ctx, dir, name)
	if err == nil && name == f.name && f.afterRead != nil {
		hook := f.afterRead
		f.afterRead = nil
		hook()
	}
	return e, err
}

func fillSnapshotOperationIndex(t *testing.T, st *chunkstore.LayoutStore, fingerprint string) chunkstore.SnapshotOperation {
	t.Helper()
	var last chunkstore.SnapshotOperation
	for i := 0; i < 4095; i++ {
		var err error
		last, _, err = st.CreateSnapshotOperation(context.Background(), fmt.Sprintf("incarnation-fill-%d", i), "create", "pending", fingerprint)
		if err != nil {
			t.Fatal(err)
		}
	}
	return last
}

func TestSnapshotOperationDelayedFailureCannotAnswerReusedID(t *testing.T) {
	for _, branch := range []string{"first-read", "after-advance"} {
		for _, outcome := range []string{"success", "refusal"} {
			t.Run(branch+"/"+outcome, func(t *testing.T) {
				ctx := context.Background()
				dp, f, _, _ := limitVolume(t)
				st, err := f.Catalog.Store(f.Ref)
				if err != nil {
					t.Fatal(err)
				}
				req := ChunkSnapshotRequest{Name: "original", RequestID: "reused-operation"}
				fp, err := snapshotOperationFingerprint(req)
				if err != nil {
					t.Fatal(err)
				}
				wire := &snapshotOperationReadInterleave{Filer: f.Filer}
				cat, err := chunkstore.NewBCatalog(wire, f.Blobs, "/provider-test")
				if err != nil {
					t.Fatal(err)
				}
				var retired chunkstore.SnapshotOperation
				replacement := func(h layout.Head) {
					if _, err := st.SettleSnapshotOperationFromHead(ctx, h, req.Name); err != nil {
						t.Fatal(err)
					}
					retired, _, err = st.ReadSnapshotOperation(ctx, req.RequestID, "create")
					if err != nil {
						t.Fatal(err)
					}
					fillSnapshotOperationIndex(t, st, fp)
					trigger, _, err := st.CreateSnapshotOperation(ctx, "retire-trigger", "create", "pending", fp)
					if err != nil {
						t.Fatal(err)
					}
					if _, err := st.AdvanceSnapshotOperation(ctx, trigger, "succeeded", []byte(`{"fixture":true}`), ""); err != nil {
						t.Fatal(err)
					}
					fresh := ChunkSnapshotRequest{Name: "replacement", RequestID: req.RequestID}
					if outcome == "refusal" {
						if _, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", ChunkSnapshotRequest{Name: fresh.Name}); err != nil {
							t.Fatal(err)
						}
					}
					_, freshErr := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", fresh)
					if (freshErr != nil) != (outcome == "refusal") {
						t.Fatalf("replacement setup: %v", freshErr)
					}
					op, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
					if err != nil || !found || op.Sequence == retired.Sequence || op.Instance == retired.Instance {
						t.Fatalf("replacement not issued: %+v %v", op, err)
					}
				}
				p := &snapshotOperationAnswerFault{DurableProvider: dp}
				p.after = func(_ context.Context, h layout.Head) error {
					if branch == "first-read" {
						replacement(h)
					} else {
						wire.name = "op-0000000000000001"
						wire.afterRead = func() { replacement(h) }
					}
					return errors.Join(storage.ErrChunkCASOutcomeUnknown, storage.ErrChunkLayerDetached)
				}
				got, err := snapshotNow(NewChunkControl(p, cat, f.Ref), ctx, "v1", req)
				if !errors.Is(err, chunkstore.ErrSnapshotOperationRetired) {
					t.Fatalf("old request answered another incarnation: got=%+v err=%v", got, err)
				}
				if got.Name != "" {
					t.Fatalf("old request leaked replacement outcome: %+v", got)
				}
			})
		}
	}
}

func TestSnapshotOperationRetiredQueuedJobCannotReadmit(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	st, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	req := ChunkSnapshotRequest{Name: "queued", RequestID: "old-queued"}
	fp, err := snapshotOperationFingerprint(req)
	if err != nil {
		t.Fatal(err)
	}
	expected, _, err := st.CreateSnapshotOperation(ctx, req.RequestID, "create", req.Name, fp)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req); err != nil {
		t.Fatal(err)
	}
	last := fillSnapshotOperationIndex(t, st, fp)
	if _, err := st.AdvanceSnapshotOperation(ctx, last, "succeeded", []byte(`{"fixture":true}`), ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := st.CreateSnapshotOperation(ctx, "replacement", "create", "pending", fp); err != nil {
		t.Fatal(err)
	}
	dir := path.Join("/provider-test", f.Ref.Dir(), "operations", f.Ref.ID.String()+"-0000000000000001")
	before, err := f.Filer.LookupEntry(ctx, dir, "INDEX")
	if err != nil {
		t.Fatal(err)
	}
	oldHead := head()
	_, err = NewChunkControl(dp, f.Catalog, f.Ref).(*chunkControl).snapshotOperationAttempt(ctx, "v1", req, &expected)
	if !errors.Is(err, chunkstore.ErrSnapshotOperationRetired) {
		t.Errorf("retired worker did not answer its handle: %v", err)
	}
	after, readErr := f.Filer.LookupEntry(ctx, dir, "INDEX")
	if readErr != nil || !reflect.DeepEqual(before, after) || !reflect.DeepEqual(oldHead, head()) {
		t.Fatalf("stale queued job changed index/high-water/HEAD: %v", readErr)
	}
	if _, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create"); err != nil || found {
		t.Fatalf("stale queued job admitted a fresh receipt: found=%v err=%v", found, err)
	}
}
