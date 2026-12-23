package volume

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable/testutil"
	"github.com/seaweedfs/seaweed-block/core/storage"

	"github.com/seaweedfs/seaweed-block/internal/testutil/block12"
)

type snapshotOperationAnswerFault struct {
	*durable.DurableProvider
	after  func(context.Context, layout.Head) error
	before error
}

func (p *snapshotOperationAnswerFault) SnapshotVolume(ctx context.Context, volume, name string, meta layout.SnapshotMeta) (layout.Head, error) {
	if p.before != nil {
		return layout.Head{}, p.before
	}
	h, err := p.DurableProvider.SnapshotVolume(ctx, volume, name, meta)
	if err == nil && p.after != nil {
		return h, p.after(ctx, h)
	}
	return h, err
}

func TestSnapshotOperationAppliedAnswerFailureNeverBecomesRefused(t *testing.T) {
	for _, settled := range []bool{false, true} {
		t.Run(map[bool]string{false: "unsettled", true: "settled-by-removal"}[settled], func(t *testing.T) {
			ctx := context.Background()
			dp, f, s, head := limitVolume(t)
			if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
				t.Fatal(err)
			}
			st, err := f.Catalog.Store(f.Ref)
			if err != nil {
				t.Fatal(err)
			}
			p := &snapshotOperationAnswerFault{DurableProvider: dp}
			p.after = func(ctx context.Context, h layout.Head) error {
				if settled {
					if _, err := st.SettleSnapshotOperationFromHead(ctx, h, "daily"); err != nil {
						t.Fatal(err)
					}
				}
				return errors.Join(storage.ErrChunkCASOutcomeUnknown, storage.ErrChunkLayerDetached)
			}
			req := ChunkSnapshotRequest{Name: "daily", RequestID: "applied-confirmation-lost"}
			ctl := NewChunkControl(p, f.Catalog, f.Ref)
			got, err := snapshotNow(ctl, ctx, "v1", req)
			op, found, readErr := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
			if readErr != nil || !found || op.State == "refused" {
				t.Fatalf("applied write became final refusal: %+v found=%v err=%v", op, found, readErr)
			}
			if settled && (err != nil || got.Name != "daily") {
				t.Fatalf("lost receipt race ignored stored success: %+v %v", got, err)
			}
			before := head()
			again, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req)
			if err != nil || again.Name != "daily" || !reflect.DeepEqual(before, head()) {
				t.Fatalf("retry failed original result or republished: %+v %v", again, err)
			}
			if _, err := removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, "daily"); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestSnapshotOperationFailureBeforePublicationRemainsNonterminal(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	p := &snapshotOperationAnswerFault{DurableProvider: dp, before: storage.ErrChunkLayerDetached}
	req := ChunkSnapshotRequest{Name: "daily", RequestID: "pre-publication-failure"}
	_, err := snapshotNow(NewChunkControl(p, f.Catalog, f.Ref), ctx, "v1", req)
	if err == nil {
		t.Fatal("fault returned success")
	}
	st, _ := f.Catalog.Store(f.Ref)
	op, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if err != nil || !found || op.State != "stalled" {
		t.Fatalf("uncertain work became terminal: %+v found=%v err=%v", op, found, err)
	}
	if _, err = snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req); err != nil {
		t.Fatal(err)
	}
	before := head()
	if _, err = snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req); err != nil || !reflect.DeepEqual(before, head()) {
		t.Fatalf("replay republished: %v", err)
	}
}

func TestSnapshotOperationFencedFailurePreservesPublishedBinding(t *testing.T) {
	for _, door := range []string{"catalog-operation", "retention"} {
		t.Run(door, func(t *testing.T) {
			ctx := context.Background()
			dp, f, s, head := limitVolume(t)
			if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
				t.Fatal(err)
			}
			p := &snapshotOperationAnswerFault{DurableProvider: dp, after: func(context.Context, layout.Head) error {
				return errors.Join(storage.ErrChunkCASOutcomeUnknown, storage.ErrChunkLayerFenced)
			}}
			req := ChunkSnapshotRequest{Name: "daily", RequestID: "fenced-confirmation"}
			if _, err := snapshotNow(NewChunkControl(p, f.Catalog, f.Ref), ctx, "v1", req); !errors.Is(err, storage.ErrChunkLayerFenced) {
				t.Fatalf("fencing evidence lost: %v", err)
			}
			st, _ := f.Catalog.Store(f.Ref)
			op, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
			if err != nil || !found || op.State != "running" {
				t.Fatalf("fenced worker mutated its receipt: %+v %v", op, err)
			}
			original := chunkstore.SnapshotInfoFromHead("v1", "daily", head())
			switch door {
			case "catalog-operation":
				_, err = removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, "daily")
			case "retention":
				_, err = layout.RunRetireSnapshot(ctx, st, "daily", original.CreatedNs+1)
			}
			if err != nil {
				t.Fatal(err)
			}
			before := head()
			got, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req)
			if err != nil || !sameSnapshotOutcome(original, got) || !reflect.DeepEqual(before, head()) {
				t.Fatalf("removed fenced publication lost original outcome: %+v %v", got, err)
			}
		})
	}
}

func sameSnapshotOutcome(a, b chunkstore.SnapshotInfo) bool {
	// A replay may decorate the answer, but cannot change the original facts.
	a.Replayed, b.Replayed = false, false
	return reflect.DeepEqual(a, b)
}

// The real control -> provider -> LayoutRemote -> conditional filer path must
// remember the operation after captured catalog deletion or policy retirement.
func TestSnapshotOperationRetryAfterRemovalKeepsOriginalOutcome(t *testing.T) {
	for _, door := range []string{"catalog-operation", "retention"} {
		t.Run(door, func(t *testing.T) {
			ctx := context.Background()
			dp, f, s, head := limitVolume(t)
			ctl := NewChunkControl(dp, f.Catalog, f.Ref)
			req := ChunkSnapshotRequest{Name: "daily", RequestID: "original-operation", Class: layout.ClassSemantic}
			if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
				t.Fatal(err)
			}
			original, err := snapshotNow(ctl, ctx, "v1", req)
			if err != nil {
				t.Fatal(err)
			}
			switch door {
			case "catalog-operation":
				_, err = removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, req.Name)
			case "retention":
				st, openErr := f.Catalog.Store(f.Ref)
				if openErr != nil {
					t.Fatal(openErr)
				}
				_, err = layout.RunRetireSnapshot(ctx, st, req.Name, original.CreatedNs+1)
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := head().Snapshots[req.Name]; ok {
				t.Fatal("removal fixture left the name present")
			}
			if _, err = s.Write(0, bytes.Repeat([]byte{'B'}, 4096)); err != nil {
				t.Fatal(err)
			}
			before := head()
			// Reconstruct the control over the same persisted catalog. No map in
			// this test remembers the original answer for the production code.
			ctl = NewChunkControl(dp, f.Catalog, f.Ref)
			again, err := snapshotNow(ctl, ctx, "v1", req)
			after := head()
			if err != nil || !sameSnapshotOutcome(original, again) || !reflect.DeepEqual(before, after) {
				t.Fatalf("retained operation was executed again: err=%v original=%+v retry=%+v HEAD gen %d -> %d snapshots=%v", err, original, again, before.Gen, after.Gen, after.Snapshots)
			}
		})
	}
}

func TestSnapshotOperationOldIDDoesNotAliasReusedName(t *testing.T) {
	ctx := context.Background()
	dp, f, s, head := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	old := ChunkSnapshotRequest{Name: "daily", RequestID: "old-operation"}
	if _, err := s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	original, err := snapshotNow(ctl, ctx, "v1", old)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, old.Name); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Write(0, bytes.Repeat([]byte{'B'}, 4096)); err != nil {
		t.Fatal(err)
	}
	newReq := old
	newReq.RequestID = "new-operation"
	newOutcome, err := snapshotNow(ctl, ctx, "v1", newReq)
	if err != nil {
		t.Fatal(err)
	}
	if newOutcome.Root == original.Root {
		t.Fatal("fixture did not produce distinct snapshot instances")
	}
	before := head()
	again, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", old)
	if err != nil || !sameSnapshotOutcome(original, again) || !reflect.DeepEqual(before, head()) {
		t.Fatalf("old request answered with a reused name: original=%+v new=%+v retry=%+v err=%v", original, newOutcome, again, err)
	}
}

func TestSnapshotOperationSameIDChangedIntentRefusesBeforeWrite(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	req := ChunkSnapshotRequest{Name: "first", RequestID: "one-operation"}
	if _, err := snapshotNow(ctl, ctx, "v1", req); err != nil {
		t.Fatal(err)
	}
	before := head()
	req.Name = "different"
	_, err := snapshotNow(ctl, ctx, "v1", req)
	if err == nil || !reflect.DeepEqual(before, head()) {
		t.Fatalf("same ID with changed intent was not refused without writes: err=%v HEAD gen %d -> %d", err, before.Gen, head().Gen)
	}
}

// This fault loses only the answer after a real conditional snapshot HEAD
// publication. Subsequent reads on that canceled request cannot settle it.
type snapshotLostAnswerFiler struct {
	chunkstore.Filer
	id        layout.VolumeID
	mu        sync.Mutex
	cancel    context.CancelFunc
	published *layout.Head
}

func (f *snapshotLostAnswerFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}

func (f *snapshotLostAnswerFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if e.Name != layout.HeadName {
		return nil
	}
	h, err := chunkstore.DecodeLayoutHeadEntry(e, f.id)
	if err != nil {
		return err
	}
	f.mu.Lock()
	cancel := f.cancel
	if _, named := h.Snapshots["daily"]; !named || cancel == nil {
		f.mu.Unlock()
		return nil
	}
	f.cancel, f.published = nil, &h
	f.mu.Unlock()
	cancel()
	return context.Canceled
}

func TestSnapshotOperationLostPublishAnswerReadmitDeleteCannotRepublish(t *testing.T) {
	testSnapshotLostPublicationRemoval(t, "catalog-operation", true)
}

// No successful re-admission may settle the create before removal in this
// case: the removal door itself must preserve the published original result.
// This witnesses the unsettled-publication window, not a persisted stalled
// receipt (that control also needs the operation executor).
func TestSnapshotOperationRemovalBeforeReadmitKeepsPublishedOutcome(t *testing.T) {
	for _, door := range []string{"catalog-operation", "retention"} {
		t.Run(door, func(t *testing.T) {
			testSnapshotLostPublicationRemoval(t, door, false)
		})
	}
}

func testSnapshotLostPublicationRemoval(t *testing.T, door string, readmit bool) {
	t.Helper()
	ctx := context.Background()
	f := testutil.NewLayoutFixture(t, "v1", 256, 16)
	fault := &snapshotLostAnswerFiler{Filer: f.Filer, id: f.Ref.ID}
	cat, err := chunkstore.NewBCatalog(fault, f.Blobs, "/provider-test")
	if err != nil {
		t.Fatal(err)
	}
	f.Catalog = cat
	cfg := durable.ProviderConfig{Impl: durable.ImplWALStoreChunk, StorageRoot: t.TempDir(), BlockSize: 4096, NumBlocks: 256, ChunkBlocks: 16}
	f.Configure(&cfg)
	dp, err := durable.NewDurableProvider(cfg, healthyView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = dp.Close() })
	s, err := dp.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = dp.RecoverVolume(ctx, "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err = s.Write(0, bytes.Repeat([]byte{'A'}, 4096)); err != nil {
		t.Fatal(err)
	}
	ctl := NewChunkControl(dp, cat, f.Ref)
	req := ChunkSnapshotRequest{Name: "daily", RequestID: "lost-publish-operation", Class: layout.ClassSemantic}
	firstCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	fault.mu.Lock()
	fault.cancel = cancel
	fault.mu.Unlock()
	_, firstErr := snapshotNow(ctl, firstCtx, "v1", req)
	fault.mu.Lock()
	published := fault.published
	fault.mu.Unlock()
	if !errors.Is(firstErr, context.Canceled) || published == nil {
		t.Fatalf("fault did not lose a published answer: published=%v err=%v", published != nil, firstErr)
	}
	receiptStore, storeErr := cat.Store(f.Ref)
	if storeErr != nil {
		t.Fatal(storeErr)
	}
	receipt, found, readErr := receiptStore.ReadSnapshotOperation(ctx, req.RequestID, "create")
	if readErr != nil || !found || receipt.State != "stalled" {
		t.Fatalf("lost-answer attempt did not persist a nonterminal stall: found=%v state=%q err=%v", found, receipt.State, readErr)
	}
	original := chunkstore.SnapshotInfoFromHead("v1", "daily", *published)
	if readmit {
		// This separate control settles via a successful re-admission first.
		resumed, err := snapshotNow(NewChunkControl(dp, cat, f.Ref), ctx, "v1", req)
		if err != nil || !sameSnapshotOutcome(original, resumed) {
			t.Fatalf("readmit did not reconcile original publication: %+v %v", resumed, err)
		}
	}
	switch door {
	case "catalog-operation":
		_, err = removeOperationSnapshotFixture(t, ctx, cat, f.Ref, req.Name)
	case "retention":
		st, openErr := cat.Store(f.Ref)
		if openErr != nil {
			t.Fatal(openErr)
		}
		_, err = layout.RunRetireSnapshot(ctx, st, req.Name, original.CreatedNs+1)
	default:
		t.Fatalf("unknown removal door %q", door)
	}
	if err != nil {
		t.Fatal(err)
	}
	removed, found, err := cat.ReadHead(ctx, f.Ref)
	if err != nil || !found {
		t.Fatalf("read removed HEAD: found=%v err=%v", found, err)
	}
	if _, remains := removed.Snapshots[req.Name]; remains {
		t.Fatal("removal fixture left the published name present")
	}
	if _, err = s.Write(0, bytes.Repeat([]byte{'B'}, 4096)); err != nil {
		t.Fatal(err)
	}
	before, found, err := cat.ReadHead(ctx, f.Ref)
	if err != nil || !found {
		t.Fatal(err)
	}
	again, err := snapshotNow(NewChunkControl(dp, cat, f.Ref), ctx, "v1", req)
	after, found, readErr := cat.ReadHead(ctx, f.Ref)
	if err != nil || readErr != nil || !found || !sameSnapshotOutcome(original, again) || !reflect.DeepEqual(before, after) {
		t.Fatalf("published/readmitted/removed operation ran another cut or lost its outcome: original=%+v retry=%+v err=%v readErr=%v HEAD gen %d -> %d", original, again, err, readErr, before.Gen, after.Gen)
	}
}

func TestSnapshotOperationMissingHeadRefusesBeforeIntent(t *testing.T) {
	t.Skip(block12.NotHolderWriterSkip)
	ctx := context.Background()
	dp, f, _, _ := limitVolume(t)
	if err := f.Filer.DeleteEntry(ctx, "/provider-test/"+f.Ref.Dir(), layout.HeadName, nil); err != nil {
		t.Fatal(err)
	}
	_, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", ChunkSnapshotRequest{Name: "daily", RequestID: "missing-head"})
	if !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("absent HEAD must refuse: %v", err)
	}
	st, err := f.Catalog.Store(f.Ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, err := st.ReadSnapshotOperation(ctx, "missing-head", "create"); err != nil || found {
		t.Fatalf("absent HEAD admitted an intent: found=%v err=%v", found, err)
	}
}

func TestSnapshotOperationEquivalentEmptyLabelsReplayOriginal(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	req := ChunkSnapshotRequest{Name: "daily", RequestID: "canonical-intent"}
	original, err := snapshotNow(ctl, ctx, "v1", req)
	if err != nil {
		t.Fatal(err)
	}
	before := head()
	req.Labels = map[string]string{}
	req.Consistency = "crash"
	again, err := snapshotNow(ctl, ctx, "v1", req)
	if err != nil || !sameSnapshotOutcome(original, again) || !reflect.DeepEqual(before, head()) {
		t.Fatalf("equivalent default intent changed identity: err=%v original=%+v replay=%+v", err, original, again)
	}
}

func TestSnapshotOperationNameConflictRemainsRefusedAfterRemoval(t *testing.T) {
	ctx := context.Background()
	dp, f, _, head := limitVolume(t)
	ctl := NewChunkControl(dp, f.Catalog, f.Ref)
	first := ChunkSnapshotRequest{Name: "daily", RequestID: "first-owner"}
	if _, err := snapshotNow(ctl, ctx, "v1", first); err != nil {
		t.Fatal(err)
	}
	conflicting := first
	conflicting.RequestID = "other-operation"
	_, err := snapshotNow(ctl, ctx, "v1", conflicting)
	if err == nil {
		t.Fatal("new operation was answered by another operation's live name")
	}
	status, code, _ := chunkErrorCode(err)
	if code != "snapshot_exists" {
		t.Fatalf("name conflict code=%s err=%v", code, err)
	}
	message := err.Error()
	if _, err := removeOperationSnapshotFixture(t, ctx, f.Catalog, f.Ref, "daily"); err != nil {
		t.Fatal(err)
	}
	before := head()
	_, err = snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", conflicting)
	if err == nil {
		t.Fatal("terminal refusal became a new create after removal")
	}
	againStatus, againCode, _ := chunkErrorCode(err)
	if againStatus != status || againCode != code || err.Error() != message || !reflect.DeepEqual(before, head()) {
		t.Fatalf("refusal changed: status=%d/%d code=%s/%s err=%v", status, againStatus, code, againCode, err)
	}
}

// An uncertain answer does not restore a displaced worker's authority to
// change its receipt, whether fencing is detected before or after publication.
func TestSnapshotOperationUnknownAuthorityLossKeepsReceiptForReadmission(t *testing.T) {
	for _, tc := range []struct {
		name  string
		cause error
	}{
		{"fenced", storage.ErrChunkLayerFenced},
		{"epoch-stale", durable.ErrChunkEpochStale},
		{"not-primary", durable.ErrChunkNotPrimary},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			dp, f, _, _ := limitVolume(t)
			p := &snapshotOperationAnswerFault{DurableProvider: dp, before: errors.Join(storage.ErrChunkCASOutcomeUnknown, tc.cause)}
			req := ChunkSnapshotRequest{Name: "daily", RequestID: "authority-lost-before-publication"}
			_, err := snapshotNow(NewChunkControl(p, f.Catalog, f.Ref), ctx, "v1", req)
			if !errors.Is(err, tc.cause) || !errors.Is(err, storage.ErrChunkCASOutcomeUnknown) {
				t.Fatalf("lost typed causes: %v", err)
			}
			st, err := f.Catalog.Store(f.Ref)
			if err != nil {
				t.Fatal(err)
			}
			op, found, err := st.ReadSnapshotOperation(ctx, req.RequestID, "create")
			if err != nil || !found || op.State != "running" {
				t.Fatalf("displaced worker mutated receipt: %+v found=%v err=%v", op, found, err)
			}
			if _, err := snapshotNow(NewChunkControl(dp, f.Catalog, f.Ref), ctx, "v1", req); err != nil {
				t.Fatalf("readmission failed: %v", err)
			}
		})
	}
}
