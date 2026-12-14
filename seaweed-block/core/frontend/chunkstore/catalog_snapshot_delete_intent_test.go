package chunkstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"path"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func catalogDeleteIntentFixture(t *testing.T) (*BCatalog, VolumeRef, *LayoutStore, SnapshotOperation, layout.Head) {
	t.Helper()
	ctx := context.Background()
	cat, volume, st, _ := cleanFixture(t)
	h, found, err := st.ReadHead(ctx)
	if err != nil || !found {
		t.Fatalf("fixture HEAD: %v %v", found, err)
	}
	stamped, _, err := h.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	// Test fixture only: emulate the holder's first v1.1 publication. The
	// catalog admission below reads persisted identity; it never stamps HEAD.
	if err := st.UpdateHead(ctx, h.Gen, stamped, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-issued", "s", func(context.Context) (uint64, error) { return h.Snapshots["s"].Gen, nil })
	if err != nil {
		t.Fatal(err)
	}
	return cat, volume, st, op, h
}

func TestSnapshotDeleteLogicalCommitKeepsIndependentIntent(t *testing.T) {
	ctx := context.Background()
	cat, volume, st, op, before := catalogDeleteIntentFixture(t)
	done, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, nil)
	if err != nil || done.State != "succeeded" {
		t.Fatalf("real logical delete did not settle: %+v %v", done, err)
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil || !found || h.Gen != before.Gen+1 || len(h.Snapshots) != 0 || h.List == nil {
		t.Fatalf("unlink and intent were not one HEAD CAS: before=%+v after=%+v err=%v", before, h, err)
	}
	if h.List.Kind != layout.ListSnapshotDeleteIntent || h.List.Target == nil || h.List.Target.Name != op.Name || h.List.Target.Gen != *op.TargetGeneration {
		t.Fatalf("intent changed admitted target: %+v", h.List)
	}
	var result struct {
		VolumeID string `json:"volume_id"`
		Name     string `json:"name"`
		Gen      uint64 `json:"gen"`
	}
	if err := json.Unmarshal(done.Result, &result); err != nil || result.VolumeID != volume.ID.String() || result.Name != op.Name || result.Gen != *op.TargetGeneration {
		t.Fatalf("result lost identity: %s %v", done.Result, err)
	}
	// Receipt retirement cannot strand physical work. Simulate unavailable
	// operation metadata, then construct a fresh executor from HEAD/pages only.
	if err := st.f.DeleteEntry(ctx, st.operationDirectory(), operationReceiptName(done.Sequence), nil); err != nil {
		t.Fatal(err)
	}
	if err := st.f.DeleteEntry(ctx, st.operationDirectory(), operationIndexName, nil); err != nil {
		t.Fatal(err)
	}
	reopened, err := NewLayoutStore(st.f, st.b, st.root, st.id)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := layout.NewReader(cat.base, volume.Dir(), reopened.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; h.List != nil && i < layout.MaxListPages; i++ {
		h, err = layout.RunConsumeSnapshotDeleteIntent(ctx, reopened, reader)
		if err != nil {
			t.Fatal(err)
		}
	}
	if h.List != nil || h.Epoch != before.Epoch || h.Holder != before.Holder {
		t.Fatalf("physical resume incomplete or claimed holder: %+v", h)
	}
	if h.Current == nil || *h.Current != *before.Current {
		t.Fatal("intent cleanup changed live image")
	}
	if _, err := reader.Open(ctx, *h.Current); err != nil {
		t.Fatalf("intent cleanup removed live root: %v", err)
	}
}

type catalogDeleteFaultFiler struct {
	afterRunning func()
	Filer
	beforeHead  bool
	lostHead    bool
	failSuccess bool
	headWrites  int
	afterPage   func()
	fault       error
}

func (f *catalogDeleteFaultFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	logical := e.Name == layout.HeadName && bytes.Contains(e.Content, []byte(`"kind":"snapshot-delete-intent"`))
	if logical && f.beforeHead {
		f.beforeHead = false
		return f.fault
	}
	if string(e.Extended[layoutKind]) == "snapshot-operation" && f.failSuccess {
		var op SnapshotOperation
		if err := json.Unmarshal(e.Content, &op); err != nil {
			return err
		}
		if op.State == "succeeded" {
			f.failSuccess = false
			return f.fault
		}
	}
	if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
		return err
	}
	if string(e.Extended[layoutKind]) == "snapshot-operation" && f.afterRunning != nil {
		var op SnapshotOperation
		if err := json.Unmarshal(e.Content, &op); err != nil {
			return err
		}
		if op.State == "running" {
			hook := f.afterRunning
			f.afterRunning = nil
			hook()
		}
	}
	if logical {
		f.headWrites++
		if f.lostHead {
			f.lostHead = false
			return f.fault
		}
	}
	return nil
}
func (f *catalogDeleteFaultFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	if err := f.Filer.CreateEntry(ctx, dir, e, exclusive); err != nil {
		return err
	}
	if path.Base(dir) == layout.ListDir && f.afterPage != nil {
		hook := f.afterPage
		f.afterPage = nil
		hook()
	}
	return nil
}

func TestSnapshotDeleteLogicalCommitResumesAcrossLostAnswers(t *testing.T) {
	for _, phase := range []string{"before-publication", "after-publication-before-settle"} {
		t.Run(phase, func(t *testing.T) {
			ctx := context.Background()
			cat, v, st, op, before := catalogDeleteIntentFixture(t)
			injected := errors.New("executor interrupted")
			faults := &catalogDeleteFaultFiler{Filer: st.f, fault: injected, beforeHead: phase == "before-publication", lostHead: phase != "before-publication", failSuccess: phase != "before-publication"}
			executor, err := NewBCatalog(faults, st.b, cat.base)
			if err != nil {
				t.Fatal(err)
			}
			stalled, err := executor.RunSnapshotDeleteOperation(ctx, v, op, nil)
			if !errors.Is(err, injected) || stalled.State != "stalled" {
				t.Fatalf("uncertain step became terminal: %+v %v", stalled, err)
			}
			h, _, err := st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			_, present := h.Snapshots[op.Name]
			if phase == "before-publication" {
				if !present || h.List != nil || h.Gen != before.Gen {
					t.Fatalf("failed CAS changed HEAD: %+v", h)
				}
			} else if present || h.List == nil || h.Gen != before.Gen+1 {
				t.Fatalf("lost reply lost its intent: %+v", h)
			}
			other, err := NewBCatalog(faults, st.b, cat.base)
			if err != nil {
				t.Fatal(err)
			}
			done, err := other.RunSnapshotDeleteOperation(ctx, v, stalled, nil)
			if err != nil || done.State != "succeeded" || done.Instance != op.Instance {
				t.Fatalf("restart did not settle target: %+v %v", done, err)
			}
			h, _, err = st.ReadHead(ctx)
			if err != nil || h.Gen != before.Gen+1 || h.List == nil || faults.headWrites != 1 {
				t.Fatalf("resume did another HEAD write: %+v writes=%d err=%v", h, faults.headWrites, err)
			}
			replay, err := other.RunSnapshotDeleteOperation(ctx, v, op, nil)
			if err != nil || !bytes.Equal(done.Result, replay.Result) || faults.headWrites != 1 {
				t.Fatalf("replay changed outcome: %+v %v", replay, err)
			}
		})
	}
}

func TestSnapshotDeleteLogicalCommitSparesReplacement(t *testing.T) {
	ctx := context.Background()
	cat, v, st, op, h := catalogDeleteIntentFixture(t)
	replacement := h.Snapshots[op.Name]
	replacement.Gen = h.Gen + 1
	h.Snapshots[op.Name] = replacement
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	before, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	done, err := cat.RunSnapshotDeleteOperation(ctx, v, op, nil)
	after, _, readErr := st.ReadHead(ctx)
	if err != nil || readErr != nil || done.State != "succeeded" || after.Gen != before.Gen || after.Snapshots[op.Name].Gen != replacement.Gen || after.List != nil {
		t.Fatalf("old target removed replacement: %+v %+v %v %v", done, after, err, readErr)
	}
}

func TestSnapshotDeleteLogicalCommitChecksOwnerAfterStaging(t *testing.T) {
	ctx := context.Background()
	cat, v, st, op, before := catalogDeleteIntentFixture(t)
	faults := &catalogDeleteFaultFiler{Filer: st.f}
	faults.afterPage = func() {
		current, err := st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.AdvanceSnapshotOperation(ctx, current, "running", nil, ""); err != nil {
			t.Fatal(err)
		}
	}
	executor, err := NewBCatalog(faults, st.b, cat.base)
	if err != nil {
		t.Fatal(err)
	}
	_, err = executor.RunSnapshotDeleteOperation(ctx, v, op, nil)
	if !errors.Is(err, ErrSnapshotOperationOwner) {
		t.Fatalf("stale owner published: %v", err)
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil || h.Gen != before.Gen || h.List != nil || h.Snapshots[op.Name].Gen != *op.TargetGeneration {
		t.Fatalf("stale owner changed HEAD: %+v %v", h, err)
	}
}

func TestSnapshotDeleteLogicalCommitAbsentHeadRefuses(t *testing.T) {
	ctx := context.Background()
	cat, v, st, op, _ := catalogDeleteIntentFixture(t)
	faults := &catalogDeleteFaultFiler{Filer: st.f}
	faults.afterRunning = func() {
		if err := st.f.DeleteEntry(ctx, st.root, layout.HeadName, nil); err != nil {
			t.Fatal(err)
		}
	}
	executor, err := NewBCatalog(faults, st.b, cat.base)
	if err != nil {
		t.Fatal(err)
	}
	_, err = executor.RunSnapshotDeleteOperation(ctx, v, op, nil)
	if !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("missing HEAD answered success: %v", err)
	}
	if _, err := st.f.LookupEntry(ctx, st.root, layout.HeadName); !errors.Is(err, ErrNotFound) {
		t.Fatalf("HEAD recreated: %v", err)
	}
	pages, err := st.f.ListEntries(ctx, path.Join(st.root, layout.ListDir), "", "", 128)
	if err != nil || len(pages) != 0 {
		t.Fatalf("absent HEAD published intent: %d %v", len(pages), err)
	}
	entry, err := st.f.LookupEntry(ctx, st.operationDirectory(), operationReceiptName(op.Sequence))
	if err != nil {
		t.Fatal(err)
	}
	var retained SnapshotOperation
	if err := json.Unmarshal(entry.Content, &retained); err != nil {
		t.Fatal(err)
	}
	if retained.State == "succeeded" || retained.State == "refused" {
		t.Fatalf("absent HEAD made terminal receipt: %+v", retained)
	}
}

func TestSnapshotDeleteLogicalCommitStagesBoundedCompletePages(t *testing.T) {
	ctx := context.Background()
	filer, blobs := NewMemFiler(), newFakeBlobs()
	cat, err := NewBCatalog(filer, blobs, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	v := newRef(t, "many")
	n := layout.MaxListPageEntries + 3
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: uint64(n+1) * 16384, BlockSize: 4096, ChunkBytes: 16384}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	refs := make(map[uint64]layout.Ref, n)
	for i := 0; i < n; i++ {
		raw := bytes.Repeat([]byte{byte(i)}, 4096)
		name := layout.NameChunk(uint64(i), raw)
		if err := st.Create(ctx, name.Path(), raw, "seed"); err != nil {
			t.Fatal(err)
		}
		refs[uint64(i)] = layout.Ref{Owner: v.Name, OwnerID: v.ID, Chunk: name}
	}
	root, segments, err := layout.Build(refs)
	if err != nil {
		t.Fatal(err)
	}
	rn, err := layout.PrepareRoot(ctx, st, root, segments, "seed")
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"s": {Root: rn, Gen: h.Gen + 1}}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "many-delete", "s", func(context.Context) (uint64, error) { return h.Snapshots["s"].Gen, nil })
	if err != nil {
		t.Fatal(err)
	}
	if done, err := cat.RunSnapshotDeleteOperation(ctx, v, op, nil); err != nil || done.State != "succeeded" {
		t.Fatalf("many-target logical commit: %+v %v", done, err)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.List == nil {
		t.Fatalf("missing pages: %+v %v", h, err)
	}
	seen := map[string]bool{}
	pages := 0
	err = layout.ReadListChain(ctx, st, v.ID, *h.List, func(_ layout.ListRef, p layout.ListPage) error {
		pages++
		if len(p.Entries) > layout.MaxListPageEntries || p.Producer != op.Instance || p.Generation != op.Sequence || p.Target.Gen != *op.TargetGeneration {
			t.Fatalf("page identity/bound: %+v", p)
		}
		for _, rel := range p.Entries {
			seen[rel] = true
		}
		return nil
	})
	if err != nil || pages < 2 || len(seen) != n+len(segments)+1 {
		t.Fatalf("plan omitted candidates: pages=%d entries=%d want=%d err=%v", pages, len(seen), n+len(segments)+1, err)
	}
	for _, ref := range refs {
		if !seen[ref.Chunk.Path()] {
			t.Fatalf("missing chunk candidate %s", ref.Chunk.Path())
		}
	}
	for sn := range segments {
		if !seen[sn.Path()] {
			t.Fatalf("missing segment candidate %s", sn.Path())
		}
	}
	if !seen[rn.Path()] {
		t.Fatal("missing root candidate")
	}
}

func TestSnapshotDeleteLogicalCommitSettlesCreateWithoutChangingItsOutcome(t *testing.T) {
	ctx := context.Background()
	cat, v, st, _, h := catalogDeleteIntentFixture(t)
	create, _, err := st.CreateSnapshotOperation(ctx, "original-create", "create", "s", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	create, err = st.AdvanceSnapshotOperation(ctx, create, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	snapshot := h.Snapshots["s"]
	snapshot.Gen = h.Gen + 1
	snapshot.Meta.Operation = &layout.SnapshotOperationBinding{ID: create.ID, Sequence: create.Sequence, Instance: create.Instance, Owner: create.Owner, Fingerprint: create.Fingerprint, Generation: h.Gen + 1, Epoch: h.Epoch}
	h.Snapshots["s"] = snapshot
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	published, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	original, err := json.Marshal(SnapshotInfoFromHead(v.Name, "s", published))
	if err != nil {
		t.Fatal(err)
	}
	deletion, err := st.AdmitSnapshotDeleteOperation(ctx, "bound-delete", "s", func(context.Context) (uint64, error) { return snapshot.Gen, nil })
	if err != nil {
		t.Fatal(err)
	}
	done, err := cat.RunSnapshotDeleteOperation(ctx, v, deletion, nil)
	if err != nil || done.State != "succeeded" {
		t.Fatalf("delete did not settle: %+v %v", done, err)
	}
	retained, err := st.ReadSnapshotOperationHandle(ctx, create.ID, create.Verb, create.Instance, create.Sequence)
	if err != nil || retained.State != "succeeded" || !bytes.Equal(retained.Result, original) {
		t.Fatalf("unlink did not preserve unsettled create outcome: %+v want=%s err=%v", retained, original, err)
	}
	replay, created, err := st.CreateSnapshotOperation(ctx, create.ID, create.Verb, create.Name, create.Fingerprint)
	if err != nil || created || !bytes.Equal(replay.Result, original) {
		t.Fatalf("create replay changed after delete: %+v %v", replay, err)
	}
}
