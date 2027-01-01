package volume

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	filerpb "github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"strings"
	"sync/atomic"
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
	rn := emptyImageRoot(t, st)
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

// The holder's delete of a volume whose HEAD is absent refuses with no
// operation admitted and no cleaning kicked.
func TestSnapshotDeleteHolderAbsentHeadRefuses(t *testing.T) {
	ctx := context.Background()
	filer := &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}
	cat, err := chunkstore.NewBCatalog(filer, filer, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.NewVolumeID()
	volume := chunkstore.VolumeRef{Name: "v1", ID: id}
	provider := &fakeChunkProvider{}
	counting := &opTreeCountingFiler{adapterManifestFiler: filer}
	cat, err = chunkstore.NewBCatalog(counting, counting, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	control := NewChunkControl(provider, cat, volume)
	if _, err := control.DeleteSnapshot(ctx, "v1", "daily"); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("the holder's delete with no HEAD: %v; want ErrHeadAbsent", err)
	}
	if len(provider.kicks) != 0 {
		t.Fatalf("the refused delete kicked the cleaning: %v", provider.kicks)
	}
	if n := counting.writes.Load(); n != 0 {
		t.Fatalf("the refused delete attempted %d writes under the operation tree, want 0", n)
	}
}

// opTreeCountingFiler counts every write attempt (a failed one too) under
// the snapshot-operation tree: its directory, INDEX and receipts.
type opTreeCountingFiler struct {
	*adapterManifestFiler
	writes atomic.Int64
}

func (f *opTreeCountingFiler) count(dir, name string) {
	if strings.Contains(dir+"/", "/operations/") || name == "operations" {
		f.writes.Add(1)
	}
}

func (f *opTreeCountingFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	f.count(dir, e.GetName())
	return f.adapterManifestFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (f *opTreeCountingFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.count(dir, e.GetName())
	return f.adapterManifestFiler.UpdateEntry(ctx, dir, e, expected)
}

func (f *opTreeCountingFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	f.count(dir, name)
	return f.adapterManifestFiler.DeleteEntry(ctx, dir, name, expected)
}

// The holder routes on the HEAD's version at any assigned format level: on
// a version-0 HEAD, at level 0 and at level 1 alike, it is v1.0's name-only
// delete with no write under the operation tree; the HEAD stays version 0.
func TestSnapshotDeleteHolderOnAV0HeadIsTheV10DeleteAtEitherLevel(t *testing.T) {
	for _, level := range []uint8{0, 1} {
		t.Run(map[uint8]string{0: "level 0", 1: "level 1"}[level], func(t *testing.T) {
			ctx := context.Background()
			filer := &opTreeCountingFiler{adapterManifestFiler: &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}}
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
			h.Snapshots = map[string]layout.Snapshot{"daily": {Root: emptyImageRoot(t, st)}}
			if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
				t.Fatal(err)
			}
			filer.writes.Store(0)
			provider := &fakeChunkProvider{level: level}
			if _, err := NewChunkControl(provider, cat, volume).DeleteSnapshot(ctx, "v1", "daily"); err != nil {
				t.Fatalf("the holder's delete of a version-0 HEAD's snapshot: %v; want v1.0's delete", err)
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || after.Version != 0 || len(after.Snapshots) != 0 {
				t.Fatalf("after the delete: %+v %v; want a version-0 HEAD without daily", after, err)
			}
			if n := filer.writes.Load(); n != 0 {
				t.Fatalf("the v1.0 delete attempted %d writes under the operation tree, want 0", n)
			}
		})
	}
}

// emptyImageRoot stores an empty image's root and segments in st and names
// the root: a snapshot root the delete operation can read.
func emptyImageRoot(t *testing.T, st *chunkstore.LayoutStore) layout.RootName {
	t.Helper()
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
		if err := layout.EnsureObject(context.Background(), st, name, data, "fixture"); err != nil {
			t.Fatal(err)
		}
	}
	return rn
}

// Two holder deletes in a row on a version-1 HEAD (as D4 makes them): the
// second finds the first one's delete intent not yet consumed (busy); the
// holder kicks its cleaning, which consumes it, and resumes the same
// operation, which completes. No request fails and no operation is left
// stalled.
func TestSnapshotDeleteHolderResumesAfterThePreviousIntentIsConsumed(t *testing.T) {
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
	rn := emptyImageRoot(t, st)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"a": {Root: rn, Gen: h.Gen + 1}, "b": {Root: rn, Gen: h.Gen + 1}}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	provider := &fakeChunkProvider{}
	control := NewChunkControl(provider, cat, volume)
	if _, err := control.DeleteSnapshot(ctx, "v1", "a"); err != nil {
		t.Fatalf("the first delete: %v", err)
	}
	if h, _, err := st.ReadHead(ctx); err != nil || h.List == nil {
		t.Fatalf("setup: the first delete's intent is not pending: %+v %v", h, err)
	}
	reader, err := layout.NewReader("/chunks", volume.Dir(), st.Fetch)
	if err != nil {
		t.Fatal(err)
	}
	ids := 0
	prevID := newHolderDeleteID
	newHolderDeleteID = func() (string, error) { ids++; return "holder-delete-b", nil }
	t.Cleanup(func() { newHolderDeleteID = prevID })
	consumed := 0
	provider.onKick = func() {
		if h, _, err := st.ReadHead(ctx); err == nil && h.List != nil {
			if _, err := layout.RunConsumeSnapshotDeleteIntent(ctx, st, reader); err != nil {
				t.Errorf("the cleaning's consume: %v", err)
			}
			consumed++
		}
	}
	if _, err := control.DeleteSnapshot(ctx, "v1", "b"); err != nil {
		t.Fatalf("the second delete, behind the first one's unconsumed intent: %v; want it resumed and completed", err)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || len(after.Snapshots) != 0 {
		t.Fatalf("after both deletes: %+v %v; want no snapshot", after, err)
	}
	if consumed == 0 {
		t.Fatal("the second delete completed without waiting for the first intent's consume; the control did not exercise the resume")
	}
	// One admission, and its own handle resumed to its terminal receipt.
	op, found, err := st.ReadSnapshotOperation(ctx, "holder-delete-b", "delete")
	if ids != 1 || err != nil || !found || op.State != "succeeded" || op.Sequence != 2 || op.Name != "b" || op.TargetGeneration == nil || *op.TargetGeneration != h.Gen+1 {
		t.Fatalf("the second delete's operation: ids made %d, %+v found=%v %v; want one admission (sequence 2) resumed to succeeded for b@%d", ids, op, found, err, h.Gen+1)
	}
}

// headMovingFiler moves HEAD once for each kicked pass, right before the
// next HEAD write of someone else: a cleaning pass that meets every try.
type headMovingFiler struct {
	*adapterManifestFiler
	passes atomic.Int64
	move   func()
	absent atomic.Bool // HEAD reads find nothing
}

func (f *headMovingFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == "HEAD" && f.absent.Load() {
		return nil, chunkstore.ErrNotFound
	}
	return f.adapterManifestFiler.LookupEntry(ctx, dir, name)
}

func (f *headMovingFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if e.GetName() == "HEAD" && f.passes.Load() > 0 {
		f.passes.Add(-1)
		f.move()
	}
	return f.adapterManifestFiler.UpdateEntry(ctx, dir, e, expected)
}

// newHeadMovingVolume is a version-1 HEAD with one snapshot "a", on a filer
// whose first HEAD write meets a pass that already runs.
func newHeadMovingVolume(t *testing.T) (*headMovingFiler, *chunkstore.BCatalog, chunkstore.VolumeRef, *chunkstore.LayoutStore) {
	t.Helper()
	ctx := context.Background()
	filer := &headMovingFiler{adapterManifestFiler: &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}}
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
	rn := emptyImageRoot(t, st)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	h.Version = layout.HeadVersion1
	h.Snapshots = map[string]layout.Snapshot{"a": {Root: rn, Gen: h.Gen + 1}}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	filer.move = func() {
		h, _, err := st.ReadHead(ctx)
		if err == nil {
			err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCleanEnd)
		}
		if err != nil {
			t.Errorf("the pass's HEAD write: %v", err)
		}
	}
	filer.passes.Store(1)
	return filer, cat, volume, st
}

// A delete whose HEAD write lost to a cleaning pass does not ask for another
// pass on each try: that pass would refuse the next try as well.
func TestSnapshotDeleteHolderDoesNotKeepTheCleaningThatRefusesItGoing(t *testing.T) {
	ctx := context.Background()
	filer, cat, volume, st := newHeadMovingVolume(t)
	provider := &fakeChunkProvider{onKick: func() { filer.passes.Store(1) }}
	if _, err := NewChunkControl(provider, cat, volume).DeleteSnapshot(ctx, "v1", "a"); err != nil {
		t.Fatalf("the delete, after %d kicks: %v; want it to land once the pass is over", len(provider.kicks), err)
	}
	if after, _, err := st.ReadHead(ctx); err != nil || len(after.Snapshots) != 0 {
		t.Fatalf("after the delete: %+v %v; want no snapshot", after, err)
	}
	if len(provider.kicks) != 2 {
		t.Fatalf("%d kicks; want one for the refused delete and one for its chunks", len(provider.kicks))
	}
}

// HEAD gone after a later refused try: the read before a further kick finds
// none, so the delete asks for no pass and refuses.
func TestSnapshotDeleteHolderHeadGoneWhileRefusedKicksNoMore(t *testing.T) {
	filer, cat, volume, _ := newHeadMovingVolume(t)
	provider := &fakeChunkProvider{}
	move := filer.move
	provider.onKick = func() {
		filer.move = func() {
			move()
			filer.absent.Store(true)
		}
		filer.passes.Store(1)
	}
	if _, err := NewChunkControl(provider, cat, volume).DeleteSnapshot(context.Background(), "v1", "a"); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("the delete, with HEAD gone: %v; want ErrHeadAbsent", err)
	}
	if !filer.absent.Load() || len(provider.kicks) != 1 {
		t.Fatalf("HEAD gone: %v, %d kicks; want the first refused try's kick only", filer.absent.Load(), len(provider.kicks))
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
