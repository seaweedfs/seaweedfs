package volume

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// racingHeadFiler runs between, before each HEAD update it forwards, while
// armed: another writer's HEAD update landing between a transition's HEAD
// read and its conditional write. times bounds how many updates it races
// (-1: every one).
type racingHeadFiler struct {
	*adapterManifestFiler
	mu      sync.Mutex
	times   int
	between func()
	busy    bool
}

func (f *racingHeadFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	f.mu.Lock()
	run := !f.busy && f.times != 0 && e.GetName() == layout.HeadName && f.between != nil
	if run {
		f.busy = true
		if f.times > 0 {
			f.times--
		}
	}
	f.mu.Unlock()
	if run {
		f.between() // its own HEAD update is forwarded unraced (busy)
		f.mu.Lock()
		f.busy = false
		f.mu.Unlock()
	}
	return f.adapterManifestFiler.UpdateEntry(ctx, dir, e, expected)
}

// deleteRaceFixture is a live volume, held by me, with snapshot "a", and a
// filer that can race its HEAD updates.
func deleteRaceFixture(t *testing.T) (context.Context, *racingHeadFiler, *chunkstore.BCatalog, chunkstore.VolumeRef, layout.HolderID) {
	t.Helper()
	ctx := context.Background()
	f := &racingHeadFiler{adapterManifestFiler: &adapterManifestFiler{Filer: chunkstore.NewMemFiler(), blobs: map[string][]byte{}}}
	cat, err := chunkstore.NewBCatalog(f, f, "/chunks")
	if err != nil {
		t.Fatal(err)
	}
	id, _ := layout.ParseVolumeID("00112233445566778899aabbccddeeff")
	ref := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, ref, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "a", ClaimID: "k"}
	h.Epoch, h.Holder, h.ClaimID, h.State = me.Epoch, me.Holder, me.ClaimID, layout.StateLive
	h.Snapshots = map[string]layout.Snapshot{"a": {Root: layout.RootName{Hash: layout.Sum([]byte("root"))}}}
	s, _ := cat.Store(ref)
	if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	return ctx, f, cat, ref, me
}

// The holder's cleaning begins (a HEAD update) between a snapshot delete's
// HEAD read and its conditional write. The delete is refused as
// head_conflict (409, retryable), never internal; HEAD keeps the snapshot
// (nothing of the delete applied); a retry completes the delete.
func TestSnapshotDeleteRacedByACleanBeginIsAHeadConflict(t *testing.T) {
	ctx, f, cat, ref, me := deleteRaceFixture(t)
	s, _ := cat.Store(ref)
	f.mu.Lock()
	f.times, f.between = 1, func() {
		if _, err := layout.RunBeginClean(ctx, s, me, "clean-1"); err != nil {
			t.Errorf("the racing clean-begin: %v", err)
		}
	}
	f.mu.Unlock()
	p := &fakeChunkProvider{}
	ctl := NewChunkControl(p, cat, ref)
	_, err := ctl.DeleteSnapshot(ctx, "v1", "a")
	if !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("setup: the raced delete: %v; want the HEAD precondition", err)
	}
	if status, code, retryable := chunkErrorCode(err); status != http.StatusConflict || code != codeHeadConflict || !retryable {
		t.Fatalf("a raced delete maps to %d %q retryable=%v; want 409 head_conflict retryable", status, code, retryable)
	}
	h, _, err := cat.ReadHead(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := h.Snapshots["a"]; !ok || h.Activity.Kind != layout.ActClean || len(p.kicks) != 0 {
		t.Fatalf("after the refused delete: snapshots %v, activity %v, kicks %v; want the snapshot kept, the cleaning's activity, no kick", h.Snapshots, h.Activity, p.kicks)
	}
	if _, err := ctl.DeleteSnapshot(ctx, "v1", "a"); err != nil {
		t.Fatalf("the retry: %v", err)
	}
	h, _, err = cat.ReadHead(ctx, ref)
	if _, still := h.Snapshots["a"]; err != nil || still {
		t.Fatalf("after the retry: %v %v; want the snapshot gone", h.Snapshots, err)
	}
}

// A conflict that persists (every attempt raced) stays head_conflict: the
// operator sees a retryable conflict, never an internal error.
func TestSnapshotDeleteUnderAPersistentConflictIsNeverInternal(t *testing.T) {
	ctx, f, cat, ref, _ := deleteRaceFixture(t)
	s, _ := cat.Store(ref)
	f.mu.Lock()
	f.times, f.between = -1, func() {
		h, _, err := s.ReadHead(ctx)
		if err != nil {
			t.Errorf("racing read: %v", err)
			return
		}
		if err := s.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
			t.Errorf("racing write: %v", err)
		}
	}
	f.mu.Unlock()
	ctl := NewChunkControl(&fakeChunkProvider{}, cat, ref)
	for attempt := 0; attempt < 3; attempt++ {
		_, err := ctl.DeleteSnapshot(ctx, "v1", "a")
		if status, code, retryable := chunkErrorCode(err); err == nil || status != http.StatusConflict || code != codeHeadConflict || !retryable {
			t.Fatalf("attempt %d under a persistent conflict: %v -> %d %q retryable=%v; want 409 head_conflict retryable", attempt, err, status, code, retryable)
		}
	}
}
