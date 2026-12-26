package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/retain"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// The holder's maintenance pass on a record
// this process NO LONGER HOLDS (another holder claimed it at a newer
// generation). The refusal comes FIRST in the pass: retention does not run
// (ZERO record writes, though this process's own stale view has a snapshot to
// retire), nothing is listed or deleted (ZERO deletes), and the pass answers
// with the fence a cut would get, which the provider latches and the process
// watcher turns into the exit. On a record this process still holds the pass
// is as it was: it retires what the schedule no longer keeps.
func TestBlock12MaintenanceOnARecordThisProcessNoLongerHolds(t *testing.T) {
	for _, taken := range []bool{false, true} {
		t.Run(map[bool]string{false: "still held", true: "taken by another holder"}[taken], func(t *testing.T) {
			ctx := context.Background()
			mem := chunkstore.NewMemFiler()
			mf := &lookupFails{MemFiler: mem}
			cat, err := chunkstore.NewBCatalog(mf, mem.Blobs(), defaultChunkPath)
			if err != nil {
				t.Fatal(err)
			}
			geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096}
			res, err := cat.CreateNamed(ctx, "v1", geo)
			if err != nil {
				t.Fatal(err)
			}
			ref := res.Ref
			st, err := cat.Store(ref)
			if err != nil {
				t.Fatal(err)
			}
			born, _, err := st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			live, err := layout.StartAt(ctx, st, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
			if err != nil {
				t.Fatal(err)
			}
			// Two scheduled snapshots; the schedule keeps ONE: one to retire.
			scheduled := func(createdNs int64) layout.Snapshot {
				return layout.Snapshot{Root: *live.Current, Position: live.Position, Gen: live.Gen,
					Meta: layout.SnapshotMeta{CreatedNs: createdNs, Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "1"}}}
			}
			next := live
			next.Snapshots = map[string]layout.Snapshot{"older": scheduled(1), "newer": scheduled(2)}
			if err := st.UpdateHead(ctx, live.Gen, next, layout.CauseCommit); err != nil {
				t.Fatalf("setup: the two scheduled snapshots: %v", err)
			}
			held, _, err := st.ReadHead(ctx)
			if err != nil || len(held.Snapshots) != 2 {
				t.Fatalf("setup: %+v %v", held.Snapshots, err)
			}
			defer cat.BindVolume(ref, held)()

			other, err := chunkstore.NewBCatalog(mem, mem.Blobs(), defaultChunkPath)
			if err != nil {
				t.Fatal(err)
			}
			if taken {
				os, err := other.Store(ref)
				if err != nil {
					t.Fatal(err)
				}
				moved := held
				moved.Epoch, moved.Holder, moved.ClaimID = held.Epoch+1, "s2/r1", "k2"
				if err := os.UpdateHead(ctx, held.Gen, moved, layout.CauseClaim); err != nil {
					t.Fatalf("the takeover: %v", err)
				}
			}
			writes := mf.writes
			pass := newChunkMaintenance(cat, ref, func(context.Context) (layoutCleaner, error) { return &recordingCleaner{}, nil }, true, time.Now)
			err = pass(ctx, "v1")
			raw, _, rerr := other.ReadHead(ctx, ref) // the store's record, read by a process with no binding
			if rerr != nil {
				t.Fatal(rerr)
			}
			if !taken {
				if _, still := raw.Snapshots["older"]; err != nil || still || len(raw.Snapshots) != 1 {
					t.Fatalf("a record this process still holds: %v, snapshots %d (older kept %t); want the pass as it was: the older one retired", err, len(raw.Snapshots), still)
				}
				return
			}
			if !errors.Is(err, storage.ErrChunkLayerFenced) || !errors.Is(err, layout.ErrNotHolder) {
				t.Fatalf("the pass on a taken record: %v; want the fence a cut would get (not the holder)", err)
			}
			if got := mf.writes - writes; got != 0 {
				t.Fatalf("the pass on a taken record sent %d entry writes or deletes to the store; want none (retention must not run first)", got)
			}
			if len(raw.Snapshots) != 2 || raw.Holder != "s2/r1" {
				t.Fatalf("the taken record after the old holder's pass: %d snapshots, holder %q; want it untouched", len(raw.Snapshots), raw.Holder)
			}
		})
	}
}

// Rule 1: the record is taken AFTER the pass's
// top read said "still held" and BEFORE retention. Retention's own record
// write is then refused on the generation: that not-holder ENDS THE ROUND
// THERE: the cleaning does not run (ZERO lists, ZERO deletes after the
// takeover) and the pass answers with the fence. (A LABEL refusal in
// retention is another cause and still lets the clean run:
// TestBlock12MaintenanceCleansAfterARefusedNamedRetention.)
func TestBlock12MaintenanceStopsWhenTheRecordIsTakenAfterItsTopRead(t *testing.T) {
	ctx := context.Background()
	mem := chunkstore.NewMemFiler()
	mf := &lookupFails{MemFiler: mem}
	cat, err := chunkstore.NewBCatalog(mf, mem.Blobs(), defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	geo := layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 8 * 4096}
	res, err := cat.CreateNamed(ctx, "v1", geo)
	if err != nil {
		t.Fatal(err)
	}
	ref := res.Ref
	st, err := cat.Store(ref)
	if err != nil {
		t.Fatal(err)
	}
	born, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	live, err := layout.StartAt(ctx, st, "s1/r1", layout.Endpoint{}, layout.LocalRoot{Geometry: geo, ClaimID: "k", Fresh: true, Position: born.Position}, layout.At{VolumeID: ref.ID, Gen: born.Gen})
	if err != nil {
		t.Fatal(err)
	}
	scheduled := func(createdNs int64) layout.Snapshot {
		return layout.Snapshot{Root: *live.Current, Position: live.Position, Gen: live.Gen,
			Meta: layout.SnapshotMeta{CreatedNs: createdNs, Class: layout.ClassScheduled, Labels: map[string]string{retain.LabelScheduleKeep: "1"}}}
	}
	next := live
	next.Snapshots = map[string]layout.Snapshot{"older": scheduled(1), "newer": scheduled(2)} // one to retire
	if err := st.UpdateHead(ctx, live.Gen, next, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	held, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer cat.BindVolume(ref, held)()
	other, err := chunkstore.NewBCatalog(mem, mem.Blobs(), defaultChunkPath)
	if err != nil {
		t.Fatal(err)
	}
	var lists, deletes int
	mf.afterRecordRead = func() { // right after the pass's top read: another holder claims
		os, err := other.Store(ref)
		if err != nil {
			t.Error(err)
			return
		}
		moved := held
		moved.Epoch, moved.Holder, moved.ClaimID = held.Epoch+1, "s2/r1", "k2"
		if err := os.UpdateHead(ctx, held.Gen, moved, layout.CauseClaim); err != nil {
			t.Errorf("the takeover: %v", err)
		}
		lists, deletes = mf.lists, mf.deletes
	}
	pass := newChunkMaintenance(cat, ref, func(context.Context) (layoutCleaner, error) { return &recordingCleaner{}, nil }, true, time.Now)
	err = pass(ctx, "v1")
	if mf.afterRecordRead != nil {
		t.Fatal("the pass never read the record at its top")
	}
	if !errors.Is(err, storage.ErrChunkLayerFenced) {
		t.Fatalf("the pass whose retention write was refused on a taken record: %v; want the fence a cut would get", err)
	}
	if mf.lists != lists || mf.deletes != deletes {
		t.Fatalf("after the takeover the pass listed %d times and deleted %d times; want the round ended at retention's not-holder: no clean", mf.lists-lists, mf.deletes-deletes)
	}
	raw, _, err := other.ReadHead(ctx, ref)
	if err != nil || len(raw.Snapshots) != 2 || raw.Holder != "s2/r1" {
		t.Fatalf("the taken record after the old holder's pass: %d snapshots, holder %q (%v); want it untouched", len(raw.Snapshots), raw.Holder, err)
	}
}
