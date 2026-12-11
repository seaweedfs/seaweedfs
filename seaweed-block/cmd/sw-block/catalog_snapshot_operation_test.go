package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestSnapshotDeleteOfflineCLILeavesProgressInFiler(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	cat, err := chunkstore.NewBCatalog(mem, mem, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.ParseVolumeID("00000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "offline-original", "daily", func(context.Context) (uint64, error) { return 19, nil })
	if err != nil {
		t.Fatal(err)
	}
	var out, logs bytes.Buffer
	code := chunkRunCatalogSnapshotDelete(ctx, cat, v, op, func(context.Context, *chunkstore.LayoutStore, chunkstore.SnapshotOperation) error {
		t.Fatal("no-wait launched local work")
		return nil
	}, true, &out, &logs)
	if code != 0 || !strings.Contains(out.String(), `"operation_id":"offline-original"`) || !strings.Contains(logs.String(), op.Instance) {
		t.Fatalf("no resumable identity: code=%d out=%s logs=%s", code, &out, &logs)
	}
	unchanged, err := st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
	if err != nil || unchanged.Revision != op.Revision {
		t.Fatalf("no-wait mutated authority: %+v %v", unchanged, err)
	}
	out.Reset()
	logs.Reset()
	code = chunkRunCatalogSnapshotDelete(ctx, cat, v, op, func(context.Context, *chunkstore.LayoutStore, chunkstore.SnapshotOperation) error {
		return errors.New("interrupted durable work")
	}, false, &out, &logs)
	if code == 0 || !strings.Contains(out.String(), `"retryable":true`) {
		t.Fatalf("interruption reported completion: code=%d out=%s", code, &out)
	}
	other, err := chunkstore.NewBCatalog(mem, mem, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	store, err := other.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	retained, err := store.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
	if err != nil || retained.State != "stalled" {
		t.Fatalf("progress was process local: %+v %v", retained, err)
	}
	out.Reset()
	logs.Reset()
	code = chunkRunCatalogSnapshotDelete(ctx, other, v, retained, func(_ context.Context, st *chunkstore.LayoutStore, got chunkstore.SnapshotOperation) error {
		if *got.TargetGeneration != 19 {
			t.Fatalf("changed target: %+v", got)
		}
		_, err := st.AdvanceSnapshotOperation(ctx, got, "succeeded", json.RawMessage(`{"name":"daily","state":"absent"}`), "")
		return err
	}, false, &out, &logs)
	if code != 0 || out.String() != `{"name":"daily","state":"absent"}` {
		t.Fatalf("resume result: code=%d out=%q", code, out.String())
	}
}

func TestSnapshotDeleteOfflineCLIUsesAtomicLogicalStep(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	cat, err := chunkstore.NewBCatalog(mem, mem, "/blocks")
	if err != nil {
		t.Fatal(err)
	}
	id, err := layout.ParseVolumeID("00000000000000000000000000000001")
	if err != nil {
		t.Fatal(err)
	}
	v := chunkstore.VolumeRef{Name: "v1", ID: id}
	if _, err := cat.CreateVolume(ctx, v, layout.Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}); err != nil {
		t.Fatal(err)
	}
	st, err := cat.Store(v)
	if err != nil {
		t.Fatal(err)
	}
	root, segments, err := layout.Build(map[uint64]layout.Ref{})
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
	h.Snapshots = map[string]layout.Snapshot{"daily": {Root: rn, Gen: 2}}
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseSnapshotUnchanged); err != nil {
		t.Fatal(err)
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "cli-real", "daily", func(context.Context) (uint64, error) { return 2, nil })
	if err != nil {
		t.Fatal(err)
	}
	var out, logs bytes.Buffer
	code := chunkRunCatalogSnapshotDelete(ctx, cat, v, op, nil, false, &out, &logs)
	if code != 0 || out.String() != `{"volume_id":"00000000000000000000000000000001","name":"daily","gen":2}` {
		t.Fatalf("real logical answer: code=%d out=%s logs=%s", code, &out, &logs)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.Gen != 3 || h.List == nil || len(h.Snapshots) != 0 {
		t.Fatalf("CLI did not use atomic unlink/intent: %+v %v", h, err)
	}
}

func TestSnapshotDeletePublicOperationKeepsTargetAcrossRecreation(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "v1", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target := h.Snapshots["daily"]
	target.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	h.Snapshots["daily"] = target
	if err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "delete-original"})
	code, first, logs := runChunk(args...)
	if code != 0 {
		t.Fatalf("delete admission: %d %s %s", code, first, logs)
	}
	if !strings.Contains(logs, "delete-original") {
		t.Fatalf("missing resumable identity: %s", logs)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || len(h.Snapshots) != 0 || h.List == nil {
		t.Fatalf("logical delete: %+v %v", h, err)
	}
	replacement := target
	replacement.Gen = h.Gen + 1
	h.Snapshots = map[string]layout.Snapshot{"daily": replacement}
	if err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	code, replay, logs := runChunk(args...)
	if code != 0 || replay != first {
		t.Fatalf("original reply changed: code=%d first=%s replay=%s logs=%s", code, first, replay, logs)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.Snapshots["daily"].Gen != replacement.Gen {
		t.Fatalf("retry removed replacement: %+v %v", h, err)
	}
}

func TestSnapshotDeletePublicNoWaitResumesSameAdmission(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "v1", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap := h.Snapshots["daily"]
	snap.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	h.Snapshots["daily"] = snap
	if err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "queued-delete"})
	code, out, logs := runChunk(append(args, "--no-wait")...)
	if code != 0 || !strings.Contains(out, `"operation_id":"queued-delete"`) {
		t.Fatalf("admission: %d %s %s", code, out, logs)
	}
	after, _, err := st.ReadHead(ctx)
	if err != nil || after.Gen != h.Gen+1 || len(after.Snapshots) != 1 {
		t.Fatalf("no-wait executed: %+v %v", after, err)
	}
	op, found, err := st.ReadSnapshotOperation(ctx, "queued-delete", "delete")
	if err != nil || !found || *op.TargetGeneration != snap.Gen {
		t.Fatalf("missing durable target: %+v %v", op, err)
	}
	code, out, logs = runChunk(args...)
	if code != 0 || !strings.Contains(out, `"gen":`) {
		t.Fatalf("resume: %d %s %s", code, out, logs)
	}
	after, _, err = st.ReadHead(ctx)
	if err != nil || len(after.Snapshots) != 0 || after.List == nil {
		t.Fatalf("resume not logical: %+v %v", after, err)
	}
}

func TestSnapshotDeletePublicAbsentHeadRefuses(t *testing.T) {
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	id, _ := layout.ParseVolumeID("00000000000000000000000000000001")
	v := chunkstore.VolumeRef{Name: "missing", ID: id}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "absent"})
	code, out, _ := runChunk(args...)
	if code != chunkExitFailed || chunkErrorOut(t, out).Code != "volume_not_found" {
		t.Fatalf("absent HEAD accepted: %d %s", code, out)
	}
}

func TestSnapshotDeletePublicRefusesUnstampedLegacyAndChangedIntent(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "v1", "daily")
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "daily", "--request-id", "kept"})
	code, out, _ := runChunk(args...)
	if code != chunkExitFailed || chunkErrorOut(t, out).Code != "snapshot_generation_unavailable" || !chunkErrorOut(t, out).Retryable {
		t.Fatalf("legacy target admitted: %d %s", code, out)
	}
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap := h.Snapshots["daily"]
	snap.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	h.Snapshots["daily"] = snap
	if err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	code, out, _ = runChunk(append(args, "--no-wait")...)
	if code != 0 {
		t.Fatalf("admission: %d %s", code, out)
	}
	changed := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "other", "--request-id", "kept"})
	code, out, _ = runChunk(changed...)
	if code != chunkExitFailed || chunkErrorOut(t, out).Code != "operation_intent_conflict" || chunkErrorOut(t, out).Retryable {
		t.Fatalf("changed intent accepted: %d %s", code, out)
	}
	h, _, err = st.ReadHead(ctx)
	if err != nil || h.Snapshots["daily"].Gen != snap.Gen {
		t.Fatalf("changed intent wrote HEAD: %+v %v", h, err)
	}
}

func TestSnapshotDeletePublicInitiallyAbsentIsRetainedRefusal(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "v1", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap := h.Snapshots["daily"]
	snap.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	h.Snapshots["daily"] = snap
	if err = st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "absent", "--request-id", "missing-delete", "--no-wait"})
	code, out, _ := runChunk(args...)
	if code != chunkExitFailed || chunkErrorOut(t, out).Code != "snapshot_not_found" {
		t.Fatalf("absence reported accepted: %d %s", code, out)
	}
	op, found, err := st.ReadSnapshotOperation(ctx, "missing-delete", "delete")
	if err != nil || !found || op.State != "refused" || *op.TargetGeneration != 0 {
		t.Fatalf("absence not retained: %+v %v", op, err)
	}
}

func TestSnapshotDeletePublicAfterV11CommitStampsEveryIncarnation(t *testing.T) {
	for _, snapshot := range []string{"modern", ""} {
		t.Run("snapshot="+snapshot, func(t *testing.T) {
			ctx := context.Background()
			mem := newMemChunkStore()
			useMemChunkStore(t, mem)
			v := cliVolume(t, mem, "v1", "legacy-one")
			addSnapshot(t, mem, v, "legacy-two", layout.SnapshotMeta{}, "legacy-second", 2)
			cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
			st, _ := cat.Store(v)
			h, _, err := st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			reader, _ := layout.NewReader(defaultChunkPathCLI, v.Dir(), st.Fetch)
			image, err := reader.Open(ctx, *h.Current)
			if err != nil {
				t.Fatal(err)
			}
			ref, _, err := image.Resolve(ctx, 1)
			if err != nil {
				t.Fatal(err)
			}
			entries := map[uint64]layout.Ref{1: ref}
			me := layout.HolderID{Epoch: 1, Holder: "s/r", ClaimID: "k"}
			begun, err := layout.RunBegin(ctx, st, me, "modern-cut")
			if err != nil {
				t.Fatal(err)
			}
			root, segments, _ := layout.Build(entries)
			rn, rb, _ := layout.NameRoot(root)
			objects := map[string][]byte{rn.Path(): rb}
			for name, data := range segments {
				objects[name.Path()] = data
			}
			for name, data := range objects {
				if err := layout.EnsureObject(ctx, st, name, data, "modern-cut"); err != nil {
					t.Fatal(err)
				}
			}
			// A v1.1 holder commits at its attach level: a new cluster's 1.
			committed, err := layout.RunCommit(layout.WithFormatLevel(ctx, 1), st, st, v.Name, me, layout.CommitRequest{Session: "modern-cut", Prev: entries, Next: entries, Position: 3, Snapshot: snapshot, V11: true}, layout.CauseCommit)
			if err != nil {
				t.Fatal(err)
			}
			for name, entry := range committed.Snapshots {
				if entry.Gen != begun.Gen+1 {
					t.Fatalf("snapshot %s generation=%d want=%d", name, entry.Gen, begun.Gen+1)
				}
				args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", name, "--request-id", "delete-" + name})
				code, out, logs := runChunk(args...)
				if code != 0 {
					t.Fatalf("delete %s: code=%d %s %s", name, code, out, logs)
				}
				if _, err := layout.RunConsumeSnapshotDeleteIntent(ctx, st, reader); err != nil {
					t.Fatal(err)
				}
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || len(after.Snapshots) != 0 {
				t.Fatalf("snapshots remain: %+v err=%v", after, err)
			}
		})
	}
}
