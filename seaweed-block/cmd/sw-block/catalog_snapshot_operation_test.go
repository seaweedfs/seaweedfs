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
