package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

func TestSnapshotDeleteCatalogResumesDurableIntentOnAnotherExecutor(t *testing.T) {
	ctx := context.Background()
	cat, volume, store, _ := cleanFixture(t)
	op, err := store.AdmitSnapshotDeleteOperation(ctx, "offline-delete", "daily", func(context.Context) (uint64, error) { return 19, nil })
	if err != nil {
		t.Fatal(err)
	}
	uncertain := errors.New("work interrupted after durable progress")
	stalled, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, func(_ context.Context, st *LayoutStore, got SnapshotOperation) error {
		if got.Instance != op.Instance || got.Sequence != op.Sequence || *got.TargetGeneration != 19 {
			t.Fatalf("work changed target: %+v", got)
		}
		return uncertain
	})
	if !errors.Is(err, uncertain) || stalled.State != "stalled" {
		t.Fatalf("uncertain work made terminal: %+v %v", stalled, err)
	}
	other, err := NewBCatalog(store.f, store.b, cat.base)
	if err != nil {
		t.Fatal(err)
	}
	completed := json.RawMessage(`{"state":"absent","name":"daily"}`)
	done, err := other.RunSnapshotDeleteOperation(ctx, volume, stalled, func(_ context.Context, st *LayoutStore, got SnapshotOperation) error {
		if got.Owner == stalled.Owner || got.Instance != op.Instance || *got.TargetGeneration != 19 {
			t.Fatalf("resume lost identity or owner rotation: %+v", got)
		}
		_, err := st.AdvanceSnapshotOperation(ctx, got, "succeeded", completed, "")
		return err
	})
	if err != nil || done.State != "succeeded" || string(done.Result) != string(completed) {
		t.Fatalf("resume failed: %+v %v", done, err)
	}
	got, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, func(context.Context, *LayoutStore, SnapshotOperation) error {
		t.Fatal("terminal replay did work")
		return nil
	})
	if err != nil || string(got.Result) != string(completed) {
		t.Fatalf("original result missing: %+v %v", got, err)
	}
}

func TestSnapshotDeleteCatalogRefusesWrongIntentBeforeWork(t *testing.T) {
	ctx := context.Background()
	cat, volume, store, _ := cleanFixture(t)
	op, err := store.AdmitSnapshotDeleteOperation(ctx, "fixed", "daily", func(context.Context) (uint64, error) { return 19, nil })
	if err != nil {
		t.Fatal(err)
	}
	work := func(context.Context, *LayoutStore, SnapshotOperation) error {
		t.Fatal("invalid request reached work")
		return nil
	}
	wrong := op
	wrong.Name = "replacement"
	if _, err := cat.RunSnapshotDeleteOperation(ctx, volume, wrong, work); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("changed intent: %v", err)
	}
	wrong = op
	wrong.Sequence++
	if _, err := cat.RunSnapshotDeleteOperation(ctx, volume, wrong, work); err == nil {
		t.Fatal("invented sequence admitted")
	}
	wrong = op
	wrong.Owner = "stale"
	if _, err := cat.RunSnapshotDeleteOperation(ctx, volume, wrong, work); !errors.Is(err, ErrSnapshotOperationOwner) {
		t.Fatalf("stale owner: %v", err)
	}
	wrongVolume := volume
	wrongVolume.ID = newRef(t, "wrong").ID
	if _, err := cat.RunSnapshotDeleteOperation(ctx, wrongVolume, op, work); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("wrong volume: %v", err)
	}
}

func TestSnapshotDeleteCatalogCannotInferSuccessFromWorkReturn(t *testing.T) {
	ctx := context.Background()
	cat, volume, store, _ := cleanFixture(t)
	op, err := store.AdmitSnapshotDeleteOperation(ctx, "not-complete", "daily", func(context.Context) (uint64, error) { return 19, nil })
	if err != nil {
		t.Fatal(err)
	}
	got, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, func(context.Context, *LayoutStore, SnapshotOperation) error { return nil })
	if err == nil || got.State != "running" {
		t.Fatalf("nil work error fabricated durable completion: %+v %v", got, err)
	}
	current, readErr := store.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
	if readErr != nil || current.State != "running" || len(current.Result) != 0 {
		t.Fatalf("unproved completion persisted: %+v %v", current, readErr)
	}
}
