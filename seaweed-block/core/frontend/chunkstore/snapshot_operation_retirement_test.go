package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// The durable bound includes accepted, running and stalled records. Reopening
// the store must not turn those records into free admission capacity.
func TestSnapshotOperationRetirementFullPendingRefusesWithoutLosingReceipt(t *testing.T) {
	ctx := context.Background()
	_, _, store, _ := cleanFixture(t)
	fingerprint := strings.Repeat("a", 64)
	var first, stalled SnapshotOperation
	for i := range 4096 {
		op, created, err := store.CreateSnapshotOperation(ctx, fmt.Sprintf("pending-%04d", i), "create", "daily", fingerprint)
		if err != nil || !created {
			t.Fatalf("admit %d: created=%v err=%v", i, created, err)
		}
		if i == 0 {
			first = op
		}
		if i == 1 {
			running, err := store.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
			if err != nil {
				t.Fatal(err)
			}
			stalled, err = store.AdvanceSnapshotOperation(ctx, running, "stalled", nil, "")
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	reopened, err := NewLayoutStore(store.f, store.b, store.root, store.id)
	if err != nil {
		t.Fatal(err)
	}
	_, created, err := reopened.CreateSnapshotOperation(ctx, "overflow", "create", "daily", fingerprint)
	var refusal *CatalogError
	if created || !errors.As(err, &refusal) || !refusal.Retryable || refusal.Code != "operation_capacity" || refusal.Message != "operation records full: 4096 pending" {
		t.Fatalf("4097th pending admission must refuse without a record: created=%v err=%v", created, err)
	}
	if _, found, err := reopened.ReadSnapshotOperation(ctx, "overflow", "create"); err != nil || found {
		t.Fatalf("refused admission persisted: found=%v err=%v", found, err)
	}
	for _, want := range []SnapshotOperation{first, stalled} {
		got, created, err := reopened.CreateSnapshotOperation(ctx, want.ID, want.Verb, want.Name, want.Fingerprint)
		if err != nil || created || got.Instance != want.Instance || got.State != want.State || got.Revision != want.Revision {
			t.Fatalf("pending retry lost its retained record at capacity: got=%+v want=%+v created=%v err=%v", got, want, created, err)
		}
	}
}
