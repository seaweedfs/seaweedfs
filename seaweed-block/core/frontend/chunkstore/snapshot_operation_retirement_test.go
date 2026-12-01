package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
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

// Separate store instances represent independent executors sharing the same
// filer. A process-local queue or mutex cannot be the durable admission bound.
func TestSnapshotOperationRetirementConcurrentAdmissionsShareLastSlot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _, store, _ := cleanFixture(t)
	fingerprint := strings.Repeat("a", 64)
	for i := range 4095 {
		if _, created, err := store.CreateSnapshotOperation(ctx, fmt.Sprintf("pending-%04d", i), "create", "daily", fingerprint); err != nil || !created {
			t.Fatalf("seed %d: created=%v err=%v", i, created, err)
		}
	}
	const contenders = 32
	stores := make([]*LayoutStore, contenders)
	for i := range stores {
		var err error
		stores[i], err = NewLayoutStore(store.f, store.b, store.root, store.id)
		if err != nil {
			t.Fatal(err)
		}
	}
	type answer struct {
		id      string
		created bool
		err     error
	}
	start := make(chan struct{})
	answers := make(chan answer, contenders)
	for i, independent := range stores {
		go func() {
			<-start
			id := fmt.Sprintf("contender-%02d", i)
			_, created, err := independent.CreateSnapshotOperation(ctx, id, "create", "daily", fingerprint)
			answers <- answer{id, created, err}
		}()
	}
	close(start)
	admitted := 0
	for range contenders {
		result := <-answers
		if result.err == nil && result.created {
			admitted++
		} else {
			var refusal *CatalogError
			if result.created || !errors.As(result.err, &refusal) || refusal.Code != "operation_capacity" || !refusal.Retryable {
				t.Errorf("unexpected competing admission answer: %+v", result)
			}
		}
		_, found, err := store.ReadSnapshotOperation(ctx, result.id, "create")
		if err != nil || found != result.created {
			t.Errorf("answer and durable receipt disagree for %s: created=%v found=%v err=%v", result.id, result.created, found, err)
		}
	}
	if admitted != 1 {
		t.Fatalf("4095 pending receipts leave one shared slot, but %d of %d independent admissions succeeded", admitted, contenders)
	}
}
