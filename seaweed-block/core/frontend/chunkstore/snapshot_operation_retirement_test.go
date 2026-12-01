package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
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

// A transport failure before the receipt file's create applies leaves only the
// admission authority. That durable intent must still exclude changed retries.
type snapshotOperationMissingReceiptFiler struct {
	Filer
	failNext bool
}

func (f *snapshotOperationMissingReceiptFiler) CreateEntry(ctx context.Context, dir string, entry *filerpb.Entry, exclusive bool) error {
	if f.failNext && string(entry.Extended[layoutKind]) == "snapshot-operation" {
		f.failNext = false
		return errors.New("receipt create interrupted before persistence")
	}
	return f.Filer.CreateEntry(ctx, dir, entry, exclusive)
}

func TestSnapshotOperationTornAdmissionKeepsOriginalIntent(t *testing.T) {
	for _, change := range []string{"name", "fingerprint"} {
		t.Run(change, func(t *testing.T) {
			ctx := context.Background()
			_, _, original, _ := cleanFixture(t)
			faults := &snapshotOperationMissingReceiptFiler{Filer: original.f, failNext: true}
			store, err := NewLayoutStore(faults, original.b, original.root, original.id)
			if err != nil {
				t.Fatal(err)
			}
			fingerprint := strings.Repeat("a", 64)
			_, created, err := store.CreateSnapshotOperation(ctx, "torn-admission", "create", "daily", fingerprint)
			var remote *CatalogError
			if created || !errors.As(err, &remote) || !remote.Retryable {
				t.Fatalf("interrupted admission must remain retryable: created=%v err=%v", created, err)
			}
			reopened, err := NewLayoutStore(original.f, original.b, original.root, original.id)
			if err != nil {
				t.Fatal(err)
			}
			name, changedFingerprint := "daily", fingerprint
			if change == "name" {
				name = "other"
			} else {
				changedFingerprint = strings.Repeat("b", 64)
			}
			if _, created, err := reopened.CreateSnapshotOperation(ctx, "torn-admission", "create", name, changedFingerprint); created || !errors.Is(err, ErrSnapshotOperationIntent) {
				t.Fatalf("torn admission forgot original %s: created=%v err=%v", change, created, err)
			}
			if _, _, err := reopened.CreateSnapshotOperation(ctx, "torn-admission", "create", "daily", fingerprint); err != nil {
				t.Fatalf("same-intent retry could not repair its missing receipt: %v", err)
			}
			op, found, err := reopened.ReadSnapshotOperation(ctx, "torn-admission", "create")
			if err != nil || !found || op.Name != "daily" || op.Fingerprint != fingerprint || op.State != "accepted" {
				t.Fatalf("repaired receipt changed intent or executed work: found=%v receipt=%+v err=%v", found, op, err)
			}
		})
	}
}
