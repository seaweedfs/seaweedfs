package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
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
	// This bounds a hung worker; it is not a latency assertion for the 4096
	// index publications or for race-instrumented admission contention.
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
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

func TestSnapshotOperationTornAdmissionWithAbsentHEADRefuses(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	faults := &snapshotOperationMissingReceiptFiler{Filer: original.f, failNext: true}
	store, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("a", 64)
	if _, _, err := store.CreateSnapshotOperation(ctx, "torn", "create", "daily", fingerprint); err == nil {
		t.Fatal("missing-file seam did not fail")
	}
	idx, err := store.readOperationIndex(ctx)
	if err != nil || len(idx.slots) != 1 {
		t.Fatalf("missing issued slot before HEAD loss: %+v %v", idx, err)
	}
	if err := original.f.DeleteEntry(ctx, original.root, layout.HeadName, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateSnapshotOperation(ctx, "torn", "create", "daily", fingerprint); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("absent HEAD recreated receipt: %v", err)
	}
	if _, err := store.readOperationIndex(ctx); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("missing HEAD exposed issued authority: %v", err)
	}
	if _, found, err := store.readOperationReceipt(ctx, idx.slots[0]); err != nil || found {
		t.Fatalf("absent HEAD repair wrote receipt: found=%v err=%v", found, err)
	}
}

func TestSnapshotOperationMissingIndexNeverResetsIssuedSequences(t *testing.T) {
	ctx := context.Background()
	_, _, store, _ := cleanFixture(t)
	fingerprint := strings.Repeat("a", 64)
	if _, _, err := store.CreateSnapshotOperation(ctx, "issued", "create", "daily", fingerprint); err != nil {
		t.Fatal(err)
	}
	if err := store.f.DeleteEntry(ctx, store.operationDirectory(), operationIndexName, nil); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateSnapshotOperation(ctx, "new", "create", "daily", fingerprint); !errors.Is(err, layout.ErrCorrupt) {
		t.Fatalf("lost index was taken for a new namespace: %v", err)
	}
	if _, err := store.f.LookupEntry(ctx, store.operationDirectory(), operationIndexName); !errors.Is(err, ErrNotFound) {
		t.Fatalf("lost index was republished with a reset high water: %v", err)
	}
}

func TestSnapshotOperationRetirementUsesAdmissionOrderAndDoesNotAliasOldHandle(t *testing.T) {
	ctx := context.Background()
	_, _, store, _ := cleanFixture(t)
	fingerprint := strings.Repeat("a", 64)
	var first, stalled, later SnapshotOperation
	for i := range 4096 {
		op, _, err := store.CreateSnapshotOperation(ctx, fmt.Sprintf("pending-%04d", i), "create", "daily", fingerprint)
		if err != nil {
			t.Fatal(err)
		}
		switch i {
		case 0:
			first = op
		case 1:
			stalled = op
		case 2:
			later = op
		}
	}
	var err error
	stalled, err = store.AdvanceSnapshotOperation(ctx, stalled, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	stalled, err = store.AdvanceSnapshotOperation(ctx, stalled, "stalled", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	// Completion order is the reverse of admission order.
	later, err = store.AdvanceSnapshotOperation(ctx, later, "refused", nil, "name_taken")
	if err != nil {
		t.Fatal(err)
	}
	first, err = store.AdvanceSnapshotOperation(ctx, first, "succeeded", json.RawMessage(`{"original":true}`), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.CreateSnapshotOperation(ctx, "new-request", "create", "new", fingerprint); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ReadSnapshotOperationHandle(ctx, first.ID, first.Verb, first.Instance, first.Sequence); !errors.Is(err, ErrSnapshotOperationRetired) {
		t.Fatalf("old handle did not retire: %v", err)
	}
	if got, err := store.ReadSnapshotOperationHandle(ctx, later.ID, later.Verb, later.Instance, later.Sequence); err != nil || got.State != "refused" {
		t.Fatalf("younger terminal retired first: %+v %v", got, err)
	}
	newIncarnation, created, err := store.CreateSnapshotOperation(ctx, first.ID, first.Verb, "reused", fingerprint)
	if err != nil || !created || newIncarnation.Instance == first.Instance || newIncarnation.Sequence <= later.Sequence {
		t.Fatalf("same-ID reuse adopted an old incarnation: %+v created=%v err=%v", newIncarnation, created, err)
	}
	if _, err := store.ReadSnapshotOperationHandle(ctx, first.ID, first.Verb, first.Instance, first.Sequence); !errors.Is(err, ErrSnapshotOperationRetired) {
		t.Fatalf("old handle aliased reused ID: %v", err)
	}
	if _, err := store.AdvanceSnapshotOperation(ctx, first, "running", nil, ""); !errors.Is(err, ErrSnapshotOperationOwner) {
		t.Fatalf("retired worker advanced reused ID: %v", err)
	}
	if got, found, err := store.ReadSnapshotOperation(ctx, stalled.ID, stalled.Verb); err != nil || !found || got.Instance != stalled.Instance || got.State != "stalled" {
		t.Fatalf("stalled record retired: %+v found=%v err=%v", got, found, err)
	}
	entry, err := store.f.LookupEntry(ctx, store.operationDirectory(), operationIndexName)
	if err != nil || len(entry.Content) != 48+4096*73 || len(entry.Chunks) != 0 {
		t.Fatalf("index exceeded fixed geometry: bytes=%d err=%v", len(entry.GetContent()), err)
	}
}

type operationIndexFaultFiler struct {
	Filer
	failDelete      bool
	failKind        string
	loseIndexCreate bool
}

func (f *operationIndexFaultFiler) CreateEntry(ctx context.Context, dir string, entry *filerpb.Entry, exclusive bool) error {
	err := f.Filer.CreateEntry(ctx, dir, entry, exclusive)
	if err == nil && f.loseIndexCreate && string(entry.Extended[layoutKind]) == "snapshot-operation-index" {
		f.loseIndexCreate = false
		return errors.New("lost applied index create answer")
	}
	return err
}

func (f *operationIndexFaultFiler) UpdateEntry(ctx context.Context, dir string, entry *filerpb.Entry, expected map[string][]byte) error {
	if f.failKind != "" && string(entry.Extended[layoutKind]) == f.failKind {
		f.failKind = ""
		return errors.New("metadata update interrupted before persistence")
	}
	return f.Filer.UpdateEntry(ctx, dir, entry, expected)
}

func (f *operationIndexFaultFiler) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	if f.failDelete && strings.HasPrefix(name, "op-") {
		f.failDelete = false
		return errors.New("receipt cleanup interrupted")
	}
	return f.Filer.DeleteEntry(ctx, dir, name, expected)
}

func TestSnapshotOperationUnknownIndexAnswerDoesNotAllocateTwice(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	faults := &operationIndexFaultFiler{Filer: original.f, loseIndexCreate: true}
	store, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("a", 64)
	if _, created, err := store.CreateSnapshotOperation(ctx, "lost-index", "create", "daily", fingerprint); created || err == nil {
		t.Fatalf("unknown index answer credited: created=%v err=%v", created, err)
	}
	if _, _, err := store.CreateSnapshotOperation(ctx, "lost-index", "create", "other", fingerprint); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("applied index forgot intent: %v", err)
	}
	op, _, err := store.CreateSnapshotOperation(ctx, "lost-index", "create", "daily", fingerprint)
	if err != nil || op.Sequence != 1 {
		t.Fatalf("retry allocated twice: %+v %v", op, err)
	}
	idx, err := store.readOperationIndex(ctx)
	if err != nil || len(idx.slots) != 1 || idx.next != 2 {
		t.Fatalf("retry changed high water/capacity: %+v %v", idx, err)
	}
}

func TestSnapshotOperationTerminalFlagNeverLeadsReceipt(t *testing.T) {
	for _, failedKind := range []string{"snapshot-operation", "snapshot-operation-index"} {
		t.Run(failedKind, func(t *testing.T) {
			ctx := context.Background()
			_, _, original, _ := cleanFixture(t)
			faults := &operationIndexFaultFiler{Filer: original.f}
			store, err := NewLayoutStore(faults, original.b, original.root, original.id)
			if err != nil {
				t.Fatal(err)
			}
			op, _, err := store.CreateSnapshotOperation(ctx, "terminal-write", "create", "daily", strings.Repeat("a", 64))
			if err != nil {
				t.Fatal(err)
			}
			faults.failKind = failedKind
			if _, err := store.AdvanceSnapshotOperation(ctx, op, "succeeded", json.RawMessage(`{"original":true}`), ""); err == nil {
				t.Fatal("interrupted publication reported completed")
			}
			idx, err := store.readOperationIndex(ctx)
			if err != nil || len(idx.slots) != 1 || idx.slots[0].terminal {
				t.Fatalf("terminal flag led durable receipt: %+v %v", idx, err)
			}
			stored, found, err := store.ReadSnapshotOperation(ctx, op.ID, op.Verb)
			want := "accepted"
			if failedKind == "snapshot-operation-index" {
				want = "succeeded"
			}
			if err != nil || !found || stored.State != want {
				t.Fatalf("wrong persisted outcome: %+v found=%v err=%v", stored, found, err)
			}
			if want == "succeeded" {
				if _, _, err := store.CreateSnapshotOperation(ctx, op.ID, op.Verb, op.Name, op.Fingerprint); err != nil {
					t.Fatal(err)
				}
				idx, err = store.readOperationIndex(ctx)
				if err != nil || !idx.slots[0].terminal {
					t.Fatalf("lagging flag did not repair: %+v %v", idx, err)
				}
			}
		})
	}
}

func TestSnapshotOperationOrphanIsNeverAnsweredOrAdopted(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	faults := &operationIndexFaultFiler{Filer: original.f}
	store, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	fingerprint := strings.Repeat("a", 64)
	first, _, err := store.CreateSnapshotOperation(ctx, "old", "create", "daily", fingerprint)
	if err != nil {
		t.Fatal(err)
	}
	first, err = store.AdvanceSnapshotOperation(ctx, first, "succeeded", json.RawMessage(`{"original":true}`), "")
	if err != nil {
		t.Fatal(err)
	}
	for i := range 4095 {
		if _, _, err := store.CreateSnapshotOperation(ctx, fmt.Sprintf("pending-%04d", i), "create", "daily", fingerprint); err != nil {
			t.Fatal(err)
		}
	}
	faults.failDelete = true
	if _, _, err := store.CreateSnapshotOperation(ctx, "replacement", "create", "daily", fingerprint); err == nil {
		t.Fatal("cleanup failure was hidden")
	}
	if _, err := original.f.LookupEntry(ctx, store.operationDirectory(), operationReceiptName(first.Sequence)); err != nil {
		t.Fatalf("orphan witness not retained: %v", err)
	}
	if _, found, err := store.ReadSnapshotOperation(ctx, first.ID, first.Verb); err != nil || found {
		t.Fatalf("orphan answered by ID: found=%v err=%v", found, err)
	}
	if _, err := store.ReadSnapshotOperationHandle(ctx, first.ID, first.Verb, first.Instance, first.Sequence); !errors.Is(err, ErrSnapshotOperationRetired) {
		t.Fatalf("orphan answered by handle: %v", err)
	}
	if _, _, err := store.CreateSnapshotOperation(ctx, first.ID, first.Verb, first.Name, first.Fingerprint); err == nil {
		t.Fatal("orphan adopted at full pending capacity")
	}
	replacement, _, err := store.CreateSnapshotOperation(ctx, "replacement", "create", "daily", fingerprint)
	if err != nil || replacement.Sequence != 4097 || replacement.Instance == first.Instance {
		t.Fatalf("torn replacement changed incarnation: %+v %v", replacement, err)
	}
	if _, err := original.f.LookupEntry(ctx, store.operationDirectory(), operationReceiptName(first.Sequence)); !errors.Is(err, ErrNotFound) {
		t.Fatalf("orphan not collected on repair: %v", err)
	}
}

func TestSnapshotOperationBoundReceiptCanBeRebuiltAndRetiredBeforeRemoval(t *testing.T) {
	ctx := context.Background()
	_, _, store, _ := cleanFixture(t)
	op, _, err := store.CreateSnapshotOperation(ctx, "bound", "create", "s", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	op, err = store.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	h, _, err := store.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sn := h.Snapshots["s"]
	sn.Meta.Operation = &layout.SnapshotOperationBinding{ID: op.ID, Instance: op.Instance, Owner: op.Owner, Sequence: op.Sequence, Fingerprint: op.Fingerprint, Generation: h.Gen + 1, Epoch: h.Epoch}
	sn.Gen = sn.Meta.Operation.Generation
	h.Snapshots["s"] = sn
	h.Version = 1
	if err := store.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	h, _, err = store.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.deleteOperationReceipt(ctx, op.Sequence); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.ReadSnapshotOperation(ctx, op.ID, op.Verb); !errors.Is(err, ErrSnapshotOperationIncomplete) {
		t.Fatalf("missing indexed file taken for absent operation: %v", err)
	}
	// A changed binding fingerprint cannot recreate any receipt.
	corrupt := h
	corrupt.Snapshots = map[string]layout.Snapshot{"s": sn}
	b := *sn.Meta.Operation
	b.Fingerprint = strings.Repeat("b", 64)
	sn.Meta.Operation = &b
	corrupt.Snapshots["s"] = sn
	if _, err := store.SettleSnapshotOperationFromHead(ctx, corrupt, "s"); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("unbound intent recreated missing receipt: %v", err)
	}
	done, _, err := store.CreateSnapshotOperation(ctx, op.ID, op.Verb, op.Name, op.Fingerprint)
	if err != nil || done.State != "succeeded" || done.Sequence != op.Sequence {
		t.Fatalf("HEAD binding did not settle missing file: %+v %v", done, err)
	}
	var outcome SnapshotInfo
	if err := json.Unmarshal(done.Result, &outcome); err != nil || outcome.HeadGen != h.Gen {
		t.Fatalf("reconstructed result changed publication: %+v %v", outcome, err)
	}
	for i := range 4096 {
		if _, _, err := store.CreateSnapshotOperation(ctx, fmt.Sprintf("after-%04d", i), "create", "daily", strings.Repeat("a", 64)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := store.ReadSnapshotOperationHandle(ctx, done.ID, done.Verb, done.Instance, done.Sequence); !errors.Is(err, ErrSnapshotOperationRetired) {
		t.Fatalf("bound terminal did not retire: %v", err)
	}
	current, _, err := store.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	stamped, _, err := current.StampSnapshotGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if err := store.UpdateHead(ctx, current.Gen, stamped, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	current, _, err = store.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	target := layout.SnapshotTarget{Name: "s", Gen: current.Snapshots["s"].Gen}
	page := layout.ListPage{VolumeID: store.id, Pages: 1, Kind: layout.ListSnapshotDeleteIntent, Producer: "retired-binding-control", Generation: 1, Target: &target, Entries: []string{current.Snapshots["s"].Root.Path()}}
	ref, err := layout.StageSnapshotDeletePage(ctx, store, current.Gen, page)
	if err != nil {
		t.Fatal(err)
	}
	after, err := layout.RunDeleteSnapshotWithIntent(ctx, store, current.Gen, layout.ListCursor{Kind: layout.ListSnapshotDeleteIntent, Producer: page.Producer, Generation: page.Generation, Target: &target, Ref: ref})
	if err != nil {
		t.Fatalf("retired settled binding blocked snapshot removal: %v", err)
	}
	if _, found := after.Snapshots["s"]; found {
		t.Fatal("snapshot removal left the old binding")
	}
}
