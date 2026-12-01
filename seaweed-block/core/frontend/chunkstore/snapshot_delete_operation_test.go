package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"path"
	"testing"
)

func TestSnapshotDeleteAdmissionResumeNeverResolvesReplacement(t *testing.T) {
	ctx := context.Background()
	_, _, st, _ := cleanFixture(t)
	calls := 0
	resolve := func(context.Context) (uint64, error) { calls++; return 19, nil }
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "delete-daily", "daily", resolve)
	if err != nil || op.TargetGeneration == nil || *op.TargetGeneration != 19 {
		t.Fatalf("target admission: %+v %v", op, err)
	}
	running, err := st.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := NewLayoutStore(st.f, st.b, st.root, st.id)
	if err != nil {
		t.Fatal(err)
	}
	replacement := func(context.Context) (uint64, error) { calls++; return 23, nil }
	again, err := reopened.AdmitSnapshotDeleteOperation(ctx, op.ID, op.Name, replacement)
	if err != nil || again.TargetGeneration == nil || *again.TargetGeneration != 19 || again.Sequence != op.Sequence || calls != 1 {
		t.Fatalf("restart re-resolved admitted target: %+v calls=%d err=%v", again, calls, err)
	}
	done, err := st.AdvanceSnapshotOperation(ctx, running, "succeeded", []byte(`{"state":"absent"}`), "")
	if err != nil {
		t.Fatal(err)
	}
	again, err = reopened.AdmitSnapshotDeleteOperation(ctx, op.ID, op.Name, replacement)
	if err != nil || again.State != "succeeded" || string(again.Result) != string(done.Result) || calls != 1 {
		t.Fatalf("resend lost original target/outcome: %+v calls=%d err=%v", again, calls, err)
	}
	if _, err := reopened.AdmitSnapshotDeleteOperation(ctx, op.ID, "other", replacement); !errors.Is(err, ErrSnapshotOperationIntent) || calls != 1 {
		t.Fatalf("changed name resolved or admitted: calls=%d err=%v", calls, err)
	}
}

func TestSnapshotDeleteTornAdmissionRejectsReplacementTarget(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	faults := &snapshotOperationMissingReceiptFiler{Filer: original.f, failNext: true}
	st, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	resolve := func(gen uint64) func(context.Context) (uint64, error) {
		return func(context.Context) (uint64, error) { return gen, nil }
	}
	if _, err := st.AdmitSnapshotDeleteOperation(ctx, "torn-delete", "daily", resolve(19)); err == nil {
		t.Fatal("receipt failure seam did not interrupt admission")
	}
	reopened, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reopened.AdmitSnapshotDeleteOperation(ctx, "torn-delete", "daily", resolve(23)); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("torn retry changed target: %v", err)
	}
	op, err := reopened.AdmitSnapshotDeleteOperation(ctx, "torn-delete", "daily", resolve(19))
	if err != nil || op.Sequence != 1 || op.TargetGeneration == nil || *op.TargetGeneration != 19 || op.State != "accepted" {
		t.Fatalf("same-target recovery lost original intent: %+v %v", op, err)
	}
	if _, err := reopened.AdmitSnapshotDeleteOperation(ctx, "torn-delete", "daily", nil); err != nil {
		t.Fatalf("retained target still needed a resolver: %v", err)
	}
}

func TestSnapshotDeleteTargetIsFullWidthAndBoundByIntent(t *testing.T) {
	for _, rehash := range []bool{false, true} {
		t.Run(fmt.Sprint(rehash), func(t *testing.T) {
			ctx := context.Background()
			_, _, st, _ := cleanFixture(t)
			const target = uint64(1)<<40 + 17
			op, err := st.AdmitSnapshotDeleteOperation(ctx, "wide-target", "daily", func(context.Context) (uint64, error) { return target, nil })
			if err != nil || op.TargetGeneration == nil || *op.TargetGeneration != target {
				t.Fatalf("target truncated: %+v %v", op, err)
			}
			dir := path.Join(st.root, "operations")
			entry, err := st.f.LookupEntry(ctx, dir, operationReceiptName(op.Sequence))
			if err != nil {
				t.Fatal(err)
			}
			badTarget := uint64(23)
			op.TargetGeneration = &badTarget
			if rehash {
				op.Fingerprint = snapshotDeleteFingerprint(op.Name, badTarget)
			}
			entry.Content, err = json.Marshal(op)
			if err != nil {
				t.Fatal(err)
			}
			entry.Attributes.FileSize = uint64(len(entry.Content))
			if err := st.f.UpdateEntry(ctx, dir, entry, nil); err != nil {
				t.Fatal(err)
			}
			if _, _, err := st.ReadSnapshotOperation(ctx, op.ID, "delete"); !errors.Is(err, layout.ErrCorrupt) {
				t.Fatalf("altered target escaped receipt/index commitment: %v", err)
			}
		})
	}
}

func TestSnapshotDeleteInitiallyAbsentIsImmutableRefusal(t *testing.T) {
	ctx := context.Background()
	_, _, st, _ := cleanFixture(t)
	calls := 0
	op, err := st.AdmitSnapshotDeleteOperation(ctx, "initially-missing", "daily", func(context.Context) (uint64, error) { calls++; return 0, nil })
	if err != nil || op.State != "refused" || op.ErrorCode != "not_found" || op.ErrorStatus != 404 {
		t.Fatalf("initial absence became executable target: %+v %v", op, err)
	}
	reopened, err := NewLayoutStore(st.f, st.b, st.root, st.id)
	if err != nil {
		t.Fatal(err)
	}
	again, err := reopened.AdmitSnapshotDeleteOperation(ctx, op.ID, op.Name, func(context.Context) (uint64, error) { calls++; return 23, nil })
	if err != nil || again.State != "refused" || again.Sequence != op.Sequence || again.Instance != op.Instance || calls != 1 {
		t.Fatalf("initially missing request rebound to replacement: %+v calls=%d err=%v", again, calls, err)
	}
	if _, err := st.AdvanceSnapshotOperation(ctx, again, "running", nil, ""); !errors.Is(err, ErrSnapshotOperationTerminal) {
		t.Fatalf("zero target became runnable: %v", err)
	}
}

func TestSnapshotDeleteLegacyResolverRefusalDoesNotAdmit(t *testing.T) {
	ctx := context.Background()
	_, _, st, _ := cleanFixture(t)
	upgrade := &CatalogError{Code: "upgrade_required", Message: "start the v1.1 holder to stamp snapshot identities"}
	_, err := st.AdmitSnapshotDeleteOperation(ctx, "legacy-name", "daily", func(context.Context) (uint64, error) { return 0, upgrade })
	if !errors.Is(err, upgrade) {
		t.Fatalf("legacy unknown treated as missing: %v", err)
	}
	if _, err := st.f.LookupEntry(ctx, path.Join(st.root, "operations"), operationIndexName); !errors.Is(err, ErrNotFound) {
		t.Fatalf("legacy refusal allocated an index: %v", err)
	}
}

func TestSnapshotDeleteInterruptedInitialRefusalCannotRebind(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	faults := &operationIndexFaultFiler{Filer: original.f, failKind: "snapshot-operation"}
	st, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.AdmitSnapshotDeleteOperation(ctx, "refusal-interrupted", "daily", func(context.Context) (uint64, error) { return 0, nil }); err == nil {
		t.Fatal("terminal update interruption did not fail")
	}
	pending, found, err := st.ReadSnapshotOperation(ctx, "refusal-interrupted", "delete")
	if err != nil || !found || pending.State != "accepted" || pending.TargetGeneration == nil || *pending.TargetGeneration != 0 {
		t.Fatalf("missing recoverable absence intent: %+v %v", pending, err)
	}
	if _, err := st.AdvanceSnapshotOperation(ctx, pending, "running", nil, ""); !errors.Is(err, layout.ErrCorrupt) {
		t.Fatalf("interrupted zero target could execute: %v", err)
	}
	reopened, err := NewLayoutStore(faults, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	op, err := reopened.AdmitSnapshotDeleteOperation(ctx, pending.ID, pending.Name, func(context.Context) (uint64, error) { called = true; return 23, nil })
	if err != nil || called || op.State != "refused" || op.ErrorStatus != 404 || op.Sequence != pending.Sequence {
		t.Fatalf("refusal recovery rebound or lost its identity: %+v resolved=%v err=%v", op, called, err)
	}
}
