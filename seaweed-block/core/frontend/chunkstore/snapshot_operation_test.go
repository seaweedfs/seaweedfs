package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"reflect"
	"strings"
	"testing"
)

func TestSnapshotOperationReceiptSurvivesReopenAndRejectsChangedIntent(t *testing.T) {
	ctx := context.Background()
	_, _, s, _ := cleanFixture(t)
	fingerprint := strings.Repeat("a", 64)
	first, created, err := s.CreateSnapshotOperation(ctx, "request-one", "create", "daily", fingerprint)
	if err != nil || !created || first.State != "accepted" || first.Owner == "" {
		t.Fatalf("persist intent: created=%v receipt=%+v err=%v", created, first, err)
	}
	reopened, err := NewLayoutStore(s.f, s.b, s.root, s.id)
	if err != nil {
		t.Fatal(err)
	}
	again, created, err := reopened.CreateSnapshotOperation(ctx, "request-one", "create", "daily", fingerprint)
	if err != nil || created || again.Owner != first.Owner || again.Revision != first.Revision {
		t.Fatalf("reopened admission lost intent: created=%v receipt=%+v err=%v", created, again, err)
	}
	if _, _, err := reopened.CreateSnapshotOperation(ctx, "request-one", "create", "other", fingerprint); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("changed name accepted: %v", err)
	}
	if _, _, err := reopened.CreateSnapshotOperation(ctx, "request-one", "create", "daily", strings.Repeat("b", 64)); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("changed fingerprint accepted: %v", err)
	}
	running, err := reopened.AdvanceSnapshotOperation(ctx, first, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	outcome := json.RawMessage(`{"headGen":7,"cutLSN":12}`)
	done, err := reopened.AdvanceSnapshotOperation(ctx, running, "succeeded", outcome, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.AdvanceSnapshotOperation(ctx, done, "stalled", nil, ""); !errors.Is(err, ErrSnapshotOperationTerminal) {
		t.Fatalf("terminal receipt was mutable: %v", err)
	}
	got, found, err := s.ReadSnapshotOperation(ctx, "request-one", "create")
	if err != nil || !found || got.State != "succeeded" || string(got.Result) != string(outcome) {
		t.Fatalf("original outcome lost: found=%v receipt=%+v err=%v", found, got, err)
	}
}

func TestSnapshotOperationStallReadmissionFencesOldOwner(t *testing.T) {
	ctx := context.Background()
	_, _, s, _ := cleanFixture(t)
	first, _, err := s.CreateSnapshotOperation(ctx, "request-stalled", "create", "daily", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	running, err := s.AdvanceSnapshotOperation(ctx, first, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	stalled, err := s.AdvanceSnapshotOperation(ctx, running, "stalled", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	resumed, err := s.AdvanceSnapshotOperation(ctx, stalled, "running", nil, "")
	if err != nil {
		t.Fatal(err)
	}
	if resumed.Owner == running.Owner {
		t.Fatal("readmission reused stale executor token")
	}
	if _, err := s.AdvanceSnapshotOperation(ctx, running, "succeeded", json.RawMessage(`{"headGen":2}`), ""); !errors.Is(err, ErrSnapshotOperationOwner) {
		t.Fatalf("stale worker settled a new incarnation: %v", err)
	}
	if _, err := s.AdvanceSnapshotOperation(ctx, resumed, "succeeded", json.RawMessage(`{"headGen":3}`), ""); err != nil {
		t.Fatal(err)
	}
}

func TestSnapshotOperationBindingCanonicalRoundTrip(t *testing.T) {
	ctx := context.Background()
	_, _, s, _ := cleanFixture(t)
	h, found, err := s.ReadHead(ctx)
	if err != nil || !found {
		t.Fatal(err)
	}
	sn := h.Snapshots["s"]
	sn.Meta.Operation = &layout.SnapshotOperationBinding{ID: "original-op", Instance: strings.Repeat("a", 32), Owner: strings.Repeat("b", 32), Generation: h.Gen, Epoch: h.Epoch}
	h.Snapshots["s"] = sn
	h.Version = 1
	raw, err := h.Encode()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := layout.DecodeHead(raw, h.Gen, h.VolumeID)
	if err != nil || !reflect.DeepEqual(decoded, h) {
		t.Fatalf("binding did not round-trip: err=%v got=%+v want=%+v", err, decoded, h)
	}
	h.Version = 0
	if _, err := h.Encode(); err == nil {
		t.Fatal("operation binding accepted under old HEAD format")
	}
}
