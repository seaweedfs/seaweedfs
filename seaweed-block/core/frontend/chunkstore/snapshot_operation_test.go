package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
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

// This deterministic seam witness pauses publication after its receipt guard.
// A nonterminal owner change need not invalidate the CAS: the successor must
// settle that one binding, never publish a second binding for the instance.
func TestSnapshotOperationSplitPublishReadmissionSettlesOneBinding(t *testing.T) {
	for _, readmit := range []bool{false, true} {
		t.Run(map[bool]string{false: "unchanged-owner-control", true: "readmitted-owner"}[readmit], func(t *testing.T) {
			ctx := context.Background()
			_, _, st, _ := cleanFixture(t)
			op, _, err := st.CreateSnapshotOperation(ctx, "publication-race", "create", "s", strings.Repeat("a", 64))
			if err != nil {
				t.Fatal(err)
			}
			op, err = st.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
			if err != nil {
				t.Fatal(err)
			}
			h, found, err := st.ReadHead(ctx)
			if err != nil || !found {
				t.Fatal(err)
			}
			raw, err := h.Encode()
			if err != nil {
				t.Fatal(err)
			}
			next, err := layout.DecodeHead(raw, h.Gen, h.VolumeID)
			if err != nil {
				t.Fatal(err)
			}
			next.Version = 1
			sn := next.Snapshots["s"]
			sn.Meta.Operation = &layout.SnapshotOperationBinding{ID: op.ID, Instance: op.Instance, Owner: op.Owner, Sequence: op.Sequence, Fingerprint: op.Fingerprint, Generation: h.Gen + 1, Epoch: h.Epoch}
			sn.Gen = sn.Meta.Operation.Generation
			next.Snapshots["s"] = sn
			if err := st.GuardSnapshotOperations(ctx, h, next); err != nil {
				t.Fatal(err)
			}
			current := op
			if readmit {
				stalled, err := st.AdvanceSnapshotOperation(ctx, op, "stalled", nil, "")
				if err != nil {
					t.Fatal(err)
				}
				fresh, err := st.AdvanceSnapshotOperation(ctx, stalled, "running", nil, "")
				if err != nil {
					t.Fatal(err)
				}
				if fresh.Owner == op.Owner {
					t.Fatal("fixture failed to change owner")
				}
				current = fresh
			}
			err = st.UpdateHead(ctx, h.Gen, next, layout.CauseCommit)
			if err != nil {
				t.Fatalf("checked publication failed: %v", err)
			}
			published, found, err := st.ReadHead(ctx)
			if err != nil || !found || published.Gen != h.Gen+1 {
				t.Fatalf("publication missing: %+v %v", published, err)
			}
			if readmit {
				if _, err := st.SettleSnapshotOperationFromHead(ctx, published, "s", op.Owner); !errors.Is(err, ErrSnapshotOperationOwner) {
					t.Fatalf("stale worker settled successor receipt: %v", err)
				}
			}
			done, err := st.SettleSnapshotOperationFromHead(ctx, published, "s", current.Owner)
			if err != nil || done.State != "succeeded" || done.Instance != op.Instance {
				t.Fatalf("successor did not settle original instance: %+v %v", done, err)
			}
			var outcome SnapshotInfo
			if err := json.Unmarshal(done.Result, &outcome); err != nil || outcome.HeadGen != h.Gen+1 {
				t.Fatalf("original outcome changed: %+v %v", outcome, err)
			}
			proposed := next
			proposed.Snapshots = map[string]layout.Snapshot{}
			for name, sn := range published.Snapshots {
				proposed.Snapshots[name] = sn
			}
			sn = proposed.Snapshots["s"]
			b := *sn.Meta.Operation
			b.Owner = current.Owner
			b.Generation = published.Gen + 1
			sn.Meta.Operation = &b
			proposed.Snapshots["s"] = sn
			if err := st.GuardSnapshotOperations(ctx, published, proposed); !errors.Is(err, ErrSnapshotOperationTerminal) {
				t.Fatalf("second binding permitted: %v", err)
			}
			after, _, err := st.ReadHead(ctx)
			if err != nil || !reflect.DeepEqual(published, after) {
				t.Fatalf("second publication changed HEAD: %v", err)
			}
		})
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
	sn.Meta.Operation = &layout.SnapshotOperationBinding{ID: "original-op", Instance: strings.Repeat("a", 32), Owner: strings.Repeat("b", 32), Sequence: 1, Fingerprint: strings.Repeat("c", 64), Generation: h.Gen, Epoch: h.Epoch}
	sn.Gen = sn.Meta.Operation.Generation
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

// These faults are at the filer boundary: one applied write loses its reply,
// or a lookup fails operationally. Neither is evidence of a definitive refusal.
type operationReplyFiler struct {
	Filer
	failLookup bool
	loseCreate bool
	fault      error
}

func (f *operationReplyFiler) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if f.failLookup {
		return nil, f.fault
	}
	return f.Filer.LookupEntry(ctx, dir, name)
}
func (f *operationReplyFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	if err := f.Filer.CreateEntry(ctx, dir, e, exclusive); err != nil {
		return err
	}
	if f.loseCreate && string(e.Extended[layoutKind]) == "snapshot-operation" {
		f.loseCreate = false
		return f.fault
	}
	return nil
}

func TestSnapshotOperationFilerFailuresAreRetryableWithoutNewIntent(t *testing.T) {
	ctx := context.Background()
	_, _, original, _ := cleanFixture(t)
	f := &operationReplyFiler{Filer: original.f, fault: errors.New("lost filer response"), loseCreate: true}
	s, err := NewLayoutStore(f, original.b, original.root, original.id)
	if err != nil {
		t.Fatal(err)
	}
	_, created, err := s.CreateSnapshotOperation(ctx, "lost-admission", "create", "daily", strings.Repeat("a", 64))
	var remote *CatalogError
	if created || !errors.As(err, &remote) || !remote.Retryable || remote.Code != CodeRemoteUnavailable {
		t.Fatalf("unknown admission was not retryable: created=%v err=%v", created, err)
	}
	stored, found, err := s.ReadSnapshotOperation(ctx, "lost-admission", "create")
	if err != nil || !found {
		t.Fatal(err)
	}
	replay, created, err := s.CreateSnapshotOperation(ctx, "lost-admission", "create", "daily", strings.Repeat("a", 64))
	if err != nil || created || replay.Instance != stored.Instance || replay.Owner != stored.Owner {
		t.Fatalf("lost-answer retry admitted another intent: created=%v replay=%+v err=%v", created, replay, err)
	}
	f.failLookup = true
	_, _, err = s.ReadSnapshotOperation(ctx, "lost-admission", "create")
	if !errors.As(err, &remote) || !remote.Retryable || remote.Code != CodeRemoteUnavailable {
		t.Fatalf("operational lookup was not retryable: %v", err)
	}
}
