package chunkstore

import (
	"context"
	"errors"
	"path"
	"strconv"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func TestSnapshotOperationVolumeDeleteEndsNamespace(t *testing.T) {
	ctx := context.Background()
	c, f, _, _, target := rerunFixture(t)
	s, err := c.Store(target)
	if err != nil {
		t.Fatal(err)
	}
	op, _, err := s.CreateSnapshotOperation(ctx, "pending", "create", "daily", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	dir := path.Join(s.root, "operations")
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ListEntries(ctx, dir, "", "", 100)
	if err != nil || len(entries) != 0 {
		t.Fatalf("operation namespace survived volume deletion: entries=%v err=%v", entries, err)
	}
	if _, err := s.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence); !errors.Is(err, ErrSnapshotOperationIntent) {
		t.Fatalf("deleted volume answered old operation: %v", err)
	}
	if _, _, err := s.CreateSnapshotOperation(ctx, "new", "create", "new", strings.Repeat("b", 64)); !errors.Is(err, layout.ErrVolumeDeleting) {
		t.Fatalf("deleted namespace readmitted: %v", err)
	}
	for _, name := range []string{"HEAD", "VOLUME"} {
		if _, err := f.LookupEntry(ctx, s.root, name); err != nil {
			t.Fatalf("control %s removed: %v", name, err)
		}
	}
}

func TestSnapshotOperationVolumeDeleteCleanupReruns(t *testing.T) {
	ctx := context.Background()
	c, f, _, _, target := rerunFixture(t)
	s, err := c.Store(target)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"first", "second"} {
		if _, _, err := s.CreateSnapshotOperation(ctx, id, "create", id, strings.Repeat("a", 64)); err != nil {
			t.Fatal(err)
		}
	}
	injected := errors.New("receipt delete interrupted")
	attempts := 0
	f.failDelete = func(p string) error {
		if strings.Contains(p, "/operations/op-") {
			attempts++
			if attempts == 2 {
				return injected
			}
		}
		return nil
	}
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); !errors.Is(err, injected) {
		t.Fatalf("cleanup did not surface interrupted receipt delete: %v", err)
	}
	f.failDelete = nil
	if _, err := f.LookupEntry(ctx, path.Join(s.root, "operations"), operationIndexName); err != nil {
		t.Fatalf("authority removed ahead of receipts: %v", err)
	}
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ListEntries(ctx, path.Join(s.root, "operations"), "", "", 100)
	if err != nil || len(entries) != 0 {
		t.Fatalf("rerun left operations: %v %v", entries, err)
	}
}

func TestSnapshotOperationCleanupRequiresDeletedHead(t *testing.T) {
	ctx := context.Background()
	_, _, s, _ := cleanFixture(t)
	if err := s.deleteSnapshotOperations(ctx); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("live HEAD allowed cleanup: %v", err)
	}
	if err := s.f.DeleteEntry(ctx, s.root, "HEAD", nil); err != nil {
		t.Fatal(err)
	}
	if err := s.deleteSnapshotOperations(ctx); !errors.Is(err, layout.ErrPrecondition) {
		t.Fatalf("absent HEAD allowed cleanup: %v", err)
	}
	if _, _, err := s.CreateSnapshotOperation(ctx, "missing-head", "create", "daily", strings.Repeat("a", 64)); !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("absent HEAD restarted index: %v", err)
	}
}

func TestSnapshotOperationVolumeDeleteSparesForeignReceipt(t *testing.T) {
	ctx := context.Background()
	c, f, _, _, target := rerunFixture(t)
	s, err := c.Store(target)
	if err != nil {
		t.Fatal(err)
	}
	op, _, err := s.CreateSnapshotOperation(ctx, "foreign", "create", "daily", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	dir := path.Join(s.root, "operations")
	entry, err := f.LookupEntry(ctx, dir, operationReceiptName(op.Sequence))
	if err != nil {
		t.Fatal(err)
	}
	entry.Extended[layoutVolume] = []byte(newRef(t, "replacement").ID.String())
	if err := f.UpdateEntry(ctx, dir, entry, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); err == nil {
		t.Fatal("foreign operation receipt counted as removed")
	}
	if _, err := f.LookupEntry(ctx, dir, entry.Name); err != nil {
		t.Fatalf("foreign receipt deleted: %v", err)
	}
	if _, err := f.LookupEntry(ctx, dir, operationIndexName); err != nil {
		t.Fatalf("authority removed after refused receipt: %v", err)
	}
}

// Closing the namespace refuses retained pending work without changing an
// already recorded terminal answer. An interrupted sweep leaves both on disk.
func TestSnapshotOperationClosedVolumeRefusesPendingKeepsTerminal(t *testing.T) {
	for _, verb := range []string{"create", "delete"} {
		for _, terminal := range []bool{false, true} {
			t.Run(verb+"/terminal="+strconv.FormatBool(terminal), func(t *testing.T) {
				ctx := context.Background()
				c, f, _, _, target := rerunFixture(t)
				s, err := c.Store(target)
				if err != nil {
					t.Fatal(err)
				}
				admit := func() (SnapshotOperation, error) {
					if verb == "delete" {
						return s.AdmitSnapshotDeleteOperation(ctx, "retained", "daily", func(context.Context) (uint64, error) { return 7, nil })
					}
					op, _, err := s.CreateSnapshotOperation(ctx, "retained", verb, "daily", strings.Repeat("a", 64))
					return op, err
				}
				op, err := admit()
				if err != nil {
					t.Fatal(err)
				}
				if terminal {
					op, err = s.AdvanceSnapshotOperation(ctx, op, "succeeded", []byte(`{"original":true}`), "")
					if err != nil {
						t.Fatal(err)
					}
				}
				interrupted := errors.New("sweep interrupted")
				f.failDelete = func(p string) error {
					if strings.Contains(p, "/operations/op-") {
						return interrupted
					}
					return nil
				}
				if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); !errors.Is(err, interrupted) {
					t.Fatalf("did not retain receipt after close: %v", err)
				}
				got, err := admit()
				if terminal {
					if err != nil || got.State != "succeeded" || string(got.Result) != string(op.Result) || got.Instance != op.Instance {
						t.Fatalf("closed volume changed original outcome: %+v %v", got, err)
					}
				} else if !errors.Is(err, layout.ErrVolumeDeleting) {
					t.Fatalf("closed volume re-admitted pending work: %+v %v", got, err)
				}
			})
		}
	}
}
