package chunkstore

import (
	"context"
	"encoding/json"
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
	dir := s.operationDirectory()
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ListEntries(ctx, dir, "", "", 100)
	if err != nil || len(entries) != 0 {
		t.Fatalf("operation namespace survived volume deletion: entries=%v err=%v", entries, err)
	}
	if _, err := s.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence); !errors.Is(err, layout.ErrVolumeDeleting) {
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
		if strings.HasPrefix(p, s.operationDirectory()+"/op-") {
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
	if _, err := f.LookupEntry(ctx, s.operationDirectory(), operationIndexName); err != nil {
		t.Fatalf("authority removed ahead of receipts: %v", err)
	}
	if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ListEntries(ctx, s.operationDirectory(), "", "", 100)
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
	dir := s.operationDirectory()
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

// Closing the volume fences every receipt read without rewriting retained
// terminal bytes. An interrupted GC pass leaves both states on disk.
func TestSnapshotOperationClosedVolumeRefusesReceipts(t *testing.T) {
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
					if strings.HasPrefix(p, s.operationDirectory()+"/op-") {
						return interrupted
					}
					return nil
				}
				if _, err := c.DeleteVolume(ctx, target, okDeleteAuthority{}); !errors.Is(err, interrupted) {
					t.Fatalf("did not retain receipt after close: %v", err)
				}
				got, err := admit()
				if !errors.Is(err, layout.ErrVolumeDeleting) {
					t.Fatalf("closed volume answered retained receipt: %+v %v", got, err)
				}
				if terminal {
					entry, err := f.LookupEntry(ctx, s.operationDirectory(), operationReceiptName(op.Sequence))
					if err != nil {
						t.Fatal(err)
					}
					var retained SnapshotOperation
					if err := json.Unmarshal(entry.Content, &retained); err != nil {
						t.Fatal(err)
					}
					if retained.State != "succeeded" || string(retained.Result) != string(op.Result) || retained.Instance != op.Instance {
						t.Fatalf("close rewrote original outcome: %+v", retained)
					}
				}
			})
		}
	}
}

// A GC pass has observed only this store's creation incarnation dead. A sibling
// under the same volume's metadata parent is not authority to broaden its sweep.
func TestSnapshotOperationDeadGCSparesUnobservedIncarnation(t *testing.T) {
	ctx := context.Background()
	catalog, filer, _, _, volume := rerunFixture(t)
	store, err := catalog.Store(volume)
	if err != nil {
		t.Fatal(err)
	}
	op, _, err := store.CreateSnapshotOperation(ctx, "issued", "create", "daily", strings.Repeat("a", 64))
	if err != nil {
		t.Fatal(err)
	}
	sibling := path.Join(store.root, "operations", volume.ID.String()+"-0000000000000002")
	// Persist real, valid receipt/index bytes as an unobserved sibling. Neither
	// a matching volume tag nor a familiar filename is proof it is dead.
	for _, name := range []string{operationIndexName, operationReceiptName(op.Sequence)} {
		entry, err := filer.LookupEntry(ctx, store.operationDirectory(), name)
		if err != nil {
			t.Fatal(err)
		}
		if err := filer.CreateEntry(ctx, sibling, entry, true); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		if _, err := catalog.DeleteVolume(ctx, volume, okDeleteAuthority{}); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := filer.ListEntries(ctx, store.operationDirectory(), "", "", 128)
	if err != nil || len(entries) != 0 {
		t.Fatalf("observed-dead incarnation not collected: %d %v", len(entries), err)
	}
	for _, name := range []string{operationIndexName, operationReceiptName(op.Sequence)} {
		if _, err := filer.LookupEntry(ctx, sibling, name); err != nil {
			t.Fatalf("GC swept unobserved incarnation %s: %v", name, err)
		}
	}
}
