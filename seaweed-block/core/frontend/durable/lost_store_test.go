package durable

import (
	"errors"
	"os"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

type lostStoreView struct{}

func (lostStoreView) Projection() frontend.Projection {
	return frontend.Projection{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 1, Healthy: true}
}

func lostStoreProvider(t *testing.T, root string, expect storage.StoreID) *DurableProvider {
	t.Helper()
	p, err := NewDurableProvider(ProviderConfig{Impl: ImplWALStore, StorageRoot: root, NumBlocks: 64, BlockSize: 4096, ExpectStoreID: expect}, lostStoreView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// A walstore volume whose creation ended (the master recorded its store)
// has its only copy in the local store. With that store missing (an empty or
// wiped state directory) or re-created (another store id), the open refuses
// ErrLostStore and creates nothing, so no zeros are ever served. A volume
// still creating (no expected store) creates its store as before.
func TestAnEndedVolumeWithoutItsStoreRefusesAndCreatesNothing(t *testing.T) {
	root := t.TempDir()
	creating := lostStoreProvider(t, root, storage.StoreID{})
	s, err := creating.EnsureStorage("v1")
	if err != nil {
		t.Fatalf("creating volume: %v", err)
	}
	recorded := storage.StoreIDOf(s)
	if recorded.IsZero() {
		t.Fatal("the created store has no id")
	}
	if err := creating.Close(); err != nil {
		t.Fatal(err)
	}

	same := lostStoreProvider(t, root, recorded)
	if _, err := same.EnsureStorage("v1"); err != nil {
		t.Fatalf("its own store refused: %v", err)
	}
	if err := same.Close(); err != nil {
		t.Fatal(err)
	}

	// The state directory is wiped: everything in it is gone, the directory
	// stays (a hostPath DirectoryOrCreate always leaves one).
	path := same.volumePath("v1")
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	wiped := lostStoreProvider(t, root, recorded)
	if _, err := wiped.EnsureStorage("v1"); !errors.Is(err, ErrLostStore) {
		t.Fatalf("wiped state: %v, want ErrLostStore", err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("a refused open created files: %v %v (store %s)", entries, err, path)
	}

	// A fresh store was created at the same path (another id): refused too.
	fresh := lostStoreProvider(t, root, storage.StoreID{})
	if _, err := fresh.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := fresh.Close(); err != nil {
		t.Fatal(err)
	}
	replaced := lostStoreProvider(t, root, recorded)
	if _, err := replaced.EnsureStorage("v1"); !errors.Is(err, ErrLostStore) {
		t.Fatalf("re-created store: %v, want ErrLostStore", err)
	}
}

// Creation ended with no recorded id is carried into the open itself: a
// store that disappears after an earlier existence check (here: none at the
// open) is refused, never re-created.
func TestAMustExistOpenNeverRecreatesADisappearedStore(t *testing.T) {
	root := t.TempDir()
	p, err := NewDurableProvider(ProviderConfig{Impl: ImplWALStore, StorageRoot: root, NumBlocks: 64, BlockSize: 4096}, lostStoreView{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close() })
	p.ExpectStore(true, storage.StoreID{})
	if _, err := p.EnsureStorage("v1"); !errors.Is(err, ErrLostStore) {
		t.Fatalf("a must-exist open without its store: %v, want ErrLostStore", err)
	}
	if entries, err := os.ReadDir(root); err != nil || len(entries) != 0 {
		t.Fatalf("a refused must-exist open created files: %v %v", entries, err)
	}
}

// The recorded-store comparison precedes the WAL-fault refusal, from the
// store's immutable UUID only. A faulted store that IS the recorded one still
// gets the fault refusal (the comparison matches and changes nothing); a
// faulted store that is NOT the recorded one is lost (a reboot or a clear can
// never bring its data back); and a store whose slots do not decode keeps the
// fault refusal first, whatever the record says.
func TestTheRecordedStoreComparisonPrecedesTheFaultRefusal(t *testing.T) {
	root, markers := t.TempDir(), t.TempDir()
	provider := func(expect storage.StoreID) *DurableProvider {
		t.Helper()
		p, err := NewDurableProvider(ProviderConfig{Impl: ImplWALStore, StorageRoot: root, NumBlocks: 64, BlockSize: 4096,
			ExpectStoreID: expect, FaultMarkerDir: markers}, lostStoreView{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	creating := provider(storage.StoreID{})
	s, err := creating.EnsureStorage("v1")
	if err != nil {
		t.Fatal(err)
	}
	recorded := storage.StoreIDOf(s)
	path := creating.volumePath("v1")
	if err := creating.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(storage.FaultMarkerPath(markers, path), []byte(`{"version":1}`), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, err := provider(recorded).EnsureStorage("v1"); !errors.Is(err, storage.ErrFaultMarked) || errors.Is(err, ErrLostStore) {
		t.Fatalf("the faulted RECORDED store: %v; want the fault refusal, not ErrLostStore", err)
	}
	other := recorded
	other[0] ^= 0xff
	if _, err := provider(other).EnsureStorage("v1"); !errors.Is(err, ErrLostStore) {
		t.Fatalf("a faulted store that is not the recorded one: %v; want ErrLostStore", err)
	}

	// Both slots unreadable: no UUID can be read, so the fault refusal stays
	// first even under a record naming another store.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 8192), 0); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if _, err := provider(other).EnsureStorage("v1"); errors.Is(err, ErrLostStore) || err == nil {
		t.Fatalf("a faulted store with no decodable slot: %v; want the fault refusal, never ErrLostStore", err)
	}
}
