package storage

// WALStoreOptions.ExpectStoreID: the recorded-store comparison runs on the
// locked descriptor BEFORE the fault guards, from the immutable UUID only.

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestExpectStoreIDPrecedesTheFaultGuardsOnProvenIdentityOnly(t *testing.T) {
	dir, markers := t.TempDir(), t.TempDir()
	path := filepath.Join(dir, "v1.bin")
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markers})
	if err != nil {
		t.Fatal(err)
	}
	recorded := StoreIDOf(s)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writeDurable(FaultMarkerPath(markers, path), []byte(`{"version":1}`)); err != nil {
		t.Fatal(err)
	}
	open := func(expect StoreID) error {
		x, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markers, ExpectStoreID: expect})
		if err == nil {
			_ = x.Close()
		}
		return err
	}
	// A proven match: the fault guard refuses, as without a record.
	if err := open(recorded); !errors.Is(err, ErrFaultMarked) || errors.Is(err, ErrStoreNotRecorded) {
		t.Fatalf("the faulted recorded store: %v; want ErrFaultMarked", err)
	}
	// A proven foreign identity: refused as not recorded, before the guard.
	other := recorded
	other[0] ^= 0xff
	if err := open(other); !errors.Is(err, ErrStoreNotRecorded) {
		t.Fatalf("a faulted store that is not the recorded one: %v; want ErrStoreNotRecorded", err)
	}
	// No identity can be read (both slots unreadable): never a proven
	// mismatch, so the fault guard stays first.
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt(make([]byte, 2*slotSizeV3), slotAOffsetV3); err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	if err := open(other); !errors.Is(err, ErrFaultMarked) || errors.Is(err, ErrStoreNotRecorded) {
		t.Fatalf("a faulted store with no readable identity: %v; want ErrFaultMarked, never ErrStoreNotRecorded", err)
	}
}
