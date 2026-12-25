package storage

import (
	"errors"
	"path/filepath"
	"testing"
)

// Serving-entry barrier: every serving open, under the flock, syncs the
// marker directory BEFORE it reads the namespace, and serves only if the
// marker is absent; a failed sync refuses (ErrEntryBarrier).
func TestEntryBarrierSyncsTheMarkerDirectoryBeforeReadingIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.bin")
	markerDir := t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	old := entryBarrierSync
	defer func() { entryBarrierSync = old }()

	t.Run("a failed sync refuses", func(t *testing.T) {
		entryBarrierSync = func(string) error { return errors.New("injected directory sync EIO") }
		s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
		if err == nil {
			_ = s.Close()
		}
		if !errors.Is(err, ErrEntryBarrier) {
			t.Fatalf("open with a failing marker-directory sync: %v; want ErrEntryBarrier", err)
		}
	})
	t.Run("the namespace is read after the sync", func(t *testing.T) {
		// The sync itself makes the marker visible: an open that reads the
		// namespace AFTER its sync sees it and refuses.
		synced := 0
		entryBarrierSync = func(dir string) error {
			synced++
			return writeDurable(FaultMarkerPath(markerDir, path), []byte(`{"version":1}`))
		}
		s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: markerDir})
		if err == nil {
			_ = s.Close()
		}
		if synced == 0 || !errors.Is(err, ErrFaultMarked) {
			t.Fatalf("open: synced %d, err %v; want the sync first, then ErrFaultMarked from the namespace read after it", synced, err)
		}
	})
}
