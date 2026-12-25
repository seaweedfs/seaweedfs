package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// A store with a fault marker directory creates it when it is
// missing, and refuses to open or create when it cannot take a durable file,
// before any replay.
func TestWALStoreFaultMarkerDirIsCreatedOrRefused(t *testing.T) {
	t.Run("missing is created", func(t *testing.T) {
		markerDir := filepath.Join(t.TempDir(), "a", "faults")
		s, err := CreateWALStoreWithOptions(filepath.Join(t.TempDir(), "v1.bin"), 32, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
		if err != nil {
			t.Fatalf("create with a missing marker directory: %v", err)
		}
		_ = s.Close()
		if fi, err := os.Stat(markerDir); err != nil || !fi.IsDir() {
			t.Fatalf("the marker directory was not created: %v", err)
		}
	})
	t.Run("unusable is refused at create and open", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "v1.bin")
		good := t.TempDir()
		s, err := CreateWALStoreWithOptions(path, 32, 4096, WALStoreOptions{FaultMarkerDir: good})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		notDir := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(notDir, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if s, err := OpenWALStoreWithOptions(path, WALStoreOptions{FaultMarkerDir: notDir}); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
			if err == nil {
				_ = s.Close()
			}
			t.Fatalf("open with a marker 'directory' that is a file: %v; want ErrFaultMarkerDirUnwritable", err)
		}
		other := filepath.Join(t.TempDir(), "v2.bin")
		if s, err := CreateWALStoreWithOptions(other, 32, 4096, WALStoreOptions{FaultMarkerDir: notDir}); !errors.Is(err, ErrFaultMarkerDirUnwritable) {
			if err == nil {
				_ = s.Close()
			}
			t.Fatalf("create with a marker 'directory' that is a file: %v; want ErrFaultMarkerDirUnwritable", err)
		}
	})
}
