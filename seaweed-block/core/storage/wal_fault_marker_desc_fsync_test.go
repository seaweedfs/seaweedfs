package storage

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// A descriptor slot fsync that fails inside a publication (descMu held)
// records the fault marker and returns the error: recording the fault must
// not take descMu again. Found by the Q1 reproduction: the store deadlocked.
func TestDescriptorSlotFsyncFailureRecordsTheMarkerWithoutDeadlock(t *testing.T) {
	path := filepath.Join(t.TempDir(), "v1.bin")
	markerDir := t.TempDir()
	s, err := CreateWALStoreWithOptions(path, 64, 4096, WALStoreOptions{FaultMarkerDir: markerDir})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	p := s.v3.pub
	p.descMu.Lock()
	p.io.fsync = func() error { return errors.New("injected slot fsync EIO") }
	p.descMu.Unlock()
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { _, err := s.Sync(); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a Sync whose slot fsync failed was acknowledged")
		}
	case <-time.After(20 * time.Second):
		t.Fatal("Sync did not return within 20s after a descriptor slot fsync failure (deadlock)")
	}
	if _, err := os.Stat(FaultMarkerPath(markerDir, path)); err != nil {
		t.Fatalf("no fault marker after the slot fsync failure: %v", err)
	}
	_ = s.Close()
}
