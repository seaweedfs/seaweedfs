package replication

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestTheVolumeFencesItsStore(t *testing.T) {
	s, err := storage.CreateWALStore(filepath.Join(t.TempDir(), "v1.wal"), 8, 4096)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	v := NewReplicationVolume("v1", s)
	t.Cleanup(func() { _ = v.Close() })
	write := func() error { _, err := s.Write(1, bytes.Repeat([]byte{'x'}, 4096)); return err }
	v.FenceLocalWrites()
	if err := write(); !errors.Is(err, storage.ErrLocalWritesFenced) {
		t.Fatalf("a write of a fenced volume's store: %v; want %v", err, storage.ErrLocalWritesFenced)
	}
	v.AdmitLocalWrites()
	if err := write(); err != nil {
		t.Fatalf("after AdmitLocalWrites: %v", err)
	}
}
