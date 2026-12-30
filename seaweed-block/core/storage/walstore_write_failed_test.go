package storage

import (
	"errors"
	"path/filepath"
	"syscall"
	"testing"
)

// WriteFailed says whether a write or sync of this open store failed. A block
// write that fails is tried again by the flusher: what it left is not known,
// so it stays marked. A write refused whole for want of room took nothing: no
// mark; one that found room for a part of its block is marked.
// A sync that failed is a mark, whatever its error.
func TestWriteFailedIsKeptAndAFullDiskIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name      string
		err       error
		took      int // bytes of the block that reach the file before the error
		sync      bool
		want      bool
		closesBad bool
	}{
		{"a write error", syscall.EIO, 0, false, true, false},
		{"room for a part of the block", syscall.ENOSPC, 512, false, true, false},
		{"no room", syscall.ENOSPC, 0, false, false, false},
		{"no room in the quota", syscall.EDQUOT, 0, false, false, false},
		{"a sync that finds no room", syscall.ENOSPC, 0, true, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 4096, 4096, 1<<20, WModeLagged, 64)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			s.DisableAutoFlushForRecoveryTest()
			writeSynced(t, s, 1, 1)
			if s.WriteFailed() {
				t.Fatal("a good store says that a write failed")
			}
			sync := s.syncExtentFile
			if c.sync {
				s.syncExtentFile = func() error { return c.err }
			} else {
				s.testExtentWrite = func(b []byte, off int64) (int, error) {
					n, err := s.fd.WriteAt(b[:c.took], off)
					if n != c.took || err != nil {
						t.Errorf("the fixture wrote %d bytes, %v; want %d", n, err, c.took)
					}
					return n, c.err
				}
			}
			if err := s.flusher.flushOnce(); !errors.Is(err, c.err) {
				t.Fatalf("the flush: %v; want %v", err, c.err)
			}
			s.testExtentWrite, s.syncExtentFile = nil, sync
			if err := s.flusher.flushOnce(); (err != nil) != c.closesBad {
				t.Fatalf("the flush after the fault: %v", err)
			}
			if err := s.Close(); (err != nil) != c.closesBad {
				t.Fatalf("the close: %v", err)
			}
			if got := s.WriteFailed(); got != c.want {
				t.Errorf("a write failed: %t; want %t", got, c.want)
			}
		})
	}
}
