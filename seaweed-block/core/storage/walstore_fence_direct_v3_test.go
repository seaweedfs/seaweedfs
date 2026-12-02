package storage

import (
	"errors"
	"path/filepath"
	"testing"
)

// directSupported says whether the filesystem holding path takes O_DIRECT
// fence writes (Linux, not tmpfs).
func directSupported(path string) bool {
	f, err := openFenceDirect(path)
	if err != nil {
		return false
	}
	_ = f.Close()
	return true
}

// The fence runs in 1 MiB slices, and where the filesystem allows it each
// slice's aligned bytes bypass the page cache (O_DIRECT), so a slice never
// waits behind other writers' writeback.
func TestWALStoreV3FenceSlicesAreSmallAndBypassThePageCache(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	const walSize = 3<<20 + 1<<19
	s, err := createMappedWALStoreV3ForTest(path, 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	writeSynced(t, s, 1, 1)
	var slices []uint64
	s.v3.fenceSliceHook = func(n uint64) { slices = append(slices, n) }
	zeroed, direct := s.fenceZeroBytes.Load(), s.fenceDirectBytes.Load()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if len(slices) < 2 {
		t.Fatalf("fence slices %v: want the WAL fenced in several 1 MiB slices", slices)
	}
	for i, n := range slices {
		if n == 0 || n > 1<<20 {
			t.Fatalf("slice %d is %d bytes, want at most 1 MiB", i, n)
		}
	}
	gotZeroed, gotDirect := s.fenceZeroBytes.Load()-zeroed, s.fenceDirectBytes.Load()-direct
	if directSupported(path) && (gotDirect == 0 || gotDirect > gotZeroed) {
		t.Fatalf("fenced %d bytes, %d of them O_DIRECT: want the aligned bytes written O_DIRECT", gotZeroed, gotDirect)
	}
	if !directSupported(path) && gotDirect != 0 {
		t.Fatalf("%d bytes written O_DIRECT where the filesystem refuses it", gotDirect)
	}
}

// A slice counts only once it is durable: a fault of the device flush after
// a slice's O_DIRECT write leaves it uncounted (no counter, no hook, no
// completed fence), latches the store, and the next open's recovery fences
// it again.
func TestWALStoreV3FenceSliceFlushFaultAfterADirectWriteIsNotCounted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "volume")
	const walSize = 3<<20 + 1<<19
	s, err := createMappedWALStoreV3ForTest(path, 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	writeSynced(t, s, 1, 1)
	flushErr := errors.New("injected device flush failure")
	zeroed, direct := s.fenceZeroBytes.Load(), s.fenceDirectBytes.Load()
	var writtenDirect uint64
	s.testBeforeFenceFsync = func() error {
		writtenDirect = s.fenceDirectBytes.Load() - direct // the slice is written, not yet flushed
		return flushErr
	}
	hooked := 0
	s.v3.fenceSliceHook = func(uint64) { hooked++ }
	lastBefore := s.v3.lastFence
	if _, err := s.Recover(); !errors.Is(err, flushErr) {
		t.Fatalf("recovery over a failing slice flush: %v", err)
	}
	if directSupported(path) && writtenDirect == 0 {
		t.Fatal("the faulted slice was not written O_DIRECT")
	}
	if got := s.fenceZeroBytes.Load() - zeroed; got != 0 || hooked != 0 {
		t.Fatalf("a slice whose flush failed was counted: zeroed %d, hook calls %d", got, hooked)
	}
	if s.v3.lastFence != lastBefore {
		t.Fatal("a fence whose slice flush failed was recorded as completed")
	}
	if s.stickyIOFault() == nil {
		t.Fatal("a failed slice flush did not latch the store")
	}
	s.testBeforeFenceFsync = nil
	_ = s.Close() // latched: the close may report the fault
	r := mustReopenV3(t, path)
	defer r.Close()
	if got := r.CheckpointPersistence().FenceZeroed; got < 1<<20 {
		t.Fatalf("the reopened store's recovery fenced %d bytes, want the unflushed slice fenced again", got)
	}
}
