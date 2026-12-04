package storage

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// directEligible says whether the filesystem holding dir takes an aligned
// O_DIRECT write (not only the open: some filesystems refuse at write
// time). On Linux an ineligible test directory fails the test, so the
// O_DIRECT path cannot pass by falling back unnoticed, unless
// SWBLOCK_TEST_NO_ODIRECT=1 names a filesystem known to refuse it.
func directEligible(t *testing.T, dir string) bool {
	t.Helper()
	if runtime.GOOS != "linux" {
		return false
	}
	probe := filepath.Join(dir, "odirect-probe")
	if err := os.WriteFile(probe, make([]byte, 64<<10), 0o644); err != nil {
		t.Fatal(err)
	}
	defer os.Remove(probe)
	ok := false
	if f, err := openFenceDirect(probe); err == nil {
		_, werr := f.WriteAt(alignedZeros(fenceDirectAlign), 0)
		ok = werr == nil
		_ = f.Close()
	}
	if !ok && os.Getenv("SWBLOCK_TEST_NO_ODIRECT") != "1" {
		t.Fatalf("the test directory %s refuses an aligned O_DIRECT write: run on a filesystem that takes it, or set SWBLOCK_TEST_NO_ODIRECT=1", dir)
	}
	return ok
}

// The fence runs in 1 MiB slices, and where the filesystem allows it each
// slice's aligned bytes bypass the page cache (O_DIRECT), so a slice never
// waits behind other writers' writeback.
func TestWALStoreV3FenceSlicesAreSmallAndBypassThePageCache(t *testing.T) {
	dir := t.TempDir()
	eligible := directEligible(t, dir)
	path := filepath.Join(dir, "volume")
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
	if eligible && (gotDirect == 0 || gotDirect > gotZeroed) {
		t.Fatalf("fenced %d bytes, %d of them O_DIRECT: want the aligned bytes written O_DIRECT", gotZeroed, gotDirect)
	}
	if !eligible && gotDirect != 0 {
		t.Fatalf("%d bytes written O_DIRECT where the filesystem refuses it", gotDirect)
	}
}

// A slice counts only once it is durable: a fault of the device flush after
// a slice's O_DIRECT write leaves it uncounted (no counter, no hook, no
// completed fence), latches the store, and the next open's recovery fences
// it again.
func TestWALStoreV3FenceSliceFlushFaultAfterADirectWriteIsNotCounted(t *testing.T) {
	dir := t.TempDir()
	eligible := directEligible(t, dir)
	path := filepath.Join(dir, "volume")
	const walSize = 3<<20 + 1<<19
	s, err := createMappedWALStoreV3ForTest(path, 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			_ = s.Close()
		}
	})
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
	if eligible && writtenDirect == 0 {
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
	closed = true
	_ = s.Close() // latched: the close may report the fault
	r := mustReopenV3(t, path)
	defer r.Close()
	if got := r.CheckpointPersistence().FenceZeroed; got < 1<<20 {
		t.Fatalf("the reopened store's recovery fenced %d bytes, want the unflushed slice fenced again", got)
	}
}

// The O_DIRECT descriptor is used only on the very file the store holds: if
// the store's path now names another file (replaced after the open), the
// fence writes through the store's own descriptor (bytes seeded in the
// fence interval read back as zeros there) and the other file is never
// touched. The control is the test above (same file: O_DIRECT used).
func TestWALStoreV3FenceNeverWritesAFileThatReplacedTheStorePath(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("the O_DIRECT path is Linux only; elsewhere the fence never reopens the path")
	}
	dir := t.TempDir()
	directEligible(t, dir)
	path := filepath.Join(dir, "volume")
	const walSize = 3<<20 + 1<<19
	s, err := createMappedWALStoreV3ForTest(path, 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	writeSynced(t, s, 1, 1)
	info, err := s.fd.Stat()
	if err != nil {
		t.Fatal(err)
	}
	// Seed non-zero bytes in the WAL's last 64 KiB, inside the fence interval
	// [E, floor + WALSize): the fence must zero them in the store's own file.
	seedOff := int64(walOffsetV3 + walSize - 64<<10)
	if _, err := s.fd.WriteAt(bytes.Repeat([]byte{0xCD}, 64<<10), seedOff); err != nil {
		t.Fatal(err)
	}
	if err := s.fd.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(path, path+".held"); err != nil { // the store keeps its descriptor
		t.Fatal(err)
	}
	foreign := bytes.Repeat([]byte{0xAB}, int(info.Size()))
	if err := os.WriteFile(path, foreign, 0o644); err != nil {
		t.Fatal(err)
	}
	zeroed, direct := s.fenceZeroBytes.Load(), s.fenceDirectBytes.Load()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := s.fenceDirectBytes.Load() - direct; got != 0 {
		t.Fatalf("%d fence bytes written O_DIRECT through a path that names another file", got)
	}
	if s.fenceZeroBytes.Load()-zeroed == 0 {
		t.Fatal("the fence did not run on the store's own descriptor")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(after, foreign) {
		t.Fatal("the fence wrote the file that replaced the store's path")
	}
	held, err := os.ReadFile(path + ".held") // the store's own file, renamed
	if err != nil {
		t.Fatal(err)
	}
	if got := held[seedOff : seedOff+64<<10]; !bytes.Equal(got, make([]byte, 64<<10)) {
		t.Fatal("the store's own file was not fenced: the seeded bytes in the fence interval are not zero")
	}
}
