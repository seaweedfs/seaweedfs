package storage

import (
	"bytes"
	"errors"
	"path/filepath"
	"testing"
)

// The fence counts its bytes after the fsync; a repeated recovery with no
// WAL write since skips the fence (a new volume's second recovery), and one
// after a write fences again.
func TestWALStoreV3FenceCountsAndSkipsARepeat(t *testing.T) {
	const walSize = 256 * 1024
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 64, 4096, walSize, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	first := s.CheckpointPersistence() // creation recovers once, then this Recover
	if first.FenceZeroed != walSize {
		t.Fatalf("a new store fenced %d bytes, want the whole WAL %d once: %+v", first.FenceZeroed, walSize, first)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	second := s.CheckpointPersistence()
	if second.FenceSkips != first.FenceSkips+1 || second.FenceZeroed != first.FenceZeroed {
		t.Fatalf("a repeated recovery with no WAL write: skips %d -> %d, zeroed %d -> %d", first.FenceSkips, second.FenceSkips, first.FenceZeroed, second.FenceZeroed)
	}
	if _, err := s.Write(1, blk(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	third := s.CheckpointPersistence()
	if third.FenceSkips != second.FenceSkips || third.FenceZeroed <= second.FenceZeroed {
		t.Fatalf("a recovery after a WAL write must fence again: %+v", third)
	}
}

// A same-open recovery whose head did not move still fences when the WAL
// region was written since the last fence: here records 4 and 5 were
// appended and 4 is torn, so the head stays at 3 while 5 still sits behind
// it. Skipping that fence (the same range key) would let 5 resurface once a
// new record of 4's size refills its place and the store crashes.
func TestWALStoreV3SameOpenRecoveryAfterWritesStillFences(t *testing.T) {
	s, path := newStoreV3(t, WModeLagged)
	writeSynced(t, s, 1, 3)
	if _, err := s.Recover(); err != nil { // fences at head 3
		t.Fatal(err)
	}
	for _, lba := range []uint32{4, 5} {
		if _, err := s.Write(lba, blk(byte(lba))); err != nil {
			t.Fatal(err)
		}
	}
	damageOpenRecord(t, s, 4)
	skips := s.CheckpointPersistence().FenceSkips
	if _, err := s.Recover(); err != nil { // head 3 again: the same range key
		t.Fatal(err)
	}
	skipped := s.CheckpointPersistence().FenceSkips != skips
	if bytes.Equal(readV3(t, s, 5), blk(5)) {
		t.Fatal("the recovery kept LSN 5 above the torn 4")
	}
	if _, err := s.Write(9, blk(0x99)); err != nil { // refills 4's place, same size
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	crashRecoveryHardeningStore(t, s)
	r := mustReopenV3(t, path)
	defer r.Close()
	if bytes.Equal(readV3(t, r, 5), blk(5)) {
		t.Fatalf("a record dropped by a same-open recovery resurfaced after the crash (its fence skipped: %v)", skipped)
	}
	if skipped {
		t.Fatal("a recovery after WAL writes skipped its fence")
	}
}

// The fence runs in 4 MiB slices: each is zero-written, fsynced, and only
// then counted and reported to the slice hook, in order.
func TestWALStoreV3FenceSlicesCountAfterEachSync(t *testing.T) {
	const walSize = 2*fenceSliceBytes + 1<<20
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	writeSynced(t, s, 1, 1) // moves the head: the next recovery fences again
	syncs := 0              // the fence's fsyncs that returned
	s.testAfterFenceFsync = func() { syncs++ }
	var slices []uint64
	var syncsAt []int
	before := s.CheckpointPersistence()
	// At each slice's fsync the counter still holds only the completed slices.
	s.testBeforeFenceFsync = func() error {
		var done uint64
		for _, b := range slices {
			done += b
		}
		if counted := s.fenceZeroBytes.Load() - before.FenceZeroed; counted != done {
			t.Errorf("slice %d counted before its fsync: counted %d, completed %d", len(slices), counted, done)
		}
		return nil
	}
	t.Cleanup(func() { s.testAfterFenceFsync, s.testBeforeFenceFsync = nil, nil })
	s.v3.fenceSliceHook = func(n uint64) {
		counted := s.fenceZeroBytes.Load() - before.FenceZeroed // atomics: the hook runs under the store lock
		var reported uint64
		for _, b := range slices {
			reported += b
		}
		if counted != reported+n {
			t.Errorf("slice %d reached the hook before it was counted: counted %d, reported %d + %d", len(slices), counted, reported, n)
		}
		slices = append(slices, n)
		syncsAt = append(syncsAt, syncs)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	fenced := s.CheckpointPersistence().FenceZeroed - before.FenceZeroed
	var sum uint64
	for i, n := range slices {
		if n == 0 || n > fenceSliceBytes {
			t.Fatalf("slice %d is %d bytes", i, n)
		}
		if syncsAt[i] != i+1 {
			t.Fatalf("slice %d reached the hook after %d fence fsyncs, want %d (one per slice; syncs %v)", i, syncsAt[i], i+1, syncsAt)
		}
		sum += n
	}
	if len(slices) < 3 || sum != fenced || fenced == 0 {
		t.Fatalf("slices %v (sum %d), fenced %d: want at least 3 slices of at most 4 MiB covering the fence", slices, sum, fenced)
	}
}

// A slice that fails mid-fence (the store latched a fault after the first
// slice) stops the fence: only the slices whose fsync returned are counted,
// and the hook saw exactly those.
func TestWALStoreV3FenceSliceFailureCountsOnlyCompletedSlices(t *testing.T) {
	const walSize = 2*fenceSliceBytes + 1<<20
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 4096, 4096, walSize, WModeLagged, 64)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	writeSynced(t, s, 1, 1)
	ioErr := errors.New("injected fence I/O fault")
	hooked := 0
	s.v3.fenceSliceHook = func(uint64) {
		if hooked++; hooked == 1 {
			s.latchV3(ioErr) // the next slice's write/fsync step refuses
		}
	}
	before := s.CheckpointPersistence()
	if _, err := s.Recover(); !errors.Is(err, ioErr) {
		t.Fatalf("recovery over a failing slice: %v", err)
	}
	if got := s.CheckpointPersistence().FenceZeroed - before.FenceZeroed; got != fenceSliceBytes || hooked != 1 {
		t.Fatalf("after the 2nd slice failed: zeroed %d (want one slice, %d), hook calls %d", got, fenceSliceBytes, hooked)
	}
}

// damageOpenRecord flips one payload byte of the WAL record carrying lsn
// through the open store's own file (no second handle, which a locked file
// refuses on Windows).
func damageOpenRecord(t *testing.T, s *WALStore, lsn uint64) {
	t.Helper()
	d := s.v3.pub.current()
	r, err := scanWALV3(s.fd, d)
	if err != nil {
		t.Fatal(err)
	}
	for _, rec := range r.Records {
		if rec.Entry.LSN != lsn {
			continue
		}
		size := uint64(walEntryHeaderSizeV3 + len(rec.Entry.Data))
		off := int64(d.WALOffset+(rec.End-size)%d.WALSize) + walEntryPrefixSizeV3 + 100
		x := []byte{0}
		if _, err := s.fd.ReadAt(x, off); err != nil {
			t.Fatal(err)
		}
		x[0] ^= 0xFF
		if _, err := s.fd.WriteAt(x, off); err != nil {
			t.Fatal(err)
		}
		return
	}
	t.Fatalf("no WAL record with LSN %d", lsn)
}

// An injected failure of the second slice's zero write, or of its fsync,
// stops the fence: the failing slice earns no counter or hook credit, the
// fence is not recorded as completed (no repeat skip can rest on it), and
// the store latches.
func TestWALStoreV3FenceSliceWriteOrFsyncFailure(t *testing.T) {
	for _, step := range []string{"write", "fsync"} {
		t.Run(step, func(t *testing.T) {
			const walSize = 2*fenceSliceBytes + 1<<20
			s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "volume"), 4096, 4096, walSize, WModeLagged, 64)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			s.DisableAutoFlushForRecoveryTest()
			writeSynced(t, s, 1, 1)
			ioErr := errors.New("injected fence " + step + " failure")
			calls := 0
			fail := func() error {
				if calls++; calls == 2 {
					return ioErr
				}
				return nil
			}
			if step == "write" {
				s.testBeforeFenceWrite = fail
			} else {
				s.testBeforeFenceFsync = fail
			}
			hooked := 0
			s.v3.fenceSliceHook = func(uint64) { hooked++ }
			lastBefore := s.v3.lastFence
			before := s.CheckpointPersistence()
			if _, err := s.Recover(); !errors.Is(err, ioErr) {
				t.Fatalf("recovery over a failing slice %s: %v", step, err)
			}
			if got := s.fenceZeroBytes.Load() - before.FenceZeroed; got != fenceSliceBytes || hooked != 1 {
				t.Fatalf("after the 2nd slice's %s failed: zeroed %d (want one slice, %d), hook calls %d", step, got, fenceSliceBytes, hooked)
			}
			if s.v3.lastFence != lastBefore {
				t.Fatalf("a fence whose slice %s failed was recorded as completed", step)
			}
			if s.stickyIOFault() == nil {
				t.Fatalf("a failed fence slice %s did not latch the store", step)
			}
		})
	}
}
