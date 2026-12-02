package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

// The fence on both of its paths: hole punching (Linux, sparse) and zero
// writes (no punching). On each, records dropped by one recovery do not
// resurface after a second crash.
func TestWALStoreV3FenceBothPathsReplayNoStaleRecord(t *testing.T) {
	for _, path := range []string{"punch", "zero"} {
		t.Run(path, func(t *testing.T) {
			if path == "zero" {
				punchHoleFn = func(*os.File, int64, int64) error { return errFencePunchUnsupported }
				t.Cleanup(func() { punchHoleFn = punchHole })
			}
			for _, mode := range []WMode{WModeLagged, WModeStrict} {
				if resurrectionSchedule(t, mode, false) {
					t.Fatalf("%s fence, mode %d: a record dropped by recovery resurfaced after the second crash", path, mode)
				}
			}
		})
	}
}

// The fence counts its bytes after the fsync, by path; a repeated recovery
// with no WAL write since skips the fence (a new volume's second recovery),
// and one after a write fences again.
func TestWALStoreV3FenceCountsAndSkipsARepeat(t *testing.T) {
	for _, path := range []string{"punch", "zero"} {
		t.Run(path, func(t *testing.T) {
			if path == "zero" {
				punchHoleFn = func(*os.File, int64, int64) error { return errFencePunchUnsupported }
				t.Cleanup(func() { punchHoleFn = punchHole })
			}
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
			fenced := first.FencePunched + first.FenceZeroed
			if fenced != walSize {
				t.Fatalf("a new store's first recovery fenced %d bytes, want the whole WAL %d: %+v", fenced, walSize, first)
			}
			punchExpected := path == "punch" && runtime.GOOS == "linux"
			if punchExpected != (first.FencePunched == walSize) || (!punchExpected && first.FenceZeroed != walSize) {
				t.Fatalf("%s path on %s: punched=%d zeroed=%d", path, runtime.GOOS, first.FencePunched, first.FenceZeroed)
			}
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			second := s.CheckpointPersistence()
			if second.FenceSkips != first.FenceSkips+1 || second.FencePunched+second.FenceZeroed != fenced {
				t.Fatalf("a repeated recovery with no WAL write: skips=%d fenced %d -> %d", second.FenceSkips, fenced, second.FencePunched+second.FenceZeroed)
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
			if third.FenceSkips != second.FenceSkips || third.FencePunched+third.FenceZeroed <= fenced {
				t.Fatalf("a recovery after a WAL write must fence again: %+v", third)
			}
		})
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
