package storage

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
)

// roomStoreV3 is a store with a log of 15 records, and a flusher that runs
// when it is notified, until stop. That leaves no last flush.
func roomStoreV3(t *testing.T) (s *WALStore, path string, stop func()) {
	t.Helper()
	path = filepath.Join(t.TempDir(), "room.v3")
	s, err := createMappedWALStoreV3ForTest(path, 64, v3TestBlock, v3TestWAL, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	return s, path, flushOnNoticeV3(s)
}

func flushOnNoticeV3(s *WALStore) (stop func()) {
	s.DisableAutoFlushForRecoveryTest()
	end, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		for {
			select {
			case <-end:
				return
			case <-s.flusher.notifyCh:
				_ = s.flusher.cycle() // a refused checkpoint is tried again
			}
		}
	}()
	return sync.OnceFunc(func() { close(end); <-done })
}

// A rebuild takes all writes that the primary makes meanwhile, whatever the
// log holds, and leaves the primary's image; a crash in the middle leaves a
// store that the next rebuild completes. Mutants: a log that keeps the whole
// install is full for good; a wait without the sync of the log ends without
// room.
func TestAnInstallTakesMoreWritesThanItsLogHolds(t *testing.T) {
	const blocks = 64
	for seed := int64(1); seed <= 16; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Parallel()
			rnd := rand.New(rand.NewSource(seed))
			s, path, stop := roomStoreV3(t)
			t.Cleanup(func() { stop(); crashRecoveryHardeningStore(t, s) })
			var image [blocks]byte // the primary's
			lsn := uint64(0)
			check := func(when string) {
				t.Helper()
				for lba, want := range image {
					if got := readV3(t, s, uint32(lba)); !bytes.Equal(got, blk(want)) {
						t.Fatalf("%s: block %d is %d; want %d", when, lba, got[0], want)
					}
				}
			}
			for attempt, crashes := byte(1), rnd.Intn(4); ; attempt++ {
				h := beginV3(t, s, lsn, [16]byte{attempt})
				var taken [blocks]bool // by the log's lane
				crashAt := -1
				if int(attempt) <= crashes {
					crashAt = rnd.Intn(blocks)
				}
				for next := 0; next < blocks && next != crashAt; {
					if rnd.Intn(4) == 0 {
						if !taken[next] {
							if err := h.WriteBase(uint32(next), blk(image[next])); err != nil {
								t.Fatal(err)
							}
						}
						next++
						continue
					}
					lba := rnd.Intn(blocks)
					image[lba], taken[lba] = byte(rnd.Intn(256)), true
					lsn++
					if err := h.ApplyInstallEntry(uint32(lba), blk(image[lba]), lsn); err != nil {
						t.Fatalf("write %d: %v", lsn, err)
					}
				}
				if crashAt < 0 {
					if err := h.MarkBaseComplete(); err != nil {
						t.Fatal(err)
					}
					break
				}
				stop()
				crashRecoveryHardeningStore(t, s)
				r, err := OpenWALStore(path)
				if err != nil {
					t.Fatal(err)
				}
				s, stop = r, flushOnNoticeV3(r)
				if _, err := s.Recover(); err != ErrBaseIncomplete {
					t.Fatalf("recovery after a crash in the rebuild: %v; want %v", err, ErrBaseIncomplete)
				}
			}
			check("after the rebuild")
			for range 40 { // and the writes after it
				lba := rnd.Intn(blocks)
				image[lba] = byte(rnd.Intn(256))
				lsn++
				if err := s.ApplyEntry(uint32(lba), blk(image[lba]), lsn); err != nil {
					t.Fatalf("write %d: %v", lsn, err)
				}
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			stop()
			s = reopenMappedV3(t, s, path)
			stop = flushOnNoticeV3(s)
			check("after a restart")
		})
	}
}

// An install whose log moved on with the checkpoint is not resumed: the BASE
// lane of a resumed one would write over what only the extent holds. The next
// one begins over it.
func TestAnInstallWhoseLogMovedOnIsNotResumed(t *testing.T) {
	s, path, stop := roomStoreV3(t)
	h := beginV3(t, s, 4, idA)
	for lsn := uint64(5); lsn <= 40; lsn++ {
		if err := h.ApplyInstallEntry(uint32(lsn%8), blk(byte(lsn)), lsn); err != nil {
			t.Fatal(err)
		}
	}
	stop()
	d := s.v3.pub.current()
	if d.BaseState != BaseInstalling || d.BaseCursor != d.RetainedTail || d.CheckpointLSN <= d.BaseLSN {
		t.Fatalf("setup: state %d, cursor %d, tail %d, checkpoint %d", d.BaseState, d.BaseCursor, d.RetainedTail, d.CheckpointLSN)
	}
	crashRecoveryHardeningStore(t, s)
	r, err := OpenWALStore(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { crashRecoveryHardeningStore(t, r) })
	if _, err := r.Recover(); err != ErrBaseIncomplete {
		t.Fatalf("reopen: %v; want %v", err, ErrBaseIncomplete)
	}
	if _, err := r.resumeBaseInstallV3(idA); !errors.Is(err, ErrInstallSuffixDamaged) {
		t.Fatalf("resume: %v; want %v", err, ErrInstallSuffixDamaged)
	}
	beginV3(t, r, 40, idB)
}

// The entries of a primary come as fast as it writes. One that finds the log
// full waits for the flusher, as a guest write does.
func TestAReplicatedEntryWaitsForRoomInTheLog(t *testing.T) {
	s, _, stop := roomStoreV3(t)
	t.Cleanup(func() { stop(); crashRecoveryHardeningStore(t, s) })
	for lsn := uint64(1); lsn <= 100; lsn++ {
		if err := s.ApplyEntry(uint32(lsn%64), blk(byte(lsn)), lsn); err != nil {
			t.Fatalf("entry %d: %v", lsn, err)
		}
	}
	for lba := uint32(0); lba < 64; lba++ {
		want := byte(lba + 64)
		if lba > 100-64 {
			want = byte(lba)
		}
		if got := readV3(t, s, lba); !bytes.Equal(got, blk(want)) {
			t.Fatalf("block %d is %d; want %d", lba, got[0], want)
		}
	}
}

// A checkpoint goes on while the BASE streams. The first BASE block of a chunk
// makes a map that is prepared at the time stale; the next ones change nothing
// that it says.
func TestACheckpointGoesOnWhileTheBaseStreams(t *testing.T) {
	path := filepath.Join(t.TempDir(), "stream.v3")
	s, err := createMappedWALStoreV3ForTest(path, 64, v3TestBlock, v3TestWAL, WModeLagged, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { crashRecoveryHardeningStore(t, s) })
	h := beginV3(t, s, 4, idA)
	base := func(lba uint32) {
		if err := h.WriteBase(lba, blk(9)); err != nil {
			t.Error(err)
		}
	}
	base(0)
	for i, c := range []struct {
		during uint32 // the BASE block that comes after the map was prepared
		stale  bool
	}{{1, false}, {4, true}, {5, false}} {
		lsn := uint64(5 + i)
		if err := h.ApplyInstallEntry(40, blk(byte(lsn)), lsn); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SyncInstallLog(idA); err != nil {
			t.Fatal(err)
		}
		s.v3.testMapPrepared = func() { base(c.during) }
		err := s.flusher.flushOnce()
		s.v3.testMapPrepared = nil
		if stale := errors.Is(err, ErrMapCoverageStale); stale != c.stale || err != nil && !stale {
			t.Fatalf("a checkpoint with BASE block %d in the middle: %v; want stale = %v", c.during, err, c.stale)
		}
		if got := s.CheckpointLSN(); !c.stale && got != lsn {
			t.Fatalf("a checkpoint with BASE block %d in the middle is at %d; want %d", c.during, got, lsn)
		}
	}
}

// An install begins with an empty log, as its BASE replaces what was written
// before. A log full of writes to blocks that the BASE has replaced would stay
// full: nothing dirty is left that a checkpoint could take. Here one begins
// while the flusher is at the old records, and one after a restart.
func TestAnInstallBeginsWithAnEmptyLog(t *testing.T) {
	for _, restart := range []bool{false, true} {
		t.Run(fmt.Sprintf("restart=%v", restart), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "empty.v3")
			s, err := createMappedWALStoreV3ForTest(path, 64, v3TestBlock, v3TestWAL, WModeLagged, 4)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { crashRecoveryHardeningStore(t, s) })
			s.DisableAutoFlushForRecoveryTest() // nothing else makes room
			lsn := uint64(4)
			fill := func(first uint32, b byte) (n int) { // 8 blocks, until the log is full
				for ; ; n++ {
					err := s.applyEntryV3(first+uint32(lsn%8), blk(b), lsn+1, true)
					if errors.Is(err, errWALFull) {
						return n
					} else if err != nil {
						t.Fatal(err)
					}
					lsn++
				}
			}
			sync := func(id [16]byte) {
				if _, err := s.SyncInstallLog(id); err != nil {
					t.Fatal(err)
				}
			}
			beginV3(t, s, lsn, idA)
			room := fill(0, 1)
			sync(idA)

			var h *installHandleV3
			begin := func() {
				h = beginV3(t, s, lsn, idB)
				// The end of the ring may be too short for a record.
				if n := fill(8, 2); n < room-1 {
					t.Fatalf("the log took %d writes of the install; want %d", n, room)
				}
			}
			if restart {
				crashRecoveryHardeningStore(t, s)
				if s, err = OpenWALStore(path); err != nil {
					t.Fatal(err)
				}
				s.DisableAutoFlushForRecoveryTest()
				if _, err := s.Recover(); err != ErrBaseIncomplete {
					t.Fatalf("recovery: %v; want %v", err, ErrBaseIncomplete)
				}
				begin()
			} else {
				s.flusher.afterSnapshotForTest = begin
				if err := s.flusher.flushOnce(); !errors.Is(err, ErrMapCoverageStale) {
					t.Fatalf("a pass over the old records: %v; want %v", err, ErrMapCoverageStale)
				}
				s.flusher.afterSnapshotForTest = nil
			}
			sync(idB)
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
			for lba := range uint32(64) {
				if lba < 8 || lba >= 16 {
					if err := h.WriteBase(lba, blk(9)); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := h.MarkBaseComplete(); err != nil {
				t.Fatal(err)
			}
			for lba := range uint32(64) {
				want := blk(9)
				if lba >= 8 && lba < 16 {
					want = blk(2)
				}
				if got := readV3(t, s, lba); !bytes.Equal(got, want) {
					t.Errorf("block %d is %d; want %d", lba, got[0], want[0])
				}
			}
		})
	}
}
