package storage

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

// A store of 10 blocks in chunks of 4, so its last chunk is not full. 2000
// blocks are 500 chunks: two pages of the map, not one.
const growFrom, growTo = 10, 2000

func newStoreToGrow(t *testing.T) (*WALStore, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "store.v3")
	s, err := createMappedWALStoreV3ForTest(path, growFrom, v3TestBlock, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	return s, path
}

func mustGrow(t *testing.T, s *WALStore, blocks uint32) {
	t.Helper()
	if err := s.Grow(blocks); err != nil {
		t.Fatal(err)
	}
	if got := s.NumBlocks(); got != blocks {
		t.Fatalf("%d blocks after the grow, want %d", got, blocks)
	}
}

func mustFlush(t *testing.T, s *WALStore) {
	t.Helper()
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
}

func mustWriteSynced(t *testing.T, s *WALStore, lba uint32, fill byte) {
	t.Helper()
	if _, err := s.Write(lba, blk(fill)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
}

// mustHold: every block of s is its fill in want, or zeros.
func mustHold(t *testing.T, s *WALStore, want map[uint32]byte) {
	t.Helper()
	for lba := uint32(0); lba < s.NumBlocks(); lba++ {
		if got := readV3(t, s, lba); !bytes.Equal(got, blk(want[lba])) {
			t.Fatalf("block %d of %d starts with %#x, want %#x", lba, s.NumBlocks(), got[0], want[lba])
		}
	}
}

// The data stays, the new blocks are zeros and can be written, and all of it
// is there after a crash, before and after the next checkpoint.
func TestAGrownVolumeKeepsItsDataAndItsNewBlocks(t *testing.T) {
	for _, checkpointed := range []bool{false, true} {
		t.Run(fmt.Sprintf("checkpointed before=%v", checkpointed), func(t *testing.T) {
			s, path := newStoreToGrow(t)
			want := map[uint32]byte{}
			write := func(lba uint32, fill byte) { mustWriteSynced(t, s, lba, fill); want[lba] = fill }
			write(1, 0xa1)
			if checkpointed {
				mustFlush(t, s)
			}
			write(9, 0xa9) // in the chunk that the grow completes
			if _, err := s.Write(growFrom, blk(1)); err == nil {
				t.Fatal("a block above the size was written before the grow")
			}
			mustGrow(t, s, growTo)
			mustHold(t, s, want)
			write(growFrom, 0xb0)
			write(growTo-1, 0xbf)
			if _, err := s.Write(growTo, blk(1)); err == nil {
				t.Fatal("a block above the new size was written")
			}
			for range 2 { // the new blocks are in the log; then in the extent
				mustHold(t, s, want)
				crashRecoveryHardeningStore(t, s)
				s = mustReopenV3(t, path)
				if got := s.NumBlocks(); got != growTo {
					t.Fatalf("%d blocks after a crash, want %d", got, growTo)
				}
				mustHold(t, s, want)
				mustFlush(t, s)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A crash at any point of a grow leaves the old size or the new one, with the
// data. The next grow completes it.
func TestAGrowThatIsCutShortCanBeRepeated(t *testing.T) {
	for _, c := range []struct {
		slotWrites int64 // done before the crash
		blocks     uint32
	}{{0, growFrom}, {1, growTo}, {2, growTo}} {
		t.Run(fmt.Sprintf("after %d slot writes", c.slotWrites), func(t *testing.T) {
			s, path := newStoreToGrow(t)
			want := map[uint32]byte{3: 0xa3}
			mustWriteSynced(t, s, 3, want[3])
			mustFlush(t, s)
			crash := errors.New("test: crash")
			n := int64(0)
			s.v3.testBeforeSlotWrite = func() error {
				if n == c.slotWrites {
					return crash
				}
				n++
				return nil
			}
			if err := s.Grow(growTo); errors.Is(err, crash) != (c.slotWrites < 2) {
				t.Fatalf("grow: %v", err)
			}
			if err := s.Grow(growTo); (err == nil) != (s.NumBlocks() == growTo) {
				t.Fatalf("grow again before the crash: %v, with %d blocks", err, s.NumBlocks())
			}
			crashRecoveryHardeningStore(t, s)
			r, err := OpenReadOnly(path)
			if err != nil {
				t.Fatalf("read-only open: %v", err)
			}
			_ = r.Close()
			s = mustReopenV3(t, path)
			if got := s.NumBlocks(); got != c.blocks {
				t.Fatalf("%d blocks after the crash, want %d", got, c.blocks)
			}
			// The open published the size again, so the fallback has it before a
			// new block can be written.
			if a, b := slotsV3(t, path); a.VolumeSize != uint64(c.blocks)*v3TestBlock || b.VolumeSize != a.VolumeSize {
				t.Fatalf("after the open the slots have %d and %d bytes, want %d", a.VolumeSize, b.VolumeSize, c.blocks*v3TestBlock)
			}
			mustHold(t, s, want)
			mustGrow(t, s, growTo)
			mustWriteSynced(t, s, growTo-1, 0xbf)
			want[growTo-1] = 0xbf
			if a, b := slotsV3(t, path); a.VolumeSize != growTo*v3TestBlock || b.VolumeSize != a.VolumeSize {
				t.Fatalf("the slots have %d and %d bytes, want %d", a.VolumeSize, b.VolumeSize, growTo*v3TestBlock)
			}
			mustHold(t, s, want)
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// The older slot is a fallback for as long as it is on disk: a new block may be
// written only when it has the new size too.
func TestNoNewBlockIsWrittenBeforeBothSlotsHaveTheSize(t *testing.T) {
	s, path := newStoreToGrow(t)
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if s.NumBlocks() != growFrom {
			t.Errorf("%d blocks are served before slot write %d of the grow", s.NumBlocks(), writes)
		}
		return nil
	}
	mustGrow(t, s, growTo)
	s.v3.testBeforeSlotWrite = nil
	if a, b := slotsV3(t, path); writes != 2 || a.VolumeSize != growTo*v3TestBlock || b.VolumeSize != a.VolumeSize {
		t.Fatalf("%d slot writes; the slots have %d and %d bytes, want %d", writes, a.VolumeSize, b.VolumeSize, growTo*v3TestBlock)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// Writes go on while the larger map is prepared from the entries captured
// before: one that lands meanwhile is in the map the grown store goes on with.
// No other checkpoint is published meanwhile, which would refuse the grow.
func TestAWriteDuringAGrowStaysInTheMap(t *testing.T) {
	s, _ := newStoreToGrow(t)
	defer crashRecoveryHardeningStore(t, s)
	const lba = 2
	m, lsn := s.v3.ownedMap, uint64(0)
	m.testBeforeLiveSnapshot = func() {
		m.testBeforeLiveSnapshot = nil
		if s.v3.syncMu.TryLock() {
			s.v3.syncMu.Unlock()
			t.Error("a checkpoint can be published while the larger map is prepared")
		}
		var err error
		if lsn, err = s.Write(lba, blk(0xa2)); err != nil {
			t.Error(err)
		}
	}
	mustGrow(t, s, growTo)
	if got := s.v3.mapEntries.at(int(lba / m.chunkBlocks)).LSN; lsn == 0 || got != lsn {
		t.Fatalf("after the grow the map has LSN %d for the chunk that was written at LSN %d", got, lsn)
	}
	// The root of the grow was prepared without that write; the next one has it.
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	mustFlush(t, s)
	entries, _, err := readChunkLSNMapV3(m.fd, s.v3.pub.current(), m.chunkBlocks)
	if err != nil {
		t.Fatal(err)
	}
	if got := entries[lba/m.chunkBlocks].LSN; got != lsn {
		t.Fatalf("after the next checkpoint the map on disk has LSN %d for that chunk, want %d", got, lsn)
	}
}

// The map does not say of a new chunk that no write is recorded in it and that
// this is known: it says what it says in a new store.
func TestTheNewChunksAreAsInANewStore(t *testing.T) {
	s, _ := newStoreToGrow(t)
	defer crashRecoveryHardeningStore(t, s)
	mustGrow(t, s, growTo)
	large, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "large.v3"), growTo, v3TestBlock, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer crashRecoveryHardeningStore(t, large)
	if got, want := s.v3.mapEntries.all(), large.v3.mapEntries.all(); !slices.Equal(got, want) {
		t.Fatalf("the map of the grown store:\n%v\nof a new one:\n%v", got, want)
	}
}

func TestAGrowThatIsRefusedChangesNothing(t *testing.T) {
	for _, c := range []struct {
		name   string
		blocks uint32
		setup  func(t *testing.T, s *WALStore)
	}{
		{"smaller", growFrom - 1, nil},
		{"above the largest new volume", 1<<40/v3TestBlock + 1, nil},
		{"a volume with a chunk layer", growTo, func(t *testing.T, s *WALStore) {
			if err := s.SetLayoutIdentity("claim", false); err != nil {
				t.Fatal(err)
			}
		}},
		{"a rebuild has not completed", growTo, func(t *testing.T, s *WALStore) { beginV3(t, s, 0, idA) }},
		{"block metadata behind the extent", growTo, func(t *testing.T, s *WALStore) { s.metadata = noBlockMetadata{} }},
	} {
		t.Run(c.name, func(t *testing.T) {
			s, path := newStoreToGrow(t)
			defer crashRecoveryHardeningStore(t, s)
			if c.setup != nil {
				c.setup(t, s)
			}
			a0, b0 := slotsV3(t, path)
			size0 := fileSize(t, path)
			if err := s.Grow(c.blocks); !errors.Is(err, ErrGrowRefused) {
				t.Fatalf("grow to %d blocks: %v, want ErrGrowRefused", c.blocks, err)
			}
			if a, b := slotsV3(t, path); a != a0 || b != b0 || fileSize(t, path) != size0 || s.NumBlocks() != growFrom {
				t.Fatal("a refused grow changed the store")
			}
		})
	}
	t.Run("closed", func(t *testing.T) {
		s, _ := newStoreToGrow(t)
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Grow(growTo); !errors.Is(err, ErrGrowRefused) || !strings.Contains(err.Error(), "closed") {
			t.Fatalf("grow after close: %v, want ErrGrowRefused that says so", err)
		}
	})
	t.Run("the size it has", func(t *testing.T) {
		s, _ := newStoreToGrow(t)
		writes := countSlotWritesV3(s)
		if err := s.Grow(growFrom); err != nil || writes.Load() != 0 {
			t.Fatalf("grow to the same size: %v, %d slot writes", err, writes.Load())
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})
}

type noBlockMetadata struct{ BlockMetadata }

func fileSize(t *testing.T, path string) int64 {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return info.Size()
}

// The flusher prepares a checkpoint of the map outside every lock. One that it
// began before a grow is of the smaller map: it must not be published over the
// larger one, and the next cycle prepares another.
func TestACheckpointOfTheSmallerMapIsNotPublished(t *testing.T) {
	t.Run("prepared before the grow", func(t *testing.T) {
		s, path := newStoreToGrow(t)
		mustWriteSynced(t, s, 3, 0xa3)
		s.v3.testMapPrepared = func() { s.v3.testMapPrepared = nil; mustGrow(t, s, growTo) }
		if err := s.flusher.flushOnce(); !errors.Is(err, ErrMapCoverageStale) {
			t.Fatalf("the checkpoint prepared before the grow: %v, want ErrMapCoverageStale", err)
		}
		mustServeGrown(t, s, path, map[uint32]byte{3: 0xa3})
	})
	t.Run("captured before it and prepared after", func(t *testing.T) {
		s, path := newStoreToGrow(t)
		mustWriteSynced(t, s, 3, 0xa3)
		v := s.v3
		prior, entries, proof := v.pub.mapCurrent, v.mapEntries.capture(), v.mapProof.snapshotV3()
		mustGrow(t, s, growTo)
		c, err := v.ownedMap.prepareNextEntriesV3(1, entries, prior)
		if err == nil { // the smaller map's root was still pinned
			_, err = v.pub.publishMapV3(&s.mu, nil, &preparedMapPublicationV3{candidate: c, proof: proof}, func(n *descriptorV3) error {
				n.CheckpointLSN = 1
				return nil
			})
		}
		if !errors.Is(err, ErrMapCoverageStale) {
			t.Fatalf("the checkpoint of the smaller map: %v, want ErrMapCoverageStale", err)
		}
		mustServeGrown(t, s, path, map[uint32]byte{3: 0xa3})
	})
}

func mustServeGrown(t *testing.T, s *WALStore, path string, want map[uint32]byte) {
	t.Helper()
	mustWriteSynced(t, s, growTo-1, 0xbf)
	want[growTo-1] = 0xbf
	mustFlush(t, s)
	crashRecoveryHardeningStore(t, s)
	s = mustReopenV3(t, path)
	mustHold(t, s, want)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// A replica takes its primary's entries while it grows. One above its size is
// refused until the grow has returned.
func TestAReplicaTakesEntriesWhileItGrows(t *testing.T) {
	s, path := newStoreToGrow(t)
	want := map[uint32]byte{}
	lsn := uint64(0)
	apply := func(lba uint32) error {
		fill := byte(lsn + 1)
		err := s.ApplyEntry(lba, blk(fill), lsn+1)
		if err == nil {
			lsn, want[lba] = lsn+1, fill
		}
		return err
	}
	if err := apply(growFrom); err == nil {
		t.Fatal("an entry above the size was taken before the grow")
	}
	entries := make(chan error)
	s.v3.ownedMap.testBeforeLiveSnapshot = func() {
		s.v3.ownedMap.testBeforeLiveSnapshot = nil
		go func() {
			var err error
			for range 8 { // half of the log
				err = errors.Join(err, apply(uint32(lsn%growFrom)))
			}
			entries <- err
		}()
	}
	mustGrow(t, s, growTo)
	if err := <-entries; err != nil {
		t.Fatal(err)
	}
	if err := apply(growTo - 1); err != nil {
		t.Fatalf("an entry above the old size after the grow: %v", err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	crashRecoveryHardeningStore(t, s)
	s = mustReopenV3(t, path)
	mustHold(t, s, want)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}

// Writes, syncs and checkpoints go on through several grows; nothing that was
// acknowledged is lost, on either side of the old sizes.
func TestAVolumeGrowsWhileItIsWritten(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.v3")
	s, err := createMappedWALStoreV3ForTest(path, growFrom, v3TestBlock, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	stop := make(chan struct{})
	var wg sync.WaitGroup
	last := make([]byte, 4)
	for w := range last {
		wg.Go(func() {
			for i := 1; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				fill := byte(i%255 + 1)
				if _, err := s.Write(uint32(w), blk(fill)); err != nil {
					t.Error(err)
					return
				}
				if _, err := s.Sync(); err != nil {
					t.Error(err)
					return
				}
				last[w] = fill
			}
		})
	}
	want := map[uint32]byte{}
	for blocks := uint32(growFrom); blocks < growTo; {
		blocks = min(blocks*3, growTo)
		mustGrow(t, s, blocks)
		mustWriteSynced(t, s, blocks-1, byte(blocks))
		want[blocks-1] = byte(blocks)
	}
	close(stop)
	wg.Wait()
	for w, fill := range last {
		want[uint32(w)] = fill
	}
	mustHold(t, s, want)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = mustReopenV3(t, path)
	mustHold(t, s, want)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
}
