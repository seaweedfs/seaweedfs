package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"
)

// The file is sparse and only map metadata is initialized. This is a full
// WALStore.Close measurement with an empty dirty tail, not a holder process
// stop or an attached chunk layer's presence-file measurement.
func TestCoverageOneTiBStoreStopsWithAnEmptyDirtyTail(t *testing.T) {
	t.Setenv("SWBLOCK_ALLOCATION", "sparse")
	s, err := createMappedWALStoreV3ForTest(filepath.Join(t.TempDir(), "store"), 1<<28, 4096, v3TestWAL, WModeStrict, 1024)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { _ = s.Close() })
	if err := s.SetLayoutIdentity("copy-1", false); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if p, err := s.prepareOwnedMapCheckpointV3(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		if p != nil {
			p.abandonV3()
		}
		t.Fatalf("store above 256 GiB published a format-1 map checkpoint after create: %v", err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, blk(0x51)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	// Exercise the normal final-flush owner with no dirty work remaining.
	s.drainHeld.Store(false)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if s.dm.len() != 0 {
		t.Fatal("tail is not empty")
	}
	s.flusher = newFlusher(s, flusherConfig{})
	go s.flusher.run()
	started := time.Now()
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(started)
	t.Logf("1 TiB empty-tail WALStore.Close: %s; phases=%+v", elapsed, s.ChunkMapStatsV3().LastStop)
	if elapsed >= 10*time.Second {
		t.Fatalf("empty-tail stop %s exceeds 10s", elapsed)
	}
	if s.ChunkMapStatsV3().LastStop == nil {
		t.Fatal("missing stop receipt")
	}
}

// largeLocalStore creates a store with no chunk layer, as a volume that keeps
// its data on local disks only has it. The file is sparse.
func largeLocalStore(t *testing.T, gib uint32) (s *WALStore, path string) {
	t.Helper()
	t.Setenv("SWBLOCK_ALLOCATION", "sparse")
	path = filepath.Join(t.TempDir(), "store")
	s, err := createMappedWALStoreV3ForTest(path, gib<<18, 4096, v3TestWAL, WModeStrict, 1024)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	return s, path
}

func reopenLargeLocalStore(t *testing.T, s *WALStore, path string) *WALStore {
	t.Helper()
	crashRecoveryHardeningStore(t, s)
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { crashRecoveryHardeningStore(t, r) })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	return r
}

// A store without a chunk layer has no attach that would change its map's
// format. Above 256 GiB it is checkpointed all the same: it takes several
// times what its log holds, and after a crash it has every block, those that
// only the log has included, and the position of every chunk.
func TestALocalStoreAbove256GiBIsCheckpointed(t *testing.T) {
	for _, gib := range []uint32{257, 1024} {
		t.Run(fmt.Sprintf("%d GiB", gib), func(t *testing.T) {
			s, path := largeLocalStore(t, gib)
			const each, flushed, blocks = 8, 64, 69 // 8 blocks are half of the log
			lba := func(i uint32) uint32 { return gib<<18 - 1 - i*(gib<<18/blocks) }
			write := func(s *WALStore, from, to uint32) {
				t.Helper()
				for i := from; i < to; i++ {
					if _, err := s.Write(lba(i), blk(byte(i+1))); err != nil {
						t.Fatalf("write %d: %v", i, err)
					}
				}
				if _, err := s.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			checkpoint := func(s *WALStore, want uint64) {
				t.Helper()
				if err := s.flusher.flushOnce(); err != nil {
					t.Fatalf("checkpoint after %d writes: %v", want, err)
				}
				if cp := s.CheckpointLSN(); cp != want {
					t.Fatalf("checkpoint %d after %d writes", cp, want)
				}
			}
			for i := uint32(0); i < flushed; i += each {
				write(s, i, i+each)
				checkpoint(s, uint64(i+each))
			}
			write(s, flushed, blocks)
			r := reopenLargeLocalStore(t, s, path)
			if cp := r.CheckpointLSN(); cp != flushed {
				t.Fatalf("reopened at checkpoint %d, want %d", cp, flushed)
			}
			for i := uint32(0); i < blocks; i++ {
				if !bytes.Equal(readV3(t, r, lba(i)), blk(byte(i+1))) {
					t.Fatalf("block %d is not what was written", lba(i))
				}
				if e := r.v3.mapEntries.at(int(lba(i) / 1024)); e.LSN != uint64(i+1) {
					t.Fatalf("the chunk of block %d is at %d, want %d", lba(i), e.LSN, i+1)
				}
			}
			checkpoint(r, blocks)
		})
	}
}

// The base of a rebuild is installed into such a store too, and it goes on
// from there.
func TestALocalStoreAbove256GiBTakesABase(t *testing.T) {
	s, path := largeLocalStore(t, 257)
	const last = 257<<18 - 1
	h := beginV3(t, s, 5, idA)
	for _, lba := range []uint32{9, last} {
		if err := h.WriteBase(lba, blk(7)); err != nil {
			t.Fatal(err)
		}
	}
	if err := s.markBaseCompleteV3(idA); err != nil {
		t.Fatal(err)
	}
	r := reopenLargeLocalStore(t, s, path)
	for _, lba := range []uint32{9, last} {
		if !bytes.Equal(readV3(t, r, lba), blk(7)) {
			t.Fatalf("block %d is not the base's", lba)
		}
	}
	if _, err := r.Write(10, blk(8)); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := r.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if d := r.v3.pub.current(); d.CheckpointLSN != 6 || d.BaseState != BaseNone {
		t.Fatalf("checkpoint %d and base state %d after a write on the base of 5; want 6 and none", d.CheckpointLSN, d.BaseState)
	}
}

// Such a store is made larger up to the size of the largest new volume, and is
// checkpointed there.
func TestALocalStoreGrowsPast256GiB(t *testing.T) {
	s, path := largeLocalStore(t, 100)
	const last = 1024<<18 - 1
	mustWriteSynced(t, s, 9, 0xa9)
	mustGrow(t, s, last+1)
	mustWriteSynced(t, s, last, 0xbf)
	mustFlush(t, s)
	r := reopenLargeLocalStore(t, s, path)
	for lba, fill := range map[uint32]byte{9: 0xa9, 10: 0, last: 0xbf} {
		if !bytes.Equal(readV3(t, r, lba), blk(fill)) {
			t.Fatalf("block %d is not what was written", lba)
		}
	}
}
