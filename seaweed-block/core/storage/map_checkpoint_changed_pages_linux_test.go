package storage

import (
	"context"
	"errors"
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
