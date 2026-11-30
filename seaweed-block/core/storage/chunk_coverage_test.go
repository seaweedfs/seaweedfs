package storage

import (
	"context"
	"errors"
	"testing"
)

func TestChunkCoverageInitializesEmptyWithoutFabricatingLocalBlocks(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Coverage(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		t.Fatalf("legacy map fabricated coverage: %v", err)
	}
	err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, blocks uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages)
	if err != nil {
		t.Fatal(err)
	}
	coverage, position, err := s.Coverage(0)
	if err != nil || coverage != CoverageNone || position != 0 {
		t.Fatalf("empty seed: coverage=%d position=%d err=%v", coverage, position, err)
	}
}

func TestChunkCoverageAcknowledgedWriteSurvivesReplay(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, blocks uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	coverage, position, err := s.Coverage(0)
	if err != nil || coverage != CoverageSome || position != 1 {
		t.Fatalf("write: coverage=%d position=%d err=%v", coverage, position, err)
	}
	crashStore(t, s)
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.HoldExtentDrainUntilChunkLayer()
	next.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { next.Close() })
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	coverage, position, err = next.Coverage(0)
	if err != nil || coverage != CoverageSome || position != 1 {
		t.Fatalf("replay: coverage=%d position=%d err=%v", coverage, position, err)
	}
}

func TestChunkCoverageCheckpointKeepsAllAcrossAPageBoundary(t *testing.T) {
	path := t.TempDir() + "/coverage"
	s, err := createMappedWALStoreV3ForTest(path, 1001, 4096, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, blocks uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	// Chunk 235's metadata straddles a 4000-byte bitmap-page payload.
	for lba := uint32(940); lba < 944; lba++ {
		if _, err := s.Write(lba, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if coverage, pos, err := s.Coverage(235); err != nil || coverage != CoverageAll || pos != 4 {
		t.Fatalf("before checkpoint: %d/%d %v", coverage, pos, err)
	}
	// Release only the test's drain hold so the real checkpoint owns the bits.
	s.drainHeld.Store(false)
	if err := s.flusher.flushOnce(); err != nil {
		t.Fatal(err)
	}
	if s.CheckpointLSN() != 4 {
		t.Fatal("control did not checkpoint the acknowledged writes")
	}
	crashStore(t, s)
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.HoldExtentDrainUntilChunkLayer()
	next.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { next.Close() })
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	if coverage, pos, err := next.Coverage(235); err != nil || coverage != CoverageAll || pos != 4 {
		t.Fatalf("checkpoint reopen: %d/%d %v", coverage, pos, err)
	}
	if coverage, pos, err := next.Coverage(236); err != nil || coverage != CoverageNone || pos != 0 {
		t.Fatalf("neighbor fabricated bits: %d/%d %v", coverage, pos, err)
	}
	if coverage, _, err := next.Coverage(250); err != nil || coverage != CoverageNone {
		t.Fatalf("last short chunk: %d %v", coverage, err)
	}
}

func TestChunkCoverageNewEpochDoesNotReplayClearedLocalWork(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	empty := func(chunk, blocks uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }
	if err := s.InitializeChunkCoverage(context.Background(), 7, empty, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 8, empty, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.HoldExtentDrainUntilChunkLayer()
	next.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { next.Close() })
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	if coverage, pos, err := next.Coverage(0); err != nil || coverage != CoverageNone || pos != 1 {
		t.Fatalf("old epoch resurrected: %d/%d %v", coverage, pos, err)
	}
	if _, err := next.Write(2, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := next.Sync(); err != nil {
		t.Fatal(err)
	}
	if coverage, pos, err := next.Coverage(0); err != nil || coverage != CoverageSome || pos != 2 {
		t.Fatalf("new work missing: %d/%d %v", coverage, pos, err)
	}
}

func TestChunkCoverageRequiresSuccessfulRecovery(t *testing.T) {
	original, path := newMappedCheckpointStoreV3(t)
	crashStore(t, original)
	s, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { s.Close() })
	calls := 0
	seed := func(chunk, blocks uint64) (ChunkCoverageSeed, error) { calls++; return ChunkCoverageSeed{}, nil }
	if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err == nil || calls != 0 {
		t.Fatalf("initialized before recovery: calls=%d err=%v", calls, err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ctx = WithRecoveryProgress(ctx, func(phase RecoveryPhase, done uint64) {
		if phase == RecoveryMap {
			cancel()
		}
	})
	if _, err := s.RecoverContext(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("control did not interrupt recovery: %v", err)
	}
	if _, _, err := s.Coverage(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		t.Fatalf("failed recovery exposed coverage: %v", err)
	}
	calls = 0
	if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err == nil || calls != 0 {
		t.Fatalf("initialized after failed recovery: calls=%d err=%v", calls, err)
	}
}

func TestChunkCoverageSeedsPartialWholeAndLastShortChunk(t *testing.T) {
	path := t.TempDir() + "/seed"
	s, err := createMappedWALStoreV3ForTest(path, 9, 4096, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { s.Close() })
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	seed := func(chunk, blocks uint64) (ChunkCoverageSeed, error) {
		if chunk == 1 {
			return ChunkCoverageSeed{Blocks: []uint64{0, 2}}, nil
		}
		return ChunkCoverageSeed{All: true}, nil
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	crashStore(t, s)
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.DisableAutoFlushForRecoveryTest()
	next.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { next.Close() })
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	for chunk, want := range []LocalCoverage{CoverageAll, CoverageSome, CoverageAll} {
		got, pos, err := next.Coverage(uint64(chunk))
		if err != nil || got != want || pos != 0 {
			t.Fatalf("seed chunk %d: %d/%d want %d err=%v", chunk, got, pos, want, err)
		}
	}
}

func coverageNoPages(ChunkCoverageReader) error { return nil }

func TestChunkCoveragePreparedViewPrecedesTheFence(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	refused := errors.New("record pages were not persisted")
	err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, blocks uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{Blocks: []uint64{1}}, nil
	}, func(view ChunkCoverageReader) error {
		if got, pos, err := view.Coverage(0); err != nil || got != CoverageSome || pos != 0 {
			t.Fatalf("prepared view: %d/%d %v", got, pos, err)
		}
		if marked, _ := s.ChunkStateMarker(); marked {
			t.Fatal("descriptor fence ran before record pages")
		}
		if _, _, err := s.Coverage(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
			t.Fatalf("prepared bitmap became live before fence: %v", err)
		}
		return refused
	})
	if !errors.Is(err, refused) {
		t.Fatal(err)
	}
	if marked, _ := s.ChunkStateMarker(); marked {
		t.Fatal("refused record pages still published the fence")
	}
	if _, _, err := s.Coverage(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		t.Fatalf("refused preparation exposed coverage: %v", err)
	}
}

func TestChunkCoverageTreeKeepsBothIndexBranches(t *testing.T) {
	path := t.TempDir() + "/tree"
	s, err := createMappedWALStoreV3ForTest(path, 92000, 4096, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { s.Close() })
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, blocks uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	for _, lba := range []uint32{4, 91996} {
		if _, err := s.Write(lba, make([]byte, 4096)); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		s.drainHeld.Store(false)
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
		s.HoldExtentDrainUntilChunkLayer()
	}
	crashStore(t, s)
	next, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatal(err)
	}
	next.DisableAutoFlushForRecoveryTest()
	next.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { next.Close() })
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	for _, want := range []struct {
		chunk, pos uint64
		coverage   LocalCoverage
	}{{1, 1, CoverageSome}, {22999, 2, CoverageSome}, {10000, 0, CoverageNone}} {
		got, pos, err := next.Coverage(want.chunk)
		if err != nil || got != want.coverage || pos != want.pos {
			t.Fatalf("tree chunk %d: %d/%d %v", want.chunk, got, pos, err)
		}
	}
}

func TestChunkCoverageDataSyncPrecedesBitmapPreparation(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	synced := false
	s.testBeforeFileSync = func() { synced = true }
	s.v3.ownedMap.testBeforeLiveSnapshot = func() {
		if !synced {
			t.Error("bitmap preparation preceded data synchronization")
		}
	}
	defer func() { s.testBeforeFileSync = nil; s.v3.ownedMap.testBeforeLiveSnapshot = nil }()
	prepared, err := s.prepareOwnedMapCheckpointV3(0)
	if err != nil {
		t.Fatal(err)
	}
	prepared.abandonV3()
}
