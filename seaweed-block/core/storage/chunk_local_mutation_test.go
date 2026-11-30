package storage

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestClearChunkLocalIsDurableBeforeReturn(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{All: true}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	api, ok := any(s).(interface{ ClearChunkLocal(uint64) error })
	if !ok {
		t.Fatal("store has no durable ClearChunkLocal boundary")
	}
	held, err := s.prepareOwnedMapCheckpointV3(0)
	if err != nil {
		t.Fatal(err)
	}
	defer held.abandonV3()
	if err := api.ClearChunkLocal(0); err != nil {
		t.Fatal(err)
	}
	if held.proof.validV3(s.v3.mapProof) {
		t.Error("a candidate prepared before clear can resurrect the local bits")
	}
	// Recover, rather than Close/final flush, must already observe the clear.
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, _, err := s.Coverage(0); err != nil || got != CoverageNone {
		t.Fatalf("same-open recovery: coverage=%v err=%v", got, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, _, err := r.Coverage(0); err != nil || got != CoverageNone {
		t.Fatalf("reopen: coverage=%v err=%v", got, err)
	}
}

func TestMarkChunkLocalSyncsBytesBeforePublishingCoverage(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	api, ok := any(s).(interface{ MarkChunkLocal(uint64) error })
	if !ok {
		t.Fatal("store has no durable MarkChunkLocal boundary")
	}
	// The component test has no chunk layer; release the attach-time drain
	// hold after initialization to exercise the same extent write leaf.
	s.drainHeld.Store(false)
	for lba := uint32(0); lba < 4; lba++ {
		if err := s.writeExtentUnlocked(lba, blk(byte(lba+1))); err != nil {
			t.Fatal(err)
		}
	}
	dataSynced := false
	s.testBeforeFileSync = func() { dataSynced = true }
	realMapSync := s.v3.ownedMap.syncFile
	s.v3.ownedMap.syncFile = func() error {
		if !dataSynced {
			t.Error("bitmap persistence preceded the extent sync")
		}
		return realMapSync()
	}
	if err := api.MarkChunkLocal(0); err != nil {
		t.Fatal(err)
	}
	s.testBeforeFileSync = nil
	s.v3.ownedMap.syncFile = realMapSync
	if !dataSynced {
		t.Fatal("mark did not sync the extent")
	}
	// A recovery before Close must see the published bitmap, not a pending
	// memory-only mark that a final checkpoint could accidentally persist.
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, _, err := s.Coverage(0); err != nil || got != CoverageAll {
		t.Fatalf("recovery after mark: coverage=%v err=%v", got, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	for lba := uint32(0); lba < 4; lba++ {
		if !bytes.Equal(readV3(t, r, lba), blk(byte(lba+1))) {
			t.Fatalf("filled bytes lost at LBA %d", lba)
		}
	}
}

func TestMarkChunkLocalRefusesFailedExtentSyncBeforeMapIO(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	before := s.v3.pub.current()
	mapIO := false
	realMapSync := s.v3.ownedMap.syncFile
	s.v3.ownedMap.syncFile = func() error { mapIO = true; return realMapSync() }
	// Close through the owning os.File; never release a raw reusable fd.
	if err := s.fd.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkChunkLocal(0); err == nil {
		t.Fatal("mark acknowledged failed extent sync")
	}
	if mapIO || s.v3.pub.current() != before {
		t.Fatal("failed extent sync reached bitmap I/O/publication")
	}
}

func TestChunkLocalMutationRefusesUnavailableBoundsAndMapFailure(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	clear, ok := any(s).(interface{ ClearChunkLocal(uint64) error })
	if !ok {
		t.Fatal("store has no durable ClearChunkLocal boundary")
	}
	if err := clear.ClearChunkLocal(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
		t.Fatalf("uninitialized map mutation: %v", err)
	}
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{All: true}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	before := s.v3.pub.current()
	var bounds *ChunkCoverageRangeError
	if err := clear.ClearChunkLocal(16); !errors.As(err, &bounds) || bounds.Chunk != 16 || bounds.Chunks != 16 {
		t.Fatalf("out-of-range mutation: %v", err)
	}
	if s.v3.pub.current() != before {
		t.Fatal("refused mutation published a descriptor")
	}
	injected := errors.New("map sync failed")
	s.v3.ownedMap.syncFile = func() error { return injected }
	if err := clear.ClearChunkLocal(0); !errors.Is(err, injected) {
		t.Fatalf("failed publication answered success: %v", err)
	}
	if s.v3.pub.current() != before {
		t.Fatal("failed map persistence published coverage")
	}
}

func TestMarkChunkLocalHandlesTheLastShortChunk(t *testing.T) {
	path := t.TempDir() + "/short"
	s, err := createMappedWALStoreV3ForTest(path, 66, 4096, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { s.Close() })
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if err := s.MarkChunkLocal(16); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, _, err := r.Coverage(16); err != nil || got != CoverageAll {
		t.Fatalf("short chunk reopen: coverage=%v err=%v", got, err)
	}
}
