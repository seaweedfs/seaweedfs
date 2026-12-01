package storage

import (
	"context"
	"testing"
)

// A speculative append can introduce the first local bit of a chunk. If the
// unacknowledged record is dropped, recovery must neither refuse the store nor
// retain that bit as authority over an extent that never received the write.
func TestCoverageDroppedSuffixDoesNotCreateLocalAuthority(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, blk(0xA1)); err != nil {
		t.Fatal(err)
	}
	prepared, err := s.prepareOwnedMapCheckpointV3(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, prepared, nil); err != nil {
		t.Fatal(err)
	}
	if s.v3.pub.current().W != 0 {
		t.Fatal("setup acknowledged the speculative append")
	}
	crashRecoveryHardeningStore(t, s)
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	damageRecord(t, path, 1)
	r, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	r.DisableAutoFlushForRecoveryTest()
	r.HoldExtentDrainUntilChunkLayer()
	t.Cleanup(func() { _ = r.Close() })
	if _, err := r.Recover(); err != nil {
		t.Fatalf("dropped unacknowledged suffix made coverage unopenable: %v", err)
	}
	if r.NextLSN() != 1 {
		t.Fatalf("dropped first append left next LSN %d", r.NextLSN())
	}
	if got, position, err := r.Coverage(0); err != nil || got != CoverageNone || position != 0 {
		t.Fatalf("dropped WAL created local authority: coverage=%v position=%d err=%v", got, position, err)
	}
}
