package storage

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

func TestCoveragePublicationSyncsItsSpeculativeWALBeforeMap(t *testing.T) {
	for _, initialAck := range []bool{false, true} {
		t.Run(map[bool]string{false: "first_local_bit", true: "speculative_max"}[initialAck], func(t *testing.T) {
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
			if initialAck {
				if _, err := s.Write(0, blk(0xA1)); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			maxLSN := uint64(1)
			if initialAck {
				maxLSN = 3
			}
			for i := s.NextLSN(); i <= maxLSN; i++ {
				if _, err := s.Write(0, blk(byte(0xA0+i))); err != nil {
					t.Fatal(err)
				}
			}
			walSynced := false
			realWALSync := s.syncWALFile
			s.syncWALFile = func() error {
				err := realWALSync()
				if err == nil {
					walSynced = true
				}
				return err
			}
			s.v3.ownedMap.testBeforeLiveSnapshot = func() {
				if !walSynced {
					t.Fatal("coverage map preparation preceded its WAL-level sync")
				}
			}
			prepared, err := s.prepareOwnedMapCheckpointV3(0)
			s.v3.ownedMap.testBeforeLiveSnapshot = nil
			s.syncWALFile = realWALSync
			if err != nil {
				t.Fatal(err)
			}
			if !walSynced || prepared.candidate.entries.at(int(0)).LSN != maxLSN {
				t.Fatal("snapshot did not preserve and sync its speculative maximum")
			}
			if _, err := s.v3.pub.publishMapV3(&s.mu, nil, prepared, nil); err != nil {
				t.Fatal(err)
			}
			// A crash may lose only the suffix appended AFTER the covering sync.
			// Tearing a covered record instead models disk damage, not power loss.
			if _, err := s.Write(0, blk(0xEE)); err != nil {
				t.Fatal(err)
			}
			crashRecoveryHardeningStore(t, s)
			s.mu.Lock()
			s.closed = true
			s.mu.Unlock()
			damageRecord(t, path, maxLSN+1)
			r, err := openWALStoreV3ForTest(path)
			if err != nil {
				t.Fatal(err)
			}
			r.DisableAutoFlushForRecoveryTest()
			r.HoldExtentDrainUntilChunkLayer()
			t.Cleanup(func() { _ = r.Close() })
			if _, err := r.Recover(); err != nil {
				t.Fatalf("lost post-publication suffix refused coverage recovery: %v", err)
			}
			if r.NextLSN() != maxLSN+1 {
				t.Fatalf("next LSN %d, want %d", r.NextLSN(), maxLSN+1)
			}
			got, position, err := r.Coverage(0)
			if err != nil || got != CoverageSome || position != maxLSN {
				t.Fatalf("covered WAL lost bitmap: %v/%d %v", got, position, err)
			}
			if !bytes.Equal(readV3(t, r, 0), blk(byte(0xA0+maxLSN))) {
				t.Fatal("covered WAL did not recover exact latest bytes")
			}
		})
	}
}

func TestCoveragePublicationRefusesWALSyncFailureBeforeMap(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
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
	before := s.v3.pub.current()
	boom := errors.New("WAL-before-map sync failure")
	s.syncWALFile = func() error { return boom }
	s.v3.ownedMap.testBeforeLiveSnapshot = func() { t.Fatal("failed WAL sync reached map preparation") }
	if _, err := s.prepareOwnedMapCheckpointV3(0); !errors.Is(err, boom) {
		t.Fatalf("WAL sync failure not returned: %v", err)
	}
	if s.stickyIOFault() == nil || s.v3.pub.current() != before {
		t.Fatal("failed WAL sync did not latch or changed the descriptor")
	}
}

func TestCoverageMutationEntrypointsSyncTheWholeSnapshot(t *testing.T) {
	for _, operation := range []string{"clear", "mark", "batch"} {
		t.Run(operation, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) {
				return ChunkCoverageSeed{All: operation == "clear"}, nil
			}, coverageNoPages); err != nil {
				t.Fatal(err)
			}
			// The target chunk is clean/zero and its extents already contain
			// zero bytes. Another chunk has a WAL-only speculative append;
			// even a mutation of the clean target publishes that entry too.
			if _, err := s.Write(0, blk(0xD1)); err != nil {
				t.Fatal(err)
			}
			synced := false
			realSync := s.syncWALFile
			s.syncWALFile = func() error {
				if !s.mu.TryLock() {
					t.Fatal("WAL leaf called under store lock")
				}
				s.mu.Unlock()
				err := realSync()
				synced = err == nil
				return err
			}
			s.v3.ownedMap.testBeforeLiveSnapshot = func() {
				if !synced {
					t.Fatal("mutation reached map before WAL sync")
				}
			}
			var err error
			switch operation {
			case "clear":
				err = s.ClearChunkLocal(1)
			case "mark":
				err = s.MarkChunkLocal(1)
			case "batch":
				err = s.MarkChunksLocal([]uint64{1, 2})
			}
			s.v3.ownedMap.testBeforeLiveSnapshot = nil
			s.syncWALFile = realSync
			if err != nil {
				t.Fatal(err)
			}
			if !synced {
				t.Fatal("mutation did not sync the speculative snapshot")
			}
			crashRecoveryHardeningStore(t, s)
			s.mu.Lock()
			s.closed = true
			s.mu.Unlock()
			r, err := openWALStoreV3ForTest(path)
			if err != nil {
				t.Fatal(err)
			}
			r.DisableAutoFlushForRecoveryTest()
			r.HoldExtentDrainUntilChunkLayer()
			t.Cleanup(func() { _ = r.Close() })
			if _, err := r.Recover(); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(readV3(t, r, 0), blk(0xD1)) {
				t.Fatal("mutation lost another chunk's covered WAL")
			}
			want := CoverageAll
			if operation == "clear" {
				want = CoverageNone
			}
			if got, _, err := r.Coverage(1); err != nil || got != want {
				t.Fatalf("target coverage %v, want %v: %v", got, want, err)
			}
		})
	}
}

func TestCoverageInitializationRequiresAnAlreadyDurableSnapshot(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(0, blk(0xD1)); err != nil {
		t.Fatal(err)
	}
	synced := false
	realSync := s.syncWALFile
	s.syncWALFile = func() error {
		err := realSync()
		synced = err == nil
		return err
	}
	mapStarted := false
	s.v3.ownedMap.testBeforeLiveSnapshot = func() {
		mapStarted = true
		if !synced {
			t.Fatal("initialization prepared map without durable WAL")
		}
	}
	seed := func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }
	if err := s.InitializeChunkCoverage(context.Background(), 1, seed, coverageNoPages); !errors.Is(err, ErrMapCoverageStale) || mapStarted {
		t.Fatalf("unsynced initialization: err=%v mapStarted=%v", err, mapStarted)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 1, seed, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	s.v3.ownedMap.testBeforeLiveSnapshot = nil
	s.syncWALFile = realSync
	if !mapStarted || !synced {
		t.Fatal("initialization did not use a synced snapshot")
	}
}

func TestCoverageCrashBetweenAppendAndSyncKeepsOnlyDurablePrefix(t *testing.T) {
	for _, acknowledged := range []bool{false, true} {
		t.Run(map[bool]string{false: "empty_prefix", true: "acknowledged_prefix"}[acknowledged], func(t *testing.T) {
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
			frontier := uint64(0)
			if acknowledged {
				if _, err := s.Write(0, blk(0xA1)); err != nil {
					t.Fatal(err)
				}
				if _, err := s.Sync(); err != nil {
					t.Fatal(err)
				}
				frontier = 1
			}
			before := s.v3.pub.current()
			if _, err := s.Write(1, blk(0xEE)); err != nil {
				t.Fatal(err)
			}
			if s.v3.pub.current() != before {
				t.Fatal("append published a bitmap before sync")
			}
			crashRecoveryHardeningStore(t, s)
			s.mu.Lock()
			s.closed = true
			s.mu.Unlock()
			damageRecord(t, path, frontier+1)
			r, err := openWALStoreV3ForTest(path)
			if err != nil {
				t.Fatal(err)
			}
			r.DisableAutoFlushForRecoveryTest()
			r.HoldExtentDrainUntilChunkLayer()
			t.Cleanup(func() { _ = r.Close() })
			if _, err := r.Recover(); err != nil {
				t.Fatal(err)
			}
			want := CoverageNone
			if acknowledged {
				want = CoverageSome
			}
			if got, position, err := r.Coverage(0); err != nil || got != want || position != frontier {
				t.Fatalf("pre-sync crash retained wrong authority: %v/%d, want %v/%d: %v", got, position, want, frontier, err)
			}
			if r.NextLSN() != frontier+1 {
				t.Fatalf("dropped append left next LSN %d", r.NextLSN())
			}
			if acknowledged && !bytes.Equal(readV3(t, r, 0), blk(0xA1)) {
				t.Fatal("lost acknowledged prefix bytes")
			}
		})
	}
}
