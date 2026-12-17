package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"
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

func TestChunkCoverageMarkedEpochNeverReseedsPresence(t *testing.T) {
	for _, want := range []uint64{6, 7, 8} {
		t.Run(fmt.Sprint(want), func(t *testing.T) {
			s, _ := newMappedCheckpointStoreV3(t)
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Write(1, make([]byte, 4096)); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			before := s.v3.pub.current()
			seeds, pages := 0, 0
			err := s.InitializeChunkCoverage(context.Background(), want, func(uint64, uint64) (ChunkCoverageSeed, error) { seeds++; return ChunkCoverageSeed{All: true}, nil }, func(view ChunkCoverageReader) error {
				pages++
				if c, p, err := view.Coverage(0); err != nil || c != CoverageSome || p != 1 {
					t.Fatalf("bitmap view %d/%d %v", c, p, err)
				}
				return nil
			})
			if seeds != 0 {
				t.Fatalf("read presence after marker: %d", seeds)
			}
			if want == 7 {
				if err != nil || pages != 1 {
					t.Fatalf("same epoch did not rebuild from bitmap: %v pages=%d", err, pages)
				}
			} else {
				var mismatch *ChunkCoverageEpochMismatchError
				if !errors.As(err, &mismatch) || mismatch.StoredEpoch != 7 || mismatch.RequestedEpoch != want || pages != 0 || before != s.v3.pub.current() {
					t.Fatalf("epoch mismatch not typed/unchanged: %v pages=%d", err, pages)
				}
			}
			if c, p, err := s.Coverage(0); err != nil || c != CoverageSome || p != 1 {
				t.Fatalf("marked bits changed: %d/%d %v", c, p, err)
			}
		})
	}
}

func TestChunkCoverageMarkerWithoutBitmapCannotReadPresence(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.FenceChunkStateUpgrade(7); err != nil {
		t.Fatal(err)
	}
	before := s.v3.pub.current()
	seeds, pages := 0, 0
	err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { seeds++; return ChunkCoverageSeed{All: true}, nil }, func(ChunkCoverageReader) error { pages++; return nil })
	if !errors.Is(err, ErrChunkCoverageUnavailable) || seeds != 0 || pages != 0 || before != s.v3.pub.current() {
		t.Fatalf("marked legacy map read presence: err=%v seed=%d pages=%d", err, seeds, pages)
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

func TestChunkCoverageLegacyFenceCannotRelabelAnInitializedEpoch(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		return ChunkCoverageSeed{Blocks: []uint64{1}}, nil
	}, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	before := s.v3.pub.current()
	for _, epoch := range []uint64{8, 6} {
		var mismatch *ChunkCoverageEpochMismatchError
		if err := s.FenceChunkStateUpgrade(epoch); !errors.As(err, &mismatch) || mismatch.StoredEpoch != 7 || mismatch.RequestedEpoch != epoch {
			t.Fatalf("legacy fence relabeled coverage epoch %d: %v", epoch, err)
		}
		if s.v3.pub.current() != before {
			t.Fatal("refused legacy fence changed descriptor")
		}
	}
	if err := s.FenceChunkStateUpgrade(7); err != nil {
		t.Fatalf("same epoch confirmation refused: %v", err)
	}
}

func TestChunkCoverageBaselineCannotOutliveItsRetainedWAL(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		t.Run(fmt.Sprint(damaged), func(t *testing.T) {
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
			if _, err := s.Write(0, blk(0x61)); err != nil {
				t.Fatal(err)
			}
			off, _, _, _, ok := s.dm.get(0)
			if !ok {
				t.Fatal("write missing from WAL")
			}
			prepared, err := s.prepareOwnedMapCheckpointV3(0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.v3.pub.publishMapV3(&s.mu, nil, prepared, nil); err != nil {
				t.Fatal(err)
			}
			if s.v3.pub.current().W != 0 || s.v3.pub.mapCurrent.entries.at(int(0)).LSN != 1 {
				t.Fatal("control did not persist a bitmap ahead of W")
			}
			if damaged {
				if _, err := s.fd.WriteAt([]byte{0x62}, int64(s.sb.WALOffset+off+walEntryPrefixSizeV3)); err != nil {
					t.Fatal(err)
				}
			}
			_, err = s.Recover()
			if damaged {
				if !isWALCorrupt(err) {
					t.Fatalf("coverage baseline survived discarded WAL: %v", err)
				}
				if _, _, err := s.Coverage(0); !errors.Is(err, ErrChunkCoverageUnavailable) {
					t.Fatalf("failed recovery exposed bitmap: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			got, pos, err := s.Coverage(0)
			if err != nil || got != CoverageSome || pos != 1 {
				t.Fatalf("intact retained WAL lost coverage: %v/%d %v", got, pos, err)
			}
			data, readErr := s.Read(0)
			if readErr != nil || string(data) != string(blk(0x61)) {
				t.Fatalf("intact retained bytes differ: %v", readErr)
			}
		})
	}
}

func TestChunkCoverageAdmissionPrecedesSeed(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	// Inject the oversized shape at the admission boundary, avoiding an actual
	// multi-gigabyte legacy fixture just to prove callbacks have not begun.
	before := s.v3.pub.cur
	cb := s.v3.ownedMap.chunkBlocks
	s.v3.pub.cur.VolumeSize = 34_000_000 * 64 * 4096
	s.v3.ownedMap.chunkBlocks = 64
	defer func() { s.v3.pub.cur = before; s.v3.ownedMap.chunkBlocks = cb }()
	calls := 0
	err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) {
		calls++
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages)
	if !errors.Is(err, ErrMapInvalid) || calls != 0 {
		t.Fatalf("oversized initialization began seed: calls=%d err=%v", calls, err)
	}
}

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

func TestChunkCoverageFailedPublicationResumesAfterRecovery(t *testing.T) {
	for _, point := range []string{"write1", "write2", "sync1", "sync2", "read1", "read2"} {
		t.Run(point, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			seed := func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{Blocks: []uint64{1}}, nil }
			writes, syncs, reads := 0, 0, 0
			originalSync, originalRead := s.v3.pub.io.fsync, s.v3.pub.io.readSlot
			injected := errors.New("lost " + point)
			s.v3.testBeforeSlotWrite = func() error {
				writes++
				if point == fmt.Sprint("write", writes) {
					return injected
				}
				return nil
			}
			s.v3.pub.io.fsync = func() error {
				syncs++
				if point == fmt.Sprint("sync", syncs) {
					return injected
				}
				return originalSync()
			}
			s.v3.pub.io.readSlot = func(off int64, b []byte) error {
				reads++
				if point == fmt.Sprint("read", reads) {
					return injected
				}
				return originalRead(off, b)
			}
			if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err == nil {
				t.Fatal("uncertain initialization completed")
			}
			s.v3.testBeforeSlotWrite = nil
			s.v3.pub.io.fsync, s.v3.pub.io.readSlot = originalSync, originalRead
			if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err == nil {
				t.Fatal("latched initialization completed before reopen")
			}
			_ = s.Close()
			next, err := openWALStoreV3MapInternalForTest(path, true)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { next.Close() })
			next.HoldExtentDrainUntilChunkLayer()
			next.DisableAutoFlushForRecoveryTest()
			if _, err := next.Recover(); err != nil {
				t.Fatal(err)
			}
			if err := next.InitializeChunkCoverage(context.Background(), 7, seed, func(view ChunkCoverageReader) error {
				if c, p, err := view.Coverage(0); err != nil || c != CoverageSome || p != 0 {
					return fmt.Errorf("prepared view %d/%d: %v", c, p, err)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if c, p, err := next.Coverage(0); err != nil || c != CoverageSome || p != 0 {
				t.Fatalf("reopened view %d/%d: %v", c, p, err)
			}
			current := next.v3.pub.current()
			next.v3.pub.descMu.Lock()
			other := next.v3.pub.other
			next.v3.pub.descMu.Unlock()
			if current.MapFormatID != mapFormatIDCoverage || other.MapFormatID != mapFormatIDCoverage || current.LocalWorkEpoch != 7 || other.LocalWorkEpoch != 7 {
				t.Fatal("returned before both bitmap slots were published")
			}
		})
	}
}

func TestChunkCoverageInitializationRefusesActiveBaseBeforeWriting(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	_ = beginV3(t, s, 0, idA)
	before := s.v3.pub.current()
	seedCalls, pageCalls := 0, 0
	err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { seedCalls++; return ChunkCoverageSeed{}, nil }, func(ChunkCoverageReader) error { pageCalls++; return nil })
	if err == nil || seedCalls != 0 || pageCalls != 0 || s.v3.pub.current() != before {
		t.Fatalf("active BASE refusal wrote state: err=%v seed=%d pages=%d changed=%v", err, seedCalls, pageCalls, s.v3.pub.current() != before)
	}
}

// newNeverEnrolledMappedStoreV3 is a mapped store as a binary from before
// the intent cell left it: no cell bit in either slot and an empty cell page,
// reopened (with its owned map) and ready to recover.
func newNeverEnrolledMappedStoreV3(t *testing.T) (*WALStore, string) {
	t.Helper()
	path := t.TempDir() + "/mapped"
	s, err := createMappedWALStoreV3ForTest(path, 64, 4096, v3TestWAL, WModeStrict, 4)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	clearCellBit(t, path, slotAOffsetV3, slotBOffsetV3)
	if err := eraseIntentCellForTest(path); err != nil {
		t.Fatal(err)
	}
	r, err := openWALStoreV3MapInternalForTest(path, true)
	if err != nil {
		t.Fatalf("reopen the never-enrolled store: %v", err)
	}
	r.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { r.Close() })
	return r, path
}

// The legacy allocator sees only the unmarked slot's root. Its next candidate
// may reuse pages named solely by the marked slot before it publishes a slot.
// It runs on a NEVER-enrolled store: such a store opens with the behaviour it
// had before the intent cell (and stays openable by an older binary), so
// this case is reachable there. An enrolled store's slots are refused by an
// older reader (TestShippedV114ReaderRefusesBothEnrolledSlots).
func TestChunkCoverageHalfFenceReusedMapOpensTheIntactLegacySlot(t *testing.T) {
	s, path := newNeverEnrolledMappedStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 4096)
	payload[0] = 0xa7
	if _, err := s.Write(1, payload); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	writes := 0
	s.v3.testBeforeSlotWrite = func() error {
		writes++
		if writes == 2 {
			return errors.New("half fence")
		}
		return nil
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(chunk, _ uint64) (ChunkCoverageSeed, error) {
		if chunk == 0 {
			return ChunkCoverageSeed{Blocks: []uint64{1}}, nil
		}
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err == nil {
		t.Fatal("half fence completed")
	}
	marked := s.v3.pub.current()
	legacy := s.v3.pub.other
	if marked.MapFormatID != mapFormatIDCoverage || legacy.ChunkStateFormat != 0 {
		t.Fatal("control did not leave one marked and one legacy slot")
	}
	s.v3.testBeforeSlotWrite = nil
	_ = s.Close()
	// Use the unchanged format-1 allocator with exactly the slot/root the old
	// decoder can see. Stop after preparing pages, before publishing its slot.
	oldMap, prior, err := openChunkLSNMapV3(path+".chunkmap", legacy, 4)
	if err != nil {
		t.Fatal(err)
	}
	entries := prior.entries.all()
	entries[0].Unknown = !entries[0].Unknown
	_, err = oldMap.Prepare(prior.generation+1, prior.covered, entries, prior)
	if err != nil {
		oldMap.Close()
		t.Fatal(err)
	}
	// Verify the modeled old allocation really destroyed the marked dependency,
	// and that the unmarked slot's dependency is still independently readable.
	if _, _, err := readChunkLSNMapV3(oldMap.fd, marked, 4); err == nil {
		oldMap.Close()
		t.Fatal("control did not reuse the marked map")
	}
	if _, _, err := readChunkLSNMapV3(oldMap.fd, legacy, 4); err != nil {
		oldMap.Close()
		t.Fatalf("legacy dependency damaged: %v", err)
	}
	if err := oldMap.Close(); err != nil {
		t.Fatal(err)
	}
	var events []RecoveryEvent
	next, err := openWALStoreV3WithOptions(path, true, WALStoreOptions{RecoveryEvent: func(event RecoveryEvent) { events = append(events, event) }})
	if err != nil {
		t.Fatalf("intact legacy slot could not reopen after half-fence page reuse: %v", err)
	}
	defer next.Close()
	if len(events) != 1 || events[0].Kind != RecoveryHalfFenceFallback || events[0].DiscardedSlotGeneration != marked.SlotGen || events[0].SelectedSlotGeneration != legacy.SlotGen || next.ChunkMapStatsV3().HalfFenceFallbacks != 1 {
		t.Fatalf("missing typed fallback receipt: events=%+v stats=%+v", events, next.ChunkMapStatsV3())
	}
	next.DisableAutoFlushForRecoveryTest()
	next.HoldExtentDrainUntilChunkLayer()
	if next.v3.pub.current().ChunkStateFormat != 0 {
		t.Fatal("reused marked map was trusted")
	}
	if _, err := next.Recover(); err != nil {
		t.Fatal(err)
	}
	got, err := next.Read(1)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(payload) {
		t.Fatal("legacy fallback lost acknowledged bytes")
	}
	if err := next.InitializeChunkCoverage(context.Background(), 7, func(chunk, _ uint64) (ChunkCoverageSeed, error) {
		if chunk == 0 {
			return ChunkCoverageSeed{Blocks: []uint64{1}}, nil
		}
		return ChunkCoverageSeed{}, nil
	}, coverageNoPages); err != nil {
		t.Fatalf("upgrade after fallback did not converge: %v", err)
	}
	if err := next.Close(); err != nil {
		t.Fatal(err)
	}
	again, err := openWALStoreV3WithOptions(path, true, WALStoreOptions{RecoveryEvent: func(event RecoveryEvent) { events = append(events, event) }})
	if err != nil {
		t.Fatal(err)
	}
	defer again.Close()
	again.DisableAutoFlushForRecoveryTest()
	again.HoldExtentDrainUntilChunkLayer()
	if len(events) != 1 || again.ChunkMapStatsV3().HalfFenceFallbacks != 0 {
		t.Fatal("normal reopen reported another fallback")
	}
	if _, err := again.Recover(); err != nil {
		t.Fatal(err)
	}
	if got, err := again.Read(1); err != nil || string(got) != string(payload) {
		t.Fatalf("completed upgrade lost acknowledged bytes: %v", err)
	}
}

func TestChunkCoveragePreparedReaderRemainsImmutableAfterWrites(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	var prepared ChunkCoverageReader
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, func(view ChunkCoverageReader) error { prepared = view; return nil }); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Write(1, make([]byte, 4096)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if c, p, err := s.Coverage(0); err != nil || c != CoverageSome || p != 1 {
		t.Fatalf("live %d/%d: %v", c, p, err)
	}
	if c, p, err := prepared.Coverage(0); err != nil || c != CoverageNone || p != 0 {
		t.Fatalf("retained prepared view changed: %d/%d: %v", c, p, err)
	}
}

func TestChunkCoverageRejectsRehashedImpossibleBitmapGeometry(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	d := s.v3.pub.current()
	const impossibleChunkBlocks = uint64(1) << 63
	// Stop the red before exercising the allocator: the old admission accepts
	// petabytes of references here. This assertion is the safe negative control.
	if shape, err := mapShapeForV3(d, impossibleChunkBlocks); err == nil {
		t.Fatalf("impossible allocation admitted: %+v", shape)
	}
	root := make([]byte, 4096)
	if _, err := s.v3.ownedMap.fd.ReadAt(root, int64(d.MapRootLocator)); err != nil {
		t.Fatal(err)
	}
	binary.LittleEndian.PutUint64(root[56:], impossibleChunkBlocks)
	hash := mapDigestV3(mapRootDomainV3, root[:4064])
	copy(root[4064:], hash[:])
	d.MapRootHash = hash
	if _, err := s.v3.ownedMap.fd.WriteAt(root, int64(d.MapRootLocator)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readChunkLSNMapV3(s.v3.ownedMap.fd, d, impossibleChunkBlocks); !errors.Is(err, ErrMapInvalid) {
		t.Fatalf("rehashed impossible root answered %v", err)
	}
}

func TestChunkCoverageBothMarkedDamagedMapNeverFallsBack(t *testing.T) {
	s, path := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
		t.Fatal(err)
	}
	prepared, err := s.prepareOwnedMapCheckpointV3(s.v3.pub.current().MapCoveredCheckpoint)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.v3.pub.publishMapV3(nil, nil, prepared, nil); err != nil {
		t.Fatal(err)
	}
	marked, other := s.v3.pub.current(), s.v3.pub.other
	if !chunkStateChunk(marked.ChunkStateFormat) || !chunkStateChunk(other.ChunkStateFormat) || marked.MapRootLocator == other.MapRootLocator {
		t.Fatal("control did not create two independent marked roots")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path+".chunkmap", os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("BAD!"), int64(marked.MapRootLocator)); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		t.Fatal(err)
	}
	if _, _, err := readChunkLSNMapV3(f, other, 4); err != nil {
		f.Close()
		t.Fatalf("older marked root not intact: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	events := 0
	next, err := openWALStoreV3WithOptions(path, true, WALStoreOptions{RecoveryEvent: func(RecoveryEvent) { events++ }})
	if next != nil {
		next.Close()
	}
	if !errors.Is(err, ErrMapInvalid) || events != 0 {
		t.Fatalf("marked dependency loss was hidden: err=%v events=%d", err, events)
	}
}

func TestChunkCoverageFallbackRequiresIntegrityOnlyErrorTree(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	legacy := s.v3.pub.current()
	marked := legacy
	marked.SlotGen++
	marked.ChunkStateFormat = 1
	marked.LocalWorkEpoch = 7
	marked.MapFormatID = mapFormatIDCoverage
	cases := []struct {
		name  string
		cause error
		want  bool
	}{
		{"nil", nil, false}, {"invalid", ErrMapInvalid, true}, {"eof", io.EOF, true}, {"short", io.ErrUnexpectedEOF, true},
		{"wrapped-eof", fmt.Errorf("read: %w", io.EOF), true}, {"joined-integrity", errors.Join(io.EOF, ErrMapInvalid), true},
		{"eio", syscall.EIO, false}, {"permission", os.ErrPermission, false},
		{"joined-eof-eio", errors.Join(io.EOF, syscall.EIO), false},
		{"nested-operational", fmt.Errorf("map: %w", errors.Join(ErrMapInvalid, fmt.Errorf("close: %w", syscall.EIO))), false},
		{"multiple-wrap-operational", fmt.Errorf("read %w; close %w", io.ErrUnexpectedEOF, os.ErrPermission), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := coverageHalfFenceFallbackEligible(marked, &legacy, tc.cause); got != tc.want {
				t.Fatalf("eligibility=%v want=%v cause=%v", got, tc.want, tc.cause)
			}
		})
	}
}

func TestChunkCoverageFallbackAuthorityGuards(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	legacy := s.v3.pub.current()
	marked := legacy
	marked.SlotGen++
	marked.ChunkStateFormat = 1
	marked.LocalWorkEpoch = 7
	marked.MapFormatID = mapFormatIDCoverage
	cases := []struct {
		name   string
		change func(*descriptorV3, **descriptorV3)
		want   bool
	}{
		{"intact-unmarked-half", func(*descriptorV3, **descriptorV3) {}, true},
		{"selected-unmarked", func(d *descriptorV3, _ **descriptorV3) { d.ChunkStateFormat = 0 }, false},
		{"selected-format1", func(d *descriptorV3, _ **descriptorV3) { d.MapFormatID = mapFormatIDV1 }, false},
		{"missing-other", func(_ *descriptorV3, o **descriptorV3) { *o = nil }, false},
		{"other-marked", func(_ *descriptorV3, o **descriptorV3) { (*o).ChunkStateFormat = 1 }, false},
		{"other-format2", func(_ *descriptorV3, o **descriptorV3) { (*o).MapFormatID = mapFormatIDCoverage }, false},
		{"other-migration", func(_ *descriptorV3, o **descriptorV3) { (*o).MigrationPhase = MigrationPhase(1) }, false},
		{"same-generation", func(d *descriptorV3, o **descriptorV3) { (*o).SlotGen = d.SlotGen }, false},
		{"newer-other", func(d *descriptorV3, o **descriptorV3) { (*o).SlotGen = d.SlotGen + 1 }, false},
		{"identity", func(_ *descriptorV3, o **descriptorV3) { (*o).UUID[0] ^= 1 }, false},
		{"volume-size", func(_ *descriptorV3, o **descriptorV3) { (*o).VolumeSize += 4096 }, false},
		{"extent-size", func(_ *descriptorV3, o **descriptorV3) { (*o).ExtentSize += 4096 }, false},
		{"block-size", func(_ *descriptorV3, o **descriptorV3) { (*o).BlockSize *= 2 }, false},
		{"wal-offset", func(_ *descriptorV3, o **descriptorV3) { (*o).WALOffset += 4096 }, false},
		{"wal-size", func(_ *descriptorV3, o **descriptorV3) { (*o).WALSize += 4096 }, false},
		{"nonce", func(_ *descriptorV3, o **descriptorV3) { (*o).Nonce[0] ^= 1 }, false},
		{"map-lineage", func(_ *descriptorV3, o **descriptorV3) { (*o).MapLineage[0] ^= 1 }, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d, o := marked, legacy
			other := &o
			tc.change(&d, &other)
			if got := coverageHalfFenceFallbackEligible(d, other, ErrMapInvalid); got != tc.want {
				t.Fatalf("eligibility=%v want=%v", got, tc.want)
			}
		})
	}
}

func TestChunkCoverageFallbackRefusesUnavailableOtherDependencies(t *testing.T) {
	for _, point := range []string{"invalid-other-slot", "missing-map", "directory-map", "damaged-other-root", "truncated-other-root"} {
		t.Run(point, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			writes := 0
			s.v3.testBeforeSlotWrite = func() error {
				writes++
				if writes == 2 {
					return errors.New("half fence")
				}
				return nil
			}
			if err := s.InitializeChunkCoverage(context.Background(), 7, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{Blocks: []uint64{1}}, nil }, coverageNoPages); err == nil {
				t.Fatal("half fence completed")
			}
			marked, legacy, slot := s.v3.pub.current(), s.v3.pub.other, s.v3.pub.curSlot
			s.v3.testBeforeSlotWrite = nil
			_ = s.Close()
			mapPath := path + ".chunkmap"
			f, err := os.OpenFile(mapPath, os.O_RDWR, 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := f.WriteAt([]byte("BAD!"), int64(marked.MapRootLocator)); err != nil {
				f.Close()
				t.Fatal(err)
			}
			if point == "damaged-other-root" {
				if _, err := f.WriteAt([]byte("BAD!"), int64(legacy.MapRootLocator)); err != nil {
					f.Close()
					t.Fatal(err)
				}
			}
			if point == "truncated-other-root" {
				if err := f.Truncate(int64(legacy.MapRootLocator + 32)); err != nil {
					f.Close()
					t.Fatal(err)
				}
			}
			if err := f.Sync(); err != nil {
				f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			switch point {
			case "invalid-other-slot":
				f, err := os.OpenFile(path, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				offset := int64(slotAOffsetV3)
				if slot == slotA {
					offset = slotBOffsetV3
				}
				if _, err := f.WriteAt([]byte("BAD!"), offset); err != nil {
					f.Close()
					t.Fatal(err)
				}
				if err := f.Sync(); err != nil {
					f.Close()
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			case "missing-map", "directory-map":
				if err := os.Remove(mapPath); err != nil {
					t.Fatal(err)
				}
				if point == "directory-map" {
					if err := os.Mkdir(mapPath, 0700); err != nil {
						t.Fatal(err)
					}
				}
			}
			events := 0
			next, err := openWALStoreV3WithOptions(path, true, WALStoreOptions{RecoveryEvent: func(RecoveryEvent) { events++ }})
			if next != nil {
				next.Close()
			}
			if err == nil || next != nil || events != 0 {
				t.Fatalf("unavailable dependency authorized fallback: err=%v store=%v events=%d", err, next != nil, events)
			}
		})
	}
}
