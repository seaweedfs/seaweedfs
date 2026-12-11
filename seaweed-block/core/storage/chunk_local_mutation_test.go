package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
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
	before := s.v3.pub.current()
	if _, err := s.v3.pub.publishMapV3(&s.mu, nil, held, func(*descriptorV3) error { return nil }); !errors.Is(err, ErrMapCoverageStale) {
		t.Fatalf("pre-clear candidate was not refused: %v", err)
	}
	if s.v3.pub.current() != before {
		t.Fatal("pre-clear candidate changed durable authority")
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

func TestCrashAfterAbsentPageBeforeClearKeepsBytesAndLaterWrite(t *testing.T) {
	for _, dropBeforeClear := range []bool{false, true} {
		name := "bytes-retained"
		if dropBeforeClear {
			name = "drop-before-clear-control"
		}
		t.Run(name, func(t *testing.T) {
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
			s.drainHeld.Store(false)
			var image []byte
			for lba := uint32(0); lba < 4; lba++ {
				block := blk(byte(lba + 1))
				image = append(image, block...)
				if err := s.writeExtentUnlocked(lba, block); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.MarkChunkLocal(0); err != nil {
				t.Fatal(err)
			}
			pos := uint64(0)
			rec := newTestRuntime(t, 16, &pos)
			hash := sha256.Sum256(image)
			if _, err := rec.Apply(0, chunkkernel.Fill, chunkkernel.Arg{Value: "-"}, &hash); err != nil {
				t.Fatal(err)
			}
			if effect, err := rec.Apply(0, chunkkernel.Evict, chunkkernel.Arg{Value: "-"}, nil); err != nil || effect != chunkkernel.PageBeforeBytes {
				t.Fatalf("absent page: %s %v", effect, err)
			}
			if err := completeChunkRecord(s, rec.dir, 7, 16); err != nil {
				t.Fatal(err)
			}
			if dropBeforeClear {
				// Deliberately violate the caller order: the bitmap still says
				// local, but remove the bytes before Clear has succeeded.
				for lba := uint32(0); lba < 4; lba++ {
					if err := s.writeExtentUnlocked(lba, blk(0)); err != nil {
						t.Fatal(err)
					}
				}
				if err := s.fd.Sync(); err != nil {
					t.Fatal(err)
				}
			}
			// Crash exactly after the absent page, before calling Clear. No
			// clean Close or final map publication repairs this window.
			crashRecoveryHardeningStore(t, s)
			s.mu.Lock()
			s.closed = true
			s.mu.Unlock()
			r, err := openWALStoreV3ForTest(path)
			if err != nil {
				t.Fatal(err)
			}
			r.DisableAutoFlushForRecoveryTest()
			t.Cleanup(func() { r.Close() })
			if _, err := r.Recover(); err != nil {
				t.Fatal(err)
			}
			loaded, err := loadChunkRecord(rec.dir, 16, true, 7, 0)
			if err != nil || !loaded.Complete || loaded.Pages[0] == nil {
				t.Fatalf("record reopen: complete=%v err=%v", loaded.Complete, err)
			}
			if kind, err := chunkRecordKind(loaded.Pages[0].Entries[0].State); err != nil || kind != chunkkernel.Absent {
				t.Fatalf("reopened page is not absent: %s %v", kind, err)
			}
			var reopened []byte
			for lba := uint32(0); lba < 4; lba++ {
				reopened = append(reopened, readV3(t, r, lba)...)
			}
			if dropBeforeClear {
				if bytes.Equal(reopened, image) {
					t.Fatal("bad drop-order control did not expose the missing bytes")
				}
				return
			}
			if !bytes.Equal(reopened, image) {
				t.Fatal("crash in the absent-page/clear window lost reference bytes")
			}
			kinds := make([]chunkkernel.Kind, 16)
			hashes := make([][32]byte, 16)
			for i, entry := range loaded.Pages[0].Entries {
				kinds[i], err = chunkRecordKind(entry.State)
				if err != nil {
					t.Fatal(err)
				}
				hashes[i] = entry.Hash
			}
			runtime, err := newChunkRecordRuntime(rec.dir, 16, 7, r.v3.wack.Load, kinds, hashes, []uint64{0}, 0, nil)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := r.Write(0, blk(0xe3)); err != nil {
				t.Fatal(err)
			}
			if _, err := r.Sync(); err != nil {
				t.Fatal(err)
			}
			coverage, _, err := r.Coverage(0)
			if err != nil || coverage != CoverageAll {
				t.Fatalf("write coverage: %v %v", coverage, err)
			}
			if _, err := runtime.Apply(0, chunkkernel.Write, chunkkernel.Arg{Value: "all"}, nil); err != nil || runtime.Kind(0) != chunkkernel.Unknown {
				t.Fatalf("later write did not yield U: %s %v", runtime.Kind(0), err)
			}
			if !bytes.Equal(readV3(t, r, 0), blk(0xe3)) {
				t.Fatal("later acknowledged write lost its exact bytes")
			}
		})
	}
}

func TestMarkChunksLocalPublishesOncePerRestoreBatch(t *testing.T) {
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
	api, ok := any(s).(interface{ MarkChunksLocal([]uint64) error })
	if !ok {
		t.Fatal("store has no batched durable MarkChunksLocal boundary")
	}
	s.drainHeld.Store(false)
	const restored, batch = 15, 4
	before := s.v3.pub.current().MapGeneration
	for start := uint64(0); start < restored; start += batch {
		var chunks []uint64
		for chunk := start; chunk < min(start+batch, restored); chunk++ {
			chunks = append(chunks, chunk)
			for block := uint64(0); block < 4; block++ {
				if err := s.writeExtentUnlocked(uint32(chunk*4+block), blk(byte(chunk+1))); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := api.MarkChunksLocal(chunks); err != nil {
			t.Fatal(err)
		}
	}
	if publications := s.v3.pub.current().MapGeneration - before; publications != (restored+batch-1)/batch {
		t.Fatalf("%d restored chunks in batches of %d made %d publications", restored, batch, publications)
	}
	beforeEmpty := s.v3.pub.current()
	if err := api.MarkChunksLocal(nil); err != nil || s.v3.pub.current() != beforeEmpty {
		t.Fatalf("empty batch published or refused: %v", err)
	}
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	for chunk := uint64(0); chunk < restored; chunk++ {
		if got, _, err := s.Coverage(chunk); err != nil || got != CoverageAll {
			t.Fatalf("restored chunk %d: coverage=%v err=%v", chunk, got, err)
		}
		if !bytes.Equal(readV3(t, s, uint32(chunk*4)), blk(byte(chunk+1))) {
			t.Fatalf("restored bytes lost in chunk %d", chunk)
		}
	}
	beforeInvalid := s.v3.pub.current()
	var bounds *ChunkCoverageRangeError
	if err := api.MarkChunksLocal([]uint64{15, 16}); !errors.As(err, &bounds) {
		t.Fatalf("invalid batch: %v", err)
	}
	if got, _, err := s.Coverage(15); err != nil || got != CoverageNone || s.v3.pub.current() != beforeInvalid {
		t.Fatalf("invalid batch partly applied: coverage=%v err=%v", got, err)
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
