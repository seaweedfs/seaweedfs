package storage

import (
	"context"
	"errors"
	"testing"
)

// Above 256 GiB the seed of an empty store is the only checkpoint of a map in
// its first format. Any other one, and a seed that would hide something the
// store has, is refused and changes no header. (The size is set on a small
// open store: it is decided on before any write.)
func TestAboveTheFirstFormatsSizeOnlyTheSeedOfAnEmptyStoreIsACheckpoint(t *testing.T) {
	const size = 257 << 30
	refused := func(t *testing.T, s *WALStore, what string, want error, run func() error) {
		t.Helper()
		before := s.v3.pub.current()
		if err := run(); err == nil || (want != nil && !errors.Is(err, want)) {
			t.Fatalf("%s: %v; want a refusal (%v)", what, err, want)
		}
		if s.v3.pub.current() != before {
			t.Fatalf("%s was refused and changed a header", what)
		}
	}
	// empty is a store that differs from one that may be seeded in nothing.
	empty := func(t *testing.T) *WALStore {
		t.Helper()
		s, _ := newMappedCheckpointStoreV3(t)
		if err := s.SetLayoutIdentity("copy-1", true); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// seed asks first and then seeds: the question, which is asked before a
	// volume is claimed, and the seed give the same answer.
	seed := func(s *WALStore) func() error {
		return func() error {
			asked, done := s.CanSeedChunkFrontier(7), s.SeedChunkFrontier(7)
			if (asked == nil) != (done == nil) {
				t.Errorf("asked: %v; the seed: %v; want one answer", asked, done)
			}
			return done
		}
	}
	t.Run("a checkpoint that is not a seed", func(t *testing.T) {
		s, _ := newMappedCheckpointStoreV3(t)
		if err := s.SetLayoutIdentity("copy-1", false); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, 1, 2)
		s.sb.VolumeSize = size
		refused(t, s, "the flusher's checkpoint", ErrChunkCoverageUnavailable, func() error {
			_, err := s.publishCheckpointV3(2, false, s.v3.recoverGen.Load())
			return err
		})
	})
	t.Run("a seed of an empty store is one", func(t *testing.T) {
		s := empty(t)
		s.sb.VolumeSize = size
		if err := seed(s)(); err != nil || s.CheckpointLSN() != 7 {
			t.Fatalf("the seed: %v, checkpoint %d; want 7", err, s.CheckpointLSN())
		}
	})
	t.Run("a seed in the second format is one", func(t *testing.T) {
		s := empty(t)
		s.HoldExtentDrainUntilChunkLayer()
		if err := s.InitializeChunkCoverage(context.Background(), 1, func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }, coverageNoPages); err != nil {
			t.Fatal(err)
		}
		s.sb.VolumeSize = size
		if err := seed(s)(); err != nil || s.CheckpointLSN() != 7 {
			t.Fatalf("the seed: %v, checkpoint %d; want 7", err, s.CheckpointLSN())
		}
	})
	t.Run("a seed over a local write", func(t *testing.T) {
		s, _ := newMappedCheckpointStoreV3(t)
		writeSynced(t, s, 1, 1)
		s.sb.VolumeSize = size
		refused(t, s, "the seed", nil, seed(s))
	})
	t.Run("a seed of a map with a known chunk", func(t *testing.T) {
		for name, entry := range map[string]chunkLSNEntryV3{"known": {}, "with a position": {LSN: 1, Unknown: true}} {
			s := empty(t)
			s.v3.mapEntries.set(3, entry)
			s.sb.VolumeSize = size
			refused(t, s, "the seed over a chunk that is "+name, ErrChunkCoverageUnavailable, seed(s))
		}
	})
	t.Run("a seed of a map that changed after the question", func(t *testing.T) {
		s := empty(t)
		s.sb.VolumeSize = size
		if err := s.CanSeedChunkFrontier(7); err != nil {
			t.Fatalf("setup: the question: %v", err)
		}
		s.v3.mapEntries.set(3, chunkLSNEntryV3{LSN: 1, Unknown: true})
		refused(t, s, "the seed's checkpoint", ErrChunkCoverageUnavailable, func() error {
			_, err := s.publishCheckpointV3(7, true, s.v3.recoverGen.Load())
			return err
		})
	})
	t.Run("a seed of a copy that is not fresh", func(t *testing.T) {
		s := empty(t)
		if err := s.SetLayoutIdentity("copy-1", false); err != nil {
			t.Fatal(err)
		}
		s.sb.VolumeSize = size
		refused(t, s, "the seed", ErrChunkCoverageUnavailable, seed(s))
	})
	t.Run("a seed of a copy without an identity", func(t *testing.T) {
		s, _ := newMappedCheckpointStoreV3(t)
		s.sb.VolumeSize = size
		refused(t, s, "the seed", ErrChunkCoverageUnavailable, seed(s))
	})
	t.Run("a seed of a marked copy", func(t *testing.T) {
		s := empty(t)
		s.v3.pub.descMu.Lock()
		s.v3.pub.cur.ChunkStateFormat, s.v3.pub.cur.LocalWorkEpoch = 1, 1
		s.v3.pub.showLocked()
		s.v3.pub.descMu.Unlock()
		s.sb.VolumeSize = size
		refused(t, s, "the seed", ErrChunkCoverageUnavailable, seed(s))
	})
	t.Run("a seed of a copy opened again with old work below its checkpoint", func(t *testing.T) {
		s, path := newMappedCheckpointStoreV3(t)
		if err := s.SetLayoutIdentity("copy-1", false); err != nil {
			t.Fatal(err)
		}
		writeSynced(t, s, 1, 2)
		if err := s.flusher.flushOnce(); err != nil {
			t.Fatal(err)
		}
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
		if err := r.CanSeedChunkFrontier(7); err != nil || r.CheckpointLSN() != 2 {
			t.Fatalf("setup: checkpoint %d, %v; want 2 and no other reason against the seed", r.CheckpointLSN(), err)
		}
		// The first map format says "unknown" of such a chunk too: its position
		// is what shows the old work.
		if e := r.v3.mapEntries.at(0); !e.Unknown || e.LSN != 2 {
			t.Fatalf("setup: the chunk that was written: %+v; want unknown at 2", e)
		}
		r.sb.VolumeSize = size
		refused(t, r, "the seed", ErrChunkCoverageUnavailable, seed(r))
		// Even if its identity said that it is fresh.
		r.v3.pub.descMu.Lock()
		r.v3.pub.cur.LayoutFresh = true
		r.v3.pub.showLocked()
		r.v3.pub.descMu.Unlock()
		refused(t, r, "the seed of a copy that says it is fresh", ErrChunkCoverageUnavailable, seed(r))
	})
	t.Run("a seed with a layer attached", func(t *testing.T) {
		s, _ := newMappedCheckpointStoreV3(t)
		cfg := ctConfig(1)
		cfg.Bitmap = nil
		cfg.BarrierBound = 1
		mustAttach(t, s, newFakeChunkRemote(), cfg)
		s.sb.VolumeSize = size
		refused(t, s, "the seed", nil, seed(s))
	})
	t.Run("a seed during the install of a base", func(t *testing.T) {
		s, _ := newMappedCheckpointStoreV3(t)
		if _, err := s.BeginBaseInstall(7, [16]byte{1}); err != nil {
			t.Fatal(err)
		}
		s.sb.VolumeSize = size
		refused(t, s, "the seed", nil, seed(s))
	})
}
