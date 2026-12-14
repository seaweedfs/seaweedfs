package storage

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"
)

func TestChunkCoverageInitializationCaptureBarrierExcludesPublicWrites(t *testing.T) {
	s, _ := newMappedCheckpointStoreV3(t)
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	err := s.InitializeChunkCoverage(context.Background(), 7,
		func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil },
		func(ChunkCoverageReader) error {
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
			defer cancel()
			if _, err := s.WriteContext(ctx, 1, make([]byte, 4096)); !errors.Is(err, ErrWALPressureTimeout) {
				t.Fatalf("public write crossed initialization capture barrier: %v", err)
			}
			return nil
		})
	if err != nil {
		t.Fatal(err)
	}
	if s.NextLSN() != 1 {
		t.Fatal("refused public write advanced the log")
	}
}

// This fault control deliberately drops the outer capture barrier for one append.
// Public writes are excluded by that barrier; the final position check is defense in depth.
func TestChunkCoverageInitializationRefusesAnAppendDuringPagePreparation(t *testing.T) {
	for _, marked := range []bool{false, true} {
		name := "first upgrade"
		if marked {
			name = "same epoch retry"
		}
		t.Run(name, func(t *testing.T) {
			s, path := newMappedCheckpointStoreV3(t)
			s.HoldExtentDrainUntilChunkLayer()
			if _, err := s.Recover(); err != nil {
				t.Fatal(err)
			}
			empty := func(uint64, uint64) (ChunkCoverageSeed, error) { return ChunkCoverageSeed{}, nil }
			if marked {
				if err := s.InitializeChunkCoverage(context.Background(), 7, empty, coverageNoPages); err != nil {
					t.Fatal(err)
				}
			}
			before := s.v3.pub.current()
			payload := bytes.Repeat([]byte{0xa7}, 4096)
			called := false
			err := s.InitializeChunkCoverage(context.Background(), 7, empty, func(ChunkCoverageReader) error {
				called = true
				s.captureMu.Unlock()
				defer s.captureMu.Lock()
				_, err := s.Write(1, payload)
				return err
			})
			if !called || !errors.Is(err, ErrMapCoverageStale) {
				t.Fatalf("append during page preparation: called=%v err=%v; want stale refusal", called, err)
			}
			if s.v3.pub.current() != before {
				t.Fatal("stale initialization published a descriptor")
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			if marked {
				if c, pos, err := s.Coverage(0); err != nil || c != CoverageSome || pos != 1 {
					t.Fatalf("append coverage was lost: %v/%d %v", c, pos, err)
				}
			}
			seed := func(chunk, _ uint64) (ChunkCoverageSeed, error) {
				if chunk == 0 {
					return ChunkCoverageSeed{Blocks: []uint64{1}}, nil
				}
				return ChunkCoverageSeed{}, nil
			}
			if err := s.InitializeChunkCoverage(context.Background(), 7, seed, coverageNoPages); err != nil {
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
			if c, pos, err := next.Coverage(0); err != nil || c != CoverageSome || pos != 1 {
				t.Fatalf("replayed coverage: %v/%d %v", c, pos, err)
			}
			if got, err := next.Read(1); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("replayed bytes differ: %v", err)
			}
		})
	}
}
