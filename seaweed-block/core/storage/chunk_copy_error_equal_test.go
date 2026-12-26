package storage

import (
	"bytes"
	"context"
	"errors"
	"sync/atomic"
	"testing"
)

func TestCopyErrorKeepsCapturedEqualMarks(t *testing.T) {
	for _, mode := range []string{"spill_cap", "context_end", "write_after_capture", "different_staged"} {
		t.Run(mode, func(t *testing.T) {
			s, l, f := unknownFilledVolume(t)
			l.cfg.UploadConcurrency = 1
			l.cfg.COWSpillFree = func() (int64, error) { return 2 * (cowSpillFreeReserve + 2*ctChunkBytes), nil }
			image := f.imageOf(t, f.stats().head)
			if mode == "different_staged" {
				if _, err := s.Write(2*ctChunkBlocks, makeBlock(ctBlockSize, 0xE9)); err != nil {
					t.Fatal(err)
				}
			}
			// Stage the image, then invalidate two staged copies before the barrier.
			// The other six equal results are captured without another COW read.
			l.testBeforeBarrierLockHook = func() {
				for _, idx := range []uint64{0, 1} {
					lba := uint32(idx * ctChunkBlocks)
					if _, err := s.Write(lba, blockOf(image, lba)); err != nil {
						t.Error(err)
					}
				}
			}
			ctx, cancel := context.WithCancel(ctTimeout(t))
			defer cancel()
			var triggered atomic.Bool
			l.testCOWRead = func(idx uint64, _ bool) {
				if triggered.Swap(true) {
					return
				}
				w := l.cowActive.Load()
				if mode == "write_after_capture" {
					if _, err := s.Write(2*ctChunkBlocks, makeBlock(ctBlockSize, 0xE9)); err != nil {
						t.Error(err)
					}
				}
				if mode == "spill_cap" {
					w.mu.Lock()
					w.memory, w.spillLimit = w.memoryLimit, 0
					w.mu.Unlock()
					other := uint32((1 - idx) * ctChunkBlocks)
					if _, err := s.Write(other, blockOf(image, other)); err != nil {
						t.Error(err)
					}
				} else {
					cancel()
					w.abort(context.Canceled)
				}
			}
			_, err := l.Cut(ctx)
			wantErr := error(context.Canceled)
			if mode == "spill_cap" {
				wantErr = errCutCOWCapacity
			}
			if !triggered.Load() || !errors.Is(err, wantErr) {
				t.Fatalf("copy did not abort as intended: %v", err)
			}
			l.stMu.Lock()
			marked := make(map[uint64]bool)
			for idx := range l.filledClean {
				if l.knownEqualToHeadLocked(idx) {
					marked[idx] = true
				}
			}
			l.stMu.Unlock()
			want := 6
			if mode == "write_after_capture" || mode == "different_staged" {
				want--
			}
			if len(marked) != want || ((mode == "write_after_capture" || mode == "different_staged") && marked[2]) {
				t.Fatalf("kept equal marks %v, want %d captured versions (no later write)", marked, want)
			}
			l.testBeforeBarrierLockHook, l.testCOWRead = nil, nil
			var compared, repeated atomic.Int64
			l.testAfterCompareHook = func(idx uint64) {
				compared.Add(1)
				if marked[idx] {
					repeated.Add(1)
				}
			}
			result, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			wantCompared := int64(2)
			if mode == "write_after_capture" || mode == "different_staged" {
				// different_staged: chunk 2's staged upload ended with the
				// failed attempt, so the retry compares and uploads it again.
				wantCompared++
			}
			wantCandidates := int(wantCompared)
			if result.Stats.CandidateChunks != wantCandidates || compared.Load() != wantCompared || repeated.Load() != 0 {
				t.Fatalf("retry candidates=%d compared=%d repeated=%d; want %d,%d,0", result.Stats.CandidateChunks, compared.Load(), repeated.Load(), wantCandidates, wantCompared)
			}
			if (mode == "write_after_capture" || mode == "different_staged") && !bytes.Equal(blockOf(f.imageOf(t, result.Head), 2*ctChunkBlocks), makeBlock(ctBlockSize, 0xE9)) {
				t.Fatal("retry lost the write made after capture")
			}
		})
	}
}

// A deadline inside pre-copy must keep the completed comparisons, not only
// the results of an entire staging round that reached the capture barrier.
func TestInterruptedStagingKeepsEqualWork(t *testing.T) {
	for _, mutate := range []bool{false, true} {
		name := "context_end"
		if mutate {
			name = "write_after_read"
		}
		t.Run(name, func(t *testing.T) {
			s, l, f := unknownFilledVolume(t)
			l.cfg.UploadConcurrency = 1
			l.cfg.COWSpillFree = func() (int64, error) { return 2 * (cowSpillFreeReserve + ctChunkBytes), nil }
			ctx, cancel := context.WithCancel(ctTimeout(t))
			defer cancel()
			var reads atomic.Int64
			var written uint64
			l.testAfterStageReadHook = func(idx uint64) {
				n := reads.Add(1)
				if n == 1 && mutate {
					written = idx
					if _, err := s.Write(uint32(idx*ctChunkBlocks), makeBlock(ctBlockSize, 0xEC)); err != nil {
						t.Error(err)
					}
				}
				if n == 3 {
					cancel()
				}
			}
			if _, err := l.Cut(ctx); !errors.Is(err, context.Canceled) {
				t.Fatalf("staging cancellation: %v", err)
			}
			l.stMu.Lock()
			kept := make(map[uint64]bool)
			for idx := range l.filledClean {
				if l.knownEqualToHeadLocked(idx) {
					kept[idx] = true
				}
			}
			l.stMu.Unlock()
			want := 3
			if mutate {
				want--
			}
			if len(kept) != want || (mutate && kept[written]) {
				t.Fatalf("staging kept %v, want %d valid captured proofs", kept, want)
			}
			if !mutate {
				written = 7 // not among the first three completed comparisons
				if kept[written] {
					t.Fatal("fixture wrote a retained chunk")
				}
				if _, err := s.Write(uint32(written*ctChunkBlocks), makeBlock(ctBlockSize, 0xEC)); err != nil {
					t.Fatal(err)
				}
			}
			var retryReads, repeated atomic.Int64
			l.testAfterStageReadHook = func(idx uint64) {
				retryReads.Add(1)
				if kept[idx] {
					repeated.Add(1)
				}
			}
			result, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			if result.Stats.CandidateChunks != 8-want || retryReads.Load() != int64(8-want) || repeated.Load() != 0 {
				t.Fatalf("retry candidates=%d reads=%d repeated=%d, want %d,%d,0", result.Stats.CandidateChunks, retryReads.Load(), repeated.Load(), 8-want, 8-want)
			}
			if !bytes.Equal(blockOf(f.imageOf(t, result.Head), uint32(written*ctChunkBlocks)), makeBlock(ctBlockSize, 0xEC)) {
				t.Fatal("retry lost the write after the staging read")
			}
		})
	}
}

func TestStagingEqualChunksStillCountAsCandidates(t *testing.T) {
	_, l, _ := unknownFilledVolume(t)
	l.cfg.UploadConcurrency = 1
	l.cfg.COWSpillFree = func() (int64, error) { return 2 * (cowSpillFreeReserve + ctChunkBytes), nil }
	var reads atomic.Int64
	l.testAfterStageReadHook = func(uint64) { reads.Add(1) }
	result, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	const total = ctNumBlocks / ctChunkBlocks
	if reads.Load() != total || result.Stats.StagedChunks != total {
		t.Fatalf("fixture reads=%d staged=%d, want %d", reads.Load(), result.Stats.StagedChunks, total)
	}
	if result.Stats.CandidateChunks != total {
		t.Fatalf("staging compared %d equal chunks, CandidateChunks=%d, want %d", total, result.Stats.CandidateChunks, total)
	}
}
