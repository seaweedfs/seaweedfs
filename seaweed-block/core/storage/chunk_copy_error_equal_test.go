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
				marked[idx] = true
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
			var repeated atomic.Int64
			l.testAfterCompareHook = func(idx uint64) {
				if marked[idx] {
					repeated.Add(1)
				}
			}
			result, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			if result.Stats.CandidateChunks != 8-want || repeated.Load() != 0 {
				t.Fatalf("retry candidates=%d repeated=%d; want %d and 0", result.Stats.CandidateChunks, repeated.Load(), 8-want)
			}
			if (mode == "write_after_capture" || mode == "different_staged") && !bytes.Equal(blockOf(f.imageOf(t, result.Head), 2*ctChunkBlocks), makeBlock(ctBlockSize, 0xE9)) {
				t.Fatal("retry lost the write made after capture")
			}
		})
	}
}
