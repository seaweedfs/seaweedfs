package storage

import (
	"bytes"
	"errors"
	"sync/atomic"
	"testing"
)

// A refused full cut has already proved the unchanged chunks equal. A
// smaller spill budget on the retry must not stage them all before the
// barrier's candidate filter can apply that knowledge.
func TestRefusedFullCutStagesOnlyTheUnmarkedChunk(t *testing.T) {
	s, l, f := unknownFilledVolume(t)
	want := makeBlock(ctBlockSize, 0xE7)
	if _, err := s.Write(ctChunkBlocks+1, want); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.beforeCAS = func(f *fakeChunkRemote) { f.head.Gen++ } // same image, conditional update refused
	f.mu.Unlock()
	if _, err := l.Cut(ctTimeout(t)); !errors.Is(err, errChunkHeadPrecondition) {
		t.Fatalf("setup refusal: %v", err)
	}
	marked := make(map[uint64]bool)
	l.stMu.Lock()
	for idx := range l.filledClean {
		marked[idx] = true
	}
	requeued := len(l.dirty)
	l.stMu.Unlock()
	if len(marked) != ctNumBlocks/ctChunkBlocks-1 {
		t.Fatalf("kept %d equal marks, want %d", len(marked), ctNumBlocks/ctChunkBlocks-1)
	}
	if requeued != 1 {
		t.Fatalf("refused cut requeued %d chunks, want only the unmarked chunk", requeued)
	}
	// The next pass can expose less than one chunk at its barrier. Staging
	// therefore has to process every actual candidate, making its count exact.
	l.cfg.COWSpillFree = func() (int64, error) { return 2 * (cowSpillFreeReserve + ctChunkBytes), nil }
	var comparedAgain atomic.Int64
	l.testAfterCompareHook = func(idx uint64) {
		if marked[idx] {
			comparedAgain.Add(1)
		}
	}
	result, err := l.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	if result.Stats.StagedChunks != 1 {
		t.Fatalf("retry staged %d chunks, want only the one unmarked chunk", result.Stats.StagedChunks)
	}
	if comparedAgain.Load() != 0 || result.Stats.CandidateChunks != 1 {
		t.Fatalf("retry compared %d candidates (%d already equal), want 1 and 0", result.Stats.CandidateChunks, comparedAgain.Load())
	}
	if !bytes.Equal(blockOf(f.imageOf(t, result.Head), ctChunkBlocks+1), want) {
		t.Fatal("retry lost changed bytes")
	}
}
