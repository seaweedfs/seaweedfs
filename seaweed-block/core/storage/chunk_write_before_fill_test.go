package storage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
)

// A block is written into a chunk that is still in the store only, and the
// chunk is fetched while the write is in the log. The fetch goes beneath the
// write, so the chunk is not equal to HEAD. A read of the guest is one way to
// the fetch (TestFreshFromHeadWrittenThenFilledIsACandidate); a cut has two of
// its own, which need no read.

// loggedWrites is a volume of which every chunk is in HEAD only, and one
// flushed write that is still in the log in each of the first n chunks. want is
// what the guest reads.
func loggedWrites(t *testing.T, cfg chunkLayerConfig, n int) (s *WALStore, path string, crash func(), l *chunkLayerImpl, f *fakeChunkRemote, want []byte) {
	t.Helper()
	want = make([]byte, ctNumBlocks*ctBlockSize)
	for b := 0; b < ctNumBlocks; b++ {
		copy(want[b*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+b)))
	}
	f = newFakeChunkRemote()
	f.seedHead(t, want, 10, 1)
	s, path, crash = crashableStore(t)
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg.FreshFromHead = true
	l = mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	for c := 0; c < n; c++ {
		b := makeBlock(ctBlockSize, byte(0xC0+c))
		if _, err := s.Write(uint32(c*ctChunkBlocks+1), b); err != nil {
			t.Fatal(err)
		}
		copy(want[(c*ctChunkBlocks+1)*ctBlockSize:], b)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	if a := absentChunks(l); a != ctNumBlocks/ctChunkBlocks {
		t.Fatalf("setup: %d chunks are absent, want all", a)
	}
	return s, path, crash, l, f, want
}

func absentChunks(l *chunkLayerImpl) int {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	return len(l.absent)
}

// lacks counts the blocks of want that the image of r has not.
func lacks(t *testing.T, f *fakeChunkRemote, r chunkCutResult, want []byte) (n int) {
	t.Helper()
	img := f.imageOf(t, r.Head)
	for b := uint32(0); b < ctNumBlocks; b++ {
		if !bytes.Equal(blockOf(img, b), blockOf(want, b)) {
			n++
		}
	}
	return n
}

func onBothFormats(t *testing.T, test func(t *testing.T, v11 bool)) {
	t.Run("v1.0", func(t *testing.T) { v10Only(t); test(t, false) })
	t.Run("v1.1", func(t *testing.T) { withV11Format(t); test(t, true) })
}

// A write that the guest has not flushed is in the volume too: the guest reads
// it, and a cut that succeeds has it.
func TestACutHasAWriteThatWasNotFlushedBeforeTheFetch(t *testing.T) {
	onBothFormats(t, func(t *testing.T, _ bool) {
		s, _, _, l, f, want := loggedWrites(t, ctConfig(2), 0)
		b := makeBlock(ctBlockSize, 0xC0)
		if _, err := s.Write(1, b); err != nil { // no Sync after it
			t.Fatal(err)
		}
		copy(want[ctBlockSize:], b)
		if _, err := s.Read(0); err != nil {
			t.Fatal(err)
		}
		if a := absentChunks(l); a != ctNumBlocks/ctChunkBlocks-1 {
			t.Fatalf("setup: %d chunks are absent, want all but the one that was read", a)
		}
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if n := lacks(t, f, r, want); n != 0 {
			t.Fatalf("the cut succeeded and its image lacks %d of the 1 write", n)
		}
	})
}

// A cut of more chunks than it may hold back reads them whole before its
// barrier, and so fetches them.
func TestACutThatStagesUnfetchedChunksHasTheirLoggedWrites(t *testing.T) {
	onBothFormats(t, func(t *testing.T, _ bool) {
		cfg := ctConfig(2)
		cfg.COWSpillLimit = 2 * 2 * ctChunkBytes // two chunks may wait for the barrier
		_, _, _, l, f, want := loggedWrites(t, cfg, 5)
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if r.Stats.StageRounds == 0 || absentChunks(l) == ctNumBlocks/ctChunkBlocks {
			t.Fatalf("setup: %d rounds before the barrier, %d chunks absent; want chunks fetched by the cut", r.Stats.StageRounds, absentChunks(l))
		}
		if n := lacks(t, f, r, want); n != 0 {
			t.Fatalf("the cut succeeded and its image lacks %d of the 5 writes", n)
		}
	})
}

// The copy of a cut fetches what its chunks lack. If the cut then fails, the
// next one still has the write. On the v1.0 format this fetch fills no chunk.
func TestTheCutAfterAFailedOneHasTheLoggedWrite(t *testing.T) {
	onBothFormats(t, func(t *testing.T, v11 bool) {
		_, _, _, l, f, want := loggedWrites(t, ctConfig(2), 1)
		ctx, cancel := context.WithCancel(ctTimeout(t))
		defer cancel()
		l.testAfterCompareHook = func(uint64) { cancel() }
		if _, err := l.Cut(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("setup: the first cut: %v, want it ended after its copy", err)
		}
		l.testAfterCompareHook = nil
		if filled := absentChunks(l) < ctNumBlocks/ctChunkBlocks; filled != v11 {
			t.Fatalf("setup: the failed cut filled its chunk: %v, want %v", filled, v11)
		}
		r, err := l.Cut(ctTimeout(t))
		if err != nil {
			t.Fatal(err)
		}
		if n := lacks(t, f, r, want); n != 0 {
			t.Fatalf("the second cut succeeded and its image lacks %d of the 1 write", n)
		}
	})
}

// A program before the repair has published an image without the write. The
// wrong mark was in its memory only: a start on the same store ends it. On the
// v1.1 format the next cut then has the write, wherever it is by then. On v1.0
// it has it only if the write had left the log: that is a limit, not a wish.
func TestAStartOnTheSameStoreBringsALostWriteBack(t *testing.T) {
	const idx = 0
	onBothFormats(t, func(t *testing.T, v11 bool) {
		for _, tc := range []struct{ flushed, killed bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
			t.Run(fmt.Sprintf("flushed=%v,killed=%v", tc.flushed, tc.killed), func(t *testing.T) {
				s, path, crash, l, f, want := loggedWrites(t, ctConfig(2), 1)
				if _, err := s.Read(idx * ctChunkBlocks); err != nil {
					t.Fatal(err)
				}
				l.stMu.Lock() // the mark as the program before the repair makes it
				l.filledClean[idx] = filledMark{version: l.chunkVersion(idx), ref: l.headChunk(idx)}
				l.stMu.Unlock()
				found, prev := 0, shadowFindings
				shadowFindings = func(string) { found++ } // the chunk record sees the wrong mark, in tests only
				r, err := l.Cut(ctTimeout(t))
				shadowFindings = prev
				if err != nil {
					t.Fatal(err)
				}
				if n := lacks(t, f, r, want); n != 1 || found != 1 {
					t.Fatalf("setup: the image lacks %d writes, %d findings; want the 1 lost, and 1", n, found)
				}
				if tc.flushed {
					if err := s.flusher.flushOnce(); err != nil {
						t.Fatal(err)
					}
				}
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				if tc.killed {
					crash()
				} else if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				s, _ = reopen(t, path)
				l = mustAttach(t, s, f, ctConfig(3)).(*chunkLayerImpl)
				if r, err = l.Cut(ctTimeout(t)); err != nil {
					t.Fatal(err)
				}
				still := 0
				if !v11 && !tc.flushed {
					still = 1
				}
				if n := lacks(t, f, r, want); n != still {
					t.Fatalf("after the start the image of the next cut lacks %d writes, want %d", n, still)
				}
			})
		}
	})
}

// A volume that began empty on this store and never left it has no chunk to
// fetch, so no write can be hidden by a fetch, also over a stop and a start.
func TestAVolumeThatNeverLeftItsStoreFetchesNothing(t *testing.T) {
	onBothFormats(t, func(t *testing.T, _ bool) {
		f := newFakeChunkRemote()
		s, path, crash := crashableStore(t)
		cfg := ctConfig(1)
		cfg.FreshFromHead = true
		l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
		want := make([]byte, ctNumBlocks*ctBlockSize)
		for round := 0; round < 4; round++ {
			if round == 2 {
				if err := l.Close(); err != nil {
					t.Fatal(err)
				}
				crash()
				s, _ = reopen(t, path)
				l = mustAttach(t, s, f, ctConfig(2)).(*chunkLayerImpl)
			}
			for c := 0; c < ctNumBlocks/ctChunkBlocks; c++ {
				lba := uint32(c*ctChunkBlocks + round%ctChunkBlocks)
				b := makeBlock(ctBlockSize, byte(0x10*(round+1)+c))
				if _, err := s.Write(lba, b); err != nil {
					t.Fatal(err)
				}
				copy(want[int(lba)*ctBlockSize:], b)
			}
			if _, err := s.Sync(); err != nil {
				t.Fatal(err)
			}
			for b := uint32(0); b < ctNumBlocks; b++ {
				if got, err := s.Read(b); err != nil || !bytes.Equal(got, blockOf(want, b)) {
					t.Fatalf("round %d: the volume itself reads lba %d wrong: err=%v", round, b, err)
				}
			}
			r, err := l.Cut(ctTimeout(t))
			if err != nil {
				t.Fatal(err)
			}
			if n := lacks(t, f, r, want); n != 0 {
				t.Fatalf("round %d: the cut succeeded and its image lacks %d blocks", round, n)
			}
			if a, g := absentChunks(l), f.stats().gets; a != 0 || g != 0 {
				t.Fatalf("round %d: %d chunks absent, %d objects fetched; want none", round, a, g)
			}
		}
	})
}
