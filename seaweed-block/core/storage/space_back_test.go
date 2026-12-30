package storage

// Giving space back, below the command: a discard is a write of zeros to whole
// chunks, so these tests write zeros and look at what the flusher, the log and
// a running checkpoint do with them. The command itself is tested in
// core/frontend/durable. Tests that look at the blocks of the local file are
// in space_back_linux_test.go.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
)

// sbOn opens a volume with space back on.
var sbOn = WALStoreOptions{SpaceBack: true}

// sbZero writes zeros to whole chunks [first, first+n), one record a chunk.
func sbZero(s *WALStore, first, n uint32) error {
	for c := first; c < first+n; c++ {
		blocks := make([][]byte, ctChunkBlocks)
		for i := range blocks {
			blocks[i] = make([]byte, ctBlockSize)
		}
		if _, err := s.WriteBatch(c*ctChunkBlocks, blocks); err != nil {
			return fmt.Errorf("zeros to chunk %d: %w", c, err)
		}
	}
	return nil
}

func sbFill(t *testing.T, s *WALStore, first, n uint32) {
	t.Helper()
	for lba := first * ctChunkBlocks; lba < (first+n)*ctChunkBlocks; lba++ {
		if _, err := s.Write(lba, makeBlock(ctBlockSize, sbByte(lba))); err != nil {
			t.Fatal(err)
		}
	}
}

func sbByte(lba uint32) byte { return byte(1 + lba%250) }

// sbCheck reads chunks [first, first+n): all zero, or as sbFill wrote them.
func sbCheck(t *testing.T, s *WALStore, what string, first, n uint32, zero bool) {
	t.Helper()
	for lba := first * ctChunkBlocks; lba < (first+n)*ctChunkBlocks; lba++ {
		want := byte(0)
		if !zero {
			want = sbByte(lba)
		}
		got, err := s.Read(lba)
		if err != nil {
			t.Fatalf("%s: read of LBA %d: %v", what, lba, err)
		}
		if !bytes.Equal(got, makeBlock(ctBlockSize, want)) {
			t.Fatalf("%s: LBA %d starts with %#x, want %#x", what, lba, got[0], want)
		}
	}
}

// sbStore is a store of blocks blocks at path that a test may crash.
func sbStore(t *testing.T, path string, blocks uint32) (*WALStore, func()) {
	t.Helper()
	s, err := CreateWALStoreWithOptions(path, blocks, ctBlockSize, WALStoreOptions{ChunkBlocks: ctChunkBlocks, SpaceBack: true})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	crashed := false
	t.Cleanup(func() {
		if !crashed {
			closeBounded(t, s)
		}
	})
	return s, func() { crashed = true; sbCrash(t, s) }
}

// sbCrash ends the process's hold on s without writing anything.
func sbCrash(t *testing.T, s *WALStore) {
	t.Helper()
	s.committer.Stop()
	if err := s.fd.Close(); err != nil {
		t.Fatal(err)
	}
	crashOwnedMap(s)
}

// sbSeeded is a remote whose HEAD holds every chunk of a volume of blocks
// blocks, as an image a volume is started from.
func sbSeeded(t *testing.T, blocks uint32) *fakeChunkRemote {
	t.Helper()
	img := make([]byte, int(blocks)*ctBlockSize)
	for lba := uint32(0); lba < blocks; lba++ {
		copy(img[int(lba)*ctBlockSize:], makeBlock(ctBlockSize, sbByte(lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, img, 10, 1)
	return f
}

func sbStartFromImage(t *testing.T, s *WALStore, f *fakeChunkRemote) chunkLayer {
	t.Helper()
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	return mustAttach(t, s, f, cfg)
}

// The pass over the zeros is broken off halfway. The log
// is not released, and after a crash the replay lands every block.
func TestSpaceBack_APassBrokenOffHalfwayKeepsTheLog(t *testing.T) {
	path := filepath.Join(t.TempDir(), "vol.bin")
	s, crash := sbStore(t, path, ctNumBlocks)
	holes := 0
	s.HolesForTest(func() error { holes++; return nil })
	sbFill(t, s, 0, 8)
	mustSyncFlush(t, s)
	if err := sbZero(s, 1, 6); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Sync(); err != nil {
		t.Fatal(err)
	}
	before, landed := s.CheckpointLSN(), 0
	stop := errors.New("injected: the pass ends here")
	s.metadata = &sbBreak{after: 3 * ctChunkBlocks, landed: &landed, err: stop}
	if err := s.flusher.flushOnce(); !errors.Is(err, stop) {
		t.Fatalf("the broken pass returned %v, want the injected error", err)
	}
	if holes == 0 {
		t.Fatal("setup: the broken pass made no hole")
	}
	if landed != 3*ctChunkBlocks {
		t.Fatalf("setup: %d blocks landed before the break, want %d", landed, 3*ctChunkBlocks)
	}
	if cp := s.CheckpointLSN(); cp != before {
		t.Fatalf("the broken pass moved the checkpoint from %d to %d: the log may be reused before all blocks have landed", before, cp)
	}
	sbCheck(t, s, "after the broken pass", 1, 6, true)
	crash()

	s2, _ := reopen(t, path, sbOn)
	sbCheck(t, s2, "after the crash", 1, 6, true)
	mustSyncFlush(t, s2)
	if cp := s2.CheckpointLSN(); cp <= before {
		t.Fatalf("the pass after the crash left the checkpoint at %d", cp)
	}
	sbCheck(t, s2, "after the second pass", 1, 6, true)
	sbCheck(t, s2, "a chunk nobody trimmed", 0, 1, false)
	sbCheck(t, s2, "a chunk nobody trimmed", 7, 1, false)
}

// sbBreak fails the extent write that follows the first after ones.
type sbBreak struct {
	after  int
	landed *int
	err    error
}

func (b *sbBreak) OnExtentWrite(uint32, []byte) error {
	if *b.landed == b.after {
		return b.err
	}
	*b.landed++
	return nil
}
func (*sbBreak) VerifyExtent(uint32, []byte) error    { return nil }
func (*sbBreak) BeforeCheckpointAdvance(uint64) error { return nil }

// A large trim during a checkpoint, with no room for a copied chunk,
// room for one, or room for all. The checkpoint fails and names the room, or it
// ends right (with room for one it may do either: a copy that was sent makes
// room for the next). Every write of the trim is answered, and the next
// checkpoint is right.
func TestSpaceBack_LargeTrimDuringACheckpoint(t *testing.T) {
	for _, tc := range []struct {
		name string
		room int64 // chunks that may be copied to the side file
	}{{"no room", 0}, {"room for one", 1}, {"room for all", 8}} {
		t.Run(tc.name, func(t *testing.T) {
			s, l, f, gate := cowFixtureDirty(t)
			head := f.stats().head.Gen
			done, errs := cowStartCut(t, l, gate) // held while it reads chunk 0
			w := l.cowActive.Load()
			w.mu.Lock()
			w.memory = w.memoryLimit
			w.spillLimit = tc.room * w.chunkBytes
			w.mu.Unlock()
			within(t, "the trim", func() error { return sbZero(s, 1, 7) })
			if tc.room == 8 && w.saved.Load() != 7 {
				t.Fatalf("setup: the trim had %d chunks copied first, want 7", w.saved.Load())
			}
			sbCheck(t, s, "the guest, while the checkpoint runs", 1, 7, true)
			gate.unblock()
			cowWaitSignal(t, done, "the running checkpoint")
			err := <-errs
			now := f.stats().head
			if tc.room == 0 && err == nil {
				t.Fatal("the running checkpoint ended without room for a copy")
			}
			if tc.room == 8 && err != nil {
				t.Fatalf("the running checkpoint, with room for every copy: %v", err)
			}
			if err == nil {
				img := f.imageOf(t, now)
				for lba := uint32(0); lba < ctNumBlocks; lba++ {
					if !bytes.Equal(blockOf(img, lba), makeBlock(ctBlockSize, sbByte(lba))) {
						t.Fatalf("the running checkpoint published LBA %d as %#x, want its old content", lba, blockOf(img, lba)[0])
					}
				}
			} else {
				if !errors.Is(err, errCutCOWAborted) || !strings.Contains(err.Error(), "spill would exceed its cap") {
					t.Fatalf("the running checkpoint: %v, want a failure that names the room for copies", err)
				}
				if now.Gen != head {
					t.Fatal("the failed checkpoint was published")
				}
			}
			sbFillOne(t, s, 7*ctChunkBlocks) // the volume keeps serving
			r, err := l.Cut(context.Background())
			if err != nil {
				t.Fatalf("the next checkpoint: %v", err)
			}
			img := f.imageOf(t, r.Head)
			for lba := uint32(0); lba < ctNumBlocks; lba++ {
				want := byte(0)
				if lba < ctChunkBlocks || lba == 7*ctChunkBlocks {
					want = sbByte(lba)
				}
				if !bytes.Equal(blockOf(img, lba), makeBlock(ctBlockSize, want)) {
					t.Fatalf("the next checkpoint published LBA %d as %#x, want %#x", lba, blockOf(img, lba)[0], want)
				}
			}
		})
	}
}

func sbFillOne(t *testing.T, s *WALStore, lba uint32) {
	t.Helper()
	if _, err := s.Write(lba, makeBlock(ctBlockSize, sbByte(lba))); err != nil {
		t.Fatal(err)
	}
}

// cowFixtureDirty is cowFixture with every block of the volume written and
// landed since the last checkpoint: each chunk is one the next checkpoint reads.
func cowFixtureDirty(t *testing.T) (*WALStore, *chunkLayerImpl, *fakeChunkRemote, *cowReadGate) {
	t.Helper()
	s, l, f, gate := cowFixture(t)
	// The copier starts with the chunk written last: chunk 0, where the gate
	// holds it, so every other chunk is still to be copied.
	for c := uint32(ctNumBlocks / ctChunkBlocks); c > 0; c-- {
		sbFill(t, s, c-1, 1)
	}
	mustSyncFlush(t, s)
	return s, l, f, gate
}
