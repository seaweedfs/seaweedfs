package storage

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"
)

// reopenedEmptyCopy is an empty copy that an earlier process brought to its
// record's position and left. Opened again, it compares every chunk, and its
// first checkpoint then has every chunk to compare and none to upload.
func reopenedEmptyCopy(t *testing.T, workers int) (*WALStore, *fakeChunkRemote, *chunkLayerImpl) {
	t.Helper()
	withV11Format(t)
	s, path := v11Store(t)
	if err := s.SetLayoutIdentity("copy-1", true); err != nil {
		t.Fatal(err)
	}
	if err := s.SeedChunkFrontier(7); err != nil {
		t.Fatal(err)
	}
	crashRecoveryHardeningStore(t, s)
	s, err := openWALStoreV3ForTest(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	f := newFakeChunkRemote()
	f.seedHead(t, make([]byte, int(s.NumBlocks())*ctBlockSize), 7, 1)
	cfg := ctConfig(2)
	cfg.Bitmap = nil
	cfg.UploadConcurrency = workers
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	if p := l.Stats().UpgradePass; p.State != "done" || p.Compared != l.numChunks {
		t.Fatalf("the copy's compare after its opening: %+v; want all %d chunks compared", p, l.numChunks)
	}
	if err := s.SetLayoutIdentity("copy-1", false); err != nil { // the claim is confirmed: it serves
		t.Fatal(err)
	}
	return s, f, l
}

// openFetchedCopy opens the store at path again, as a new process does.
func openFetchedCopy(t *testing.T, path string, f *fakeChunkRemote) (*WALStore, *chunkLayerImpl) {
	t.Helper()
	s, err := OpenWALStore(path)
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	t.Cleanup(func() { closeBounded(t, s) })
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.UploadConcurrency = 1
	return s, mustAttach(t, s, f, cfg).(*chunkLayerImpl)
}

// fetchedCopy is a copy that has fetched every chunk of its volume from the
// store and was then stopped. That a fetched chunk equals the store's is
// known only in memory, so the next process compares all of them.
func fetchedCopy(t *testing.T) (string, *fakeChunkRemote) {
	t.Helper()
	image := make([]byte, ctNumBlocks*ctBlockSize)
	for lba := 0; lba < ctNumBlocks; lba++ {
		copy(image[lba*ctBlockSize:], makeBlock(ctBlockSize, byte(0x40+lba)))
	}
	f := newFakeChunkRemote()
	f.seedHead(t, image, 10, 1)
	path := filepath.Join(t.TempDir(), "vol.bin")
	s, err := CreateWALStoreWithOptions(path, ctNumBlocks, ctBlockSize, WALStoreOptions{ChunkBlocks: ctChunkBlocks})
	if err != nil {
		t.Fatal(err)
	}
	s.DisableAutoFlushForRecoveryTest()
	if err := s.SeedChunkFrontier(10); err != nil {
		t.Fatal(err)
	}
	cfg := ctConfig(2)
	cfg.FreshFromHead = true
	l, err := attachChunkLayer(s, f, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for lba := uint32(0); lba < ctNumBlocks; lba++ {
		if _, err := s.Read(lba); err != nil {
			t.Fatal(err)
		}
	}
	if err := l.(*chunkLayerImpl).persistPresence(); err != nil { // as the flusher does
		t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		t.Fatal(err)
	}
	closeBounded(t, s)
	return path, f
}

// takes is a read or a compare of length d. It does not look at the
// checkpoint's end, as a read of a slow disk does not.
func takes(t *testing.T, d time.Duration) {
	select {
	case <-time.After(d):
	case <-t.Context().Done():
	}
}

// takeByHand takes a checkpoint as the command "chunk cut" does.
func takeByHand(ctx context.Context, l *chunkLayerImpl) (ChunkCutResult, error) {
	work, err := AdmitManualChunkCut(ctx, l, "by-hand")
	if err != nil {
		return ChunkCutResult{}, err
	}
	return work(ctx)
}

// comparesOnly takes a checkpoint in which each compare takes less than the
// window and all of them together longer than two. It has to finish in one
// attempt, with every chunk compared once and nothing uploaded.
func comparesOnly(t *testing.T, f *fakeChunkRemote, l *chunkLayerImpl, take func(context.Context, *chunkLayerImpl) (ChunkCutResult, error)) {
	t.Helper()
	const window = time.Second
	each := 5 * window / time.Duration(2*l.numChunks)
	if l.numChunks < 6 {
		t.Fatalf("setup: %d chunks", l.numChunks)
	}
	compared := uint64(0)
	l.testAfterCompareHook = func(uint64) { compared++; takes(t, each) }
	defer func() { l.testAfterCompareHook = nil }()
	puts := f.stats().puts
	ctx, cancel := WithCutProgressWindow(ctTimeout(t), window)
	defer cancel()
	began := time.Now()
	_, err := take(ctx, l)
	if err != nil || compared != l.numChunks || time.Since(began) <= 2*window || f.stats().puts != puts {
		t.Fatalf("ended after %s with %d of %d chunks compared and %d uploads: %v; want every chunk compared once, no upload, no error",
			time.Since(began), compared, l.numChunks, f.stats().puts-puts, err)
	}
}

// A checkpoint that goes on comparing makes progress and finishes, however
// long the compares take together.
func TestACheckpointThatOnlyComparesOutlivesItsWindow(t *testing.T) {
	for _, c := range []struct {
		name string
		take func(context.Context, *chunkLayerImpl) (ChunkCutResult, error)
	}{
		{"by hand", takeByHand},
		{"automatic", func(ctx context.Context, l *chunkLayerImpl) (ChunkCutResult, error) { return l.Cut(ctx) }},
		{"detach", func(ctx context.Context, l *chunkLayerImpl) (ChunkCutResult, error) { return l.Detach(ctx) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, f, l := reopenedEmptyCopy(t, 1)
				comparesOnly(t, f, l, c.take)
			})
		})
	}
}

// The same holds for a copy that fetched its chunks and was started again.
// Its checkpoint also ends the need for it: after the next start only a
// written chunk is compared.
func TestACheckpointOfAFetchedCopyOutlivesItsWindowAndIsNotRepeated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		path, f := fetchedCopy(t)
		s, l := openFetchedCopy(t, path, f)
		comparesOnly(t, f, l, takeByHand)
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		closeBounded(t, s)
		s, l = openFetchedCopy(t, path, f)
		if _, err := s.Write(ctChunkBlocks, makeBlock(ctBlockSize, 0xee)); err != nil {
			t.Fatal(err)
		}
		r, err := takeByHand(ctTimeout(t), l)
		if err != nil || r.Stats.CandidateChunks != 1 {
			t.Fatalf("the checkpoint after one more start compared %d chunks: %v; want only the written one", r.Stats.CandidateChunks, err)
		}
	})
}

// endOf is when ctx was cancelled and the steps it had counted by then.
type endOf struct {
	at    time.Time
	steps uint64
}

func watchEnd(ctx context.Context) <-chan endOf {
	end := make(chan endOf, 1)
	context.AfterFunc(ctx, func() { end <- endOf{time.Now(), CutProgressSequence(ctx)} })
	return end
}

// A read that hangs is no step: the checkpoint is cancelled one window after
// the last compare that ended. The worker is still waited for, and a read
// that ends late neither counts nor leads to a publication.
func TestAHangingReadEndsTheCheckpointOneWindowAfterTheLastCompare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window, each, hang = time.Second, 300 * time.Millisecond, 10 * time.Second
		_, f, l := reopenedEmptyCopy(t, 1)
		gen := f.stats().head.Gen
		reads := 0
		var last time.Time
		l.testAfterCompareHook = func(uint64) { last = time.Now() }
		l.testCOWRead = func(uint64, bool) {
			if reads++; reads == 9 {
				takes(t, hang)
				return
			}
			takes(t, each)
		}
		ctx, cancel := WithCutProgressWindow(ctTimeout(t), window)
		defer cancel()
		end := watchEnd(ctx)
		_, err := takeByHand(ctx, l)
		e := <-end
		if !errors.Is(err, ErrCutStalled) || reads != 9 || e.at.Sub(last) != window {
			t.Fatalf("cancelled %s after the last compare, %d reads begun: %v; want a stall %s after it, in the 9th read", e.at.Sub(last), reads, err, window)
		}
		if n := CutProgressSequence(ctx); e.steps != 8 || n != 8 || f.stats().head.Gen != gen {
			t.Fatalf("%d steps at the cancel, %d after the late read, record %d to %d; want 8, 8 and no publication", e.steps, n, gen, f.stats().head.Gen)
		}
	})
}

// A read that fails is no step.
func TestAFailedReadIsNoStepOfTheCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, _, l := reopenedEmptyCopy(t, 1)
		refused := errors.New("the read is refused")
		reads := 0
		allowed := l.cfg.CaptureAllowed
		l.testCOWRead = func(uint64, bool) {
			if reads++; reads == 5 {
				l.cfg.CaptureAllowed = func(context.Context) error { return refused }
			}
		}
		ctx, cancel := WithCutProgressWindow(ctTimeout(t), time.Second)
		defer cancel()
		_, err := takeByHand(ctx, l)
		l.cfg.CaptureAllowed = allowed
		if n := CutProgressSequence(ctx); !errors.Is(err, refused) || reads != 5 || n != 4 {
			t.Fatalf("%d steps after %d reads: %v; want 4 steps, the 5th read failed", n, reads, err)
		}
	})
}

// A store that answers no upload does not hold a checkpoint for longer than
// the other chunks take to compare, and one window after that.
func TestASilentStoreEndsTheCheckpointOneWindowAfterTheLastCompare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const window, each = time.Second, 300 * time.Millisecond
		s, f, l := reopenedEmptyCopy(t, 2)
		if _, err := s.Write(0, makeBlock(int(s.BlockSize()), 0x11)); err != nil {
			t.Fatal(err)
		}
		gate := make(chan struct{})
		defer close(gate)
		f.mu.Lock()
		f.putGate = gate
		f.mu.Unlock()
		compared := uint64(0)
		var last time.Time
		l.testAfterCompareHook = func(uint64) { compared++; last = time.Now(); takes(t, each) }
		ctx, cancel := WithCutProgressWindow(ctTimeout(t), window)
		defer cancel()
		end := watchEnd(ctx)
		_, err := takeByHand(ctx, l)
		if e := <-end; !errors.Is(err, ErrCutStalled) || compared != l.numChunks-1 || e.at.Sub(last) != window {
			t.Fatalf("cancelled %s after the last of %d compares: %v; want a stall %s after the last of %d", e.at.Sub(last), compared, err, window, l.numChunks-1)
		}
	})
}
