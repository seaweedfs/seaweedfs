package storage

// A discard may leave out a chunk that is known to be zero.
// Two judges answer that question for each chunk:
//
//	coverage  what the checkpoint keeps today, asked the slow way: every guard
//	          of EvictChunk and its walk over the dirty map. It
//	          keeps the tests honest.
//	rule      the rule of the discard, one look at one entry (knownZero).

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type sbJudge struct {
	name  string
	known func(*chunkLayerImpl, uint64) bool
}

// sbCoverage looks for later writes first and at HEAD second: a write between
// the two looks runs beside the question, and either answer is right for it.
// While a checkpoint runs the answer is no: it takes the marks of a write
// before it names the chunk in inflight. An eviction waits for it instead.
func sbCoverage(l *chunkLayerImpl, c uint64) bool {
	later := l.captureCandidates()[c]
	l.stMu.Lock()
	defer l.stMu.Unlock()
	l.capMu.mu.Lock()
	running := l.capMu.held
	l.capMu.mu.Unlock()
	_, named := l.headRef(c)
	return !running && !later && !named && l.head.Gen != 0 && !l.allDirty && l.hdr.Base == chunkBaseNone &&
		!l.dirty[c] && !l.inflight[c] && l.pending == nil && !l.closed && !l.fenced && l.detached == nil
}

func sbEachJudge(t *testing.T, body func(*testing.T, sbJudge)) {
	t.Run("coverage", func(t *testing.T) { body(t, sbJudge{"coverage", sbCoverage}) })
	t.Run("rule", func(t *testing.T) { body(t, sbJudge{"rule", (*chunkLayerImpl).knownZero}) })
}

// sbNewConfig attaches at an epoch above HEAD's; fresh: a volume just created.
func sbNewConfig(fresh bool) chunkLayerConfig {
	cfg := ctConfig(2)
	cfg.FreshFromHead, cfg.CreatedThisStart = fresh, fresh
	return cfg
}

// sbCertify marks the chunks of a new volume that HEAD does not name as known,
// as the provider does before the volume serves. The record shadow was built
// before that and keeps them as candidates, which is only an extra; it is off
// until the next open.
func sbCertify(l *chunkLayerImpl) {
	l.ApplyFreshKnownZero()
	l.shadow = nil
}

// sbOracle lets the package's candidate oracle pass one thing for this test: a
// chunk that a checkpoint has compared equal to HEAD before it failed. The next
// one need not look at it, though its entry is above HEAD's number.
func sbOracle(t *testing.T, layer func() *chunkLayerImpl) {
	prev := candidateOracle
	t.Cleanup(func() { candidateOracle = prev })
	candidateOracle = func(msg string) {
		var c uint64
		if _, err := fmt.Sscanf(msg, "candidate oracle: chunk %d", &c); err == nil {
			l := layer()
			l.stMu.Lock()
			equal := l.knownEqualToHeadLocked(c)
			l.stMu.Unlock()
			if equal || l.writtenSinceTake(c) {
				return
			}
		}
		prev(msg)
	}
}

// sbShort ends a checkpoint whose upload fails: it would try again until then.
func sbShort(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	t.Cleanup(cancel)
	return ctx
}

// sbAttachAgain opens a crashed volume as a restart does and attaches it.
func sbAttachAgain(t *testing.T, path string, f *fakeChunkRemote, cfg chunkLayerConfig) (*WALStore, *chunkLayerImpl, func()) {
	t.Helper()
	s, err := OpenWALStoreWithOptions(path, sbOn)
	if err != nil {
		t.Fatal(err)
	}
	crashed := false
	t.Cleanup(func() {
		if !crashed {
			closeBounded(t, s)
		}
	})
	s.DisableAutoFlushForRecoveryTest()
	s.HoldExtentDrainUntilChunkLayer()
	if _, err := s.Recover(); err != nil {
		t.Fatal(err)
	}
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	l.shadow = nil // it keeps chunks that a failed checkpoint has found equal to HEAD: an extra, as above
	return s, l, func() { crashed = true; sbCrash(t, s) }
}

// Every skip against the truth. A random history of writes, zeros,
// flushes, checkpoints (also failed, refused an answer, or answered late),
// evictions, fetches and kills; after each step every chunk that a judge calls
// known zero must be zero in the bytes the test itself recorded, and must be
// no candidate of the next checkpoint. The history of a seed is the same in
// every run.
func TestSpaceBack_EverySkipIsRight(t *testing.T) {
	sbEachJudge(t, func(t *testing.T, j sbJudge) {
		for seed := int64(1); seed <= 4; seed++ {
			for _, start := range []string{"new", "image"} {
				t.Run(fmt.Sprintf("%s/%d", start, seed), func(t *testing.T) { sbHistory(t, j, start, seed, 125) })
			}
		}
	})
}

func sbHistory(t *testing.T, j sbJudge, start string, seed int64, rounds int) {
	const chunks = ctNumBlocks / ctChunkBlocks
	r := rand.New(rand.NewSource(seed))
	path := filepath.Join(t.TempDir(), "vol.bin")
	s, crash := sbStore(t, path, ctNumBlocks)
	f := newFakeChunkRemote()
	truth := make([]byte, ctNumBlocks) // the byte each block is filled with
	if start == "image" {              // chunks 0 to 3 have content, 4 to 7 none
		img := make([]byte, ctNumBlocks*ctBlockSize)
		for lba := uint32(0); lba < ctNumBlocks/2; lba++ {
			truth[lba] = sbByte(lba)
			copy(img[int(lba)*ctBlockSize:], makeBlock(ctBlockSize, truth[lba]))
		}
		f.seedHead(t, img, 10, 1)
		if err := s.SeedChunkFrontier(10); err != nil {
			t.Fatal(err)
		}
	} else {
		f.head = chunkHead{Gen: 1, Epoch: 1, State: ChunkHeadActive}
	}
	cfg := sbNewConfig(true)
	epoch := cfg.Epoch
	l := mustAttach(t, s, f, cfg).(*chunkLayerImpl)
	sbCertify(l)

	sbOracle(t, func() *chunkLayerImpl { return l })
	unsynced := map[uint32][]byte{} // what each block may be after a kill
	write := func(lba uint32, fill byte) {
		if _, err := s.Write(lba, makeBlock(ctBlockSize, fill)); err != nil {
			t.Fatal(err)
		}
		if unsynced[lba] == nil {
			unsynced[lba] = []byte{truth[lba]}
		}
		unsynced[lba] = append(unsynced[lba], fill)
		truth[lba] = fill
	}
	sync := func() {
		if _, err := s.Sync(); err != nil {
			t.Fatal(err)
		}
		clear(unsynced)
	}
	cut := func(ctx context.Context, m fakeCASMode) error {
		f.mu.Lock()
		f.casModes = []fakeCASMode{m}
		f.mu.Unlock()
		_, err := l.Cut(ctx)
		f.mu.Lock()
		f.casModes = nil
		f.mu.Unlock()
		clear(unsynced) // a checkpoint syncs first
		return err
	}
	skips := 0
	check := func(step string) {
		later := l.captureCandidates()
		for c := uint64(0); c < chunks; c++ {
			if !j.known(l, c) {
				continue
			}
			skips++
			if later[c] {
				t.Fatalf("after %s: chunk %d is called known zero, but the next checkpoint looks at it", step, c)
			}
			for b := c * ctChunkBlocks; b < (c+1)*ctChunkBlocks; b++ {
				if truth[b] != 0 {
					t.Fatalf("after %s: chunk %d is called known zero, but its block %d holds %#x", step, c, b, truth[b])
				}
			}
		}
	}
	check("the start")
	if skips == 0 {
		t.Fatal("no chunk of a new volume is known zero")
	}
	for i := 0; i < rounds; i++ {
		c := uint32(r.Intn(chunks))
		var step string
		switch op := r.Intn(20); {
		case op < 4:
			lba := c*ctChunkBlocks + uint32(r.Intn(ctChunkBlocks))
			step = fmt.Sprintf("a write of block %d", lba)
			write(lba, byte(1+r.Intn(255)))
		case op < 5:
			lba := c*ctChunkBlocks + uint32(r.Intn(ctChunkBlocks))
			step = fmt.Sprintf("zeros to block %d", lba)
			write(lba, 0)
		case op < 9:
			step = fmt.Sprintf("a trim of chunk %d", c)
			for b := uint32(0); b < ctChunkBlocks; b++ {
				write(c*ctChunkBlocks+b, 0)
			}
		case op < 11:
			step = "a flush"
			sync()
			if err := s.flusher.flushOnce(); err != nil {
				t.Fatal(err)
			}
		case op < 14:
			step = "a checkpoint"
			if err := cut(ctTimeout(t), casNormal); err != nil && !errors.Is(err, errChunkCASOutcomeUnknown) {
				t.Fatalf("round %d: %v", i, err)
			}
		case op < 15:
			step = "a checkpoint without an answer, not applied"
			_ = cut(ctTimeout(t), casUnknownNotApplied)
		case op < 16:
			step = "a checkpoint without an answer, applied"
			_ = cut(ctTimeout(t), casAppliedLost)
		case op < 17:
			step = "a checkpoint whose upload fails"
			f.mu.Lock()
			f.failPut = errFakeRemoteDown
			f.mu.Unlock()
			_ = cut(sbShort(t), casNormal)
			f.mu.Lock()
			f.failPut = nil
			f.mu.Unlock()
		case op < 18:
			step = fmt.Sprintf("an eviction of chunk %d", c)
			_ = l.EvictChunk(uint64(c)) // refused while it is dirty
		case op < 19:
			lba := c*ctChunkBlocks + uint32(r.Intn(ctChunkBlocks))
			step = fmt.Sprintf("a read of block %d", lba)
			got, err := s.Read(lba)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, makeBlock(ctBlockSize, truth[lba])) {
				t.Fatalf("round %d: block %d reads %#x, the test recorded %#x", i, lba, got[0], truth[lba])
			}
		default:
			step = "a kill and a restart"
			crash()
			epoch++
			next := cfg
			next.Epoch, next.FreshFromHead, next.CreatedThisStart = epoch, false, false
			s, l, crash = sbAttachAgain(t, path, f, next)
			for lba, may := range unsynced {
				got, err := s.Read(lba)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Contains(may, got[:1]) {
					t.Fatalf("round %d: block %d reads %#x after a kill, want one of %#x", i, lba, got[0], may)
				}
				truth[lba] = got[0]
			}
			sync()
		}
		check(fmt.Sprintf("round %d, %s", i, step))
	}
	before := skips
	for i := 0; i < 3 && cut(ctTimeout(t), casNormal) != nil; i++ { // settles an open answer first
	}
	check("the last checkpoint")
	zero := 0
	for c := 0; c < chunks; c++ {
		if bytes.Equal(truth[c*ctChunkBlocks:(c+1)*ctChunkBlocks], make([]byte, ctChunkBlocks)) {
			zero++
		}
	}
	if skips-before != zero {
		t.Fatalf("after the last checkpoint %d chunks are zero, but %d are known to be", zero, skips-before)
	}
}

// Beside other work. One writer for each chunk fills and trims it
// while checkpoints run and a third party asks. A chunk called known zero had,
// for each block, a moment during the question when that block was zero: its
// last answered write was zeros, or a write ran beside the question.
func TestSpaceBack_EverySkipIsRightBesideWriters(t *testing.T) {
	sbEachJudge(t, func(t *testing.T, j sbJudge) {
		const chunks = ctNumBlocks / ctChunkBlocks
		s, _ := newChunkTestStore(t)
		f := newFakeChunkRemote()
		f.head = chunkHead{Gen: 1, Epoch: 1, State: ChunkHeadActive}
		l := mustAttach(t, s, f, sbNewConfig(true)).(*chunkLayerImpl)
		sbCertify(l)
		sbOracle(t, func() *chunkLayerImpl { return l })
		// Per block: writes begun, writes answered, and the last answered byte.
		type state struct{ begun, done, fill atomic.Uint64 }
		var blocks [ctNumBlocks]state
		ctx, cancel := context.WithTimeout(context.Background(), ctLocalBound)
		defer cancel()
		var wg sync.WaitGroup
		var first atomic.Pointer[string]
		fail := func(m string) { first.CompareAndSwap(nil, &m); cancel() }
		var skips atomic.Int64
		for c := uint32(0); c < chunks; c++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				r := rand.New(rand.NewSource(int64(c)))
				for ctx.Err() == nil && skips.Load() < 2000 {
					fill := byte(0)
					if r.Intn(3) == 0 {
						fill = byte(1 + r.Intn(255))
					}
					for b := c * ctChunkBlocks; b < (c+1)*ctChunkBlocks; b++ {
						blocks[b].begun.Add(1)
						if _, err := s.Write(b, makeBlock(ctBlockSize, fill)); err != nil {
							fail("write: " + err.Error())
							return
						}
						blocks[b].fill.Store(uint64(fill))
						blocks[b].done.Add(1)
					}
					for n := r.Intn(40); n > 0 && ctx.Err() == nil; n-- { // let checkpoints pass it
						_, _ = s.Sync()
					}
				}
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil && skips.Load() < 2000 {
				if err := s.flusher.flushOnce(); err != nil {
					fail("flush: " + err.Error())
				}
				if _, err := l.Cut(ctx); err != nil && ctx.Err() == nil && !errors.Is(err, errCutCOWAborted) {
					fail("checkpoint: " + err.Error())
				}
			}
		}()
		for i := uint64(0); ctx.Err() == nil && skips.Load() < 2000; i++ {
			c := i % chunks
			var done, fill [ctChunkBlocks]uint64
			for k := range done {
				done[k] = blocks[c*ctChunkBlocks+uint64(k)].done.Load()
				fill[k] = blocks[c*ctChunkBlocks+uint64(k)].fill.Load()
			}
			if !j.known(l, c) {
				continue
			}
			skips.Add(1)
			for k := range done {
				b := c*ctChunkBlocks + uint64(k)
				if fill[k] != 0 && blocks[b].begun.Load() == done[k] {
					fail(fmt.Sprintf("chunk %d is called known zero, but block %d held %#x all the time", c, b, fill[k]))
				}
			}
		}
		wg.Wait()
		if m := first.Load(); m != nil {
			t.Fatal(*m)
		}
		if n := skips.Load(); n < 50 {
			t.Fatalf("setup: only %d chunks were called known zero in %v", n, ctLocalBound)
		}
	})
}

// One guard at a time, each set up for real: while it holds, the
// chunk is not known zero; when it is gone, the same chunk is. Some guards
// stand behind another one, so a rule without that one guard stays green here:
// "dirty" and "inflight" behind the number of the chunk's entry, and a base
// behind the number, Unknown, "all dirty" and the base state, any one of the
// four.
func TestSpaceBack_EachGuardHoldsASkipBack(t *testing.T) {
	const c, first = 5, 5 * ctChunkBlocks
	type fixture struct {
		s     *WALStore
		l     *chunkLayerImpl
		f     *fakeChunkRemote
		path  string
		crash func()
		known func(*chunkLayerImpl, uint64) bool
	}
	open := func(t *testing.T, j sbJudge, headed bool, cfg chunkLayerConfig) *fixture {
		x := &fixture{f: newFakeChunkRemote(), known: j.known, path: filepath.Join(t.TempDir(), "vol.bin")}
		x.s, x.crash = sbStore(t, x.path, ctNumBlocks)
		if headed {
			x.f.head = chunkHead{Gen: 1, Epoch: 1, State: ChunkHeadActive}
		}
		x.l = mustAttach(t, x.s, x.f, cfg).(*chunkLayerImpl)
		return x
	}
	served := func(t *testing.T, j sbJudge) *fixture { // a new volume that serves
		x := open(t, j, true, sbNewConfig(true))
		sbCertify(x.l)
		return x
	}
	must := func(t *testing.T, x *fixture, when string, want bool) {
		t.Helper()
		if got := x.known(x.l, c); got != want {
			t.Fatalf("%s: known zero = %v, want %v", when, got, want)
		}
	}
	cut := func(t *testing.T, x *fixture) {
		t.Helper()
		if _, err := x.l.Cut(ctTimeout(t)); err != nil {
			t.Fatal(err)
		}
	}
	for _, g := range []struct {
		name string
		run  func(*testing.T, sbJudge)
	}{
		{"HEAD is not known", func(t *testing.T, j sbJudge) {
			x := open(t, j, false, sbNewConfig(true))
			sbCertify(x.l)
			must(t, x, "before the first checkpoint", false)
			sbFillOne(t, x.s, 0)
			cut(t, x)
			must(t, x, "after it", true)
		}},
		{"the entry is Unknown", func(t *testing.T, j sbJudge) {
			x := open(t, j, true, sbNewConfig(false))
			must(t, x, "an existing volume whose map says nothing", false)
			cut(t, x)
			must(t, x, "after a checkpoint has compared it", true)
		}},
		{"a new volume before its certificate", func(t *testing.T, j sbJudge) {
			x := open(t, j, true, sbNewConfig(true))
			must(t, x, "before the certificate", false)
			sbCertify(x.l)
			must(t, x, "after it", true)
		}},
		{"a write only in the log", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			must(t, x, "setup", true)
			sbFillOne(t, x.s, first+1)
			must(t, x, "a write that only the log has", false)
			if _, err := x.s.Sync(); err != nil {
				t.Fatal(err)
			}
			x.crash()
			x.s, x.l, x.crash = sbAttachAgain(t, x.path, x.f, ctConfig(3))
			must(t, x, "after a kill and the replay", false)
			mustSyncFlush(t, x.s)
			must(t, x, "after it has landed", false)
			if err := sbZero(x.s, c, 1); err != nil {
				t.Fatal(err)
			}
			must(t, x, "zeros without a checkpoint", false)
			cut(t, x)
			must(t, x, "after the checkpoint", true)
		}},
		{"HEAD names it", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			sbFillOne(t, x.s, first+1)
			cut(t, x)
			must(t, x, "with content in the store", false)
			if err := x.l.EvictChunk(c); err != nil {
				t.Fatal(err)
			}
			must(t, x, "with content only in the store", false)
			if err := sbZero(x.s, c, 1); err != nil {
				t.Fatal(err)
			}
			cut(t, x)
			must(t, x, "after a trim and a checkpoint", true)
		}},
		{"a base without a checkpoint", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			sbFillOne(t, x.s, 0)
			cut(t, x)
			must(t, x, "setup", true)
			h, err := x.s.BeginBaseInstall(x.s.CheckpointLSN()+20, [16]byte{0x44})
			if err != nil {
				t.Fatal(err)
			}
			for lba := uint32(0); lba < ctNumBlocks; lba++ {
				if err := h.WriteBase(lba, makeBlock(ctBlockSize, map[bool]byte{true: 0xBA}[lba == 0])); err != nil {
					t.Fatal(err)
				}
			}
			must(t, x, "while the base is installed", false)
			if err := h.MarkBaseComplete(); err != nil {
				t.Fatal(err)
			}
			must(t, x, "a base that no checkpoint has seen", false)
			if _, err := x.s.Sync(); err != nil {
				t.Fatal(err)
			}
			cut(t, x)
			must(t, x, "after the checkpoint", true)
		}},
		{"dirty after a failed checkpoint", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			sbFillOne(t, x.s, first+1)
			mustSyncFlush(t, x.s)
			x.f.mu.Lock()
			x.f.failPut = errFakeRemoteDown
			x.f.mu.Unlock()
			if _, err := x.l.Cut(sbShort(t)); err == nil {
				t.Fatal("setup: the checkpoint did not fail")
			}
			must(t, x, "after the failed checkpoint", false)
			x.f.mu.Lock()
			x.f.failPut = nil
			x.f.mu.Unlock()
			if err := sbZero(x.s, c, 1); err != nil {
				t.Fatal(err)
			}
			cut(t, x)
			must(t, x, "after a trim and the next one", true)
		}},
		{"a checkpoint is running", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			sbFillOne(t, x.s, 0)
			if err := sbZero(x.s, c, 1); err != nil {
				t.Fatal(err)
			}
			entered, release := holdPuts(t, x.f)
			done := startCapture(t, x.l)
			waitKey(t, entered, "the upload of chunk 0")
			must(t, x, "while the checkpoint that read it runs", false)
			release()
			if err := waitErr(t, done, "the checkpoint"); err != nil {
				t.Fatal(err)
			}
			must(t, x, "after it", true)
		}},
		{"a commit without an answer", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			must(t, x, "setup", true)
			sbFillOne(t, x.s, 0)
			x.f.mu.Lock()
			x.f.casModes = []fakeCASMode{casUnknownNotApplied}
			x.f.mu.Unlock()
			if _, err := x.l.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
				t.Fatalf("setup: the checkpoint returned %v", err)
			}
			must(t, x, "while the answer is open", false)
			for i := 0; i < 3; i++ {
				if _, err := x.l.Cut(ctTimeout(t)); err == nil {
					break
				}
			}
			must(t, x, "after it is settled", true)
		}},
		{"the layer is closed", func(t *testing.T, j sbJudge) {
			x := served(t, j)
			must(t, x, "setup", true)
			_ = x.l.Close()
			must(t, x, "after the close", false)
		}},
	} {
		t.Run(g.name, func(t *testing.T) {
			sbEachJudge(t, g.run)
		})
	}
}
