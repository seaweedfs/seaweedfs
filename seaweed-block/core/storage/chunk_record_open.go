package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// openChunkRecordV11 opens the layer's chunk record on the draft v1.1 store
// format (chunkV11Format), at attach, after the engine's presence state is
// built and before the hooks publish. attach holds s.captureMu; the store's
// upgrade steps take it themselves, so it is released around them and taken
// again, and the BASE state is checked once more after.
//
//   - AN UNMARKED STORE IS UPGRADED ONCE, by the store's one-way upgrade
//     (upgradeChunkRecord): its per-block coverage is seeded from the legacy
//     presence file and the log's unapplied entries, the record's pages are
//     written from that coverage, both descriptor slots are fenced, the
//     record's header completes it, and .chunkpresence is removed. The
//     engine's presence is saved to the file first: a fresh-from-HEAD attach
//     holds its absence only in memory, and the upgrade reads the file.
//   - A MARKED STORE OPENS FROM ITS RECORD: a record left incomplete is
//     completed again from the store's bits (never the file); then each chunk
//     whose store position is above its page's is Changed with the store's
//     coverage, a damaged page's chunks are Rebuilt from it, and the engine's
//     absence and local blocks are taken from the record and the store's bits.
//
// The returned shadow drives a record whose pages are written on their own
// schedule (page I/O on).
func (l *chunkLayerImpl) openChunkRecordV11() (*chunkRecordShadow, error) {
	s := l.s
	dir := chunkRecordDir(s.path)
	marked, epoch := s.ChunkStateMarker()
	if !marked {
		epoch = l.cfg.Epoch
		if err := l.persistPresenceEach(l.attachProgress.add); err != nil {
			return nil, err
		}
	}
	// The coverage initialization runs with extent draining held (a provider
	// holds it from before recovery; attach releases it once the hooks
	// publish). The store marks its bits at WAL insert and replay, so a layer
	// attached without the hold takes it here.
	s.drainHeld.Store(true)
	s.captureMu.Unlock()
	// The upgrade is taken at a synced store position (the coverage view and
	// the pages are valid through it).
	_, err := s.Sync()
	if err == nil {
		seed := &upgradeSeed{proof: l.cfg.CleanStop, head: l.head, ref: l.headRef, zero: l.zeroChunkSum()}
		err = upgradeChunkRecordSeeded(l.ctx, s, epoch, seed, l.attachProgress.add)
	}
	// A store this start created is born v1.1: there is nothing to
	// compare (every chunk known-zero or absent), so its compare record is
	// written as done and the upgrade pass never runs for it, on this start
	// or a later one. A crash before this write leaves the upgrade's first
	// cursor, and the next start runs the pass (conservative).
	if err == nil && l.cfg.CreatedThisStart {
		err = writeCompletedUpgradePassCursor(chunkRecordDir(s.path), epoch, l.numChunks)
	}
	if h := testAfterChunkRecordUpgrade; h != nil {
		h() // tests: the upgrade returned, the barrier is still released
	}
	s.captureMu.Lock()
	if err != nil {
		return nil, fmt.Errorf("storage: chunk record upgrade: %w", err)
	}
	// While the barrier was released, the store may have begun to close (its
	// Close takes this barrier and shuts attachment for good): nothing is
	// published, no writer started.
	if s.attachClosed {
		return nil, errChunkLayerClosed
	}
	if s.v3.pub.current().BaseState == BaseInstalling {
		return nil, ErrBaseIncomplete
	}
	return l.loadChunkRecordV11(dir, epoch)
}

// errChunkRecordUnusable: a marked store's record could not be used and is
// rebuilt from the store's coverage.
var errChunkRecordUnusable = errors.New("storage: chunk record not usable")

// loadChunkRecordV11 builds the record from a marked store's pages and
// takes the engine's absence and local blocks from it.
func (l *chunkLayerImpl) loadChunkRecordV11(dir string, epoch uint64) (*chunkRecordShadow, error) {
	s := l.s
	storePos, _, _ := s.Boundaries()
	ld, err := loadChunkRecord(dir, l.numChunks, true, epoch, storePos)
	if err != nil {
		return nil, err
	}
	segs := chunkRecordSegments(l.numChunks)
	kinds := make([]chunkkernel.Kind, l.numChunks)
	hashes := make([][32]byte, l.numChunks)
	valid := make([]uint64, segs)
	changedAtOpen := make([]bool, segs)
	rebuilt := map[uint64]bool{}
	if ld.Discarded != "" {
		// Nothing of the record is trusted: every chunk is rebuilt from the
		// store's coverage.
		for seg := uint64(0); seg < segs; seg++ {
			rebuilt[seg] = true
		}
	}
	for _, seg := range ld.Damaged {
		rebuilt[seg] = true
	}
	for seg := uint64(0); seg < segs; seg++ {
		p := ld.Pages[seg]
		if rebuilt[seg] || p == nil {
			rebuilt[seg] = true
			continue
		}
		valid[seg] = max(ld.Header.G, p.ValidThrough)
		for i, e := range p.Entries {
			c := seg*chunkRecordSegment + uint64(i)
			k, err := chunkRecordKind(e.State)
			if err != nil {
				return nil, err
			}
			kinds[c], hashes[c] = k, e.Hash
		}
	}
	// Judge each chunk against the store: Changed above its page, Rebuilt
	// on a damaged page, with the coverage the store's bits give.
	s.mu.RLock()
	for c := uint64(0); c < l.numChunks; c++ {
		if c%chunkRecordSegment == 0 && c > 0 {
			l.attachProgress.add(chunkRecordSegment) // the chunks judged so far, a page at a time
		}
		seg := c / chunkRecordSegment
		e := s.v3.mapEntries.at(int(c))
		ev := chunkkernel.Event("")
		switch {
		case rebuilt[seg]:
			ev, kinds[c] = chunkkernel.Rebuilt, chunkkernel.Absent
		case e.LSN > valid[seg]:
			ev = chunkkernel.Changed
		default:
			continue
		}
		res, _, err := chunkkernel.Step(chunkkernel.State{Kind: kinds[c]}, ev, chunkkernel.Arg{Value: localBitsArg(e.Local)})
		if err != nil {
			s.mu.RUnlock()
			return nil, err
		}
		kinds[c], hashes[c] = res.State.Kind, [32]byte{}
		changedAtOpen[seg] = true
	}
	if rem := l.numChunks % chunkRecordSegment; rem != 0 {
		l.attachProgress.add(rem)
	} else if l.numChunks > 0 {
		l.attachProgress.add(chunkRecordSegment)
	}
	// The engine's absence and local blocks, from the record and the bits.
	l.stMu.Lock()
	l.absent, l.localBlocks = map[uint64]bool{}, map[uint64]bool{}
	for c := uint64(0); c < l.numChunks; c++ {
		if kinds[c] != chunkkernel.Absent && kinds[c] != chunkkernel.Partial {
			continue
		}
		l.absent[c] = true
		l.absentGen[c]++
		for b := uint64(0); b < l.chunkBlocks; b++ {
			if s.v3.mapEntries.at(int(c)).Local.has(b) {
				l.localBlocks[c*l.chunkBlocks+b] = true
			}
		}
	}
	l.presenceVer++
	l.savedPresVer = l.presenceVer
	l.stMu.Unlock()
	s.mu.RUnlock()
	for seg := range rebuilt {
		valid[seg] = 0
	}
	sh := &chunkRecordShadow{zeroSum: l.zeroChunkSum(), version: l.chunkVersion, v11: true}
	for seg := range rebuilt {
		if first := seg * chunkRecordSegment; !sh.rebuilt || first < sh.cursorBack {
			sh.cursorBack, sh.rebuilt = first, true
		}
	}
	sh.applied.Store(storePos)
	rec, err := newChunkRecordRuntime(dir, l.numChunks, epoch, sh.applied.Load, kinds, hashes, valid, ld.Header.G, changedAtOpen)
	if err != nil {
		return nil, err
	}
	rec.holdFills = true
	// A page is stamped with the position its content includes, and the WAL
	// is made durable through it before the page is written: a crash cannot
	// drop a write (or reuse its LSN) under a page that shows it.
	rec.durable = s.v3.wack.Load
	rec.wrote = s.noteLocalSync
	rec.syncThrough = func(pos uint64) error {
		if s.v3.wack.Load() >= pos {
			return nil
		}
		if _, err := s.Sync(); err != nil {
			return fmt.Errorf("storage: chunk record: sync the WAL before a page: %w", err)
		}
		if w := s.v3.wack.Load(); w < pos {
			return fmt.Errorf("storage: chunk record: WAL durable through %d, a page needs %d", w, pos)
		}
		return nil
	}
	sh.rec = rec
	return sh, nil
}

// testAfterChunkRecordUpgrade runs (tests only) after the upgrade returns
// and before the attach takes its barrier back.
var testAfterChunkRecordUpgrade func()

// markChunksLocal is the store's batched mark (a test can count the calls).
var markChunksLocal = (*WALStore).MarkChunksLocal

// markFills makes the record's held fills durable in the store's bits with
// one publication for the batch, then lets their pages claim the filled
// state. It runs before each page-write round, outside every engine and
// record lock (the store call takes the store's own locks).
//
// It holds markMu from the snapshot of held fills through Marked: an evict
// (which holds markMu across its absent page and its clear) cannot fall
// between them, so a mark never lands on a chunk evicted after its
// snapshot. A held fill's chunk is HP until a write or an evict ends the
// hold; a refill needs an evict first. So under markMu Marked releases only
// the holds this batch marked.
func (l *chunkLayerImpl) markFills(sh *chunkRecordShadow) error {
	l.markMu.Lock()
	defer l.markMu.Unlock()
	batch := sh.rec.Unmarked()
	if len(batch) == 0 {
		return nil
	}
	if err := markChunksLocal(l.s, batch); err != nil {
		return err
	}
	sh.rec.Marked(batch)
	return nil
}

// localBitsArg is a kernel coverage argument from a chunk's local bits.
func localBitsArg(b *chunkLocalBits) string {
	switch {
	case b == nil || b.count() == 0:
		return "none"
	case b.all || b.count() == b.blocks:
		return "all"
	}
	return "some"
}

func (l *chunkLayerImpl) zeroChunkSum() [32]byte { return sha256Zero(int(l.chunkBlocks) * l.blockSize) }

// writeDueLoop writes the record's due pages on their own schedule until the
// layer stops. Close flushes what is left.
func (l *chunkLayerImpl) writeDueLoop(ctx context.Context, sh *chunkRecordShadow) {
	defer l.wg.Done()
	t := newRecordTicker()
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if err := l.markFills(sh); err != nil {
				l.recordPageError(err) // the fills stay held; their pages say the state before them
			}
			if err := sh.rec.WriteDue(now); err != nil {
				l.recordPageError(err)
			}
		}
	}
}

// chunkRecordTick is how often the layer asks the record for due pages;
// each page's own trigger (its count or age) decides whether it is written.
const chunkRecordTick = 5 * time.Second

func newRecordTicker() *time.Ticker { return time.NewTicker(chunkRecordTick) }

func sha256Zero(n int) [32]byte { return sha256.Sum256(make([]byte, n)) }

// recordPageError logs a failed page or header write. The page stays dirty
// and is written again on its next turn; nothing the engine decides reads
// the pages while the record is a shadow.
func (l *chunkLayerImpl) recordPageError(err error) {
	log.Printf("level=WARN storage: chunk record page write: %v", err)
}
