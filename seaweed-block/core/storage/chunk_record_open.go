package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// openChunkRecordV11 opens the layer's chunk record on the draft v1.1 store
// format (chunkV11Format), at attach, after the engine's presence state is
// built and before the hooks publish. attach holds s.captureMu; the upgrade
// releases it around the store's coverage initialization (which takes it)
// and checks again after that no BASE transition began meanwhile.
//
//   - AN UNMARKED STORE IS UPGRADED ONCE: the store's per-block coverage is
//     seeded from the legacy presence, the record's pages are written from
//     the engine's state, the store fences both descriptor slots, the record
//     header completes the record, and .chunkpresence is removed. A crash at
//     any step repeats the upgrade (an unmarked store discards the pages; a
//     marked one without a header completes them again).
//   - A MARKED STORE OPENS FROM ITS RECORD: each chunk whose store position
//     is above its page's is Changed with the store's coverage, a damaged
//     page's chunks are Rebuilt from it, and the engine's absence and local
//     blocks are taken from the record and the store's bits.
//
// The returned shadow drives a record whose pages are written on their own
// schedule (page I/O on).
func (l *chunkLayerImpl) openChunkRecordV11() (*chunkRecordShadow, error) {
	s := l.s
	dir := chunkRecordDir(s.path)
	marked, epoch := s.ChunkStateMarker()
	if !marked {
		epoch = l.cfg.Epoch
	}
	if _, err := readChunkRecordHeader(dir); !marked || err != nil {
		if err := l.upgradeChunkRecordV11(dir, epoch); err != nil {
			return nil, fmt.Errorf("storage: chunk record upgrade: %w", err)
		}
	}
	// A crash after the record completed and before .chunkpresence was
	// removed leaves it; a marked store never reads it again.
	if err := os.Remove(l.presencePath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	return l.loadChunkRecordV11(dir, epoch)
}

// upgradeChunkRecordV11 runs the one-way upgrade. Caller holds s.captureMu,
// which is released around the store's initialization and taken again.
func (l *chunkLayerImpl) upgradeChunkRecordV11(dir string, epoch uint64) error {
	s := l.s
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	seed := func(chunk, blocks uint64) (ChunkCoverageSeed, error) {
		l.stMu.Lock()
		defer l.stMu.Unlock()
		if !l.absent[chunk] {
			return ChunkCoverageSeed{All: true}, nil
		}
		var local []uint64
		for b := uint64(0); b < blocks; b++ {
			if l.localBlocks[chunk*l.chunkBlocks+b] {
				local = append(local, b)
			}
		}
		return ChunkCoverageSeed{Blocks: local}, nil
	}
	prepare := func(view ChunkCoverageReader) error {
		snap, ok := view.(chunkCoverageSnapshot)
		if !ok {
			return errors.New("storage: chunk record upgrade: unexpected coverage view")
		}
		kinds, hashes := l.engineRecordState()
		return writeChunkRecordPages(dir, kinds, hashes, snap.position, l.attachProgress.add)
	}
	// The coverage initialization runs with extent draining held (a
	// provider holds it from before recovery; attach releases it once the
	// hooks publish). The store's bits are marked at WAL insert and replay,
	// so a layer attached without the hold takes it here.
	s.drainHeld.Store(true)
	// Both store steps take s.captureMu themselves (the coverage
	// initialization and the fence the record's completion runs).
	s.captureMu.Unlock()
	// The upgrade is taken at a synced store position (the coverage view and
	// the pages are valid through it): writes recovered or assigned before
	// attach are synced first.
	_, err := s.Sync()
	if err == nil {
		err = s.InitializeChunkCoverage(l.ctx, epoch, seed, prepare)
	}
	if err == nil {
		err = completeChunkRecord(s, dir, epoch, l.numChunks)
	}
	s.captureMu.Lock()
	if err != nil {
		return err
	}
	if s.v3.pub.current().BaseState == BaseInstalling {
		return ErrBaseIncomplete
	}
	if err := os.Remove(l.presencePath()); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return l.syncDirFn(filepath.Dir(l.presencePath()))
}

// engineRecordState is the record the engine's state implies (the shadow's
// attach rule): an absent chunk is A, or P with a local block or as a
// candidate; a present candidate is U; any other chunk holds HEAD's bytes.
func (l *chunkLayerImpl) engineRecordState() ([]chunkkernel.Kind, [][32]byte) {
	zero := l.zeroChunkSum()
	cands := l.captureCandidates()
	l.stMu.Lock()
	defer l.stMu.Unlock()
	for idx := range l.dirty {
		cands[idx] = true
	}
	kinds := make([]chunkkernel.Kind, l.numChunks)
	hashes := make([][32]byte, l.numChunks)
	for i := uint64(0); i < l.numChunks; i++ {
		switch {
		case l.absent[i] && (l.chunkHasLocalLocked(i) || cands[i]):
			kinds[i] = chunkkernel.Partial
		case l.absent[i]:
			kinds[i] = chunkkernel.Absent
		case l.allDirty || cands[i]:
			kinds[i] = chunkkernel.Unknown
		default:
			kinds[i] = chunkkernel.HashPublished
			hashes[i] = zero
			if ref, ok := l.head.Chunks[i]; ok {
				hashes[i] = ref.SHA256
			}
		}
	}
	return kinds, hashes
}

// writeChunkRecordPages writes every page of kinds and hashes, valid
// through pos, reporting each page's entries (attach progress: volume-sized
// work reports as it completes, a page at a time).
func writeChunkRecordPages(dir string, kinds []chunkkernel.Kind, hashes [][32]byte, pos uint64, progress func(uint64)) error {
	chunks := uint64(len(kinds))
	for seg := uint64(0); seg < chunkRecordSegments(chunks); seg++ {
		p := &chunkRecordPage{Segment: seg, ValidThrough: pos, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(chunks, seg))}
		for i := range p.Entries {
			c := seg*chunkRecordSegment + uint64(i)
			code, err := chunkRecordStateCode(kinds[c])
			if err != nil {
				return err
			}
			p.Entries[i] = chunkRecordEntry{State: code, Hash: hashes[c]}
			if isRecordCandidate(kinds[c]) {
				p.Candidates++
			}
		}
		if err := writeChunkRecordPage(dir, p); err != nil {
			return err
		}
		progress(uint64(len(p.Entries)))
	}
	return nil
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
		e := s.v3.mapEntries[c]
		ev := chunkkernel.Event("")
		switch {
		case rebuilt[seg]:
			ev, kinds[c] = chunkkernel.Rebuilt, chunkkernel.Absent
		case e.LSN > valid[seg]:
			ev = chunkkernel.Changed
		default:
			continue
		}
		res, _, err := chunkkernel.Step(chunkkernel.State{Kind: kinds[c]}, ev, chunkkernel.Arg{Value: coverageArg(e.Local)})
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
			if s.v3.mapEntries[c].Local.has(b) {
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
	sh.applied.Store(storePos)
	rec, err := newChunkRecordRuntime(dir, l.numChunks, epoch, sh.applied.Load, kinds, hashes, valid, ld.Header.G, changedAtOpen)
	if err != nil {
		return nil, err
	}
	rec.holdFills = true
	sh.rec = rec
	return sh, nil
}

// markChunksLocal is the store's batched mark (a test can count the calls).
var markChunksLocal = (*WALStore).MarkChunksLocal

// markFills makes the record's held fills durable in the store's bits with
// one publication for the batch, then lets their pages claim the filled
// state. It runs before each page-write round, outside every engine and
// record lock (the store call takes the store's own locks).
func (l *chunkLayerImpl) markFills(sh *chunkRecordShadow) error {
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

// coverageArg is a kernel coverage argument from a chunk's local bits.
func coverageArg(b *chunkLocalBits) string {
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
