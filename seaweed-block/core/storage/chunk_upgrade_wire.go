package storage

import (
	"context"
	"crypto/sha256"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// The upgrade compare pass in a running layer. After a v1.0 store's upgrade
// with no clean-stop seed every whole local chunk is unknown; the attach runs
// the pass (chunk_upgrade_pass.go), which compares each with HEAD and
// persists its cursor as it goes. A stop never waits for it: the next attach
// resumes at the persisted cursor. Until it has ended, every request that
// seals or publishes (a cut, a snapshot, a backup, a sealing detach) is
// refused with ErrUpgradePassInProgress, which carries the progress, and the
// pass runs at full rate from then on.

// UpgradePassStatus is the pass's state as holder status reports it: none
// (the store needs no pass), seeded (a clean-stop seed made every chunk
// known at the upgrade), running, done, or failed (Outcome says why).
// Compared counts the chunks the pass found unknown and compared; Total is
// the chunks it walks. It is carried across a stop by the pass's cursor.
type UpgradePassStatus struct {
	State    string // none, seeded, running, done or failed; carried across a stop (read the status, never the pass's cursor file)
	Compared uint64 // chunks the pass found unknown and compared, across stops
	Total    uint64 // chunks the pass walks
	// Superseded counts chunks written during their own compare (in this
	// process): not hashed, not counted as compared; each is dirty and the
	// next cut takes it as any written chunk.
	Superseded uint64
	Outcome    string `json:",omitempty"` // why a failed pass stopped; while the pass has not ended a cut, snapshot, backup or sealing detach is refused with code in_progress
}

// startUpgradePass decides the pass at attach and starts it when work
// remains: a persisted cursor resumes it (or reports it done); with no cursor
// it starts only if the record holds an unknown chunk. upgradedNow says the
// store was upgraded by this attach (for the seeded state). Owner: the
// layer's attach; the pass runs on the layer's context and wait group.
// prepareUpgradePass decides whether a compare pass runs and, for a page
// rebuilt at open, rewinds its cursor durably. The attach calls it before
// anything can write the record's pages (the hooks, the due loop): a rebuilt
// page republished as valid before the rewind is durable would hide the
// damage from the next open after a crash, and the rewind with it.
func (l *chunkLayerImpl) prepareUpgradePass(upgradedNow bool) error {
	sh := l.shadow
	if sh == nil || !sh.v11 || upgradePassTestDisabled {
		return nil
	}
	dir := chunkRecordDir(l.s.path)
	_, epoch := l.s.ChunkStateMarker()
	_, statErr := os.Stat(filepath.Join(dir, upgradePassCursorName))
	if statErr != nil && !os.IsNotExist(statErr) {
		return statErr
	}
	// No unknown chunk and no rebuilt page: nothing to compare, so no pass and
	// no hold on cuts, cursor or not (a fresh or empty store's chunks are
	// absent, not unknown). No cursor: a pass starts only after an unseeded
	// upgrade by this attach (its chunks are unknown) or when a page was
	// rebuilt at open. Chunks unknown only because they were written are
	// dirty: cuts take them.
	// A store this start created has never held data: its chunks are all
	// zero, known to need no compare (unknown only because the upgrade had no
	// seed); the first cut takes them as candidates. Its compare record was
	// written done at creation, so a restart before that cut finds the pass
	// ended and compares nothing.
	_, anyU := sh.firstUnknown()
	createdNow := upgradedNow && l.cfg.CreatedThisStart
	if (!anyU && !sh.rebuilt) || (createdNow && !sh.rebuilt) || (os.IsNotExist(statErr) && !upgradedNow && !sh.rebuilt) {
		state := "none"
		if upgradedNow && l.cfg.CleanStop != nil {
			state = "seeded"
		}
		l.stMu.Lock()
		l.passStatus = UpgradePassStatus{State: state, Total: l.numChunks}
		l.stMu.Unlock()
		return nil
	}
	p, err := newUpgradePass(dir, epoch, l.numChunks, sh.rec, l.upgradeCompare)
	if err != nil {
		return err
	}
	p.wrote = l.s.noteLocalSync
	// A page rebuilt at open (damage, a stale page) left its chunks unknown
	// again, possibly behind the persisted cursor or a pass that had ended:
	// the cursor goes back, durably, to the first chunk of the earliest
	// rebuilt page (the kernel's cursor_back) before any request is admitted.
	if sh.rebuilt {
		if h := upgradeRewindTestHook; h != nil {
			h()
		}
		if err := p.Rewind(sh.cursorBack); err != nil {
			return err
		}
	}
	if d := upgradePassTestInterval; d > 0 {
		p.interval = d
	}
	if n := upgradePassTestPersistEvery; n > 0 {
		p.persistEvery = n
	}
	l.stMu.Lock()
	l.pass = p
	l.stMu.Unlock()
	return nil
}

// runUpgradePass starts the pass prepareUpgradePass set up, once the attach
// has started the record's publisher.
func (l *chunkLayerImpl) runUpgradePass() {
	l.stMu.Lock()
	p := l.pass
	l.stMu.Unlock()
	if p == nil || p.Admit() == nil {
		return // no pass, or it ended before this attach
	}
	l.wg.Add(1)
	go func() {
		defer l.wg.Done()
		err := p.Run(l.ctx)
		if err != nil && l.ctx.Err() != nil {
			// A stop: the pages of every chunk compared so far are written
			// through and the cursor persisted (at most persistEvery chunks
			// of work), so the next attach resumes there. The stop waits
			// for this, never for the rest of the pass.
			if err := p.advance(); err != nil {
				log.Printf("level=WARN storage: upgrade compare pass: cursor at stop: %v", err)
			}
			return
		}
		if err != nil {
			l.stMu.Lock()
			l.passErr = err
			l.stMu.Unlock()
			log.Printf("level=WARN storage: upgrade compare pass stopped: %v", err)
		}
	}()
}

// upgradePassTestInterval, set by tests only, slows the pass (a pause between
// chunks) so a test can act while it runs; upgradePassTestPersistEvery
// persists its cursor more often; upgradeCompareTestHook sees each chunk the
// pass compares.
var (
	upgradePassTestDisabled     bool // tests of the upgrade itself: the state it leaves, no pass after it
	upgradePassTestInterval     time.Duration
	upgradePassTestPersistEvery uint64
	upgradeCompareTestHook      func(ctx context.Context, idx uint64)
	upgradeRewindTestHook       func()
	dueLoopStartTestHook        func() // the attach is about to start the record's due loop
	upgradeAfterReadTestHook    func(idx uint64)
)

// upgradeCompare compares one chunk with HEAD for the pass: an unknown local
// chunk is read and hashed, and its record takes the hash (and HEAD's
// publication when HEAD names that hash), the same transitions a cut's
// compare makes. It reports whether the chunk was unknown.
func (l *chunkLayerImpl) upgradeCompare(ctx context.Context, idx uint64) (bool, error) {
	sh := l.shadow
	if sh == nil || sh.rec.Kind(idx) != chunkkernel.Unknown {
		return false, nil
	}
	l.stMu.Lock()
	absent := l.absent[idx]
	version := l.chunkVersion(idx)
	base := l.cutBaseLocked(map[uint64]bool{idx: true})
	l.stMu.Unlock()
	if absent {
		return false, nil // not local: nothing to compare
	}
	if h := upgradeCompareTestHook; h != nil {
		h(ctx, idx)
	}
	data, err := l.readChunk(idx)
	if err != nil {
		return false, err
	}
	if h := upgradeAfterReadTestHook; h != nil {
		h(idx)
	}
	c := capturedChunk{idx: idx, version: version, data: data, sum: sha256.Sum256(data), zero: isAllZero(data)}
	sh.hashed(c, func() uint64 { return l.chunkVersion(idx) }, base)
	// Superseded by a write: a write since the read leaves the chunk unknown
	// (the record refused the stale version's hash). The premise: during the
	// pass only the write path moves a chunk's version, and a write marks the
	// chunk dirty (chunkMut), so the next cut takes it as any written chunk,
	// also after a restart (the write is in the WAL). It is not counted as
	// compared.
	if sh.rec.Kind(idx) == chunkkernel.Unknown {
		l.passSuperseded.Add(1)
		return false, nil
	}
	return true, nil
}

// admitUpgradePass refuses a request that seals or publishes while the pass
// has not ended (typed, with its progress) and hurries the pass from then on.
func (l *chunkLayerImpl) admitUpgradePass() error {
	l.stMu.Lock()
	p := l.pass
	l.stMu.Unlock()
	if p == nil {
		return nil
	}
	err := p.Admit()
	if err != nil {
		l.passHurry.Do(func() { _ = p.Hurry() }) // released never: the pass ends
	}
	return err
}

// upgradePassStatusLocked is the pass's status for Stats. Caller holds stMu.
func (l *chunkLayerImpl) upgradePassStatusLocked() UpgradePassStatus {
	if l.pass == nil {
		return l.passStatus
	}
	compared, total, done := l.pass.progress()
	st := UpgradePassStatus{State: "running", Compared: compared, Total: total, Superseded: l.passSuperseded.Load()}
	switch {
	case l.passErr != nil:
		st.State, st.Outcome = "failed", l.passErr.Error()
	case done:
		st.State = "done"
	}
	return st
}

// firstUnknown is the record's first unknown chunk, if any (O(S), once at
// attach).
func (s *chunkRecordShadow) firstUnknown() (uint64, bool) {
	s.rec.mu.Lock()
	defer s.rec.mu.Unlock()
	for i, code := range s.rec.kinds {
		if kindByCode[code] == chunkkernel.Unknown {
			return uint64(i), true
		}
	}
	return 0, false
}
