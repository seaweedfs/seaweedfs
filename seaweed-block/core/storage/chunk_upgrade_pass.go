package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// The first compare after an upgrade, as a pass that survives restarts. After
// the upgrade every local chunk's hash is unknown; the pass walks the chunks
// in order with a cursor and compares each with HEAD. Its cursor is persisted
// only after the pages of every chunk behind it, a restart continues at the
// persisted cursor, and a page rebuilt after damage moves the cursor back to
// its first chunk.

// upgradePassOperation names the pass in a refusal and in status.
const upgradePassOperation = "upgrade_compare"

// ErrUpgradePassInProgress refuses a request that needs every chunk's hash
// known (a snapshot, a backup, a cut, a clean detach) while the pass runs.
// It is answered at once, with the pass's progress; nothing is lost and the
// request is repeated later.
type ErrUpgradePassInProgress struct {
	Compared uint64 // chunks compared by this pass (completed units only)
	Total    uint64 // chunks the pass walks
	Cursor   uint64 // the persisted cursor
}

func (e *ErrUpgradePassInProgress) Error() string {
	return fmt.Sprintf("in_progress: %s compared %d of %d chunks (cursor %d); kept: true", upgradePassOperation, e.Compared, e.Total, e.Cursor)
}

// upgradePassPages is the pass's view of the record pages: the pages of every
// chunk below end are written durably before the call returns.
type upgradePassPages interface {
	WriteThrough(end uint64) error
}

// upgradePassCompare compares one chunk with HEAD and applies the result to
// its state (equal: its hash is HEAD's; different: it stays a candidate). It
// reports whether the chunk was unknown, so that only real work counts.
type upgradePassCompare func(ctx context.Context, chunk uint64) (compared bool, err error)

const upgradePassCursorName = "pass-cursor"

var upgradePassCursorMagic = [8]byte{'S', 'W', 'U', 'P', 'C', 'U', 'R', '1'}

type upgradePassCursor struct {
	Epoch    uint64
	Next     uint64 // every chunk below Next has been compared and its page written
	Compared uint64
}

func encodeUpgradePassCursor(c upgradePassCursor) []byte {
	le := binary.LittleEndian
	b := append([]byte(nil), upgradePassCursorMagic[:]...)
	b = le.AppendUint64(b, c.Epoch)
	b = le.AppendUint64(b, c.Next)
	b = le.AppendUint64(b, c.Compared)
	return le.AppendUint32(b, crc32.Checksum(b, crc32cTable))
}

func decodeUpgradePassCursor(b []byte) (upgradePassCursor, error) {
	le := binary.LittleEndian
	if len(b) != 8+24+4 || [8]byte(b[:8]) != upgradePassCursorMagic ||
		crc32.Checksum(b[:32], crc32cTable) != le.Uint32(b[32:]) {
		return upgradePassCursor{}, errChunkRecordCheck
	}
	return upgradePassCursor{Epoch: le.Uint64(b[8:]), Next: le.Uint64(b[16:]), Compared: le.Uint64(b[24:])}, nil
}

// readUpgradePassCursor reads the persisted cursor for epoch. A missing or
// damaged cursor, or one of another epoch, starts the pass at chunk 0: that
// repeats work, never skips it.
// writeInitialUpgradePassCursor writes the pass's first cursor (nothing
// compared yet) for epoch, unless a cursor is already there (a re-run of the
// upgrade keeps the progress it finds).
func writeInitialUpgradePassCursor(dir string, epoch uint64) error {
	if _, err := os.Stat(filepath.Join(dir, upgradePassCursorName)); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return err
	}
	return writeChunkRecordFile(dir, upgradePassCursorName, encodeUpgradePassCursor(upgradePassCursor{Epoch: epoch}))
}

// writeCompletedUpgradePassCursor writes a completed pass cursor for epoch
// (every chunk behind it, nothing compared): the record of a store created
// at level 1, which is born v1.1 and never runs the upgrade compare.
func writeCompletedUpgradePassCursor(dir string, epoch, chunks uint64) error {
	return writeChunkRecordFile(dir, upgradePassCursorName, encodeUpgradePassCursor(upgradePassCursor{Epoch: epoch, Next: chunks}))
}

func readUpgradePassCursor(dir string, epoch uint64) (upgradePassCursor, error) {
	b, err := os.ReadFile(filepath.Join(dir, upgradePassCursorName))
	if errors.Is(err, os.ErrNotExist) {
		return upgradePassCursor{Epoch: epoch}, nil
	}
	if err != nil {
		return upgradePassCursor{}, fmt.Errorf("storage: upgrade pass: %w", err)
	}
	c, err := decodeUpgradePassCursor(b)
	if err != nil || c.Epoch != epoch {
		return upgradePassCursor{Epoch: epoch}, nil
	}
	return c, nil
}

// ErrUpgradePassRunning refuses a second walker: one Run at a time.
var ErrUpgradePassRunning = errors.New("storage: upgrade pass: already running")

// ErrUpgradePassStarted refuses a rewind after Run has started on this pass:
// a page is rebuilt, and the cursor moved back, only at open.
var ErrUpgradePassStarted = errors.New("storage: upgrade pass: rewind after the pass started; rewinds happen at open")

// noRewind marks no rewind outstanding.
const noRewind = ^uint64(0)

// upgradePass runs the pass. One Run at a time walks the chunks; Admit and
// Hurry may be called from anywhere.
//
// REWINDS HAPPEN AT OPEN. A page found damaged at open (during recovery) is
// rebuilt from the store's bitmap and the pass is rewound to its first chunk,
// before Run starts; Rewind after Run has started is refused. A page found
// damaged while the process lives is rewritten from memory, which is the
// truth then, with no cursor change: nothing is lost and no known hash is
// thrown away.
//
// THE CURSOR RULE. The persisted cursor is only ever min(the earliest rewind
// not yet published, the last position whose pages were written through), and
// no page is written while a rewind below the persisted cursor is
// unpublished. So every chunk behind the persisted cursor was compared and
// its page written, or its page is still damaged on disk (found again at the
// next open). A rebuilt page is written by the caller only after Rewind has
// returned nil.
//
// A FAILED REWIND LATCHES THE PASS. If a rewind's cursor cannot be written,
// Rewind, Run and every page write through the pass are refused and Admit
// keeps refusing until the store is opened again: the volume does not serve
// on a cursor past a rebuilt, unknown chunk.
//
// Every field after construction is guarded by mu.
type upgradePass struct {
	dir     string
	chunks  uint64
	pages   upgradePassPages
	compare upgradePassCompare
	// interval is the pause between two chunks (the rate limit); zero runs
	// at full rate. persistEvery is how many chunks pass between two
	// persisted cursors.
	interval     time.Duration
	persistEvery uint64

	mu      sync.Mutex
	cur     upgradePassCursor // the persisted cursor
	next    uint64            // the next chunk to compare, in memory
	wt      uint64            // the last position written through (lowered by a rewind)
	rew     uint64            // the earliest rewind not yet published, or noRewind
	pending uint64            // chunks compared since the persisted cursor (work, not position)
	since   uint64            // chunks walked since the last write-through
	done    bool
	running bool
	started bool
	failed  error // a rewind's cursor could not be written: latched until reopen
	hurry   int   // requests waiting: the pass runs at full rate

	wrote func(error) error // told how each write of the cursor ended, and returns that
}

func newUpgradePass(dir string, epoch, chunks uint64, pages upgradePassPages, compare upgradePassCompare) (*upgradePass, error) {
	c, err := readUpgradePassCursor(dir, epoch)
	if err != nil {
		return nil, err
	}
	if c.Next > chunks {
		c = upgradePassCursor{Epoch: epoch}
	}
	return &upgradePass{dir: dir, chunks: chunks, pages: pages, compare: compare, persistEvery: 64,
		cur: c, next: c.Next, wt: c.Next, rew: noRewind, done: c.Next == chunks, wrote: func(err error) error { return err }}, nil
}

// progress is the pass's work and whether it has ended: the chunks compared
// (persisted, plus those since the persisted cursor), and the chunks it walks.
func (p *upgradePass) progress() (compared, total uint64, done bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cur.Compared + p.pending, p.chunks, p.done
}

// Admit answers a request that needs every chunk's hash known: nil once the
// pass has ended, else the typed refusal with its progress.
func (p *upgradePass) Admit() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.done {
		return nil
	}
	return &ErrUpgradePassInProgress{Compared: p.cur.Compared, Total: p.chunks, Cursor: p.cur.Next}
}

// Hurry marks a request as waiting for the pass: it runs without its pause
// until the returned function is called.
func (p *upgradePass) Hurry() func() {
	p.mu.Lock()
	p.hurry++
	p.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			p.mu.Lock()
			p.hurry--
			p.mu.Unlock()
		})
	}
}

// Rewind moves the pass back to chunk, the first chunk of a page rebuilt at
// open; it is refused once Run has started on this pass. Admission closes and
// the rewind is recorded as outstanding before the cursor is written; a
// failed write keeps it outstanding, so the first page write publishes it
// first. The caller writes the rebuilt page only after Rewind returns nil.
func (p *upgradePass) Rewind(chunk uint64) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.failed != nil {
		return p.failed
	}
	if p.started {
		return ErrUpgradePassStarted
	}
	if chunk >= p.next && chunk >= p.cur.Next && p.rew == noRewind {
		return nil
	}
	p.done = false
	p.next = min(p.next, chunk)
	p.rew = min(p.rew, chunk)
	p.wt = min(p.wt, chunk)
	p.since = 0
	if err := p.publishLocked(false); err != nil {
		p.failed = fmt.Errorf("storage: upgrade pass: rewind to %d not persisted; reopen the store: %w", chunk, err)
		return p.failed
	}
	return nil
}

// publishLocked writes the cursor of the rule: min(rew, wt). On success the
// outstanding rewind is published.
func (p *upgradePass) publishLocked(addPending bool) error {
	c := p.cur
	c.Next = min(p.rew, p.wt)
	if addPending {
		c.Compared += p.pending
	}
	if c == p.cur && p.rew == noRewind {
		if addPending {
			p.pending = 0
		}
		return nil
	}
	if err := p.wrote(writeChunkRecordFile(p.dir, upgradePassCursorName, encodeUpgradePassCursor(c))); err != nil {
		return err
	}
	p.cur, p.rew = c, noRewind
	if addPending {
		p.pending = 0
	}
	return nil
}

// advance writes through the walk position and then the cursor. An
// outstanding rewind is published first; until it is, no page is written.
func (p *upgradePass) advance() error {
	p.mu.Lock()
	if p.rew != noRewind {
		if err := p.publishLocked(false); err != nil {
			p.mu.Unlock()
			return err
		}
	}
	end := p.next
	p.mu.Unlock()
	if err := p.pages.WriteThrough(end); err != nil {
		return err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.wt, p.since = end, 0
	return p.publishLocked(true)
}

// Run walks the chunks from the walk position to the end. It returns when the
// pass has ended, ctx ends, or a compare or a write fails; a later Run on the
// same pass continues with the work it counted. A second Run while one walks
// is refused.
func (p *upgradePass) Run(ctx context.Context) error {
	p.mu.Lock()
	if p.failed != nil {
		p.mu.Unlock()
		return p.failed
	}
	if p.running {
		p.mu.Unlock()
		return ErrUpgradePassRunning
	}
	p.running, p.started = true, true
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		p.running = false
		p.mu.Unlock()
	}()
	for {
		p.mu.Lock()
		i, pause := p.next, p.interval
		if p.hurry > 0 {
			pause = 0
		}
		p.mu.Unlock()
		if i >= p.chunks {
			if err := p.advance(); err != nil {
				return err
			}
			p.mu.Lock()
			defer p.mu.Unlock()
			if p.cur.Next < p.chunks || p.rew != noRewind {
				return fmt.Errorf("storage: upgrade pass: ended with cursor %d of %d", p.cur.Next, p.chunks)
			}
			p.done = true
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		did, err := p.compare(ctx, i)
		if err != nil {
			return err
		}
		p.mu.Lock()
		if did {
			p.pending++
		}
		p.next = i + 1
		p.since++
		persist := p.since >= p.persistEvery
		p.mu.Unlock()
		if persist {
			if err := p.advance(); err != nil {
				return err
			}
		}
		if pause > 0 {
			t := time.NewTimer(pause)
			select {
			case <-ctx.Done():
				t.Stop()
				return ctx.Err()
			case <-t.C:
			}
		}
	}
}
