package storage

import (
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/chunkkernel"
)

// Kernel states as page bytes. Zero is never a state: a zeroed page fails.
var chunkRecordStateCodes = map[chunkkernel.Kind]uint8{
	chunkkernel.Absent:          1,
	chunkkernel.Partial:         2,
	chunkkernel.Unknown:         3,
	chunkkernel.HashUnpublished: 4,
	chunkkernel.HashPublished:   5,
}

func chunkRecordStateCode(k chunkkernel.Kind) (uint8, error) {
	c, ok := chunkRecordStateCodes[k]
	if !ok {
		return 0, fmt.Errorf("storage: chunk record: no code for kernel state %q", k)
	}
	return c, nil
}

func chunkRecordKind(code uint8) (chunkkernel.Kind, error) {
	for k, c := range chunkRecordStateCodes {
		if c == code {
			return k, nil
		}
	}
	return "", fmt.Errorf("%w: state code %d", errChunkRecordCheck, code)
}

var (
	// ErrChunkRecordStaleCommit refuses a commit whose captured hash is no
	// longer the chunk's: the chunk changed after its cut captured it.
	ErrChunkRecordStaleCommit = errors.New("storage: chunk record: commit of a hash the chunk no longer has")
	// ErrChunkRecordNoHash refuses a transition into a known hash without it.
	ErrChunkRecordNoHash = errors.New("storage: chunk record: a known hash needs the hash")
)

// chunkRecordRuntime is the record while the volume serves: every chunk's
// state in memory, changed only through the kernel, and the pages written on
// their own schedule, never tied to the store's checkpoint.
//
//   - Every applied or ignored event marks its chunk's page dirty: a write
//     that leaves the state as it was still moves the chunk's store position,
//     so the page must be written before the header's G passes it.
//   - An event whose effect is "page before bytes" (an evict) writes that page
//     before Apply returns; the caller drops the bytes after.
//   - Flush writes every dirty page, then the header with G = the applied
//     position read before the pages, and only when every page is clean
//     after them (pages before the header). A clean page keeps its own valid
//     position; it is valid through the larger of G and its own.
//   - THE APPLIED POSITION. Pages and G are valid through appliedPos(): the
//     store position through which the shell has applied every write to the
//     record. The shell raises it only after the Apply of each write at or
//     below it; a write synced but not yet applied is never claimed.
//   - Due says when the schedule asks for a Flush: maxEntries changed entries,
//     or maxAge since the first unwritten change.
//   - WriteThrough(end) writes the dirty pages of the chunks below end (the
//     upgrade pass persists its cursor after it).
//   - PAGES ARE PUBLISHED IN ORDER. pubMu is held across a page's snapshot
//     and its write, and across the header's write, so a write never lands
//     an older snapshot after a newer one. Lock order: pubMu, then mu.
//   - HASH EVIDENCE. A transition into a known hash needs the hash: Hash and
//     Fill take it from the caller; Commit takes the hash its cut captured
//     and is refused unless that is still the chunk's hash (a write and a new
//     hash after the capture make the commit stale). An ignored event keeps
//     the hash. A refusal changes nothing.
//   - appliedPos is called under mu; it must not call back into the record.
type chunkRecordRuntime struct {
	dir    string
	chunks uint64
	epoch  uint64
	// appliedPos: see THE APPLIED POSITION.
	appliedPos func() uint64

	maxEntries int
	maxAge     time.Duration

	testBeforePageWrite func(seg uint64) // tests only: runs outside mu, under pubMu, before a page write

	pubMu      sync.Mutex // see PAGES ARE PUBLISHED IN ORDER
	mu         sync.Mutex
	kinds      []chunkkernel.Kind
	hashes     [][32]byte
	valid      []uint64 // per segment: the position its page was last written valid through
	dirtyVer   []uint64 // per segment: moves on every change; zero is clean
	writtenVer []uint64 // per segment: the version last written
	changed    int
	firstDirty time.Time
}

func newChunkRecordRuntime(dir string, chunks, epoch uint64, appliedPos func() uint64, kinds []chunkkernel.Kind, hashes [][32]byte, valid []uint64) (*chunkRecordRuntime, error) {
	segs := chunkRecordSegments(chunks)
	if uint64(len(kinds)) != chunks || uint64(len(hashes)) != chunks || uint64(len(valid)) != segs {
		return nil, errors.New("storage: chunk record: runtime shape does not match the volume")
	}
	return &chunkRecordRuntime{dir: dir, chunks: chunks, epoch: epoch, appliedPos: appliedPos,
		maxEntries: 1000, maxAge: time.Minute,
		kinds: append([]chunkkernel.Kind(nil), kinds...), hashes: append([][32]byte(nil), hashes...),
		valid:    append([]uint64(nil), valid...),
		dirtyVer: make([]uint64, segs), writtenVer: make([]uint64, segs)}, nil
}

// Kind is a chunk's state.
func (r *chunkRecordRuntime) Kind(chunk uint64) chunkkernel.Kind {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.kinds[chunk]
}

// Apply runs one kernel event on a chunk. hash is the chunk's hash when the
// event records one (a Hash or a Fill that leaves the hash known). A refused
// event changes nothing and returns the kernel's caller defect.
func (r *chunkRecordRuntime) Apply(chunk uint64, ev chunkkernel.Event, arg chunkkernel.Arg, hash *[32]byte) (chunkkernel.Effect, error) {
	r.mu.Lock()
	if chunk >= r.chunks {
		r.mu.Unlock()
		return chunkkernel.None, fmt.Errorf("storage: chunk record: chunk %d out of range", chunk)
	}
	res, eff, err := chunkkernel.Step(chunkkernel.State{Kind: r.kinds[chunk]}, ev, arg)
	if err != nil {
		r.mu.Unlock()
		return chunkkernel.None, err
	}
	if res.Outcome == chunkkernel.Applied {
		known := res.State.Kind == chunkkernel.HashUnpublished || res.State.Kind == chunkkernel.HashPublished
		switch {
		case ev == chunkkernel.Commit:
			if hash == nil || *hash != r.hashes[chunk] {
				r.mu.Unlock()
				return chunkkernel.None, ErrChunkRecordStaleCommit
			}
		case known && (ev == chunkkernel.Hash || ev == chunkkernel.Fill):
			if hash == nil {
				r.mu.Unlock()
				return chunkkernel.None, ErrChunkRecordNoHash
			}
			r.hashes[chunk] = *hash
		case !known:
			r.hashes[chunk] = [32]byte{}
		}
		r.kinds[chunk] = res.State.Kind
	}
	seg := chunk / chunkRecordSegment
	r.dirtyVer[seg]++
	if r.changed == 0 {
		r.firstDirty = time.Now()
	}
	r.changed++
	r.mu.Unlock()
	if eff == chunkkernel.PageBeforeBytes {
		r.pubMu.Lock()
		defer r.pubMu.Unlock()
		if err := r.writeSegmentsLocked(seg, seg+1); err != nil {
			return eff, err
		}
	}
	return eff, nil
}

// Due reports whether the schedule asks for a Flush now.
func (r *chunkRecordRuntime) Due(now time.Time) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.changed >= r.maxEntries || (r.changed > 0 && now.Sub(r.firstDirty) >= r.maxAge)
}

// WriteThrough writes the dirty pages that hold a chunk below end.
func (r *chunkRecordRuntime) WriteThrough(end uint64) error {
	if end == 0 {
		return nil
	}
	last := (min(end, r.chunks) + chunkRecordSegment - 1) / chunkRecordSegment
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	return r.writeSegmentsLocked(0, last)
}

// Flush writes every dirty page, then, if no page was dirtied meanwhile, the
// header with G = the applied position read before the pages.
func (r *chunkRecordRuntime) Flush() error {
	r.pubMu.Lock()
	defer r.pubMu.Unlock()
	r.mu.Lock()
	g := r.appliedPos()
	r.mu.Unlock()
	if err := r.writeSegmentsLocked(0, chunkRecordSegments(r.chunks)); err != nil {
		return err
	}
	r.mu.Lock()
	clean := true
	for seg := range r.dirtyVer {
		if r.dirtyVer[seg] != r.writtenVer[seg] {
			clean = false
		}
	}
	if clean {
		r.changed = 0
	}
	r.mu.Unlock()
	if !clean {
		return nil // a page changed meanwhile: G stays until a Flush finds all clean
	}
	return writeChunkRecordFile(r.dir, chunkRecordHeaderName, encodeChunkRecordHeader(chunkRecordHeader{Epoch: r.epoch, Chunks: r.chunks, G: g}))
}

// writeSegmentsLocked writes the dirty pages of segments [from, to), with
// pubMu held. Each page is snapshotted under mu and written outside it; a
// change while it is written leaves the page dirty.
func (r *chunkRecordRuntime) writeSegmentsLocked(from, to uint64) error {
	for seg := from; seg < to; seg++ {
		r.mu.Lock()
		ver := r.dirtyVer[seg]
		if ver == r.writtenVer[seg] {
			r.mu.Unlock()
			continue
		}
		pos := r.appliedPos()
		p := &chunkRecordPage{Segment: seg, ValidThrough: pos, Entries: make([]chunkRecordEntry, chunkRecordSegmentLen(r.chunks, seg))}
		for i := range p.Entries {
			c := seg*chunkRecordSegment + uint64(i)
			code, err := chunkRecordStateCode(r.kinds[c])
			if err != nil {
				r.mu.Unlock()
				return err
			}
			p.Entries[i] = chunkRecordEntry{State: code, Hash: r.hashes[c]}
		}
		r.mu.Unlock()
		if h := r.testBeforePageWrite; h != nil {
			h(seg)
		}
		if err := writeChunkRecordPage(r.dir, p); err != nil {
			return err
		}
		r.mu.Lock()
		r.writtenVer[seg], r.valid[seg] = ver, pos // in order under pubMu
		r.mu.Unlock()
	}
	return nil
}
