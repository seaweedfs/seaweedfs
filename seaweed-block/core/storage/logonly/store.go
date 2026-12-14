// Package logonly is a throwaway proof of concept, never merged: a replica
// store that keeps only the replicated WAL. It has no extents, no dirty map
// and no flusher. It opens anchored at a position P (everything at or below
// P is durable elsewhere), takes entries from P+1, acknowledges a barrier
// once its WAL is fsynced, and trims whole segments through a P' it is
// given. It answers the question of whether today's replica listener can
// run over such a store, and what that costs in flush latency, disk and
// receivers per process.
package logonly

import (
	"bufio"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// Errors a log-only store answers with.
var (
	// ErrNoData: a log-only store holds no data image (no reads, no
	// extent writes, no base install).
	ErrNoData = errors.New("logonly: this store keeps only the WAL")
	// ErrTrimBelowAnchor: P never moves back.
	ErrTrimBelowAnchor = errors.New("logonly: trim below the current anchor")
	// ErrTrimBeyondDurable: a receiver cannot trim what it does not hold.
	ErrTrimBeyondDurable = errors.New("logonly: trim beyond the durable end")
	// ErrCorrupt: a closed segment failed its checksum.
	ErrCorrupt = errors.New("logonly: corrupt segment")
)

const (
	recMagic   = 0x4c4f4721 // "LOG!"
	recHeader  = 4 + 8 + 4 + 4
	recTrailer = 4
	metaName   = "meta"
	segPrefix  = "seg-"
	segSuffix  = ".wal"

	// DefaultSegmentBytes is the size at which a segment is closed.
	DefaultSegmentBytes = 16 << 20
)

// Options configure a new store; an existing store keeps its own anchor.
type Options struct {
	Anchor       uint64 // P: the first entry taken is P+1
	SegmentBytes int64
	NumBlocks    uint32
	BlockSize    int
	// Prealloc reserves each segment's full size at creation and syncs with
	// fdatasync, so a flush commits no file-size change (as a preallocated
	// circular WAL does). Off: the file grows and Sync is fsync.
	Prealloc bool
}

type segment struct {
	first, last uint64 // last == first-1 while empty
	path        string
	size        int64
}

// Store is a WAL-only replica store; see the package comment.
type Store struct {
	dir       string
	segBytes  int64
	prealloc  bool
	numBlocks uint32
	blockSize int
	id        storage.StoreID

	mu       sync.Mutex
	anchor   uint64
	appended uint64
	segs     []*segment // oldest first; the last one is open
	open     *os.File
	w        *bufio.Writer
	rotated  uint64 // every entry through this LSN is fsynced by a rotation
	closed   bool

	syncMu sync.Mutex // one fsync at a time; later callers ride on it
	synced uint64     // guarded by mu
}

// Open opens the store in dir, creating it anchored at opts.Anchor if dir
// holds none. An existing store recovers its segments, truncating a torn
// tail in the open segment.
func Open(dir string, opts Options) (*Store, error) {
	if opts.SegmentBytes <= 0 {
		opts.SegmentBytes = DefaultSegmentBytes
	}
	if opts.BlockSize <= 0 {
		opts.BlockSize = 4096
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &Store{dir: dir, segBytes: opts.SegmentBytes, numBlocks: opts.NumBlocks, blockSize: opts.BlockSize, prealloc: opts.Prealloc}
	anchor, id, err := readMeta(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
		if _, err := rand.Read(s.id[:]); err != nil {
			return nil, err
		}
		anchor = opts.Anchor
		if err := writeMeta(dir, anchor, s.id); err != nil {
			return nil, err
		}
	case err != nil:
		return nil, err
	default:
		s.id = id
	}
	s.anchor = anchor
	if _, err := s.Recover(); err != nil {
		return nil, err
	}
	return s, nil
}

func segPath(dir string, first uint64) string {
	return filepath.Join(dir, fmt.Sprintf("%s%020d%s", segPrefix, first, segSuffix))
}

// Recover rebuilds the segment list from disk; the open segment's torn tail
// is cut at its last whole record. It returns the durable end.
func (s *Store) Recover() (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.open != nil {
		_ = s.w.Flush()
		_ = s.open.Close()
		s.open, s.w = nil, nil
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return 0, err
	}
	var firsts []uint64
	for _, e := range entries {
		n := e.Name()
		if !strings.HasPrefix(n, segPrefix) || !strings.HasSuffix(n, segSuffix) {
			continue
		}
		f, err := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(n, segPrefix), segSuffix), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("logonly: segment name %q: %w", n, err)
		}
		firsts = append(firsts, f)
	}
	sort.Slice(firsts, func(i, j int) bool { return firsts[i] < firsts[j] })
	s.segs = nil
	s.appended = s.anchor
	for i, first := range firsts {
		last := i == len(firsts)-1
		seg := &segment{first: first, last: first - 1, path: segPath(s.dir, first)}
		end, good, err := scanSegment(seg.path, first, nil)
		if err != nil && !(last && errors.Is(err, ErrCorrupt)) {
			return 0, err
		}
		if last && err != nil { // torn tail: keep the whole records
			if err := os.Truncate(seg.path, good); err != nil {
				return 0, err
			}
		}
		seg.last, seg.size = end, good
		if end >= first && end > s.appended {
			s.appended = end
		}
		s.segs = append(s.segs, seg)
	}
	if len(s.segs) > 0 && s.segs[0].first > s.anchor+1 {
		return 0, fmt.Errorf("logonly: oldest segment starts at %d, anchor %d leaves a gap", s.segs[0].first, s.anchor)
	}
	s.synced = s.appended
	s.rotated = s.appended
	return s.appended, nil
}

// scanSegment reads every whole record of a segment, calling fn for each.
// It returns the last LSN read and the byte offset after the last good
// record; a short or corrupt record ends the scan with ErrCorrupt.
func scanSegment(path string, first uint64, fn func(lsn uint64, lba uint32, data []byte) error) (uint64, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, 0, err
	}
	defer f.Close()
	r := bufio.NewReader(f)
	last, off := first-1, int64(0)
	hdr := make([]byte, recHeader)
	for {
		if _, err := io.ReadFull(r, hdr); err != nil {
			if errors.Is(err, io.EOF) {
				return last, off, nil
			}
			return last, off, fmt.Errorf("%w: %s at %d: short header", ErrCorrupt, path, off)
		}
		if allZero(hdr) { // the preallocated, never-written tail
			return last, off, nil
		}
		if binary.LittleEndian.Uint32(hdr[0:]) != recMagic {
			return last, off, fmt.Errorf("%w: %s at %d: bad magic", ErrCorrupt, path, off)
		}
		lsn := binary.LittleEndian.Uint64(hdr[4:])
		lba := binary.LittleEndian.Uint32(hdr[12:])
		n := binary.LittleEndian.Uint32(hdr[16:])
		body := make([]byte, int(n)+recTrailer)
		if _, err := io.ReadFull(r, body); err != nil {
			return last, off, fmt.Errorf("%w: %s at %d: short record", ErrCorrupt, path, off)
		}
		sum := crc32.ChecksumIEEE(hdr)
		sum = crc32.Update(sum, crc32.IEEETable, body[:n])
		if binary.LittleEndian.Uint32(body[n:]) != sum || lsn != last+1 {
			return last, off, fmt.Errorf("%w: %s at %d: checksum or order", ErrCorrupt, path, off)
		}
		if fn != nil {
			if err := fn(lsn, lba, body[:n]); err != nil {
				return last, off, err
			}
		}
		last, off = lsn, off+int64(recHeader)+int64(n)+recTrailer
	}
}

func allZero(b []byte) bool {
	for _, c := range b {
		if c != 0 {
			return false
		}
	}
	return true
}

// syncFile makes f's written data durable: fdatasync over a preallocated
// segment, fsync over a growing one.
func (s *Store) syncFile(f *os.File) error {
	if s.prealloc {
		return dataSync(f)
	}
	return f.Sync()
}

// openTailLocked opens the newest segment for appending, or a new one at
// appended+1.
func (s *Store) openTailLocked() error {
	if s.open != nil {
		return nil
	}
	if len(s.segs) == 0 || s.segs[len(s.segs)-1].size >= s.segBytes {
		seg := &segment{first: s.appended + 1, last: s.appended, path: segPath(s.dir, s.appended+1)}
		f, err := os.OpenFile(seg.path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		if s.prealloc {
			if err := prealloc(f, s.segBytes+int64(recHeader+recTrailer)+(1<<20)); err != nil {
				f.Close()
				return err
			}
			if err := f.Sync(); err != nil { // the reserved size is durable once
				f.Close()
				return err
			}
		}
		if err := syncDir(s.dir); err != nil {
			f.Close()
			return err
		}
		s.segs = append(s.segs, seg)
		s.open, s.w = f, bufio.NewWriterSize(f, 1<<20)
		return nil
	}
	seg := s.segs[len(s.segs)-1]
	f, err := os.OpenFile(seg.path, os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(seg.size, io.SeekStart); err != nil { // after the last whole record
		f.Close()
		return err
	}
	s.open, s.w = f, bufio.NewWriterSize(f, 1<<20)
	return nil
}

// rotateLocked closes the open segment after an fsync, so every entry it
// holds is durable before the next segment takes entries.
func (s *Store) rotateLocked() error {
	if s.open == nil {
		return nil
	}
	if err := s.w.Flush(); err != nil {
		return err
	}
	if err := s.syncFile(s.open); err != nil {
		return err
	}
	if err := s.open.Close(); err != nil {
		return err
	}
	s.open, s.w = nil, nil
	s.rotated = s.appended
	if s.rotated > s.synced {
		s.synced = s.rotated
	}
	return nil
}

// ApplyEntry appends one replicated entry; it must be the next LSN.
func (s *Store) ApplyEntry(lba uint32, data []byte, lsn uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return os.ErrClosed
	}
	if lsn <= s.appended {
		return fmt.Errorf("%w: replicated %d at or below %d", storage.ErrWALLSNOrder, lsn, s.appended)
	}
	if lsn != s.appended+1 {
		return fmt.Errorf("%w: %d above %d", storage.ErrInstallLSNGap, lsn, s.appended)
	}
	if len(s.segs) > 0 && s.segs[len(s.segs)-1].size >= s.segBytes {
		if err := s.rotateLocked(); err != nil {
			return err
		}
	}
	if err := s.openTailLocked(); err != nil {
		return err
	}
	var hdr [recHeader]byte
	binary.LittleEndian.PutUint32(hdr[0:], recMagic)
	binary.LittleEndian.PutUint64(hdr[4:], lsn)
	binary.LittleEndian.PutUint32(hdr[12:], lba)
	binary.LittleEndian.PutUint32(hdr[16:], uint32(len(data)))
	sum := crc32.ChecksumIEEE(hdr[:])
	sum = crc32.Update(sum, crc32.IEEETable, data)
	var tr [recTrailer]byte
	binary.LittleEndian.PutUint32(tr[:], sum)
	for _, b := range [][]byte{hdr[:], data, tr[:]} {
		if _, err := s.w.Write(b); err != nil {
			return err
		}
	}
	seg := s.segs[len(s.segs)-1]
	seg.last = lsn
	seg.size += int64(recHeader + len(data) + recTrailer)
	s.appended = lsn
	return nil
}

// Sync makes every applied entry durable and returns the durable end. One
// fsync serves every caller waiting behind it (group commit).
func (s *Store) Sync() (uint64, error) {
	for {
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			return 0, os.ErrClosed
		}
		target := s.appended
		if s.synced >= target {
			s.mu.Unlock()
			return target, nil
		}
		var f *os.File
		if s.open != nil {
			if err := s.w.Flush(); err != nil {
				s.mu.Unlock()
				return 0, err
			}
			f = s.open
		}
		s.mu.Unlock()

		s.syncMu.Lock()
		s.mu.Lock()
		done := s.synced >= target
		s.mu.Unlock()
		if done {
			s.syncMu.Unlock()
			return target, nil
		}
		var err error
		if f != nil {
			err = s.syncFile(f)
		}
		s.mu.Lock()
		switch {
		case err == nil || errors.Is(err, os.ErrClosed) && s.rotated >= target:
			if target > s.synced {
				s.synced = target
			}
			s.mu.Unlock()
			s.syncMu.Unlock()
			return target, nil
		case errors.Is(err, os.ErrClosed):
			s.mu.Unlock()
			s.syncMu.Unlock()
			continue // rotated under us before covering target: try again
		default:
			s.mu.Unlock()
			s.syncMu.Unlock()
			return 0, err
		}
	}
}

// TrimThrough deletes every closed segment whose entries are all at or
// below p, and moves the anchor to p. p never moves back, and never past
// the durable end.
func (s *Store) TrimThrough(p uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if p < s.anchor {
		return fmt.Errorf("%w: %d < %d", ErrTrimBelowAnchor, p, s.anchor)
	}
	if p > s.synced {
		return fmt.Errorf("%w: %d > %d", ErrTrimBeyondDurable, p, s.synced)
	}
	if err := writeMeta(s.dir, p, s.id); err != nil {
		return err
	}
	s.anchor = p
	keep := s.segs[:0]
	removed := false
	for i, seg := range s.segs {
		open := i == len(s.segs)-1
		if !open && seg.last <= p {
			if err := os.Remove(seg.path); err != nil {
				return err
			}
			removed = true
			continue
		}
		keep = append(keep, seg)
	}
	s.segs = keep
	if removed {
		return syncDir(s.dir)
	}
	return nil
}

// Anchor is the current P.
func (s *Store) Anchor() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.anchor
}

// DiskBytes is the bytes held in segments.
func (s *Store) DiskBytes() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, seg := range s.segs {
		n += seg.size
	}
	return n
}

// Boundaries: R the durable end, S the first entry held, H the last applied.
func (s *Store) Boundaries() (R, S, H uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	S = s.anchor + 1
	if len(s.segs) > 0 && s.segs[0].first > S {
		S = s.segs[0].first
	}
	return s.synced, S, s.appended
}

// NextLSN is the LSN the next entry must carry.
func (s *Store) NextLSN() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.appended + 1
}

// ScanLBAs calls fn for every held entry from fromLSN on.
func (s *Store) ScanLBAs(fromLSN uint64, fn func(storage.RecoveryEntry) error) error {
	s.mu.Lock()
	if fromLSN <= s.anchor {
		s.mu.Unlock()
		return fmt.Errorf("%w: %d at or below the anchor %d", storage.ErrWALRecycled, fromLSN, s.anchor)
	}
	if s.open != nil {
		if err := s.w.Flush(); err != nil {
			s.mu.Unlock()
			return err
		}
	}
	segs := append([]*segment(nil), s.segs...)
	s.mu.Unlock()
	for _, seg := range segs {
		if seg.last < fromLSN {
			continue
		}
		_, _, err := scanSegment(seg.path, seg.first, func(lsn uint64, lba uint32, data []byte) error {
			if lsn < fromLSN {
				return nil
			}
			return fn(storage.RecoveryEntry{LSN: lsn, LBA: lba, Data: data})
		})
		if err != nil && !errors.Is(err, ErrCorrupt) {
			return err
		}
	}
	return nil
}

// StoreID is the identity written when the store was created.
func (s *Store) StoreID() storage.StoreID { return s.id }

func (s *Store) NumBlocks() uint32                  { return s.numBlocks }
func (s *Store) BlockSize() int                     { return s.blockSize }
func (s *Store) RecoveryMode() storage.RecoveryMode { return storage.RecoveryModeWALReplay }

// AdvanceFrontier and AdvanceWALTail are no-ops: the anchor moves only by
// TrimThrough, which checks it.
func (s *Store) AdvanceFrontier(uint64) {}
func (s *Store) AdvanceWALTail(uint64)  {}

func (s *Store) Write(uint32, []byte) (uint64, error)   { return 0, ErrNoData }
func (s *Store) Read(uint32) ([]byte, error)            { return nil, ErrNoData }
func (s *Store) WriteExtentDirect(uint32, []byte) error { return ErrNoData }
func (s *Store) AllBlocks() (map[uint32][]byte, error)  { return nil, ErrNoData }

// AppliedLSNs: per-LBA history is not tracked here (the apply gate keeps
// its own replica-lifetime map instead).
func (s *Store) AppliedLSNs() (map[uint32]uint64, error) {
	return nil, storage.ErrAppliedLSNsNotTracked
}

// Close flushes and closes the open segment (without an fsync; Sync first
// to make it durable).
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.open == nil {
		return nil
	}
	err := s.w.Flush()
	if cerr := s.open.Close(); err == nil {
		err = cerr
	}
	s.open, s.w = nil, nil
	return err
}

var _ storage.LogicalStorage = (*Store)(nil)

func readMeta(dir string) (uint64, storage.StoreID, error) {
	var id storage.StoreID
	b, err := os.ReadFile(filepath.Join(dir, metaName))
	if err != nil {
		return 0, id, err
	}
	f := strings.Fields(string(b))
	if len(f) != 2 {
		return 0, id, fmt.Errorf("logonly: meta %q", b)
	}
	anchor, err := strconv.ParseUint(f[0], 10, 64)
	if err != nil {
		return 0, id, err
	}
	raw, err := hex.DecodeString(f[1])
	if err != nil || len(raw) != len(id) {
		return 0, id, fmt.Errorf("logonly: meta store id %q", f[1])
	}
	copy(id[:], raw)
	return anchor, id, nil
}

// writeMeta replaces the meta file durably (temp file, fsync, rename, dir
// fsync).
func writeMeta(dir string, anchor uint64, id storage.StoreID) error {
	tmp := filepath.Join(dir, metaName+".tmp")
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(f, "%d %s\n", anchor, hex.EncodeToString(id[:])); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, metaName)); err != nil {
		return err
	}
	return syncDir(dir)
}
