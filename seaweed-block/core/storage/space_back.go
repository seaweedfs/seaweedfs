package storage

import (
	"errors"
	"fmt"
	"sort"
)

// Giving space back: a guest discard is a write of zeros to whole chunks. The
// two steps of it that a write does not have are here: which chunk may be left
// out, and how zeros land in the volume file. WALStoreOptions.SpaceBack turns the
// second on; the first is asked only by a discard.

// zeroRunBlocks is the longest run that lands as one hole. Neighbouring blocks
// up to this many have different extent locks.
const zeroRunBlocks = 64

// KnownZeroChunk reports that chunk idx is all zero in the newest version, by
// what the checkpoint keeps: nothing is read. False means "not known".
func (s *WALStore) KnownZeroChunk(idx uint64) bool {
	h := s.chunk.Load()
	if h == nil {
		return false
	}
	l, ok := h.sink.(*chunkLayerImpl)
	return ok && l.knownZero(idx)
}

// knownZero: HEAD does not name the chunk, so HEAD's image of it is zero, and
// no record is above HEAD: every way in which content can come after HEAD
// raises the entry's LSN above remoteLSN, or makes the entry UNKNOWN, in the
// WALStore.mu section that makes the content visible. remoteLSN moves only with
// the install of a HEAD.
func (l *chunkLayerImpl) knownZero(idx uint64) bool {
	l.s.mu.RLock() // before stMu, the established order
	defer l.s.mu.RUnlock()
	v := l.s.v3
	if v == nil || v.ownedMap == nil || idx >= l.numChunks || idx >= uint64(v.mapEntries.len()) {
		return false
	}
	e := v.mapEntries.at(int(idx))
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if l.closed || l.fenced || l.detached != nil || l.pending != nil {
		return false
	}
	_, named := l.headRef(idx)
	return !named && !e.Unknown && e.LSN <= l.remoteLSN && !l.changedSinceHeadLocked(idx)
}

// changedSinceHeadLocked is what an eviction and a skipped discard both refuse:
// HEAD is unknown, or the chunk may differ from it by the layer's own marks.
// The map entry comes on top of it: an eviction walks the WAL's dirty map
// (captureCandidates), a discard compares the entry. Caller holds stMu.
func (l *chunkLayerImpl) changedSinceHeadLocked(idx uint64) bool {
	return l.head.Gen == 0 || l.allDirty || l.hdr.Base != chunkBaseNone || l.dirty[idx] || l.inflight[idx]
}

// landZeroRun lands blocks of one pass whose content is all zero: neighbours,
// at most zeroRunBlocks. It returns those that were still the newest; the others
// split the run, so no hole goes over them. All of it runs under the extent
// locks of the run, so nobody sees it half done.
func (s *WALStore) landZeroRun(run []snapshotEntry) (landed []snapshotEntry, err error) {
	// In the order of the locks, not of the blocks: two runs never wait for
	// each other.
	locks := make([]int, len(run))
	for i, e := range run {
		locks[i] = int(e.LBA % uint64(len(s.extentMu)))
	}
	sort.Ints(locks)
	for _, i := range locks {
		s.extentMu[i].Lock()
		defer s.extentMu[i].Unlock()
	}
	var piece []snapshotEntry
	for _, e := range run {
		if _, _, lsn, _, ok := s.dm.get(e.LBA); ok && lsn == e.LSN {
			piece = append(piece, e)
			continue
		}
		if err := s.landZeroPiece(piece); err != nil {
			return landed, err
		}
		landed, piece = append(landed, piece...), nil
	}
	if err := s.landZeroPiece(piece); err != nil {
		return landed, err
	}
	return append(landed, piece...), nil
}

// HolesForTest runs f before every later hole; an error of f stands for a hole
// that fails.
func (s *WALStore) HolesForTest(f func() error) {
	for i := range s.extentMu {
		s.extentMu[i].Lock()
		defer s.extentMu[i].Unlock()
	}
	s.testBeforeHole = func(uint64, uint64) error { return f() }
}

// landZeroPiece makes one hole over neighbouring blocks, or writes zeros if the
// hole cannot be made, and does for each block what any landing does. Caller
// holds the extent locks of the blocks and has checked that each is the newest.
func (s *WALStore) landZeroPiece(piece []snapshotEntry) error {
	if len(piece) == 0 {
		return nil
	}
	first, n := piece[0].LBA, uint64(len(piece))
	if s.drainHeld.Load() && s.chunk.Load() == nil {
		return fmt.Errorf("%w: hole at LBA %d", ErrDrainHeldForChunkLayer, first)
	}
	var holeErr error
	if hook := s.testBeforeHole; hook != nil {
		holeErr = hook(first, n)
	}
	bs := uint64(s.sb.BlockSize)
	if holeErr == nil {
		holeErr = punchHole(s.fd, int64(s.extentBase+first*bs), int64(n*bs))
	}
	if holeErr != nil && !errors.Is(holeErr, errors.ErrUnsupported) {
		// Also for want of room: the call does not tell how much of the hole
		// was made. And also when the zeros below succeed.
		s.writeFailed.Store(true)
	}
	zeros := make([]byte, bs)
	h := s.chunk.Load()
	for _, e := range piece {
		if holeErr != nil {
			if err := s.writeExtentUnlocked(uint32(e.LBA), zeros); err != nil {
				return err
			}
		} else if s.metadata != nil {
			if err := s.metadata.OnExtentWrite(uint32(e.LBA), zeros); err != nil {
				return err
			}
		}
		if h != nil {
			h.sink.OnExtentWrite(e.LBA, e.LSN)
		}
	}
	return nil
}
