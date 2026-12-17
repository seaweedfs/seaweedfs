package storage

import (
	"context"
	"errors"
	"fmt"
)

// LocalCoverage describes the locally authoritative blocks of one chunk.
// These values do not say that the bytes equal a remote reference.
type LocalCoverage uint8

const (
	CoverageNone LocalCoverage = iota
	CoverageSome
	CoverageAll
)

// ErrChunkCoverageUnavailable means the durable per-block map has not been
// initialized. An old presence cache is not evidence for this answer.
var ErrChunkCoverageUnavailable = errors.New("storage: durable chunk coverage unavailable; initialize the bitmap before using coverage")

// ChunkCoverageEpochMismatchError refuses upgrade seeding across a marked
// local-work epoch. Attach-after-move, not legacy presence, owns that transition.
type ChunkCoverageEpochMismatchError struct{ StoredEpoch, RequestedEpoch uint64 }

func (e *ChunkCoverageEpochMismatchError) Error() string {
	return fmt.Sprintf("storage: chunk coverage epoch %d differs from requested epoch %d; attach-after-move must establish the epoch", e.StoredEpoch, e.RequestedEpoch)
}

// ChunkCoverageSeed supplies the legacy local blocks of a chunk during the
// one-way upgrade. Blocks are offsets within the chunk. All avoids enumerating
// every block of a wholly local chunk; All and Blocks must not both be set.
type ChunkCoverageSeed struct {
	All    bool
	Blocks []uint64
}

// ChunkCoverageReader is the atomic read seam shared by the live store and an
// immutable prepared bitmap. The prepared view lets the caller persist record
// pages before the store publishes its one-way descriptor fence.
// A read costs O(1), performs no I/O and returns coverage and position together.
// The live store takes lifecycle/store read locks; the prepared reader takes no
// locks and remains immutable after the callback returns. Bounds, unavailable
// recovery/initialization and latched store faults are errors, never CoverageNone.
type ChunkCoverageReader interface {
	Coverage(chunk uint64) (LocalCoverage, uint64, error)
}

var (
	_ ChunkCoverageReader = (*WALStore)(nil)
	_ ChunkCoverageReader = chunkCoverageSnapshot{}
)

type chunkCoverageSnapshot struct {
	entries  []chunkLSNEntryV3
	position uint64
}

func (v chunkCoverageSnapshot) Coverage(chunk uint64) (LocalCoverage, uint64, error) {
	return coverageObservation(flatMapEntries(v.entries), chunk, v.position)
}
func coverageObservation(entries mapEntryReader, chunk, position uint64) (LocalCoverage, uint64, error) {
	if chunk >= uint64(entries.len()) {
		return CoverageNone, 0, fmt.Errorf("storage: chunk %d out of range", chunk)
	}
	e := entries.at(int(chunk))
	if e.LSN > position {
		return CoverageNone, 0, mapCoverageRefusal("coverage_position_ahead_of_recovery")
	}
	if e.Local == nil {
		return CoverageNone, 0, ErrChunkCoverageUnavailable
	}
	if e.Local.all {
		return CoverageAll, e.LSN, nil
	}
	if len(e.Local.words) != 0 {
		return CoverageSome, e.LSN, nil
	}
	return CoverageNone, e.LSN, nil
}

// Coverage returns one atomic observation of local coverage and the chunk's
// store position. The chunk index and returned position are always 64-bit.
// Coverage is unavailable until the bitmap upgrade completes.
func (s *WALStore) Coverage(chunk uint64) (LocalCoverage, uint64, error) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return CoverageNone, 0, errors.New("storage: coverage after Close")
	}
	if err := s.stickyIOFault(); err != nil {
		return CoverageNone, 0, err
	}
	v := s.v3
	if v == nil || v.ownedMap == nil || (!v.coverageRecovered || v.pub.current().MapFormatID != mapFormatIDCoverage) {
		return CoverageNone, 0, ErrChunkCoverageUnavailable
	}
	return coverageObservation(v.mapEntries, chunk, v.appended.Load())
}

// InitializeChunkCoverage runs before chunk attachment, with extent draining
// held and recovery complete. The seed reads no guest bytes; it describes the
// legacy presence and recovered local blocks. A completed same-epoch call is
// idempotent. After a marker, presence is never seeded again; a different
// epoch is refused because attach-after-move owns that transition.
// The bitmap pages are persisted first; preparePages then receives an immutable
// view and must persist the matching chunk-record pages. Only after it succeeds
// does the store publish both descriptor slots. The caller writes the record's
// completion header and removes legacy presence AFTER this method succeeds.
func (s *WALStore) InitializeChunkCoverage(ctx context.Context, epoch uint64, seed func(chunk, blocks uint64) (ChunkCoverageSeed, error), preparePages func(ChunkCoverageReader) error) error {
	if ctx == nil || seed == nil || preparePages == nil || epoch == 0 || epoch > counterMaxV3 {
		return errors.New("storage: invalid coverage initialization")
	}
	release := s.holdChunkDestructive(true)
	defer release()
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	v := s.v3
	if v == nil || v.ownedMap == nil {
		return ErrChunkCoverageUnavailable
	}
	s.mu.RLock()
	if s.closed || !v.coverageRecovered || s.chunk.Load() != nil || !s.drainHeld.Load() {
		s.mu.RUnlock()
		return errors.New("storage: initialize coverage before chunk attachment with extent draining held")
	}
	if err := s.stickyIOFault(); err != nil {
		s.mu.RUnlock()
		return err
	}
	current := v.pub.current()
	v.pub.descMu.Lock()
	resetting := v.pub.otherValid && v.pub.other.Nonce != current.Nonce
	v.pub.descMu.Unlock()
	if current.BaseState != BaseNone || resetting {
		s.mu.RUnlock()
		return fmt.Errorf("%w: initialize coverage during BASE install or reset", errDescriptorTransition)
	}
	shapeDescriptor := current
	shapeDescriptor.MapFormatID = mapFormatIDCoverage
	if _, err := mapShapeForV3(shapeDescriptor, v.ownedMap.chunkBlocks); err != nil {
		s.mu.RUnlock()
		return err
	}
	if chunkStateChunk(current.ChunkStateFormat) {
		if current.LocalWorkEpoch != epoch {
			s.mu.RUnlock()
			return &ChunkCoverageEpochMismatchError{StoredEpoch: current.LocalWorkEpoch, RequestedEpoch: epoch}
		}
		if current.MapFormatID != mapFormatIDCoverage {
			s.mu.RUnlock()
			return ErrChunkCoverageUnavailable
		}
	}
	position := v.wack.Load()
	if s.nextLSN-1 != position {
		s.mu.RUnlock()
		return fmt.Errorf("%w: initialize coverage after recovery and Sync", ErrMapCoverageStale)
	}
	if current.MapFormatID == mapFormatIDCoverage && current.LocalWorkEpoch == epoch {
		view := chunkCoverageSnapshot{entries: v.mapEntries.all(), position: position}
		s.mu.RUnlock()
		if err := preparePages(view); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		v.syncMu.Lock()
		defer v.syncMu.Unlock()
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.nextLSN-1 != position {
			return mapCoverageRefusal("coverage_initialization_append_changed")
		}
		return s.finishCoverageFenceLocked(epoch)
	}
	entries := v.mapEntries.all()
	v.pub.descMu.Lock()
	prior, domain := v.pub.mapCurrent, v.pub.mapDomain
	proof := domain.snapshotV3()
	v.pub.descMu.Unlock()
	s.mu.RUnlock()
	cb := v.ownedMap.chunkBlocks
	blocks := s.sb.VolumeSize / uint64(s.sb.BlockSize)
	for index := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		count := min(cb, blocks-uint64(index)*cb)
		local, err := seed(uint64(index), count)
		if err != nil {
			return err
		}
		if local.All && len(local.Blocks) != 0 {
			return errors.New("storage: coverage seed mixes All and Blocks")
		}
		bits := noChunkLocalBits
		if local.All {
			bits = &chunkLocalBits{blocks: count, all: true}
		} else if len(local.Blocks) != 0 {
			bits = &chunkLocalBits{blocks: count, words: make([]uint64, (count+63)/64)}
			for _, block := range local.Blocks {
				if block >= count {
					return fmt.Errorf("storage: local block %d outside chunk %d", block, index)
				}
				bits.words[block/64] |= uint64(1) << (block % 64)
			}
			if bits.count() == count {
				bits = &chunkLocalBits{blocks: count, all: true}
			}
		}
		entries[index].Local = bits
		// A reset snapshot covers all prior writes, even when it drops their bits.
		// Retained WAL at or below this position must not resurrect old local work.
		entries[index].LSN = max(entries[index].LSN, position)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m := v.ownedMap
	m.mu.Lock()
	candidate, err := m.prepareLockedV3(m.lastGeneration+1, current.MapCoveredCheckpoint, entries, prior, coverageMapPreparation{format: mapFormatIDCoverage, zeroPosition: position})
	m.mu.Unlock()
	if err != nil {
		return err
	}
	prepared := &preparedMapPublicationV3{candidate: candidate, proof: proof}
	if err := preparePages(chunkCoverageSnapshot{entries: append([]chunkLSNEntryV3(nil), entries...), position: position}); err != nil {
		prepared.abandonV3()
		return err
	}
	if err := ctx.Err(); err != nil {
		prepared.abandonV3()
		return err
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if v.pub.current() != current || s.nextLSN-1 != position {
		prepared.abandonV3()
		return mapCoverageRefusal("coverage_initialization_changed")
	}
	_, err = v.pub.publishMapV3(nil, nil, prepared, func(d *descriptorV3) error {
		d.ChunkStateFormat |= chunkStateChunkBit
		d.LocalWorkEpoch = epoch
		return nil
	})
	if err != nil {
		return err
	}
	v.mapEntries = newLiveMapEntries(entries, candidate.entries)
	return s.finishCoverageFenceLocked(epoch)
}

func (s *WALStore) finishCoverageFenceLocked(epoch uint64) error {
	p := s.v3.pub
	p.descMu.Lock()
	otherReady := p.otherValid && p.other.MapFormatID == mapFormatIDCoverage && p.other.LocalWorkEpoch == epoch
	p.descMu.Unlock()
	if !otherReady {
		if _, err := p.publish(nil, nil, nil); err != nil {
			return err
		}
	}
	return s.fenceChunkStateUpgradeLocked(epoch)
}
