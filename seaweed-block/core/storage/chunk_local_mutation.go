package storage

import (
	"errors"
	"fmt"
)

// ChunkCoverageRangeError refuses a chunk outside this store's geometry.
type ChunkCoverageRangeError struct{ Chunk, Chunks uint64 }

func (e *ChunkCoverageRangeError) Error() string {
	return fmt.Sprintf("storage: chunk %d outside coverage map of %d chunks", e.Chunk, e.Chunks)
}

// ClearChunkLocal durably clears a chunk's local bitmap before returning.
// The caller must verify the chunk is clean against its current HEAD, first
// persist the eviction's absent record page, and keep its destructive
// admission barrier until this call succeeds and any bytes are discarded.
// It must not hold the chunk layer's state mutex across this call. An error
// never grants permission to discard bytes.
func (s *WALStore) ClearChunkLocal(chunk uint64) error {
	return s.publishChunksLocal([]uint64{chunk}, false)
}

// MarkChunkLocal durably marks every block of a completely resolved fill.
// The caller must have installed every missing block and excluded a stale
// fill/eviction before calling, without holding the layer's state mutex.
// Extent bytes are synced before the bitmap is persisted. Only success
// permits a record page to claim that the whole chunk is local.
func (s *WALStore) MarkChunkLocal(chunk uint64) error {
	return s.MarkChunksLocal([]uint64{chunk})
}

// MarkChunksLocal syncs the batch's extent bytes and makes one durable bitmap
// publication for all its completely resolved chunks. Every chunk must meet
// MarkChunkLocal's admission requirements until publication returns. Validate
// the whole batch before changing memory; an empty batch is a no-op. Duplicate
// indexes are harmless. Until preparation is proportional to changed pages,
// callers must batch fills on their record-page schedule, not call per fill.
func (s *WALStore) MarkChunksLocal(chunks []uint64) error {
	return s.publishChunksLocal(chunks, true)
}

// BeforeLocalMarkForTest runs f in every later local mark, after it has read
// the checkpoint and before it prepares its candidate. f gets the flusher's own
// drain; its error fails the mark, whose fills then stay held.
func (s *WALStore) BeforeLocalMarkForTest(f func(flush func() error) error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.v3.testBeforeLocalPrepare = func() error { return f(s.flusher.flushOnce) }
}

func (s *WALStore) publishChunksLocal(chunks []uint64, all bool) error {
	if len(chunks) == 0 {
		return nil
	}
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	s.mu.Lock()
	v := s.v3
	if s.closed {
		s.mu.Unlock()
		return errors.New("storage: local coverage mutation after Close")
	}
	if err := s.stickyIOFault(); err != nil {
		s.mu.Unlock()
		return err
	}
	if v == nil || v.ownedMap == nil || !v.coverageRecovered {
		s.mu.Unlock()
		return ErrChunkCoverageUnavailable
	}
	d := v.pub.current()
	if d.MapFormatID != mapFormatIDCoverage || d.ChunkStateFormat == 0 {
		s.mu.Unlock()
		return ErrChunkCoverageUnavailable
	}
	for _, chunk := range chunks {
		if chunk >= uint64(v.mapEntries.len()) {
			s.mu.Unlock()
			return &ChunkCoverageRangeError{Chunk: chunk, Chunks: uint64(v.mapEntries.len())}
		}
	}
	if d.BaseState != BaseNone {
		s.mu.Unlock()
		return fmt.Errorf("%w: local coverage mutation during BASE install", errDescriptorTransition)
	}
	if err := v.mapProof.mutatedV3(); err != nil {
		s.mu.Unlock()
		return err
	}
	for _, chunk := range chunks {
		bits := noChunkLocalBits
		if all {
			cb := v.ownedMap.chunkBlocks
			blocks := min(cb, s.sb.VolumeSize/uint64(s.sb.BlockSize)-chunk*cb)
			bits = &chunkLocalBits{blocks: blocks, all: true}
		}
		e := v.mapEntries.at(int(chunk))
		e.Local = bits
		v.mapEntries.set(int(chunk), e)
	}
	proof := v.mapProof.snapshotV3()
	recoveryGen := v.recoverGen.Load()
	hook := v.testBeforeLocalPrepare
	s.mu.Unlock()

	if hook != nil {
		if err := hook(); err != nil {
			return err
		}
	}
	// The shared preparation path syncs extent bytes before persisting any
	// bitmap bit, and performs map I/O outside store/descriptor/leader locks.
	prepared, err := s.prepareOwnedMapCheckpointV3(d.CheckpointLSN)
	if err != nil {
		return err
	}
	if prepared.proof != proof {
		prepared.abandonV3()
		return mapCoverageRefusal("local_coverage_changed_during_prepare")
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	if !v.flushLifetimeValidV3(recoveryGen) {
		prepared.abandonV3()
		return mapCoverageRefusal("recovery_lifetime_changed")
	}
	_, err = v.pub.publishMapV3(&s.mu, nil, prepared, func(n *descriptorV3) error {
		if n.BaseState != BaseNone {
			return fmt.Errorf("%w: local coverage mutation during BASE install", errDescriptorTransition)
		}
		n.W = max(n.W, v.wack.Load())
		return nil
	})
	return err
}
