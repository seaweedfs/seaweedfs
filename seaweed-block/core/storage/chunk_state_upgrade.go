package storage

import (
	"errors"
	"fmt"
)

// FenceChunkStateUpgrade is the store's completion boundary for the chunk-state
// format upgrade. The caller must persist the new bitmap and record pages first.
// Success means BOTH descriptor slots carry the format marker and local-work
// epoch, confirmed through the store's fsync leaf and read back. Only then
// may the caller write the complete record header or remove legacy presence.
//
// A failed publication/readback latches the store until reopen. A retry after
// reopen completes a half fence. An already-matching pair is freshly synced:
// process reopen may retain bytes from an earlier failed sync in the OS cache.
// Before completion the legacy presence and its
// WAL dependencies must remain intact, and no acknowledgement may depend only
// on the new bitmap. This method changes neither the WAL bounds nor map roots.
func (s *WALStore) FenceChunkStateUpgrade(epoch uint64) error {
	v := s.v3
	if v == nil || epoch == 0 || epoch > counterMaxV3 {
		return errors.New("storage: chunk-state upgrade requires a v3 store and a nonzero valid epoch")
	}
	release := s.holdChunkDestructive(true)
	defer release()
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fenceChunkStateUpgradeLocked(epoch)
}

// Caller holds the store lifecycle, sync-leader and store locks.
func (s *WALStore) fenceChunkStateUpgradeLocked(epoch uint64) error {
	v := s.v3
	if s.closed {
		return errors.New("storage: chunk-state upgrade after Close")
	}
	if v.ownedMap == nil {
		return errors.New("storage: chunk-state upgrade requires an owned map")
	}
	p := v.pub
	p.descMu.Lock()
	defer p.descMu.Unlock()
	if p.failed != nil {
		return p.failed
	}
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	if p.cur.MapFormatID == mapFormatIDCoverage && p.cur.LocalWorkEpoch != epoch {
		return &ChunkCoverageEpochMismatchError{StoredEpoch: p.cur.LocalWorkEpoch, RequestedEpoch: epoch}
	}
	if p.cur.LocalWorkEpoch > epoch {
		return fmt.Errorf("%w: local-work epoch moved backwards", errDescriptorTransition)
	}
	if p.cur.BaseState != BaseNone || (p.otherValid && p.other.Nonce != p.cur.Nonce) {
		return fmt.Errorf("%w: chunk-state upgrade during BASE install or reset", errDescriptorTransition)
	}
	if p.io.readSlot == nil {
		return errors.New("storage: chunk-state upgrade has no descriptor reader")
	}
	published := false
	for !chunkStateSlotMatches(p.cur, epoch) || !p.otherValid || !chunkStateSlotMatches(p.other, epoch) {
		if _, err := p.publishLockedCoreV3(func(n *descriptorV3) error {
			n.ChunkStateFormat, n.LocalWorkEpoch = n.ChunkStateFormat|chunkStateChunkBit, epoch
			return nil
		}, nil, false); err != nil {
			return err
		}
		published = true
	}
	if !published {
		// Reading matching slots after process reopen proves only their bytes,
		// not the durability of a previous failed publication. Confirm the pair
		// through the same serialized file-sync leaf without changing its fields.
		if err := p.io.syncFile(func() error { return nil }, p.io.fsync); err != nil {
			p.failed = fmt.Errorf("%w: upgrade pair confirmation: %w", ErrDescriptorPublishUncertain, err)
			if p.io.latch != nil {
				p.io.latch(p.failed)
			}
			return p.failed
		}
	}
	// The descriptor lock excludes other publications across both observations.
	for _, off := range []int64{slotAOffsetV3, slotBOffsetV3} {
		raw := make([]byte, slotSizeV3)
		err := p.io.readSlot(off, raw)
		var d descriptorV3
		if err == nil {
			d, err = decodeSlotV3(raw, p.accept)
		}
		if err == nil && !chunkStateSlotMatches(d, epoch) {
			err = errors.New("chunk-state marker or epoch not read back")
		}
		if err == nil {
			want := p.cur
			if (off == slotAOffsetV3) != (p.curSlot == slotA) {
				want = p.other
			}
			if d != want {
				err = errors.New("descriptor readback differs from publication")
			}
		}
		if err != nil {
			p.failed = fmt.Errorf("%w: upgrade slot %d readback: %w", ErrDescriptorPublishUncertain, off, err)
			if p.io.latch != nil {
				p.io.latch(p.failed)
			}
			return p.failed
		}
	}
	return nil
}

func chunkStateSlotMatches(d descriptorV3, epoch uint64) bool {
	return chunkStateChunk(d.ChunkStateFormat) && d.LocalWorkEpoch == epoch
}
