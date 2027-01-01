package storage

// What a rebuild needs to know to send only the blocks that the replica lacks.
// Both ends read it from the chunk map: it keeps, for each chunk, a position
// of the log at or after the chunk's last write, across restarts.

// LastWrites says how late in the log each chunk of a volume was last
// written.
type LastWrites struct {
	ChunkBlocks uint32
	// LSN has an entry per chunk of ChunkBlocks blocks: a position at or after
	// its last write, 0 if it was never written. It can be too late, never too
	// early.
	LSN []uint64
}

// LastWriteRecorder is an optional LogicalStorage extension: a store that
// records the last write of each chunk. ok is false if it keeps no record of
// this volume.
type LastWriteRecorder interface {
	LastWrites() (w LastWrites, ok bool)
}

// ImageHolder is an optional InstallHandle extension. HeldImage is the
// position of the log that the store's blocks were at when the install began:
// every write up to it was in place. ok is false if they were at none, as an
// install that did not complete leaves them. A write above it may be in place
// or not: its record goes with the install.
type ImageHolder interface {
	HeldImage() (lsn uint64, ok bool)
}

var (
	_ LastWriteRecorder = (*WALStore)(nil)
	_ ImageHolder       = (*installHandleV3)(nil)
)

// LastWrites reads the chunk map (LastWriteRecorder).
func (s *WALStore) LastWrites() (LastWrites, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v := s.v3
	if s.closed || v == nil || v.ownedMap == nil {
		return LastWrites{}, false
	}
	w := LastWrites{ChunkBlocks: uint32(v.ownedMap.chunkBlocks), LSN: make([]uint64, v.mapEntries.len())}
	for i := range w.LSN {
		w.LSN[i] = v.mapEntries.at(i).LSN
	}
	return w, true
}

// HeldImage is the checkpoint that the install began at (ImageHolder).
func (h *installHandleV3) HeldImage() (uint64, bool) { return h.image, h.imageHeld }
