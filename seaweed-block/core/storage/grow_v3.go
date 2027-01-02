package storage

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/geometry"
)

// ErrGrowRefused: this store cannot take the size it was asked for. Nothing
// was changed.
var ErrGrowRefused = errors.New("storage: the volume cannot be made larger")

// Grow makes the volume numBlocks blocks large. The new blocks read as zeros
// and everything else stays. Reads and writes go on meanwhile; one above the
// old size is refused until Grow has returned.
//
// The file gets longer first. That alone means nothing: the descriptor has the
// size. One publication then carries the new size with a map root that has the
// new chunks, and a second one puts them into the other slot too. Only then can
// a new block be written, so an open that falls back to the older slot misses
// no record of one. A crash leaves the old size or the new one, and Grow can be
// called again.
//
// Called by: the durable provider, when a volume is started with more blocks
// than its store has. Lock order: installMu, lifecycleMu, syncMu, mu.
func (s *WALStore) Grow(numBlocks uint32) error {
	v := s.v3
	size := uint64(numBlocks) * uint64(s.sb.BlockSize)
	v.installMu.Lock() // no rebuild begins or completes
	defer v.installMu.Unlock()
	s.lifecycleMu.RLock() // no close
	defer s.lifecycleMu.RUnlock()
	if size == s.volumeBytes.Load() {
		return nil
	}
	d := v.pub.current()
	if err := s.growable(d, size); err != nil {
		return err
	}
	if err := s.lengthenFile(int64(s.extentBase+d.VolumeSize), int64(s.extentBase+size)); err != nil {
		return err
	}
	v.syncMu.Lock() // the leader role: no other checkpoint is published until both slots are
	defer v.syncMu.Unlock()
	d.VolumeSize = size
	shape, err := mapShapeForV3(d, v.ownedMap.chunkBlocks)
	if err != nil {
		return err
	}
	s.mu.RLock()
	entries := withNewChunks(v.mapEntries.all(), shape.chunks)
	s.mu.RUnlock()
	v.pub.descMu.Lock()
	prior, proof := v.pub.mapCurrent, v.pub.mapDomain.snapshotV3()
	v.pub.descMu.Unlock()
	c, err := v.ownedMap.prepareNextEntriesV3(prior.covered, flatMapEntries(entries), prior,
		coverageMapPreparation{format: prior.formatID(), zeroPosition: prior.zeroPosition, volumeSize: size})
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := v.pub.publishMapV3(nil, nil, &preparedMapPublicationV3{candidate: c, proof: proof}, func(n *descriptorV3) error {
		n.VolumeSize = size
		return nil
	}); err != nil {
		return err
	}
	// The live entries, not the captured ones: writes went on.
	entries = withNewChunks(v.mapEntries.all(), shape.chunks)
	v.mapEntries = newLiveMapEntries(entries, snapshotMapEntries(entries, mapEntrySnapshot{}))
	if _, err := v.pub.publish(nil, nil, nil); err != nil {
		return err
	}
	s.sb.VolumeSize = size
	s.volumeBytes.Store(size)
	return nil
}

// growable refuses a store that Grow cannot make size bytes large.
func (s *WALStore) growable(d descriptorV3, size uint64) error {
	refuse := func(format string, args ...any) error {
		return fmt.Errorf("%w: %w", ErrGrowRefused, fmt.Errorf(format, args...))
	}
	if err := geometry.ValidateNewVolumeSize(size); err != nil {
		return refuse("%w", err)
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	switch {
	case closed:
		return refuse("it is closed")
	case size < d.VolumeSize:
		return refuse("%d bytes is less than its %d", size, d.VolumeSize)
	case d.LayoutSet || s.chunk.Load() != nil || s.v3.ownedMap == nil || d.MapFormatID != mapFormatIDV1:
		return refuse("the size of a volume with a chunk layer is recorded with its remote HEAD")
	case s.metadata != nil:
		return refuse("it has block metadata behind its last block")
	case d.BaseState == BaseInstalling:
		return refuse("a rebuild of it has not completed")
	}
	return nil
}

// lengthenFile makes the file reach to from from, durably. A file that is
// longer already (a Grow that was cut short) is left as it is: no block above
// the volume's size was ever written.
func (s *WALStore) lengthenFile(from, to int64) error {
	info, err := s.fd.Stat()
	if err != nil {
		return err
	}
	if info.Size() < to {
		if err := s.fd.Truncate(to); err != nil {
			return fmt.Errorf("storage: lengthen %s: %w", s.path, err)
		}
	}
	sync := func() error { return s.syncFile(nil, func() error { return prezeroSync(s.fd) }) }
	if err := prezeroNewStore(s.fd, sync, from, to, newRecoveryReporter(WithRecoveryProgress(context.Background(), s.onProgress), RecoveryGrow)); err != nil {
		return err
	}
	return s.syncFile(nil, s.fd.Sync)
}

// withNewChunks returns entries with those of the chunks a larger volume adds:
// no write is recorded, and nothing is known about them, as in a new store.
func withNewChunks(entries []chunkLSNEntryV3, chunks uint64) []chunkLSNEntryV3 {
	for uint64(len(entries)) < chunks {
		entries = append(entries, chunkLSNEntryV3{Unknown: true})
	}
	return entries
}
