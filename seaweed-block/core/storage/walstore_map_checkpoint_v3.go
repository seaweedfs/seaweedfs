package storage

import (
	"fmt"
	"time"
)

// Actual owned-map checkpoint path, still dark until the single activation.
// capture/lifecycle admission remains with the existing caller; preparation
// performs no I/O under store/descriptor/leader locks. Publication uses the
// existing syncMu -> store.mu -> descMu -> fileSyncMu graph.

// Caller holds WALStore.mu. Higher-LSN writes update the max; a reused or
// lower/equal effective LSN is conservative UNKNOWN, independent of the max.
// A reused ordered LSN below a speculative max can set UNKNOWN here without
// invalidating a prefix proof; the max and retained suffix stay conservative.
// Capture is the only future owner allowed to clear UNKNOWN after a version
// check. Keeping it set here cannot manufacture a remotely clean chunk.
func (s *WALStore) recordMapWriteV3(lba, lsn uint64) {
	v := s.v3
	if v.ownedMap == nil {
		return
	}
	index := int(lba / v.ownedMap.chunkBlocks)
	e := v.mapEntries.at(index)
	if lsn <= e.LSN {
		e.Unknown = true
	}
	e.LSN = max(e.LSN, lsn)
	if e.Local != nil {
		cb := v.ownedMap.chunkBlocks
		start := (lba / cb) * cb
		count := min(cb, s.sb.VolumeSize/uint64(s.sb.BlockSize)-start)
		e.Local = e.Local.mark(lba%cb, count)
	}
	v.mapEntries.set(index, e)
	if h := s.chunk.Load(); h != nil {
		h.sink.OnMapEntryChange(uint64(index))
	}
}

// Recover may scan retained records already represented by the durable bitmap.
// Re-mark only the suffix above that chunk's persisted position; otherwise an
// epoch reset could resurrect local work that the bitmap durably cleared.
func (s *WALStore) recordMapReplayV3(lba, lsn uint64) {
	v := s.v3
	if v.ownedMap == nil {
		return
	}
	index := lba / v.ownedMap.chunkBlocks
	prior := v.mapEntries.at(int(index)).Local
	baseline := v.pub.mapCurrent.entries.at(int(index)).LSN
	s.recordMapWriteV3(lba, lsn)
	if lsn <= baseline {
		e := v.mapEntries.at(int(index))
		e.Local = prior
		v.mapEntries.set(int(index), e)
	}
}

func (s *WALStore) prepareOwnedMapCheckpointV3(cp uint64) (*preparedMapPublicationV3, error) {
	return s.prepareMapCheckpointV3(cp, false)
}

// mapFormatV1MaxBytes is the largest volume with a chunk layer whose map is
// checkpointed in its first format: each such checkpoint writes the whole
// root. A store without a chunk layer never leaves that format and is
// checkpointed in it at every size.
const mapFormatV1MaxBytes = 256 << 30

// prepareMapCheckpointV3 prepares the map's checkpoint at cp; seed says that
// it is a seed's.
func (s *WALStore) prepareMapCheckpointV3(cp uint64, seed bool) (prepared *preparedMapPublicationV3, err error) {
	phases := MapCheckpointPhases{}
	captureStart := time.Now()
	defer func() {
		if prepared != nil {
			phases.ComparedEntryPages = prepared.candidate.phases.ComparedEntryPages
			phases.WrittenPages = prepared.candidate.phases.WrittenPages
			prepared.candidate.phases = phases
		}
		if s.v3.ownedMap != nil {
			s.v3.ownedMap.recordCheckpointPhases(phases, err)
		}
	}()

	v := s.v3
	s.mu.Lock()
	if err := s.stickyIOFault(); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	v.pub.descMu.Lock()
	prior, domain := v.pub.mapCurrent, v.pub.mapDomain
	if prior == nil || prior.owner != v.ownedMap || domain != v.mapProof {
		v.pub.descMu.Unlock()
		s.mu.Unlock()
		return nil, mapCoverageRefusal("map_binding_changed")
	}
	// The legacy flat-root cost is bounded by its released geometry. The
	// initial all-Unknown creation root remains valid, and so does the one that
	// a seed writes of the same empty map (proven on the entries captured below,
	// under the same locks); every other large-store map publication requires
	// the modeled first-attach coverage upgrade. The store of a volume with a
	// chunk layer has a layout identity from its creation on. One without has
	// no attach to wait for: refused here, its log would never drain.
	if prior.formatID() == mapFormatIDV1 && s.sb.VolumeSize > mapFormatV1MaxBytes && v.pub.cur.LayoutSet && !(seed && s.provenEmptyLocked(&v.pub.cur)) {
		v.pub.descMu.Unlock()
		s.mu.Unlock()
		return nil, fmt.Errorf("%w: volume above 256 GiB requires the first-attach coverage upgrade before a map checkpoint", ErrChunkCoverageUnavailable)
	}
	proof := domain.snapshotV3()
	// Entries may already contain LSNs above cp or W from earlier appends: max-LSN
	// entries are monotone and idempotent under retained-suffix replay.
	entries := v.mapEntries.capture()
	walHead := s.walHead
	v.pub.descMu.Unlock()
	s.mu.Unlock()
	phases.CaptureNs = time.Since(captureStart).Nanoseconds()
	// Capture bitmap entries before the data sync. A fill or append may have
	// arrived after the flusher's earlier sync; publishing that bit first could
	// make an unwritten extent authoritative after a crash.
	if prior.formatID() == mapFormatIDCoverage {
		// Local bits can name speculative appends above W. Make the captured
		// WAL prefix durable before any map page can name those bits. This is
		// the WAL leaf, not Sync: preparation may run on the flusher itself.
		if walHead > v.wack.Load() {
			syncStart := time.Now()
			syncErr := s.syncFile(nil, s.syncWALFile)
			phases.WALSyncNs = time.Since(syncStart).Nanoseconds()
			if err := syncErr; err != nil {
				return nil, err
			}
		}
		syncStart := time.Now()
		syncErr := s.syncFile(nil, s.fd.Sync)
		phases.ExtentSyncNs = time.Since(syncStart).Nanoseconds()
		if err := syncErr; err != nil {
			return nil, err
		}
	}
	prepareStart := time.Now()
	c, err := v.ownedMap.prepareNextEntriesV3(cp, entries, prior)
	phases.PrepareNs = time.Since(prepareStart).Nanoseconds()
	if err != nil {
		return nil, err
	}
	if !proof.validV3(domain) {
		v.ownedMap.abandonCandidateV3(c) // prepared but never publishable
		return nil, mapCoverageRefusal("proof_changed_during_prepare")
	}
	return &preparedMapPublicationV3{candidate: c, proof: proof, entryCapturePages: entries.visitedPages}, nil
}

func (s *WALStore) persistOwnedMapCheckpointV3(highestLSN, recoveryGen uint64) error {
	v := s.v3
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	cp := min(highestLSN, v.wack.Load())
	if hold := s.ckptHoldBelow.Load(); hold > 0 {
		cp = min(cp, hold-1)
	}
	s.mu.RLock()
	floorSource := s.recycleFloorSrc
	s.mu.RUnlock()
	if floorSource != nil {
		if floor, active := floorSource.MinPinAcrossActiveSessions(); active {
			cp = min(cp, floor)
		}
	}
	if cp <= v.pub.current().CheckpointLSN {
		endWait := s.ckpt.enter(ckptLeaderWait)
		v.syncMu.Lock()
		endWait(0)
		defer v.syncMu.Unlock()
		endLock := s.ckpt.enter(ckptStoreLockWait)
		s.mu.Lock()
		endLock(0)
		defer s.mu.Unlock()
		if !v.flushLifetimeValidV3(recoveryGen) {
			return mapCoverageRefusal("recovery_lifetime_changed")
		}
		return s.rolloverCheckpointV3Locked()
	}
	// The extent was fsynced by the flusher. The publication sets the
	// checkpoint and retires the dirty entries at or below it itself
	// (checkpointedV3Locked, under the store lock it holds).
	_, err := s.publishCheckpointV3(cp, false, recoveryGen)
	return err
}

// publishCheckpointV3 is the one v3 checkpoint publication (plan row 9: the
// flusher's checkpoint, SeedChunkFrontier and retireInstalledBaseV3 use it).
// The optional metadata and chunk callbacks settle first, then the owned-map
// candidate is persisted outside every lock, then the sole slot publisher runs
// under the leader role (syncMu), refusing a candidate from another recovery
// lifetime or one above the acknowledged W. seed raises the acknowledged W to
// cp in the same leader section (a frontier below which no entry is needed).
// The caller has made the extent durable. Nothing is published on any error.
func (s *WALStore) publishCheckpointV3(cp uint64, seed bool, recoveryGen uint64) (descriptorV3, error) {
	v := s.v3
	endHooks := s.ckpt.enter(ckptHooks)
	if s.metadata != nil {
		if err := s.metadata.BeforeCheckpointAdvance(cp); err != nil {
			endHooks(0)
			return descriptorV3{}, err
		}
	}
	if h := s.chunk.Load(); h != nil {
		if err := h.sink.BeforeCheckpointAdvance(cp); err != nil {
			endHooks(0)
			return descriptorV3{}, err
		}
	}
	endHooks(0)
	prepared, err := s.prepareMapCheckpointV3(cp, seed)
	if err != nil {
		return descriptorV3{}, err
	}
	if h := v.testMapPrepared; h != nil {
		h()
	}
	endWait := s.ckpt.enter(ckptLeaderWait)
	v.syncMu.Lock()
	endWait(0)
	defer v.syncMu.Unlock()
	// The candidate proof alone is insufficient: it was prepared after extent
	// I/O and could belong to a newer Recover lifetime than those bytes.
	if !v.flushLifetimeValidV3(recoveryGen) {
		prepared.abandonV3()
		return descriptorV3{}, mapCoverageRefusal("recovery_lifetime_changed")
	}
	// A checkpoint hold installed after this candidate was prepared
	// (HoldCheckpointBelow takes this leader role) is rechecked here: the
	// candidate is not published, and the next cycle prepares one under the
	// hold. A seed is a chunk layer's inherited frontier (single-replica, no
	// hold), or the image of an earlier rebuild (retireInstalledBaseV3).
	if hold := s.ckptHoldBelow.Load(); !seed && hold > 0 && cp >= hold {
		prepared.abandonV3()
		return descriptorV3{}, nil
	}
	wack := v.wack.Load()
	if seed {
		wack = max(wack, cp)
	}
	if wack < cp {
		prepared.abandonV3()
		return descriptorV3{}, mapCoverageRefusal("checkpoint_above_wack")
	}
	s.mu.RLock()
	retention := s.recoveryRetentionLSNs
	s.mu.RUnlock()
	releaseLSN := uint64(0)
	if cp > retention {
		releaseLSN = cp - retention
	}
	tail := v.w.reclaimThroughV3(releaseLSN)
	// Keep writer admission excluded until both durable publications AND the
	// old dirty references are settled. The ordinary publisher releases a
	// supplied store lock before I/O, so acquire it here and pass nil instead.
	endLock := s.ckpt.enter(ckptStoreLockWait)
	s.mu.Lock()
	endLock(0)
	defer s.mu.Unlock()
	d, err := v.pub.publishMapV3(nil, nil, prepared, func(n *descriptorV3) error {
		n.W = max(n.W, wack)
		n.CheckpointLSN = cp
		n.RetainedTail = max(n.RetainedTail, tail)
		n.RetainedHead = max(n.RetainedHead, n.RetainedTail)
		if n.BaseState == BaseInstalling {
			// The log moves on with the checkpoint in an install too: a
			// rebuild takes as many writes as the guest makes meanwhile.
			n.BaseCursor = max(n.BaseCursor, n.RetainedTail)
		}
		return nil
	})
	if err != nil {
		return descriptorV3{}, err
	}
	// Reuse still waits for BOTH valid slots. This uses the same sole
	// publisher and existing immutable map; failure keeps the old slot pin
	// and latches the store before the flusher retires dirty entries.
	if _, err := v.pub.rolloverIfPinned(); err != nil {
		return descriptorV3{}, err
	}
	// Only a successful checkpoint plus rollover may retire retry ownership.
	// Every current entry <= cp is durable in extent (a newer concurrent write
	// has a higher LSN and survives). No writer can reuse a released slot until
	// this store lock is released, after these references have disappeared.
	s.checkpointedV3Locked(d.CheckpointLSN)
	if seed {
		v.appended.Store(max(v.appended.Load(), cp))
		v.wack.Store(wack)
	}
	return d, nil
}

// Caller holds store.mu; the successful durable checkpoint proves the current
// versions at/below cp are in extent. Each shard preserves newer WAL entries.
// Only checkpointedV3Locked calls it: every path that sets the checkpoint
// retires through the same step.
func (s *WALStore) retireCheckpointDirtyV3Locked(cp uint64) {
	for i := range s.dm.shards {
		shard := &s.dm.shards[i]
		shard.mu.Lock()
		for lba, e := range shard.m {
			if e.lsn <= cp {
				delete(shard.m, lba)
			}
		}
		shard.mu.Unlock()
	}
}

// Caller holds store.mu (and, except write admission, the leader role).
// No writer may use the newly released floor until its obsolete dirty
// references are retired. On failure keep those exact retry entries.
func (s *WALStore) rolloverCheckpointV3Locked() error {
	d, floor, valid := s.v3.pub.walSnapshotV3()
	if valid && floor >= d.RetainedTail {
		return nil
	}
	if _, err := s.v3.pub.rolloverIfPinned(); err != nil {
		return err
	}
	s.checkpointedV3Locked(d.CheckpointLSN)
	return nil
}
