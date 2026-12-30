package storage

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// flusher copies WAL entries to the extent region and frees WAL
// space. It runs as one background goroutine and can also be
// triggered manually.
//
// This is a faithful port of V2's blockvol.Flusher (without the
// CoW snapshot machinery, the io_uring batch-IO backend, and the
// replica-aware retention floor — those are V2 features outside
// V3 Phase 08 scope). The core algorithm is unchanged:
//
//  1. Snapshot the dirty map.
//  2. For each entry, read the WAL record header at the recorded
//     offset and compare the on-disk LSN to the snapshot LSN. A
//     mismatch means the WAL slot was recycled — skip the entry.
//  3. Read the data section, write it to the extent at the LBA's
//     natural offset.
//  4. fsync the file once for the whole batch.
//  5. Advance the on-disk checkpoint LSN to the highest LSN that
//     was actually verified-and-flushed.
//  6. Remove flushed entries from the dirty map using
//     compare-and-delete: only drop an entry whose LSN still
//     matches what we flushed. A concurrent Write() that bumped
//     the entry's LSN must NOT have its newer data lost.
//
// A cycle is bounded: it takes the LSN prefix of the synced entries whose
// data fits in a sixteenth of the WAL (boundCycleBatch), cut only at a record
// boundary (a native batch's blocks stay together), and the run loop starts
// the next cycle at once while entries remain. On a slow disk the checkpoint, and so the WAL space, then moves
// every bounded cycle instead of once per whole-map cycle (a guest write
// waiting for space sees reclaim progress). The prefix is what keeps the
// checkpoint invariant: checkpoint L means every record with LSN <= L is in
// the extent or superseded by a record of the same LBA with LSN > L, still in
// the WAL because L is below it. An earlier `maxBatch` truncation in an
// arbitrary order broke exactly that (it could leave an older record behind
// a newer checkpoint) and was removed; the synced-frontier filter below was
// already such a prefix. A full drain (flushOnce, the final flush of a stop)
// runs bounded cycles until its first frontier is drained.
type flusher struct {
	store    *WALStore     // the local data process this flusher serves
	interval time.Duration // upper bound on flush latency
	stopCh   chan struct{}
	doneCh   chan struct{}
	notifyCh chan struct{} // wakeup channel; bumped by admission under WAL pressure
	stopOnce sync.Once
	stopErr  error
	flushes  atomic.Uint64 // diagnostic
	bytesOut atomic.Uint64 // diagnostic
	instr    flusherInstrumentation

	// afterSnapshotForTest, when set, runs after the dirty-map snapshot is
	// taken and the publication lock released: the window in which a
	// concurrent append is not in this cycle's checkpoint. Tests only.
	afterSnapshotForTest func()
	// beforeSnapshotForTest, when set, runs after a cycle's entry checks
	// and before it takes store.mu for the dirty-map snapshot.
	beforeSnapshotForTest func()
	// Pauses after materialization/fsync, before map proof preparation. Tests only.
	afterExtentSyncForTest func()
	// Pauses after checkpoint/reuse publication, before the outer DM cleanup.
	afterCheckpointForTest func()
	// Pauses after the checkpoint is persisted (the WAL floor may have
	// advanced), before the cycle records its reclaimed bytes. Tests only.
	afterCheckpointPublishForTest func()
	// Runs before each extent write of a cycle (a slow disk). Tests only.
	beforeExtentWriteForTest func()

	pass flushPass // the run loop's pass position; owned by the run loop
}

// flushPass is where a cycle starts within a pass over the dirty entries:
// entries with LSN in (after, limit]. A pass writes every entry once, in
// bounded cycles, even when the checkpoint is held below them (a recycle
// floor, retention, a map): the next cycle starts after the previous
// batch's last LSN, not at the oldest dirty entry, so a held batch is not
// repeated. after is meaningful only within the recovery lifetime gen: a
// Recover may reuse LSNs, and a cycle that sees another lifetime starts the
// pass over (after = 0).
type flushPass struct {
	after, gen, limit uint64
}

// flushCycleResult is what one bounded cycle leaves: frontier is the synced
// WAL frontier it drained toward, last the batch's highest LSN, gen its
// recovery lifetime, and more reports entries in (last, frontier] that the
// batch bound left for the next cycle.
type flushCycleResult struct {
	frontier, last, gen uint64
	more                bool
	settled             bool // the cycle wrote its blocks and checkpointed them, or no block was left to write
}

// next is the pass position after this cycle.
func (r flushCycleResult) next(limit uint64) flushPass {
	return flushPass{after: r.last, gen: r.gen, limit: limit}
}

type flusherConfig struct {
	Interval time.Duration // default 100ms (matches V2's default)
}

func newFlusher(store *WALStore, cfg flusherConfig) *flusher {
	if cfg.Interval == 0 {
		cfg.Interval = 100 * time.Millisecond
	}
	return &flusher{
		store:    store,
		interval: cfg.Interval,
		stopCh:   make(chan struct{}),
		doneCh:   make(chan struct{}),
		notifyCh: make(chan struct{}, 1),
	}
}

// Notify wakes the flusher for an immediate flush cycle. Idempotent
// — multiple Notify calls coalesce into one wakeup (the channel has
// buffer 1).
func (f *flusher) Notify() {
	select {
	case f.notifyCh <- struct{}{}:
	default:
	}
}

// NotifyUrgent wakes the flusher for an urgent flush (WAL pressure).
// Today delegates to Notify(); V2 keeps the distinct name so a future
// priority channel can differentiate pressure-driven wakes from
// scheduled ticks. Port-faithful to weed/storage/blockvol/flusher.go.
func (f *flusher) NotifyUrgent() {
	f.Notify()
}

// run drives the flush loop. Wakes on either the periodic ticker
// or an explicit Notify(). Call once in a goroutine.
func (f *flusher) run() {
	f.runWithStartSignal(nil)
}

func (f *flusher) runWithStartSignal(started chan<- struct{}) {
	defer close(f.doneCh)
	ticker := time.NewTicker(f.interval)
	defer ticker.Stop()
	if started != nil {
		close(started)
	}
	var diagnostics checkpointLogLimiter
	for {
		select {
		case <-f.stopCh:
			// One last best-effort flush so a clean shutdown advances
			// the checkpoint as far as possible.
			f.stopErr = f.flushOnceAllowClosed()
			return
		case <-ticker.C:
			if err := f.cycle(); err != nil {
				diagnostics.report(err, time.Now())
			}
		case <-f.notifyCh:
			if err := f.cycle(); err != nil {
				diagnostics.report(err, time.Now())
			}
		}
	}
}

// Stop signals the flusher to stop and waits for the run loop to
// exit. Idempotent.
func (f *flusher) Stop() error {
	f.stopOnce.Do(func() {
		close(f.stopCh)
		<-f.doneCh
	})
	return f.stopErr
}

func (f *flusher) FlushCount() uint64   { return f.flushes.Load() }
func (f *flusher) BytesFlushed() uint64 { return f.bytesOut.Load() }

// cycle runs one bounded cycle for the run loop and, while entries at or
// below the synced frontier remain, wakes the loop for the next one at once;
// between cycles the loop still sees a stop. A pass that ends (or fails)
// starts the next one at the oldest dirty entry.
func (f *flusher) cycle() error {
	r, err := f.flushCycle(false, f.pass)
	f.instr.recordLocalWrites(r.settled, err, time.Now())
	f.pass = flushPass{limit: math.MaxUint64}
	if err == nil && r.more {
		f.pass = r.next(math.MaxUint64)
		f.Notify()
	}
	return err
}

// flushOnce drains every entry at or below the synced WAL frontier that its
// first cycle observes, in bounded cycles. Returns nil if there was nothing
// to flush, or surfaces extent-write / fsync errors. Entries appended during
// the drain stay for the run loop: a drain under a steady writer ends.
//
// Algorithm faithful to V2 weed/storage/blockvol/flusher.go
// FlushOnce. See type doc for the full sequence and the rationale
// for each invariant.
func (f *flusher) flushOnce() error {
	return f.flushOnceInternal(false)
}

func (f *flusher) flushOnceAllowClosed() error {
	return f.flushOnceInternal(true)
}

func (f *flusher) flushOnceInternal(allowClosed bool) error {
	p := flushPass{limit: math.MaxUint64}
	for {
		r, err := f.flushCycle(allowClosed, p)
		if err != nil || !r.more {
			return err
		}
		p = r.next(r.frontier)
	}
}

// boundCycleBatch keeps the LSN prefix of entries whose data fits in budget
// bytes, cut only at a record boundary: a native batch is one WAL record
// whose blocks carry consecutive LSNs (one WALOffset), and every entry of the
// last kept record stays, so a record is never split; the first record is
// kept whole even when it alone is over budget, so a cycle always makes
// progress. more reports entries left for the next cycle. It reorders
// entries by LSN.
func boundCycleBatch(entries []snapshotEntry, budget uint64, blockSize uint32) (kept []snapshotEntry, more bool) {
	if uint64(len(entries))*uint64(blockSize) <= budget {
		return entries, false
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].LSN < entries[j].LSN })
	k := int(max(budget/uint64(blockSize), 1))
	cut, rec := entries[k-1].LSN, entries[k-1].WALOffset
	for k < len(entries) && (entries[k].LSN <= cut || entries[k].WALOffset == rec) {
		cut = max(cut, entries[k].LSN)
		k++
	}
	return entries[:k], k < len(entries)
}

// flushCycle runs one bounded cycle over the entries of pass p: LSN above
// p.after (within its recovery lifetime) and at or below both the synced WAL
// frontier and p.limit.
func (f *flusher) flushCycle(allowClosed bool, p flushPass) (r flushCycleResult, err error) {
	defer f.instr.endBusyPhase()
	cycleStart := time.Now()
	store := f.store
	if err := store.stickyIOFault(); err != nil {
		return r, err // no checkpoint advance after a failed fsync
	}

	if err := store.syncWALPressureV3(); err != nil {
		return r, fmt.Errorf("flusher: pressure WAL sync: %w", err)
	}

	if f.beforeSnapshotForTest != nil {
		f.beforeSnapshotForTest()
	}
	store.mu.RLock()
	if store.closed && !allowClosed {
		store.mu.RUnlock()
		return r, nil
	}
	// A store opened for chunk use drains nothing before its chunk layer
	// attaches: the dirty blocks stay in the WAL (replayed again after a
	// crash) and are served from the dirty map; the first drain after
	// attach marks them local (OnExtentWrite). This includes the final
	// flush of a stop. Checked under store.mu, with the snapshot: the owner
	// sets the hold before Recover, which takes store.mu, so a cycle that
	// started before the hold and snapshots the recovered dirty map sees it.
	if store.drainHeld.Load() {
		store.mu.RUnlock()
		f.instr.setPhase(flusherDrainHeld)
		return r, nil
	}
	snapshotStart := time.Now()
	// Hold the publication lock across all shards: a later shard must not
	// include a write whose predecessor was omitted from an earlier shard.
	// Release before WAL reads, extent writes or fsync.
	// Bind materialization to the same Recover lifetime as this snapshot.
	// Recover holds store.mu at both generation boundaries.
	var recoveryGen uint64

	recoveryGen = store.v3.recoverGen.Load()
	r.gen = recoveryGen
	after := p.after
	if p.gen != recoveryGen {
		after = 0 // another recovery lifetime: LSNs may be reused, start the pass over
	}

	entries := store.dm.snapshot()
	// Write-ahead (INV-WAL-V3-WRITE-AHEAD-001): only entries whose WAL
	// record is durable reach the extent. An entry above the synced WAL
	// frontier stays dirty for a later cycle: written now, a power loss
	// could keep its extent page and lose its record, leaving extent bytes
	// that no recovered record or map entry accounts for. A cycle with no
	// synced entry is idle: no extent write and no fsync.
	synced := store.v3.wack.Load()
	zeroHoles := store.zeroHoles
	store.mu.RUnlock()
	r.frontier = min(synced, p.limit)
	dirty := len(entries)
	kept := entries[:0]
	for _, e := range entries {
		if e.LSN > after && e.LSN <= r.frontier {
			kept = append(kept, e)
		}
	}
	entries = kept
	if len(entries) == 0 {
		r.settled = dirty == 0
		if dirty > 0 && after == 0 && p.limit == math.MaxUint64 {
			f.instr.setPhase(flusherWALSync) // every dirty entry is above the synced frontier
		} else {
			f.instr.setPhase(flusherIdle)
		}
		return r, store.refreshW() // the mode-C idle refresh (DESIGN 6.2)

	}
	desc, floorBefore, floorOK := store.v3.pub.walSnapshotV3()
	walSize := desc.WALSize
	if walSize == 0 {
		walSize = store.sb.WALSize
	}
	entries, r.more = boundCycleBatch(entries, walSize/16, store.sb.BlockSize)
	if r.more {
		f.instr.boundedCycles.Add(1)
	}
	for _, e := range entries {
		r.last = max(r.last, e.LSN)
	}
	f.instr.setPhase(flusherWriting)
	if f.afterSnapshotForTest != nil {
		f.afterSnapshotForTest()
	}
	finishCycle := f.instr.recordCycle(
		cycleStart, time.Since(snapshotStart), entries, store.sb.BlockSize,
	)
	defer func() { finishCycle(err == nil) }()

	// Validate and materialize each complete WAL record before using it for
	// checkpoint progress. Partial extent writes are safe because checkpoint
	// publication happens only after the whole snapshot and fsync succeed.
	var maxLSN uint64
	writtenEntries := make([]snapshotEntry, 0, len(entries))
	defer func() {
		f.instr.recordWrittenOpportunity(writtenEntries, store.sb.BlockSize)
	}()

	// Adjacent blocks of a native batch share one immutable, validated record.
	// Keep only one record (at most WALSize bytes), scoped to this Recover lifetime.

	sort.Slice(entries, func(i, j int) bool {
		if entries[i].WALOffset == entries[j].WALOffset {
			return entries[i].DataOffset < entries[j].DataOffset
		}
		return entries[i].WALOffset < entries[j].WALOffset
	})
	recordCache := &flushRecordCacheV3{recoveryGen: recoveryGen}

	// Neighbouring all-zero blocks land together, as one hole.
	var zeroRun []snapshotEntry
	landZeros := func() error {
		if len(zeroRun) == 0 {
			return nil
		}
		admitted := store.admitExtentWrite(f.stopCh) // once for the run
		writeStart := time.Now()
		landed, err := store.landZeroRun(zeroRun)
		bytes := len(landed) * int(store.sb.BlockSize)
		if len(landed) > 0 || err != nil {
			f.instr.recordExtentWrite(bytes, time.Since(writeStart), err)
		}
		admitted()
		if err != nil {
			return fmt.Errorf("flusher: zero run at LBA %d: %w", zeroRun[0].LBA, err)
		}
		f.bytesOut.Add(uint64(bytes))
		writtenEntries = append(writtenEntries, landed...)
		for range len(zeroRun) - len(landed) {
			f.instr.recordSupersededEntry()
		}
		zeroRun = zeroRun[:0]
		return nil
	}

	for _, e := range entries {
		data, _, err := f.readDirtyRecordV3Cached(e, recordCache)
		if err != nil {
			return r, err
		}
		if f.beforeExtentWriteForTest != nil {
			f.beforeExtentWriteForTest()
		}
		if e.LSN > maxLSN {
			maxLSN = e.LSN
		}
		if n := len(zeroRun); n > 0 && (n == zeroRunBlocks || e.LBA != zeroRun[n-1].LBA+1) {
			if err := landZeros(); err != nil {
				return r, err
			}
		}
		if zeroHoles && isAllZero(data) {
			zeroRun = append(zeroRun, e)
			continue
		}
		admitted := store.admitExtentWrite(f.stopCh) // a cut's last pass and pause
		writeStart := time.Now()
		written, err := store.writeExtentIfCurrent(e.LBA, e.LSN, data)
		if written || err != nil {
			f.instr.recordExtentWrite(len(data), time.Since(writeStart), err)
		}
		admitted()
		if err != nil {
			return r, fmt.Errorf("flusher: write extent LBA %d: %w", e.LBA, err)
		}
		if written {
			f.bytesOut.Add(uint64(len(data)))
			writtenEntries = append(writtenEntries, e)
		} else {
			f.instr.recordSupersededEntry()
		}
	}
	if err := landZeros(); err != nil {
		return r, err
	}
	// Step 2: one fsync covers all extent writes in this batch
	// (and any other in-flight WAL writes since they share a file).
	f.instr.setPhase(flusherExtentSync)
	syncStart := time.Now()
	syncErr := store.syncFile(nil, func() error { return store.syncExtentFile() })
	f.instr.recordExtentSync(time.Since(syncStart), syncErr)
	if syncErr != nil {
		return r, fmt.Errorf("flusher: fsync after extent writes: %w", syncErr)
	}

	if f.afterExtentSyncForTest != nil {
		f.afterExtentSyncForTest()
	}

	// Step 3: advance the on-disk checkpoint to the highest LSN
	// that was successfully flushed in this cycle. Because we
	// processed the entire consistent snapshot, every entry
	// with LSN <= maxLSN is in extent or superseded by a retained newer
	// WAL record. Concurrent writes remain dirty for the next cycle.
	if maxLSN > 0 {
		// The released tail is persisted with the checkpoint, before the
		// writer may reuse those bytes.
		var publishErr error
		f.instr.setPhase(flusherCheckpoint)
		cpBefore := store.CheckpointLSN()

		publishErr = store.persistCheckpointV3(maxLSN, recoveryGen)
		if f.afterCheckpointPublishForTest != nil {
			f.afterCheckpointPublishForTest()
		}

		f.instr.recordCheckpoint(publishErr, cpBefore, store.CheckpointLSN(), time.Now())
		if _, floorAfter, ok := store.v3.pub.walSnapshotV3(); ok && floorOK && floorAfter > floorBefore {
			f.instr.reclaimedBytes.Add(floorAfter - floorBefore)
		}
		if err := publishErr; err != nil {
			return r, fmt.Errorf("flusher: persist checkpoint %d: %w", maxLSN, err)
		}

	}

	if f.afterCheckpointForTest != nil {
		f.afterCheckpointForTest()
	}

	// Step 4: remove flushed entries from the dirty map using
	// compare-and-delete. If a concurrent Write() bumped an entry's
	// LSN after our snapshot, this leaves the newer entry alone.
	// V3 may have clamped its checkpoint to Wack (or held it for a map).
	// Keep the uncovered entries as retry work even though their extent
	// bytes were fsynced: a later Sync plus cycle must advance checkpoint
	// AND coverage, rather than merely refreshing W on an empty dirty map.

	// Serialize validation and LSN-only retirement with Recover. A new
	// lifetime can reuse the same LBA, physical offset and LSN.
	store.mu.Lock()
	if !store.v3.flushLifetimeValidV3(recoveryGen) {
		store.mu.Unlock()
		return r, mapCoverageRefusal("recovery_lifetime_changed")
	}
	checkpoint := store.checkpointLSN
	if checkpoint >= maxLSN && maxLSN+1 > store.walTail {
		store.walTail = maxLSN + 1
	}
	// Every dirty entry at or below the checkpoint, not only this batch's.
	store.checkpointedV3Locked(checkpoint)

	store.mu.Unlock()

	f.flushes.Add(1)
	r.settled = len(writtenEntries) > 0

	return r, store.refreshW() // the mode-C idle refresh (DESIGN 6.2)

}

func (f *flusher) readDirtyRecord(e snapshotEntry) (data []byte, entrySize uint64, err error) {

	return f.readDirtyRecordV3(e)

}
