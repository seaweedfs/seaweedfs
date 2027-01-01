package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/core/iolatency"
)

// WALStore is a crash-safe block store backed by one preallocated
// file with three regions: superblock, circular WAL, and a
// block-indexed extent. Writes append to the WAL and become durable
// at the next group-committed fsync; an explicit Flush moves
// committed WAL entries into their extent slots and advances the
// checkpoint LSN, so the WAL stays bounded across long write streams.
//
// File layout:
//
//	[0 .. superblockSize)               4KB superblock (magic, geometry, WAL state)
//	[superblockSize .. extentOffset)    circular WAL region (sb.WALSize bytes)
//	[extentOffset .. extentOffset+VolSz) block-indexed extent (sb.VolumeSize bytes)
//
// Concurrency model: a single Mutex guards in-memory metadata; the
// WAL writer has its own internal mutex; reads of dirty entries take
// only that smaller lock. Writes are durable when Sync() returns.
//
// What this implementation provides (see core/storage/logical_storage.go
// for the full LogicalStorage contract):
//   - Acked writes (covered by a returned Sync) survive process kill
//     and clean restart.
//   - Recovery is deterministic: replay WAL entries past the last
//     checkpoint into the dirty map; reads find them there until
//     Flush moves them to the extent.
//   - Group commit batches concurrent Sync() callers into one fsync.
//
// What this implementation deliberately does NOT do (preserve narrow
// scope; future implementations behind LogicalStorage may add):
//   - Snapshots
//   - Replication-aware ship/apply paths
//   - Online resize
//   - Compaction (the WAL is bounded but periodic checkpoints free space)
type WALStore struct {
	walHold        walHoldInstrumentation
	dataSyncStatus DataSyncStatus // selected before publication; never changes in this open

	// recoveryWarnings and holesSuspected: the last Recover's typed
	// warnings, and how many recoveries found a WAL hole (issue #51).
	recoveryWarnings []string
	holesSuspected   uint64

	fileSyncLatency iolatency.Histogram
	metadata        BlockMetadata // immutable before publication

	path string
	fd   *os.File
	sb   *superblock

	dm        *dirtyMap
	committer *GroupCommitter
	syncCache func() error

	flusher   *flusher      // background WAL→extent applier; nil if disabled
	admission *walAdmission // backpressure on WAL pressure; nil if disabled

	// admissionTimeout is the per-Write deadline for admission. If
	// the WAL stays above the hard watermark for longer than this,
	// the Write returns errWALFull. Defaults to 30s.
	admissionTimeout time.Duration

	// Publication lock order: lifecycleMu -> mu -> WAL mutex, then dirty
	// shard (WAL and shard are not held together). Snapshot takes mu ->
	// shard. Never acquire mu while holding a dirty-shard lock.
	lifecycleMu sync.RWMutex
	mu          sync.RWMutex
	// captureMu is the chunk layer's capture write barrier: Write,
	// WriteBatch, ApplyEntry, WriteExtentDirect and Recover hold it shared
	// (before lifecycleMu); a quiesced cut holds it exclusively. Order:
	// captureMu -> lifecycleMu -> mu.
	captureMu sync.RWMutex
	// captureMu orders permanent attachment shutdown with hook publication.
	attachClosed            bool
	closeComplete           chan struct{}
	closeResult             error
	lastStop                atomic.Pointer[StoreStopPhases]
	closedCheckpoint        atomic.Pointer[MapCheckpointPhases]
	ckpt                    checkpointSteps // the flusher checkpoint's per-step timing
	fenceZeroBytes          atomic.Uint64   // WAL fence bytes written as zeros, counted after the data sync
	fenceDirectBytes        atomic.Uint64   // of those, bytes written O_DIRECT (page cache bypassed)
	fenceSkips              atomic.Uint64   // fences skipped: the same range was fenced in this open with no WAL write since
	testDestructiveSnapshot func()          // nil scheduling control, before any capture lock
	testCloseSnapshot       func()          // nil in production; called without captureMu

	// chunk is the attached chunk layer's hooks; nil when none.
	chunk atomic.Pointer[chunkHooks]
	// drainHeld (HoldExtentDrainUntilChunkLayer): the flusher drains no
	// dirty block to the extent until a chunk layer is attached.
	drainHeld atomic.Bool
	extentMu  [zeroRunBlocks]sync.RWMutex
	closed    bool
	nextLSN   uint64 // next LSN to assign to a write
	syncedLSN uint64 // highest LSN durably present in extent OR WAL after fsync
	walTail   uint64 // exposed S boundary (oldest retained LSN)
	walHead   uint64 // exposed H boundary (newest written LSN)

	// extentBase is the absolute file offset where the extent region
	// begins; cached for fast read/write.
	extentBase uint64

	// checkpointLSN is the highest LSN whose data has been durably
	// written into the extent and recorded in the on-disk superblock.
	// Recovery skips WAL records with LSN <= checkpointLSN. Advanced
	// only by the flusher.
	checkpointLSN uint64

	// recoveryRetentionLSNs is the operator-tunable retention window
	// past checkpointLSN: the recovery scan accepts fromLSN as long
	// as fromLSN > checkpointLSN - recoveryRetentionLSNs. Zero means
	// strict checkpoint-driven recycle. Operator sets via
	// blockvolume's --wal-retention-lsns flag at store construction.
	// Stored in-memory only — NOT persisted to the superblock; on
	// restart the daemon re-applies the flag.
	//
	// Pinned by: INV-G6-RETENTION-POLICY-OPERATOR-VISIBLE.
	recoveryRetentionLSNs uint64

	// recycleFloorSrc gates `persistCheckpoint` advancement when
	// non-nil: the proposed checkpoint cannot exceed the source's
	// reported `MinPinAcrossActiveSessions`. Set via
	// SetRecycleFloorSource at daemon wiring time when
	// --recovery-mode=dual-lane.
	//
	// nil = no gate (legacy behavior). Per docs/recovery-wiring-plan.md
	// §6 + INV-RECYCLE-GATED-BY-MIN-ACTIVE-PIN.
	recycleFloorSrc RecycleFloorSource

	// ckptHoldBelow, when non-zero, keeps the checkpoint below that LSN: the
	// smallest of ckptHolds, the outstanding holds (HoldCheckpointBelow,
	// ReleaseCheckpointHold), kept under ckptHoldMu.
	ckptHoldBelow atomic.Uint64
	ckptHoldMu    sync.Mutex
	ckptHolds     []uint64

	localFence atomic.Uint64 // FenceLocalWrites: odd while local writes are fenced

	syncs atomic.Uint64 // completed logical Sync calls (test/diagnostic)
	instr writeInstrumentation

	// v3 is non-nil for a format-v3 store (walstore_v3.go). Production
	// selectors use v3; legacy files are refused without mutation.
	v3 *walStoreV3State

	// Physical WAL sync attempts exclude the separate metadata/checkpoint syncs.
	syncWALFile  func() error
	walSyncCalls atomic.Uint64
	// syncExtentFile is the flusher's fsync after extent writes (the same
	// file as the WAL); a seam for fault injection.
	syncExtentFile func() error
	// zeroHoles: the flusher lands all-zero blocks as holes
	// (WALStoreOptions.SpaceBack). Never changes in this open.
	// Under mu; a cycle reads it with its snapshot.
	zeroHoles bool
	// testBeforeHole, test-only, runs before each hole, with the extent locks
	// of its blocks held; an error stands for a hole that fails.
	testBeforeHole func(first, blocks uint64) error
	// ioFault latches the first fsync failure of the file (ErrFsyncFailed)
	// or the first failed WAL append (ErrAppendFailed).
	ioFault atomic.Pointer[RecoveryFailure]
	// onFault is told of the first such fault before anybody else learns of it:
	// until it returns no caller has the error and the store does not say that
	// it stopped. A second fault waits for the same call (WALStoreOptions.OnFault).
	onFault   func(error)
	faultOnce sync.Once
	// recordSyncStops: a failed sync of another local file of the copy is such a
	// fault too (WALStoreOptions.RecordSyncStops).
	recordSyncStops bool
	// writeFailed: a write of the file failed, also one that is tried again
	// and so latches nothing (noteWriteFailure). Never cleared.
	writeFailed atomic.Bool
	// fileSyncMu serializes every fsync of the store's file (WAL, extent,
	// superblock) with the latching of its failure, and each superblock
	// publication holds it across its pwrite and fsync: a publication that
	// passes the fault check cannot complete after another path's fsync
	// failed. Leaf lock: taken last, nothing is acquired under it.
	fileSyncMu sync.Mutex
	// testAfterAdmit, when set, runs in Write, WriteBatch and ApplyEntry
	// after entry/capacity checks. Queued calls have not taken the append
	// lock; no-ticket fast calls already own it. Tests only.
	testAfterAdmit func()
	// testBeforeFileSync, when set, runs in syncFile just before fileSyncMu
	// is taken. Tests only.
	testBeforeFileSync   func()
	testBeforeSyncCache  func()                                    // before a store Sync's file sync (syncWithPhases); tests only
	testSyncCacheFault   func() error                              // after it: a non-nil error fails that Sync (nothing latched); tests only
	testExtentWrite      func(data []byte, off int64) (int, error) // instead of an extent write; tests only
	testBeforeFenceWrite func() error                              // before each fence slice's zero writes (an error fails the write); tests only
	testBeforeFenceFsync func() error                              // before each fence slice's fsync (an error fails the fsync); tests only
	testAfterFenceFsync  func()                                    // after each fence slice's fsync returns; tests only

	// A cut's hold on new flusher extent writes (holdExtentWrites): extentGate
	// serializes the hold with extent-write admission, extentHeld says it is
	// on, extentHoldWake is closed when it is released.
	extentGate      sync.RWMutex
	extentHeld      atomic.Bool
	extentHoldWake  atomic.Pointer[chan struct{}]
	extentHeldWaits atomic.Uint64 // extent writes that waited for a hold
	// testHoldIgnoresHardMark keeps held extent writes held at the hard mark
	// (only the barrier gives the hold up); false in production.
	testHoldIgnoresHardMark bool
	// Generations cover completed append attempts and recovery publication.
	walMutation     atomic.Uint64
	durableMutation atomic.Uint64
	// Replicated/direct paths conservatively disable dedup for this open store.
	bypassSyncDedup atomic.Bool
}

// CreateWALStore initializes a new store file at path. Fails if path
// already exists. Use OpenWALStore for the recovery path.
//
// numBlocks defines the addressable block range; blockSize is the IO
// unit (default 4096 if zero). The on-disk file is preallocated to
// hold the superblock + WAL region + a fully addressable extent.
// DefaultWALBytes is the WAL region a created store reserves.
const DefaultWALBytes = 64 << 20

func CreateWALStore(path string, numBlocks uint32, blockSize int) (*WALStore, error) {
	return CreateWALStoreWithOptions(path, numBlocks, blockSize, WALStoreOptions{})
}

func CreateWALStoreWithOptions(path string, numBlocks uint32, blockSize int, opts WALStoreOptions) (*WALStore, error) {
	if blockSize == 0 {
		blockSize = DefaultBlockSize
	}
	if blockSize < 0 || uint64(blockSize) > uint64(^uint32(0)) {
		return nil, errSuperblockBadVolume
	}
	if err := geometry.ValidateVolumeSize(uint64(numBlocks) * uint64(blockSize)); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	cb := opts.ChunkBlocks
	if cb == 0 {
		cb = 1024
	}
	return createWALStoreV3Configured(path, numBlocks, uint32(blockSize), DefaultWALBytes, opts.WMode, 0, uint64(cb), opts)
}

// OpenWALStore opens an existing store file WITHOUT recovering it.
// Call Recover() before any Read/Write to replay the WAL.
func OpenWALStore(path string) (*WALStore, error) {
	return OpenWALStoreWithOptions(path, WALStoreOptions{})
}

func OpenWALStoreWithOptions(path string, opts WALStoreOptions) (*WALStore, error) {
	return openWALStoreV3WithOptions(path, true, opts)
}

// openInitializedV3 binds native state before starting background workers.
func openInitializedV3(path string, f *os.File, sb *superblock, metadata BlockMetadata, spaceBack bool, init func(*WALStore) error) (*WALStore, error) {
	holes := false
	if spaceBack {
		mode, err := configuredAllocationMode()
		if err != nil {
			return nil, err
		}
		holes = mode != "prezero"
	}
	dataSync, syncStatus, err := bindDataFileSync(f, holes)
	if err != nil {
		return nil, err
	}
	dm := newDirtyMap(64) // 64 shards is plenty for Phase 07 demo workloads

	s := &WALStore{
		metadata:       metadata,
		dataSyncStatus: syncStatus,
		zeroHoles:      holes,
		path:           path,
		fd:             f,
		sb:             sb,
		dm:             dm,
		extentBase:     sb.WALOffset + sb.WALSize,
		nextLSN:        sb.WALCheckpointLSN + 1,
		syncedLSN:      sb.WALCheckpointLSN,
		walTail:        retainedLSNFromCheckpoint(sb.WALCheckpointLSN),
		walHead:        sb.WALCheckpointLSN,
		checkpointLSN:  sb.WALCheckpointLSN,
	}

	if s.nextLSN < 1 {
		s.nextLSN = 1
	}
	// The initial superblock must be synced even before the first write.
	s.walMutation.Store(1)
	s.syncWALFile = func() error {
		s.walSyncCalls.Add(1)
		return dataSync()
	}
	s.syncExtentFile = dataSync
	if err := init(s); err != nil {
		return nil, err
	}
	committer := NewGroupCommitter(GroupCommitterConfig{
		SyncFunc: s.syncWALBatch,
		MaxDelay: 1 * time.Millisecond,
		MaxBatch: 64,
	})
	go committer.Run()
	s.committer = committer
	s.syncCache = committer.SyncCache

	// Background flusher: drains dirty map → extent, advances
	// checkpoint, allows WAL recycling. Defaults are conservative
	// for the demo workload; tunable via config in future.
	s.flusher = newFlusher(s, flusherConfig{})
	go s.flusher.run()

	// WAL admission: backpressure when WAL is full. Soft watermark
	// throttles writers slightly; hard watermark blocks them until
	// the flusher drains. Both wake the flusher via Notify(). This
	// is the V2-faithful way to handle WAL pressure without
	// returning ErrWALFull to callers under transient load.
	// Watermarks 0.7/0.9 match V2 config.go defaults
	// (WALSoftWatermark, WALHardWatermark). Admission wakes the
	// flusher via NotifyUrgent — same seam V2 wires for pressure-
	// driven flushes.

	// WAL pressure gets a budget below the host's I/O timeout. This bounds
	// cooperative admission waits, not a blocking callback or physical I/O.
	s.admissionTimeout = 4 * time.Second

	s.admission = newWALAdmission(walAdmissionConfig{
		MaxConcurrent: 64,
		SoftWatermark: 0.70,
		HardWatermark: 0.90,
		WALUsedFn:     s.walUsedFraction,
		FaultFn:       s.stickyIOFault,
		NotifyFn: func() {
			if s.flusher != nil {
				s.flusher.NotifyUrgent()
			}
		},
		ClosedFn: func() bool {
			s.mu.RLock()
			defer s.mu.RUnlock()
			return s.closed
		},
	})

	return s, nil
}

// walUsedFraction samples the native writer and both-slot reuse floor.
// Store admission is held only for this snapshot, never across a pressure wait.
func (s *WALStore) walUsedFraction() float64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.walPressureRLocked()
}

func retainedLSNFromCheckpoint(checkpointLSN uint64) uint64 {
	if checkpointLSN == 0 {
		return 0
	}
	return checkpointLSN + 1
}

func (s *WALStore) writeExtentIfCurrent(lba, expectedLSN uint64, data []byte) (bool, error) {
	lock := &s.extentMu[lba%uint64(len(s.extentMu))]
	lock.Lock()
	defer lock.Unlock()
	_, _, currentLSN, _, ok := s.dm.get(lba)
	if !ok || currentLSN != expectedLSN {
		return false, nil
	}
	if err := s.writeExtentUnlocked(uint32(lba), data); err != nil {
		return false, err
	}
	if h := s.chunk.Load(); h != nil {
		h.sink.OnExtentWrite(lba, expectedLSN)
	}
	return true, nil
}

func (s *WALStore) writeExtentUnlocked(lba uint32, data []byte) error {
	// Backstop for INV-CHUNK-LOCAL-BEFORE-FETCH-001: a store awaiting its
	// chunk layer writes no extent block, so a writer that escapes the
	// held drain fails loudly instead of leaving a block not marked local.
	if s.drainHeld.Load() && s.chunk.Load() == nil {
		return fmt.Errorf("%w: extent write of LBA %d", ErrDrainHeldForChunkLayer, lba)
	}
	off := int64(s.extentBase + uint64(lba)*uint64(s.sb.BlockSize))
	write := s.fd.WriteAt
	if s.testExtentWrite != nil {
		write = s.testExtentWrite
	}
	if n, err := write(data, off); err != nil {
		s.noteWriteFailure(n, err)
		return fmt.Errorf("storage: write extent LBA %d: %w", lba, err)
	}
	if s.metadata != nil {
		return s.metadata.OnExtentWrite(lba, data)
	}
	return nil
}

// CheckpointLSN returns the highest LSN whose data has been durably
// written into the extent. Diagnostic only.
func (s *WALStore) CheckpointLSN() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.checkpointLSN
}

// FlushCount returns the total flush cycles the background flusher
// has performed. Diagnostic only.
func (s *WALStore) FlushCount() uint64 {
	if s.flusher == nil {
		return 0
	}
	return s.flusher.FlushCount()
}

// FlusherInstrumentation returns a cumulative checkpoint-pipeline diagnostic
// snapshot.
func (s *WALStore) FlusherInstrumentation() FlusherInstrumentationStatus {
	if s.flusher == nil {
		return FlusherInstrumentationStatus{}
	}
	return s.flusher.instr.snapshot()
}

// WarningWALHoleSuspected is the typed recovery warning for a WAL hole
// followed by valid records (issue #51): reported on /status, it does not
// change readiness.
const WarningWALHoleSuspected = "wal_hole_suspected"

// RecoveryWarner is a store that reports warnings from its last Recover.
type RecoveryWarner interface {
	RecoveryWarnings() []string
}

// RecoveryWarnings returns the warnings of the last Recover (nil when it
// found nothing to warn about).
func (s *WALStore) RecoveryWarnings() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.recoveryWarnings...)
}

// HolesSuspected counts the recoveries of this store that found a WAL hole
// followed by valid records.
func (s *WALStore) HolesSuspected() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.holesSuspected
}

// Recover replays WAL entries past the last checkpoint into the dirty
// map. After Recover, the in-memory state matches what an aborted
// process would have left durably on disk.
//
// Idempotent: calling Recover twice on the same on-disk state yields
// identical results.
func (s *WALStore) Recover() (frontier uint64, err error) {
	return s.RecoverContext(context.Background())
}

// RecoverContext preserves Recover's barriers and publication order, while
// reporting completed startup work to the shared readiness observer.
func (s *WALStore) RecoverContext(ctx context.Context) (frontier uint64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	// Drain an attached COW window before taking any lower lock. The lease
	// blocks a replacement window and retries a racing first attachment.
	// Legacy fixtures retain their shared barrier ordering with full copying.
	// Order after drain: captureMu -> lifecycleMu -> syncMu -> mu.
	release := s.holdChunkDestructive(false)
	defer release() // also releases captureMu, after all lower locks
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()

	// A v3 recovery holds the leader role for its whole run, so no W
	// publication or acknowledgement straddles it (walstore_v3.go
	// recoverGen). Order: lifecycleMu -> syncMu -> s.mu.
	s.v3.syncMu.Lock()
	defer s.v3.syncMu.Unlock()

	s.mu.Lock()
	defer s.mu.Unlock()

	s.v3.coverageRecovered = false
	defer func() { s.v3.coverageRecovered = err == nil }()

	// The store lock orders both epoch boundaries with real map publishers.
	// START invalidates old candidates; END also invalidates candidates
	// prepared while this Recover was in flight, including on failure.
	defer func() {
		if endErr := s.v3.pub.invalidateMapProofV3(); endErr != nil {
			frontier, err = 0, errors.Join(err, endErr)
		}
	}()
	if err := s.v3.pub.invalidateMapProofV3(); err != nil {
		return 0, err
	}

	if s.closed {
		return 0, errors.New("storage: Recover after Close")
	}
	if err := s.stickyIOFault(); err != nil {
		return 0, err
	}

	// Recovery can republish a prefix left by a failed append (including on
	// this same open file). Invalidate before releasing publication, even on
	// a failed scan; the next successful sync establishes a reusable new cut.
	defer s.walMutation.Add(1)
	// The same republication may change any chunk's bytes: an attached
	// chunk layer counts it as a mutation of every chunk (staged pre-copies
	// are never reused across it), also on a failed or partial scan. Runs
	// before s.mu is released, so no read sees recovered bytes first.
	defer s.noteChunkRecovery()

	return s.recoverV3(ctx)

}

// Write appends one block to the WAL with a fresh LSN, updates the
// dirty map, and returns the assigned LSN. The write is NOT durable
// until Sync returns (or until a concurrent group-commit fsync
// covers this LSN). Reads after this Write see the new bytes
// immediately.
func (s *WALStore) Write(lba uint32, data []byte) (uint64, error) {
	return s.WriteContext(context.Background(), lba, data)
}

func (s *WALStore) WriteContext(ctx context.Context, lba uint32, data []byte) (uint64, error) {
	if v := s.v3; v != nil && v.layoutFresh.Load() {
		return 0, ErrLayoutFresh
	}
	ctx = WithWALWriteArrival(ctx, s, time.Time{})
	deadline := s.writeAdmissionDeadline(ctx)
	if err := s.acquireWriteLock(ctx, deadline, s.captureMu.TryRLock, s.captureMu.RLock); err != nil {
		return 0, err
	}
	defer s.captureMu.RUnlock()
	return s.writeCaptured(ctx, deadline, lba, data)
}

// RewriteBlock appends the current bytes of lba as a new entry, atomically
// against every write: it holds the capture lock exclusively (every Write
// and WriteBatch holds it shared), so a write lands either before it (its
// bytes are what is copied) or after it (newer). It returns the entry's LSN
// and the bytes the entry holds.
//
// Called by: the replication volume's epoch-start entry.
//
// Implements storage.BlockRewriter.
func (s *WALStore) RewriteBlock(ctx context.Context, lba uint32, expect uint64) (uint64, []byte, error) {
	if v := s.v3; v != nil && v.layoutFresh.Load() {
		return 0, nil, ErrLayoutFresh
	}
	ctx = WithWALWriteArrival(ctx, s, time.Time{})
	deadline := s.writeAdmissionDeadline(ctx)
	if err := s.lockCaptureExclusive(ctx, deadline); err != nil {
		return 0, nil, err
	}
	defer s.captureMu.Unlock()
	// No write can take an LSN while the capture lock is held exclusively.
	if next := s.NextLSN(); expect != 0 && next != expect {
		return 0, nil, fmt.Errorf("%w: next %d, expected %d", ErrRewriteLSN, next, expect)
	}
	data, err := s.ReadContext(ctx, lba)
	if err != nil {
		return 0, nil, err
	}
	lsn, err := s.writeCaptured(ctx, deadline, lba, data)
	if err != nil {
		return 0, nil, err
	}
	return lsn, data, nil
}

// lockCaptureExclusive takes the capture lock exclusively with the
// RWMutex's writer preference (a waiting Lock holds off new shared holders,
// so a steady stream of writes cannot starve it, as a TryLock poll can),
// bounded by ctx and deadline: an abandoned wait releases the lock if it is
// acquired later.
func (s *WALStore) lockCaptureExclusive(ctx context.Context, deadline time.Time) error {
	if s.captureMu.TryLock() {
		return nil
	}
	acquired, abandon := make(chan struct{}), make(chan struct{})
	go func() {
		s.captureMu.Lock()
		select {
		case acquired <- struct{}{}:
		case <-abandon:
			s.captureMu.Unlock()
		}
	}()
	var expired <-chan time.Time
	if !deadline.IsZero() {
		t := time.NewTimer(time.Until(deadline))
		defer t.Stop()
		expired = t.C
	}
	select {
	case <-acquired:
		return nil
	case <-ctx.Done():
		close(abandon)
		return ctx.Err()
	case <-expired:
		close(abandon)
		return fmt.Errorf("storage: rewrite: capture lock not acquired by the write deadline")
	}
}

// writeCaptured is Write after the capture lock is held (shared by Write,
// exclusive by RewriteBlock).
func (s *WALStore) writeCaptured(ctx context.Context, deadline time.Time, lba uint32, data []byte) (uint64, error) {
	if err := s.stickyIOFault(); err != nil {
		return 0, err
	}
	if uint64(lba) >= uint64(s.sb.VolumeSize/uint64(s.sb.BlockSize)) {
		return 0, fmt.Errorf("storage: LBA %d out of range", lba)
	}
	if len(data) != int(s.sb.BlockSize) {
		return 0, fmt.Errorf("storage: data size %d != block size %d", len(data), s.sb.BlockSize)
	}

	// WAL admission: throttle/block under WAL pressure. If admission
	// is disabled (admission==nil), Write proceeds immediately. The
	// admission Acquire may block up to admissionTimeout — under
	// hard pressure it spins waiting for the flusher to drain.
	s.beforeChunkMutation(uint64(lba), 1)
	if err := s.acquireWriteLock(ctx, deadline, s.lifecycleMu.TryRLock, s.lifecycleMu.RLock); err != nil {
		return 0, err
	}
	defer s.lifecycleMu.RUnlock()

	if err := s.writeBudgetError(ctx, deadline, nil); err != nil {
		return 0, err
	}
	fastLocked, err := s.lockFastWALAppend(ctx, deadline, 1)
	if err != nil {
		return 0, err
	}
	if !fastLocked && s.admission != nil {
		wait := s.admissionTimeout
		if holdFor(ctx, s) != nil {
			wait = 0
		}
		if !deadline.IsZero() {
			wait = time.Until(deadline)
		}
		if err := s.admission.acquireContext(ctx, wait, s.writePressureSample(ctx, deadline)); err != nil {
			return 0, fmt.Errorf("storage: WAL admission: %w", err)
		}
		defer s.admission.Release()
	}
	if h := s.testAfterAdmit; h != nil {
		h()
	}

	if !fastLocked {
		commitLockStart := time.Now()
		s.mu.Lock() // blocking keeps RWMutex writer preference (#252)
		s.instr.recordWriteCommitLockWait(time.Since(commitLockStart))
	}
	if s.closed {
		s.mu.Unlock()
		return 0, errors.New("storage: Write after Close")
	}
	// Recheck under the append lock: an append that failed while this call
	// waited latched the fault and left nextLSN and the head unmoved.
	if err := s.stickyIOFault(); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	if err := s.writeBudgetError(ctx, deadline, nil); err != nil {
		s.mu.Unlock()
		return 0, err
	}
	lsn := s.nextLSN

	appendStart := time.Now()
	var walRelOff uint64

	walRelOff, err = s.appendWriteV3(lba, data, lsn, func() error { return s.writeBudgetError(ctx, deadline, nil) })

	s.instr.appendLatency.Observe(time.Since(appendStart))
	// A failed pwrite may still leave complete records or padding in the file.
	s.walMutation.Add(1)
	if err != nil {

		s.mu.Unlock()
		return 0, fmt.Errorf("storage: WAL append: %w", err)
	}
	dirtyStart := time.Now()
	s.dm.put(uint64(lba), walRelOff, lsn, uint32(len(data)))
	s.noteChunkMutation(uint64(lba), lsn)
	s.instr.recordDirtyMapUpdate(1, time.Since(dirtyStart))

	s.nextLSN++
	if lsn > s.walHead {
		s.walHead = lsn
	}
	if s.walTail == 0 {
		s.walTail = lsn
	}
	s.mu.Unlock()
	return lsn, nil
}

func (s *WALStore) WriteBatch(startLBA uint32, blocks [][]byte) ([]uint64, error) {
	return s.WriteBatchContext(context.Background(), startLBA, blocks)
}

func (s *WALStore) WriteBatchContext(ctx context.Context, startLBA uint32, blocks [][]byte) ([]uint64, error) {
	if v := s.v3; v != nil && v.layoutFresh.Load() {
		return nil, ErrLayoutFresh
	}
	ctx = WithWALWriteArrival(ctx, s, time.Time{})
	deadline := s.writeAdmissionDeadline(ctx)
	if err := s.acquireWriteLock(ctx, deadline, s.captureMu.TryRLock, s.captureMu.RLock); err != nil {
		return nil, err
	}
	defer s.captureMu.RUnlock()
	if err := s.stickyIOFault(); err != nil {
		return nil, err
	}
	if len(blocks) == 0 {
		return nil, nil
	}
	maxLBA := uint32(s.sb.VolumeSize / uint64(s.sb.BlockSize))
	if uint64(startLBA)+uint64(len(blocks)) > uint64(maxLBA) {
		return nil, fmt.Errorf("storage: batch [%d,%d) out of range (max %d)", startLBA, uint64(startLBA)+uint64(len(blocks)), maxLBA)
	}
	for i, data := range blocks {
		if len(data) != int(s.sb.BlockSize) {
			return nil, fmt.Errorf("storage: batch block %d data size %d != block size %d", i, len(data), s.sb.BlockSize)
		}
	}

	s.beforeChunkMutation(uint64(startLBA), uint64(len(blocks)))
	if err := s.acquireWriteLock(ctx, deadline, s.lifecycleMu.TryRLock, s.lifecycleMu.RLock); err != nil {
		return nil, err
	}
	defer s.lifecycleMu.RUnlock()

	if err := s.writeBudgetError(ctx, deadline, nil); err != nil {
		return nil, err
	}
	fastLocked, err := s.lockFastWALAppend(ctx, deadline, len(blocks))
	if err != nil {
		return nil, err
	}
	if !fastLocked && s.admission != nil {
		wait := s.admissionTimeout
		if holdFor(ctx, s) != nil {
			wait = 0
		}
		if !deadline.IsZero() {
			wait = time.Until(deadline)
		}
		if err := s.admission.acquireContext(ctx, wait, s.writePressureSample(ctx, deadline)); err != nil {
			return nil, fmt.Errorf("storage: WAL admission: %w", err)
		}
		defer s.admission.Release()
	}
	if h := s.testAfterAdmit; h != nil {
		h()
	}

	if !fastLocked {
		commitLockStart := time.Now()
		s.mu.Lock() // blocking keeps RWMutex writer preference (#252)
		s.instr.recordWriteCommitLockWait(time.Since(commitLockStart))
	}
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("storage: WriteBatch after Close")
	}
	if err := s.stickyIOFault(); err != nil { // recheck under the append lock
		s.mu.Unlock()
		return nil, err
	}
	if err := s.writeBudgetError(ctx, deadline, nil); err != nil {
		s.mu.Unlock()
		return nil, err
	}
	firstLSN := s.nextLSN
	{

		lsns, err := s.writeBatchV3Locked(startLBA, blocks, firstLSN, func() error { return s.writeBudgetError(ctx, deadline, nil) })
		s.mu.Unlock()
		return lsns, err
	}

}

func (s *WALStore) WriteInstrumentation() WriteInstrumentationStatus {
	return s.instr.snapshot()
}

// Read returns the current bytes at lba. Dirty entries are served
// from the WAL; clean LBAs are served from the extent.
func (s *WALStore) Read(lba uint32) ([]byte, error) { return s.ReadContext(context.Background(), lba) }

func (s *WALStore) ReadContext(ctx context.Context, lba uint32) (data []byte, err error) {
	defer func() {
		if err == nil && ctx.Err() != nil {
			data = nil
			err = hydrationPending(ctx.Err())
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, hydrationPending(err)
	}
	maxLBA := uint32(s.sb.VolumeSize / uint64(s.sb.BlockSize))
	if lba >= maxLBA {
		return nil, fmt.Errorf("storage: LBA %d out of range", lba)
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return nil, errors.New("storage: Read after Close")
	}
	s.mu.RUnlock()

	if data, handled, err := s.readDirtyV3(lba); handled {
		return data, err
	}
	return s.readFromExtentContext(ctx, lba)

}

// SetMultiBlockRecords is retained for callers; native batching is always enabled.
func (s *WALStore) SetMultiBlockRecords(enabled bool) {

}

func (s *WALStore) enableMultiBlockRecordsForTest(enabled bool) {
	s.SetMultiBlockRecords(enabled)
}

// DisableAutoFlushForRecoveryTest stops the background WAL->extent flusher
// before test writes are issued. This preserves synced WAL records past a
// process restart so mounted recovery gates can prove actual WAL replay instead
// of reading data that was already checkpointed into the extent.
//
// This is intentionally not part of LogicalStorage and must stay behind an
// explicit test/diagnostic flag. Calling it after writes may flush the current
// dirty set because flusher.Stop performs one final best-effort flush.
func (s *WALStore) DisableAutoFlushForRecoveryTest() {
	if s.flusher != nil {
		s.flusher.Stop()
	}
}

// FailWALWritesForTest makes every later write of the log fail with err.
func (s *WALStore) FailWALWritesForTest(err error) {
	s.v3.w.mu.Lock()
	defer s.v3.w.mu.Unlock()
	s.v3.w.writeAt = func([]byte, int64) (int, error) { return 0, err }
}

// FailMapWritesForTest makes every later write of the map's file fail with err.
func (s *WALStore) FailMapWritesForTest(err error) {
	s.v3.ownedMap.mu.Lock()
	defer s.v3.ownedMap.mu.Unlock()
	s.v3.ownedMap.writeAt = func([]byte, int64) (int, error) { return 0, err }
}

// HoldWALWritesForTest calls hold before every later write of the log.
func (s *WALStore) HoldWALWritesForTest(hold func()) {
	s.v3.w.mu.Lock()
	defer s.v3.w.mu.Unlock()
	write := s.v3.w.writeAt
	s.v3.w.writeAt = func(b []byte, at int64) (int, error) { hold(); return write(b, at) }
}

// WrapSyncForTest puts f around every later sync that acknowledges writes: the
// one of a descriptor publication, which in the default mode covers the log too.
func (s *WALStore) WrapSyncForTest(f func(sync func() error) error) {
	s.v3.pub.descMu.Lock()
	defer s.v3.pub.descMu.Unlock()
	sync := s.v3.pub.io.fsync
	s.v3.pub.io.fsync = func() error { return f(sync) }
}

// HoldExtentDrainUntilChunkLayer is called by the owner of a store opened
// for chunk use, before Recover: no dirty block is drained to the extent
// until a chunk layer is attached. A block drained earlier would not be
// marked local, and a later fetch of its absent chunk would install the
// remote block over the acknowledged write.
func (s *WALStore) HoldExtentDrainUntilChunkLayer() { s.drainHeld.Store(true) }

// ErrDrainHeldForChunkLayer: the store's extent drain waits for its chunk
// layer, so no path that writes the extent may start.
var ErrDrainHeldForChunkLayer = errors.New("storage: the extent drain is held until the chunk layer attaches")

// ExtentDrainHeld reports whether the extent drain waits for a chunk layer.
func (s *WALStore) ExtentDrainHeld() bool { return s.drainHeld.Load() }

func (s *WALStore) readFromExtent(lba uint32) ([]byte, error) {
	return s.readFromExtentContext(context.Background(), lba)
}

func (s *WALStore) readFromExtentContext(ctx context.Context, lba uint32) ([]byte, error) {
	// An attached chunk layer resolves blocks that are absent locally
	// before the extent lock is taken; nil data means read the extent.
	if h := s.chunk.Load(); h != nil {
		var data []byte
		var err error
		if r, ok := h.sink.(interface {
			OnReadMissContext(context.Context, uint64) ([]byte, error)
		}); ok {
			data, err = r.OnReadMissContext(ctx, uint64(lba))
		} else {
			data, err = h.sink.OnReadMiss(uint64(lba))
		}
		if err != nil {
			return nil, err
		}
		if data != nil {
			return data, nil
		}

		if data, handled, err := s.readDirtyV3(lba); handled {
			return data, err
		}

	}
	if err := ctx.Err(); err != nil {
		return nil, hydrationPending(err)
	}
	return s.readExtentBlock(lba)
}

// readExtentBlock reads lba's extent bytes under its extent lock, without the
// chunk layer's miss hook: the caller has resolved the block as local.
func (s *WALStore) readExtentBlock(lba uint32) ([]byte, error) {
	lock := &s.extentMu[uint64(lba)%uint64(len(s.extentMu))]
	lock.RLock()
	defer lock.RUnlock()
	data := make([]byte, s.sb.BlockSize)
	off := int64(s.extentBase + uint64(lba)*uint64(s.sb.BlockSize))
	if _, err := s.fd.ReadAt(data, off); err != nil {
		return nil, fmt.Errorf("storage: extent read LBA %d: %w", lba, err)
	}
	if s.metadata != nil {
		if err := s.metadata.VerifyExtent(lba, data); err != nil {
			return nil, err
		}
	}
	return data, nil
}

// ReadRun implements RunReader: one read of the extent for the blocks from lba
// on, up to the first one whose newest write is still in the log only. With a
// chunk layer attached a block may be absent from the extent: each is read
// alone then, and so is a single block.
func (s *WALStore) ReadRun(ctx context.Context, lba uint32, p []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, hydrationPending(err)
	}
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed || s.chunk.Load() != nil {
		return 0, nil // Read has the answer
	}
	bs, locks := uint64(s.sb.BlockSize), uint64(len(s.extentMu))
	first, n := uint64(lba), uint64(0)
	for limit := min(uint64(len(p))/bs, locks); n < limit && first+n < s.sb.VolumeSize/bs; n++ {
		if _, _, _, _, dirty := s.dm.get(first + n); dirty {
			break
		}
	}
	if n < 2 {
		return 0, nil
	}
	// In the order of the locks, not of the blocks, as landZeroRun takes them.
	for i := range locks {
		if (i+locks-first%locks)%locks < n {
			s.extentMu[i].RLock()
			defer s.extentMu[i].RUnlock()
		}
	}
	p = p[:n*bs]
	if _, err := s.fd.ReadAt(p, int64(s.extentBase+first*bs)); err != nil {
		return 0, fmt.Errorf("storage: extent read LBA %d, %d blocks: %w", lba, n, err)
	}
	if s.metadata != nil {
		for i := uint64(0); i < n; i++ {
			if err := s.metadata.VerifyExtent(uint32(first+i), p[i*bs:(i+1)*bs]); err != nil {
				return 0, err
			}
		}
	}
	if err := ctx.Err(); err != nil { // as ReadContext: a late read is no success
		return 0, hydrationPending(err)
	}
	return int(n), nil
}

// Sync forces all in-flight writes to durable storage and returns the
// stable frontier (the highest LSN that is now durable).
//
// Sync is the durability boundary. A write returned-from-Write
// becomes crash-survivable only when a Sync that covers its LSN
// returns nil. Group commit batches concurrent Sync callers into one
// fsync.
func (s *WALStore) Sync() (uint64, error) { return s.syncWithPhases(nil) }

// Optional capture telemetry leaves the ordinary Sync contract and lock order
// unchanged. Only the requesting goroutine updates these nested phase costs.
func (s *WALStore) syncWithPhases(phases *SyncPhaseStats) (uint64, error) {
	var at time.Time
	if phases != nil {
		at = time.Now()
	}
	s.lifecycleMu.RLock()
	if phases != nil {
		phases.LifecycleWaitNs += time.Since(at).Nanoseconds()
		at = time.Now()
	}
	defer s.lifecycleMu.RUnlock()
	s.mu.RLock()
	if phases != nil {
		phases.StoreWaitNs += time.Since(at).Nanoseconds()
	}
	if s.closed {
		s.mu.RUnlock()
		return 0, errors.New("storage: Sync after Close")
	}
	if err := s.stickyIOFault(); err != nil {
		s.mu.RUnlock()
		return 0, err
	}
	targetHead := s.walHead

	var targetGen uint64

	// The logical Sync is gated while installing (DESIGN 7): exactly
	// (0, ErrBaseInstalling), no batch, no new W.
	if s.v3.pub.current().BaseState == BaseInstalling {
		s.mu.RUnlock()
		return 0, ErrBaseInstalling
	}
	targetGen = s.v3.recoverGen.Load() // captured with targetHead (Recover holds s.mu)

	s.mu.RUnlock()

	if phases != nil {
		at = time.Now()
	}
	if s.walSyncCovered() {
		// Preserve shutdown refusal even when no file I/O is necessary.
		select {
		case <-s.committer.stopCh:
			return 0, ErrGroupCommitShutdown
		default:
		}
	} else {
		if h := s.testBeforeSyncCache; h != nil {
			h() // tests only: a stand-in for write-back that grows with what is dirty
		}
		if f := s.testSyncCacheFault; f != nil {
			if err := f(); err != nil {
				return 0, fmt.Errorf("storage: group commit fsync: %w", err)
			}
		}
		if err := s.syncCache(); err != nil {
			return 0, fmt.Errorf("storage: group commit fsync: %w", err)
		}
	}
	if phases != nil {
		phases.GroupCommitNs += time.Since(at).Nanoseconds()
	}
	s.syncs.Add(1)
	{

		v := s.v3
		if h := v.testSyncBeforeCompletion; h != nil {
			h()
		}
		// The completion is validated against the recovery generation under
		// the leader role: a recovery since the capture refuses the ack.
		if phases != nil {
			at = time.Now()
		}
		v.syncMu.Lock()
		if phases != nil {
			phases.CompletionWaitNs += time.Since(at).Nanoseconds()
		}
		defer v.syncMu.Unlock()
		if v.recoverGen.Load() != targetGen {
			return 0, errV3RecoveredMeanwhile
		}
		if v.pub.current().BaseState == BaseInstalling {
			return 0, ErrBaseInstalling // an install began meanwhile
		}
	}

	if phases != nil {
		at = time.Now()
	}
	s.mu.Lock()
	if phases != nil {
		phases.StoreWaitNs += time.Since(at).Nanoseconds()
	}
	// A fault latched while this Sync waited (another caller's fsync or
	// append, or a flusher fsync) refuses it: nothing is acknowledged.
	if err := s.stickyIOFault(); err != nil {
		s.mu.Unlock()
		return 0, err
	}

	if targetHead > s.syncedLSN {
		s.syncedLSN = targetHead
	}
	frontier := s.syncedLSN
	s.mu.Unlock()
	return frontier, nil
}

// Boundaries returns the current R/S/H boundaries — what is durable,
// what the WAL still retains, what's the newest write.
func (s *WALStore) Boundaries() (R, S, H uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.syncedLSN, s.walTail, s.walHead
}

// NextLSN returns the LSN that the next Write will receive.
func (s *WALStore) NextLSN() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nextLSN
}

// NumBlocks returns the addressable block count.
func (s *WALStore) NumBlocks() uint32 {
	return uint32(s.sb.VolumeSize / uint64(s.sb.BlockSize))
}

// BlockSize returns the IO unit size in bytes.
func (s *WALStore) BlockSize() int { return int(s.sb.BlockSize) }

// ChunkBlocks is the immutable chunk-map shape stored with this local root.
func (s *WALStore) ChunkBlocks() uint64 {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	if s.v3 == nil || s.v3.ownedMap == nil {
		return 0
	}
	return s.v3.ownedMap.chunkBlocks
}

// SetRecoveryRetentionLSNs configures the WAL retention window past
// checkpointLSN. After this is set, the recovery scan accepts
// fromLSN > checkpointLSN - retentionLSNs. Zero (the default)
// preserves strict checkpoint-driven recycle.
//
// Operator-tunable via blockvolume's --wal-retention-lsns flag.
// In-memory only; not persisted (re-applied on restart from CLI).
//
// Called by: DurableProvider construction path after walstore is
// opened, with the operator-supplied value from cmd/blockvolume.
// Owns: recoveryRetentionLSNs field under s.mu.
// SetRecycleFloorSource installs the gate consulted in
// persistCheckpoint to clamp checkpoint advancement against active
// recover-session pin floors. Pass nil to disable.
//
// Idempotent. Safe to call at any time — the gate is read under
// s.mu so concurrent persistCheckpoint sees a consistent value.
//
// Implements storage.RecycleFloorGate.
func (s *WALStore) SetRecycleFloorSource(src RecycleFloorSource) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recycleFloorSrc = src
}

// HoldCheckpointBelow keeps the checkpoint below lsn, so the entries from
// lsn up stay in the WAL for a peer's catch-up, and returns the published
// checkpoint. It takes the checkpoint leader role, so a candidate prepared
// before it either published first (and shows in the returned checkpoint)
// or sees the hold at its publication and is dropped. A checkpoint already
// at or above lsn is not lowered: the caller decides from the returned
// value.
//
// Called by: the replication volume, while its epoch-start entry is not
// yet acknowledged on K replicas.
//
// Implements storage.CheckpointHolder.
func (s *WALStore) HoldCheckpointBelow(lsn uint64) (checkpoint uint64) {
	if s.v3 == nil {
		s.addCheckpointHold(lsn)
		return s.CheckpointLSN()
	}
	s.v3.syncMu.Lock()
	defer s.v3.syncMu.Unlock()
	s.addCheckpointHold(lsn)
	return s.v3.pub.current().CheckpointLSN
}

// ReleaseCheckpointHold removes the outstanding holds at or below lsn (an
// acknowledgement through lsn covers every entry below it) and reports
// whether it removed one; a hold above lsn stays, and the checkpoint stays
// below the smallest one left.
//
// Implements storage.CheckpointHolder.
func (s *WALStore) ReleaseCheckpointHold(lsn uint64) bool {
	s.ckptHoldMu.Lock()
	defer s.ckptHoldMu.Unlock()
	kept := s.ckptHolds[:0]
	for _, h := range s.ckptHolds {
		if h > lsn {
			kept = append(kept, h)
		}
	}
	removed := len(kept) != len(s.ckptHolds)
	s.ckptHolds = kept
	s.publishCheckpointHoldLocked()
	return removed
}

// CancelCheckpointHold withdraws exactly the hold at lsn (a provisional hold
// that no acknowledgement covers: its entry was not appended, or took
// another LSN) and reports whether it was outstanding; every other hold
// stays.
//
// Implements storage.CheckpointHolder.
func (s *WALStore) CancelCheckpointHold(lsn uint64) bool {
	s.ckptHoldMu.Lock()
	defer s.ckptHoldMu.Unlock()
	i := slices.Index(s.ckptHolds, lsn)
	if i < 0 {
		return false
	}
	s.ckptHolds = slices.Delete(s.ckptHolds, i, i+1)
	s.publishCheckpointHoldLocked()
	return true
}

func (s *WALStore) addCheckpointHold(lsn uint64) {
	s.ckptHoldMu.Lock()
	defer s.ckptHoldMu.Unlock()
	if lsn == 0 || slices.Contains(s.ckptHolds, lsn) {
		return
	}
	s.ckptHolds = append(s.ckptHolds, lsn)
	s.publishCheckpointHoldLocked()
}

// publishCheckpointHoldLocked sets the effective hold to the smallest
// outstanding one (0: none). Caller holds ckptHoldMu.
func (s *WALStore) publishCheckpointHoldLocked() {
	low := uint64(0)
	for _, h := range s.ckptHolds {
		if low == 0 || h < low {
			low = h
		}
	}
	s.ckptHoldBelow.Store(low)
}

func (s *WALStore) SetRecoveryRetentionLSNs(n uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recoveryRetentionLSNs = n
}

// RecoveryRetentionLSNs returns the currently-configured retention
// window past checkpointLSN. Test/diagnostic accessor.
func (s *WALStore) RecoveryRetentionLSNs() uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.recoveryRetentionLSNs
}

// AdvanceFrontier is a compatibility no-op; BASE uses its install handle.
func (s *WALStore) AdvanceFrontier(lsn uint64) {

	return // v3 frontier jumps happen only inside MarkBaseComplete (rows 9 to 11)

}

// AdvanceWALTail moves the retained-window tail forward. After this,
// recovery cases where the requested LSN is below newTail must
// escalate to rebuild.
func (s *WALStore) AdvanceWALTail(newTail uint64) {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if newTail > s.walTail {
		s.walTail = newTail
	}
}

// WriteExtentDirect refuses unguarded BASE writes; use an install handle.
func (s *WALStore) WriteExtentDirect(lba uint32, data []byte) error {

	return errV3NotYet // v3 BASE writes go through an install handle (rows 9 to 11)

}

// ApplyEntry writes a replicated block with the source's LSN rather
// than allocating a fresh one. Same durability semantics as Write
// (becomes durable on next Sync).
// noteChunkRecovery tells an attached chunk layer that Recover republished
// the dirty map: any chunk may have changed.
func (s *WALStore) noteChunkRecovery() {
	if h := s.chunk.Load(); h != nil && h.recovered != nil {
		h.recovered()
	}
}

// noteChunkMutation tells an attached chunk layer that lba changed; it
// runs after the dirty-map insert that made the change visible.
func (s *WALStore) noteChunkMutation(lba, lsn uint64) {
	if h := s.chunk.Load(); h != nil && h.mutated != nil {
		h.mutated(lba, lsn)
	}
}

func (s *WALStore) ApplyEntry(lba uint32, data []byte, lsn uint64) error {

	return s.applyEntryV3(lba, data, lsn, false)

}

// RecoveryMode reports walstore's recovery sub-mode. walstore's
// ScanLBAs emits per-LSN entries from the retained WAL.
func (s *WALStore) RecoveryMode() RecoveryMode {
	return RecoveryModeWALReplay
}

// AppliedLSNs returns a partial view of per-LBA applied LSN: only
// LBAs whose latest write is still in the WAL (not yet flushed to
// extent) are reported. Once an entry is flushed and the dirty-map
// entry is cleared, walstore loses per-LBA LSN tracking — the
// extent stores data only, not per-LBA LSN.
//
// PARTIAL-VIEW LIMITATION: for full per-LBA applied-LSN tracking,
// walstore would need a permanent per-LBA LSN map (substrate
// refactor). The replica recovery apply gate is the authoritative
// correctness boundary; this partial seed is defense-in-depth —
// it correctly stale-skips recovery entries for LBAs still in the
// WAL window, and falls back to "appliedLSN[LBA] = 0" semantics
// for flushed LBAs (which means recovery WILL apply them —
// acceptable when the gate's session-only tracking + live-lane
// updates fill in the gap during the session).
//
// Called by: replica recovery apply gate at session start.
// Owns: per-call snapshot of dirty map (lock-free under shard locks).
// Borrows: nothing (returned map is fresh and caller-owned).
func (s *WALStore) AppliedLSNs() (map[uint32]uint64, error) {
	entries := s.dm.snapshot()
	out := make(map[uint32]uint64, len(entries))
	for _, e := range entries {
		lba := uint32(e.LBA)
		if existing, ok := out[lba]; !ok || e.LSN > existing {
			out[lba] = e.LSN
		}
	}
	return out, nil
}

// AllBlocks snapshots every written LBA's current bytes. Reads
// every LBA in the volume via Read() (which checks the dirty map
// first, falls back to the extent) and returns the entries whose
// content is non-zero.
//
// This honors the LogicalStorage contract: "snapshots every
// written LBA's current bytes" — including LBAs whose data has
// been flushed out of the dirty map into the extent. Filtering
// zeros preserves the "snapshot of dirty bits" semantics callers
// expect (a never-written LBA shouldn't appear in the output;
// neither should an LBA that was trimmed back to zeros).
//
// Linear scan over numBlocks. Acceptable for the rebuild path
// (one-shot, off the hot read/write loop). Not appropriate for
// a hot-path scan.
func (s *WALStore) AllBlocks() (map[uint32][]byte, error) {
	n := s.NumBlocks()
	out := make(map[uint32][]byte)
	zero := make([]byte, s.sb.BlockSize)
	for lba := uint32(0); lba < n; lba++ {
		data, err := s.Read(lba)
		if err != nil {
			return nil, fmt.Errorf("snapshot LBA %d: %w", lba, err)
		}
		// Skip never-written / trimmed LBAs.
		if bytesAllZero(data, zero) {
			continue
		}
		out[lba] = data
	}
	return out, nil
}

// bytesAllZero is a fast tight-loop equality against a zero slice.
// We pass zero in to avoid allocating it per LBA.
func bytesAllZero(data, zero []byte) bool {
	if len(data) != len(zero) {
		return false
	}
	for i, b := range data {
		if b != zero[i] {
			return false
		}
	}
	return true
}

// Close persists current WAL boundaries into the superblock,
// fsyncs the file, stops the group committer, and releases the
// underlying file. Idempotent.
func (s *WALStore) Close() (err error) {
	closeStart := time.Now()
	s.captureMu.Lock()
	if s.attachClosed {
		done := s.closeComplete
		s.captureMu.Unlock()
		<-done
		return s.closeResult
	}
	s.attachClosed = true
	s.closeComplete = make(chan struct{})
	h := s.chunk.Load()
	s.captureMu.Unlock()
	defer func() { s.closeResult = err; close(s.closeComplete) }()
	phases := StoreStopPhases{}
	defer func() {
		phases.AtNs = time.Now().UnixNano()
		phases.TotalNs = time.Since(closeStart).Nanoseconds()
		if err != nil {
			phases.Error = err.Error()
		}
		s.lastStop.Store(&phases)
	}()

	if s.testCloseSnapshot != nil {
		s.testCloseSnapshot()
	}
	// No capture or store lock is held while callbacks drain actual I/O.
	// The layer's final persistence is part of this close's result.
	var closerErr error
	defer func() { err = errors.Join(err, closerErr) }()
	if h != nil {
		start := time.Now()
		closerErr = h.closer()
		phases.ChunkCloseNs = time.Since(start).Nanoseconds()
	}

	lifecycleStart := time.Now()
	s.lifecycleMu.Lock()
	phases.LifecycleWaitNs = time.Since(lifecycleStart).Nanoseconds()
	defer s.lifecycleMu.Unlock()
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.mu.Unlock()

	// Stop the flusher first so it can't race the file close. In the normal
	// path, flusher.Stop performs one final best-effort flush so any pending
	// dirty entries get into the extent + checkpoint before we release the
	// file. Test gates may have already stopped it via
	// DisableAutoFlushForRecoveryTest; in that case Stop is idempotent and does
	// not checkpoint later writes.
	var flushErr error
	if s.flusher != nil {
		start := time.Now()
		flushErr = s.flusher.Stop()
		phases.FlusherStopNs = time.Since(start).Nanoseconds()
	}
	if s.committer != nil {
		start := time.Now()
		s.committer.Stop()
		phases.CommitterStopNs = time.Since(start).Nanoseconds()
	}
	if IsNoSpace(flushErr) { // it may have given up before its sync; a fault that nobody saw yet shows here
		_ = s.syncFile(nil, func() error { return s.syncExtentFile() })
	}
	var closeErrors []error
	if flushErr != nil {
		closeErrors = append(closeErrors, fmt.Errorf("storage: final flush: %w", flushErr))
	}
	if fault := s.stickyIOFault(); fault != nil {
		closeErrors = append(closeErrors, fault)
	}

	if s.v3.ownedMap != nil {
		start := time.Now()
		s.closedCheckpoint.Store(s.v3.ownedMap.lastCheckpoint.Load())
		if err := s.v3.ownedMap.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
		phases.MapCloseNs = time.Since(start).Nanoseconds()
		s.v3.ownedMap = nil
	}
	if s.fd != nil {
		start := time.Now()
		closeErr := s.fd.Close()
		phases.FileCloseNs = time.Since(start).Nanoseconds()
		s.fd = nil
		if closeErr != nil {
			closeErrors = append(closeErrors, closeErr)
		}
	}
	return errors.Join(closeErrors...)
}

// Compile-time assertion: WALStore satisfies LogicalStorage.
var _ LogicalStorage = (*WALStore)(nil)

// WALSyncCount returns physical WAL sync attempts (including errors), not logical
// Sync calls or the separate checkpoint/extent metadata sync operations.
func (s *WALStore) WALSyncCount() uint64 { return s.walSyncCalls.Load() }

// holdExtentWrites holds the flusher's new extent writes until the returned
// release (idempotent). It returns only after every extent write already
// admitted has finished and been counted, so a baseline taken after it does
// not miss one. A writer blocked at the WAL hard mark lets the flusher write
// through the hold (writerAtHardMark): a held flusher never stalls the guest.
func (s *WALStore) holdExtentWrites() (release func()) {
	ch := make(chan struct{})
	s.extentGate.Lock()
	s.extentHoldWake.Store(&ch)
	s.extentHeld.Store(true)
	s.extentGate.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.extentHeld.Store(false)
			close(ch)
		})
	}
}

// admitExtentWrite admits one flusher extent write: while a cut holds them it
// waits (holding no store lock), unless a writer is blocked at the WAL hard
// mark or the flusher is stopping. The returned done is called once the write
// has finished and been counted.
func (s *WALStore) admitExtentWrite(stop <-chan struct{}) (done func()) {
	for {
		s.extentGate.RLock()
		if !s.extentHeld.Load() || (s.writerAtHardMark() && !s.testHoldIgnoresHardMark) {
			return s.extentGate.RUnlock
		}
		wake := s.extentHoldWake.Load()
		s.extentGate.RUnlock()
		s.extentHeldWaits.Add(1)
		select {
		case <-*wake:
		case <-stop:
			return func() {}
		case <-time.After(time.Millisecond): // re-check the hard mark
		}
	}
}

// tryCaptureLockWhileHeld tries for captureMu's write side for at most
// bound, without ever waiting on a reader: it returns "" holding the lock, or,
// not holding it, why it gave up: "writer_at_hard_mark" once a guest write
// waits at the WAL hard mark, "barrier_busy" when the bound passes.
func (s *WALStore) tryCaptureLockWhileHeld(bound time.Duration) string {
	deadline := time.Now().Add(bound)
	for {
		if s.writerAtHardMark() {
			return "writer_at_hard_mark"
		}
		if s.captureMu.TryLock() { // no reader left, so none parked in admission
			return ""
		}
		if !time.Now().Before(deadline) {
			return "barrier_busy"
		}
		runtime.Gosched()
	}
}

// writerAtHardMark reports a guest write waiting for WAL space at the hard
// mark (admission's latest sample).
func (s *WALStore) writerAtHardMark() bool {
	return s.admission != nil && s.admission.hardBlocked.Load()
}

// storeFileDirtiedBytes counts the bytes written into the store file in this
// open: WAL appends and the flusher's extent writes (cumulative atomics).
func (s *WALStore) storeFileDirtiedBytes() uint64 {
	n := s.instr.walAppendBytes.Load()
	if s.flusher != nil {
		n += s.flusher.instr.extentWriteBytes.Load()
	}
	return n
}

// walSyncCovered is used only after the caller has captured its publication
// frontier. A later concurrent write may force extra I/O, never a false ACK.
func (s *WALStore) walSyncCovered() bool {
	return !s.bypassSyncDedup.Load() && s.chunk.Load() == nil &&
		s.walMutation.Load() <= s.durableMutation.Load()
}

// syncWALBatch runs only on the existing committer's single leader. It takes no
// lifecycle/publication/WAL/shard locks and the queue mutex is already released.
// Requests queued during a sync can reuse it only if their mutations predate its
// captured cut. Failure leaves the previous durable generation unchanged.
func (s *WALStore) syncWALBatch() error {

	return s.syncWALBatchV3()

}

// noteFsyncFailure latches the first fsync failure of the store's file as
// the sticky ErrFsyncFailed fault and returns err unchanged (nil stays nil).
func (s *WALStore) noteFsyncFailure(err error) error {
	if err == nil {
		return nil
	}
	s.latchFault(err, NewSubstrateIOFailure(
		fmt.Errorf("%w: %w", ErrFsyncFailed, err),
		"fsync failed; the open store refuses further Syncs, writes and checkpoints",
	))
	return err
}

// latchFault stops the store, after its owner was told. The mark of the failed
// write comes first: a close beside it must not take the guard away meanwhile.
func (s *WALStore) latchFault(err error, f *RecoveryFailure) {
	s.faultOnce.Do(func() {
		s.writeFailed.Store(true)
		if s.onFault != nil {
			s.onFault(err)
		}
		s.ioFault.Store(f)
	})
}

// errLocalSync is a failed sync of a local file beside the store's own.
var errLocalSync = errors.New("storage: sync of a local file failed")

// noteLocalSync latches such a failure if this store is to stop for it, and
// returns err unchanged. A write that failed is tried again and is none.
func (s *WALStore) noteLocalSync(err error) error {
	if s.recordSyncStops && errors.Is(err, errLocalSync) {
		_ = s.noteFsyncFailure(err)
	}
	return err
}

// syncFile runs one fsync of the store's file under fileSyncMu, optionally
// preceded by the pwrite it makes durable (a superblock publication). It is
// refused if a fault is latched, and an fsync failure latches the fault
// before the lock is released, so no publication passes the check and then
// completes after another path's fsync failed. A pwrite failure is returned
// as is (it does not latch: nothing was fsynced).
func (s *WALStore) syncFile(write, sync func() error) error {
	if h := s.testBeforeFileSync; h != nil {
		h()
	}
	s.fileSyncMu.Lock()
	defer s.fileSyncMu.Unlock()
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	if write != nil {
		if err := write(); err != nil {
			s.writeFailed.Store(true) // how much of it was taken is not known here
			return err
		}
	}
	return s.noteFsyncFailure(sync())
}

// noteWriteFailure marks the open store after a write that took n bytes and
// failed. Only a write that was refused whole for want of room is no mark: it
// changed nothing and is tried again when there is room. A sync that fails is
// one, whatever its error (noteFsyncFailure).
func (s *WALStore) noteWriteFailure(n int, err error) {
	if n > 0 || !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EDQUOT) {
		s.writeFailed.Store(true)
	}
}

// WriteFailed reports whether a write or sync of the store's file has failed
// since it was opened, whatever came after it.
func (s *WALStore) WriteFailed() bool { return s.writeFailed.Load() || s.stickyIOFault() != nil }

// Stopped is the I/O fault after which the open store takes no write and no
// sync any more, nil while there is none. It is never cleared.
func (s *WALStore) Stopped() error { return s.stickyIOFault() }

// stickyIOFault reports the latched I/O fault (fsync or append), if any.
func (s *WALStore) stickyIOFault() error {
	if f := s.ioFault.Load(); f != nil {
		return f
	}
	return nil
}
