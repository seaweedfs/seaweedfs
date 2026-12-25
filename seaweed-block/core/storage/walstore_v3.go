package storage

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"
)

// Impl-3 internals of the real WALStore (format bump v3, DESIGN r15
// section 6; plan rows 5 and 5b). A *WALStore whose v3 field is set runs
// the v3 format: its descriptor publisher (row 3), its WAL writer and scan
// (row 4), and the row-5 recovery (R < W*, the exact drop fence, head = E,
// admission). Every other piece of the store is shared with v2: the group
// committer, the dirty map, the flusher's extent writes, the syncFile leaf,
// fileSyncMu and the sticky fault.
//
// Production Create/Open select this format. Legacy formats require the offline
// migration tool or restore into a newly created volume. BASE mutations use
// install handles; raw extent writes and frontier jumps remain refused.
type walStoreV3State struct {
	lastFence *fenceRecordV3 // the last completed fence in this open (recovery only)
	// fenceSliceHook, when set, is told the bytes of each fence slice once
	// that slice's fsync has returned (recovery progress); nil: none. It runs
	// on the recovering goroutine, which holds the store lock: it must not
	// take a store lock (or call anything that does, such as CheckpointLSN).
	fenceSliceHook func(bytes uint64)
	// layoutFresh mirrors the descriptor's layout identity: set while the
	// local root is fresh, when no guest write may be acknowledged.
	layoutFresh       atomic.Bool
	pub               *descriptorPublisherV3
	w                 *walWriterV3
	ownedMap          *chunkLSNMapV3
	coverageRecovered bool           // store.mu; derived from the last completed Recover
	mapEntries        liveMapEntries // guarded by WALStore.mu; UNKNOWN is never cleared here
	mapProof          *mapProofEpochV3

	appended atomic.Uint64 // highest LSN pwritten to the WAL
	wack     atomic.Uint64 // highest acknowledged LSN (Sync completed)

	// recoverGen is the recovery generation. A v3 Recover holds syncMu (the
	// leader role) for its whole run, between lifecycleMu and s.mu, and bumps
	// recoverGen first, under syncMu and s.mu. Every W publisher (the Sync
	// batch, refreshW, SetWMode) holds syncMu across capture -> publish ->
	// acknowledgement, so no publication straddles a recovery. The one
	// boundary that cannot hold syncMu across its wait, the outer Sync()
	// completion, captures recoverGen with its target and rechecks it under
	// syncMu -> s.mu.
	//
	// recoverGen is bumped at the start AND at the end of every recovery
	// and reset, the start+end pattern of the map proof epoch: a lock-free
	// reader whose attempt saw the same value before and after was not cut
	// by a recovery's end (the case this closes: a read admitted between the
	// start bump and the dirty-map clear captured the new value with an old
	// entry, then a same-tuple rewrite after the recovery).
	//
	// Lock graph: captureMu -> lifecycleMu -> syncMu -> s.mu -> descMu ->
	// fileSyncMu; nothing takes syncMu while holding s.mu or descMu.
	recoverGen atomic.Uint64

	// syncMu is the group-commit leader role for the v3-only publications
	// that run outside the committer (refreshW, SetWMode).
	syncMu sync.Mutex

	// mapCandidate, when set by plan row 7, prepares the map candidate a
	// checkpoint advance needs (DESIGN 9.1). Until then the v3 checkpoint
	// and tail do not move: coverage is never fabricated.
	mapCandidate func(checkpoint uint64) (func(next *descriptorV3) error, error)

	// Test hooks (never set in production). testBeforeSlotWrite runs inside
	// the leaf just before a descriptor slot pwrite; a non-nil error fails
	// that write. testLeaderWaiting runs in a committer batch just before it
	// takes the leader role.
	testBeforeSlotWrite func() error
	testLeaderWaiting   func()
	// testSetWModeHoldingRole runs in SetWMode after it has taken the leader
	// role and before it publishes the new mode.
	testSetWModeHoldingRole func()
	// testRefreshCached runs in refreshW after it has read the acknowledged
	// W and before it publishes; testRecoverHold runs in recoverV3 after the
	// scan and decision, before the fence; testBatchBeforeAck runs in a
	// committer batch after its publication and before its final
	// acknowledgement; testSyncBeforeCompletion runs in the outer Sync()
	// after the committer returned and before its completion.
	testRefreshCached        func()
	testRecoverHold          func()
	testBatchBeforeAck       func()
	testSyncBeforeCompletion func()
	// testAfterRollover runs in a v3 write after the checkpoint rollover and
	// before the payload append (write-command budget, #252).
	testAfterRollover func()
	testMapPrepared   func() // outside all publication locks, after owned-map persistence
	// testReadResolved runs in a v3 read after the dirty map resolved the
	// LBA's WAL position and before the record is read.
	testReadResolved func()
	// testReadInvalid runs in a v3 read after a record failed validation and
	// before the entry is re-resolved.
	testReadInvalid func()
	// testReadAdmitted runs in a v3 read before it captures the recovery
	// generation; testRecoverAfterBump runs in recoverV3 after the start
	// bump and before the dirty map is cleared.
	testReadAdmitted     func()
	testRecoverAfterBump func()
	// testScanErr (nil in production) replaces recoverV3's WAL scan result
	// with an injected read error (a short or failed read), for a store
	// whose file and cell stay intact.
	testScanErr func() error

	// installMu is the install admission lock (DESIGN 8.7), the topmost lock
	// of section 4: begin and complete hold it exclusive, a handle mutation
	// shared. liveInstallID is the ID this open began (written under
	// installMu and s.mu, so either guards a read); an installing ID from
	// before the open is a physical reopen's (plan row 11).
	installMu     sync.RWMutex
	liveInstallID [16]byte
	// installEpoch counts the begins of this open: mutators hold installMu
	// and s.mu; a catch-up scan reads it under s.mu to detect BASE ABA. A
	// handle is valid only while no later begin has run.
	installEpoch uint64
	// installReopen is the last Recover's installing outcome (guarded by
	// installMu and s.mu), consumed by a covering superseding begin.
	installReopen *installReopenV3
	// ownerAttachDurable: this open's chunk attach was durably committed
	// by the provider (CommitChunkAttachV3); false at open.
	ownerAttachDurable atomic.Bool
	// preBaseHighest is the highest appended LSN when the live install
	// began (guarded by installMu): the records before its BaseCursor.
	preBaseHighest uint64
	// testInstallBeforeAdmit runs in a handle mutation before it acquires
	// installMu; testInstallAdmitted after its ID check, before the write.
	testInstallBeforeAdmit func()
	testInstallAdmitted    func()
	// testInstallLogBeforeAck runs in SyncInstallLog after its publication
	// and before its final ack-boundary check.
	testInstallLogBeforeAck func()
	// testScanRead runs in a v3 ScanLBAs after its scan and before its
	// revalidation.
	testScanRead func()
	// Pauses after the capture, before physical scan I/O. Tests only.
	testScanBeforeRead func()
}

// errV3RecoveredMeanwhile: a recovery ran between an outer Sync's capture
// of its target and its completion; nothing is acknowledged.
var errV3RecoveredMeanwhile = errors.New("storage: v3 recovery ran meanwhile; the Sync is not acknowledged")

var errV3NotYet = errors.New("storage: operation not yet supported on a v3 store (later plan row)")

// ErrUnsupportedLegacyFormat refuses v2 files without an in-place upgrade.
var ErrUnsupportedLegacyFormat = errors.New("storage: unsupported legacy walstore format; restore into a new volume")

func refuseLegacyWALStore(f *os.File) error {
	if sb, err := readSuperblock(io.NewSectionReader(f, 0, superblockSize)); err == nil && sb.Version == 2 && sb.validate() == nil {
		return ErrUnsupportedLegacyFormat
	}
	return nil
}

func metadataSlotAcceptorV3(opts WALStoreOptions) slotImplAcceptor {
	return func(kind ImplKind, version uint32) bool {
		return ossSlotImplAcceptor(kind, version) ||
			(kind == ImplKindWALStore && version >= walStoreImplVersion3 && opts.MetadataFactory != nil)
	}
}

// ProbeWALStoreV3 identifies a valid OSS descriptor through the same A/B
// selector as open. It grants no ownership or serving permission; Open
// acquires the file lock and validates all map dependencies afresh.
func ProbeWALStoreV3(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	return probeWALStoreV3At(f)
}

// probeWALStoreV3At is ProbeWALStoreV3 on an already open file.
func probeWALStoreV3At(r io.ReaderAt) error {
	a, b := make([]byte, slotSizeV3), make([]byte, slotSizeV3)
	if _, err := r.ReadAt(a, 0); err != nil {
		return err
	}
	if _, err := r.ReadAt(b, slotBOffsetV3); err != nil {
		return err
	}
	_, _, err := selectSlotV3(a, b, nil)
	return err
}

// testSkipFenceOnRecoverV3 is a test-only mutant switch for the G1 control
// (it proves the schedule resurrects without the fence). Never set outside
// tests.
var testSkipFenceOnRecoverV3 bool

// fenceSliceBytes is one fence slice: its zero writes and their data sync,
// so a recovery over a slow disk reports progress every slice and the
// journal never takes the whole WAL as one burst.
const fenceSliceBytes = 1 << 20

// fenceRecordV3 is the last completed fence: its range key, and the writer
// and that writer's WAL write count when it completed. A fence with the same
// key, the same writer and no WAL write since would change no byte.
type fenceRecordV3 struct {
	nonce             [16]byte
	E, floor, walSize uint64
	walOffset         uint64
	writer            *walWriterV3
	writesAtFence     uint64
}

// FormatV3 reports whether the store uses the v3 format.
func (s *WALStore) FormatV3() bool { return s.v3 != nil }

func (s *WALStore) latchV3(err error) {
	if err != nil {
		// Only the latch's winner records; a re-latch (the descriptor
		// publisher latching a leaf failure again) waits on that attempt.
		if s.ioFault.CompareAndSwap(nil, NewSubstrateIOFailure(err,
			"v3 durable persistence failed; the open store refuses further Syncs, writes and checkpoints")) {
			s.recordFault(err)
		} else {
			s.waitFaultRecorded()
		}
	}
}

// createWALStoreV3ForTest creates a v3 file (slot A at generation 1) and
// returns it opened and recovered. It is the only v3 creator before
// activation.
func createWALStoreV3ForTest(path string, numBlocks uint32, blockSize uint32, walSize uint64, mode WMode) (*WALStore, error) {
	return createWALStoreV3AtCursorForTest(path, numBlocks, blockSize, walSize, mode, 0)
}

// createWALStoreV3AtCursorForTest is createWALStoreV3ForTest with the WAL's
// logical cursor (tail = head) starting at cursor, to exercise the last
// representable cursors.
func createWALStoreV3AtCursorForTest(path string, numBlocks uint32, blockSize uint32, walSize uint64, mode WMode, cursor uint64) (*WALStore, error) {
	return createWALStoreV3MapAtCursorForTest(path, numBlocks, blockSize, walSize, mode, cursor, 0)
}

// Explicit geometry selector for dark row7 caller controls. Zero is reserved
// for earlier unmapped row5 fixtures; production activation must never use it.
func createMappedWALStoreV3ForTest(path string, numBlocks, blockSize uint32, walSize uint64, mode WMode, chunkBlocks uint64) (*WALStore, error) {
	if chunkBlocks == 0 {
		return nil, ErrMapInvalid
	}
	return createWALStoreV3MapAtCursorForTest(path, numBlocks, blockSize, walSize, mode, 0, chunkBlocks)
}

// testCreateOwnerV3 parks creation at ownership boundaries; nil in production.
var testCreateOwnerV3 func(*os.File, bool)

func createWALStoreV3MapAtCursorForTest(path string, numBlocks, blockSize uint32, walSize uint64, mode WMode, cursor, chunkBlocks uint64) (*WALStore, error) {
	return createWALStoreV3Configured(path, numBlocks, blockSize, walSize, mode, cursor, chunkBlocks, WALStoreOptions{})
}

func createWALStoreV3Configured(path string, numBlocks, blockSize uint32, walSize uint64, mode WMode, cursor, chunkBlocks uint64, opts WALStoreOptions) (*WALStore, error) {
	if err := validateNewStorePolicy(); err != nil {
		return nil, err
	}
	// (D) b: a new store is created enrolled, and a metadata factory's region
	// leaves the cell no provable place: refuse before any file or callback.
	factoryUnenrolled := opts.MetadataFactory != nil && opts.unenrolledFactoryForTest
	if opts.MetadataFactory != nil && !factoryUnenrolled {
		return nil, errIntentCellFactory
	}
	// (D) the boot identity is read ONCE, verified, before the file exists:
	// an unknown boot refuses with no file left,
	// and the same read names this boot in the cell and the initial open.
	if !factoryUnenrolled {
		boot, err := cellBootIdentity()
		if err != nil {
			return nil, fmt.Errorf("storage: create: %w", err)
		}
		opts.createBoot = boot
	}
	d := descriptorV3{
		ImplKind: ImplKindWALStore, ImplVersion: walStoreImplVersion3,
		VolumeSize: uint64(numBlocks) * uint64(blockSize), ExtentSize: 64 * 1024, BlockSize: blockSize,
		WALOffset: walOffsetV3, WALSize: walSize, CreatedAt: uint64(time.Now().UnixNano()), SlotGen: 1,
		MapFormatID: mapFormatIDV1, MapGeneration: 1, WMode: mode,
		RetainedTail: cursor, RetainedHead: cursor,
	}
	for _, b := range [][]byte{d.UUID[:], d.Nonce[:], d.MapLineage[:]} {
		if _, err := rand.Read(b); err != nil {
			return nil, err
		}
	}
	if err := d.validate(nil); err != nil {
		return nil, err
	}
	fd, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, err
	}
	if err := LockWALStoreFile(fd); err != nil {
		_ = fd.Close()
		return nil, err
	}
	if h := testCreateOwnerV3; h != nil {
		h(fd, false)
	}
	sb := superblock{Version: superblockVersionV3, ImplVersion: d.ImplVersion, BlockSize: d.BlockSize, VolumeSize: d.VolumeSize, WALOffset: d.WALOffset, WALSize: d.WALSize}
	metadata, totalSize, err := bindBlockMetadata(fd, &sb, opts, true, false)
	if err != nil {
		_ = fd.Close()
		return nil, err
	}
	d.ImplVersion = sb.ImplVersion
	if err := d.validate(metadataSlotAcceptorV3(opts)); err != nil {
		_ = fd.Close()
		return nil, err
	}
	err = fd.Truncate(totalSize)
	if err == nil {
		err = prezeroNewStore(fd, totalSize, newRecoveryReporter(WithRecoveryProgress(context.Background(), opts.RecoveryProgress), RecoveryCreate))
	}
	if err == nil && chunkBlocks != 0 {
		var m *chunkLSNMapV3
		m, err = createChunkLSNMapV3(path+".chunkmap", d, chunkBlocks)
		if err == nil {
			shape, e := mapShapeForV3(d, chunkBlocks)
			if e != nil {
				err = e
			} else if shape.chunks > uint64(int(^uint(0)>>1))/chunkMapEntryMemoryBytes {
				err = ErrMapInvalid
			} else {
				entries := make([]chunkLSNEntryV3, int(shape.chunks))
				for i := range entries {
					entries[i].Unknown = true
				}
				var c *chunkMapCandidateV3
				c, err = m.Prepare(1, 0, entries, nil)
				if err == nil {
					d = c.descriptor(d)
				}
			}
			err = errors.Join(err, m.Close())
		}
	}
	// (D) b: a new store is created ENROLLED. The retired cell
	// (seq 0) is written and synced on the store fd first; only then the
	// first slot, carrying the cell bit. No earlier writer exists. Slot B is
	// still zero (undecodable) until the create's Recover publishes it with
	// the same bits, so an older binary finds no valid unfenced slot.
	if err == nil && !factoryUnenrolled {
		err = createIntentCell(fd, d, opts.createBoot)
		d.ChunkStateFormat |= chunkStateCellBit
	}
	if err == nil {
		_, err = fd.WriteAt(d.encode(), slotAOffsetV3)
	}
	if err == nil {
		err = fd.Sync()
	}
	if err != nil {
		_ = fd.Close()
		return nil, err
	}
	if h := testCreateOwnerV3; h != nil {
		h(fd, true)
	}
	s, err := openWALStoreV3File(path, fd, chunkBlocks != 0, opts, metadata, true)
	if err != nil {
		return nil, err
	}
	// The create's own recovery (its WAL fence) is startup work too: it
	// reports through the same observer as the open's.
	if _, err := s.RecoverContext(WithRecoveryProgress(context.Background(), opts.RecoveryProgress)); err != nil {
		_ = s.Close()
		return nil, err
	}
	return s, nil
}

// openWALStoreV3ForTest opens a v3 file WITHOUT recovering it, like
// OpenWALStore: call Recover before any Read or Write.
func openWALStoreV3ForTest(path string) (*WALStore, error) {
	return openWALStoreV3MapInternalForTest(path, true)
}

// Only pre-row7 dark fixtures can opt out of requiring a map. Even these
// fixtures must validate a non-placeholder root; production has no opt-out.
func openUnmappedWALStoreV3ForTest(path string) (*WALStore, error) {
	return openWALStoreV3MapInternalForTest(path, false)
}
func openWALStoreV3MapInternalForTest(path string, requireMap bool) (*WALStore, error) {
	return openWALStoreV3WithOptions(path, requireMap, WALStoreOptions{})
}

func openWALStoreV3WithOptions(path string, requireMap bool, opts WALStoreOptions) (*WALStore, error) {
	f, err := os.OpenFile(path, os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("storage: open %s: %w", path, err)
	}
	if err := LockWALStoreFile(f); err != nil {
		_ = f.Close()
		// The holder may be an operator clear of a WAL fault: its record in
		// the fault marker is in a clear phase while it runs.
		if opts.FaultMarkerDir != "" {
			if phase, perr := ClearRecordPhase(opts.FaultMarkerDir, path); perr == nil && phase != "" {
				return nil, fmt.Errorf("%w: %w", err, ErrLockedByClear)
			}
		}
		return nil, err
	}
	return openWALStoreV3File(path, f, requireMap, opts, nil, false)
}

// f is already locked. Creation retains this same descriptor and metadata
// binding throughout initialization, so there is no close/reopen owner gap.
func openWALStoreV3File(path string, f *os.File, requireMap bool, opts WALStoreOptions, metadata BlockMetadata, creating bool) (*WALStore, error) {
	// A store with a WAL fault marker is refused before anything reads it:
	// its WAL may hold, through the page cache, writes that are not on disk.
	// (D) a factory OPEN refuses before anything runs its callback: an
	// enrolled native store's cell place was computed without the factory's
	// AppendedBytes. Creation refused it earlier;
	// only the per-fixture test allowance passes.
	if opts.MetadataFactory != nil && !opts.unenrolledFactoryForTest {
		_ = f.Close()
		return nil, errIntentCellFactory
	}
	// The recorded-store comparison precedes the fault guards, from the
	// immutable UUID alone on this locked descriptor: written once at
	// creation, before the master records the store, and never rewritten, so
	// stale or failed-writeback pages cannot turn the recorded store into
	// another. Only a CRC-valid slot with ANOTHER UUID refuses; an unreadable
	// identity or a match continues into the guards below unchanged.
	if !creating && !opts.ExpectStoreID.IsZero() {
		if uuid, idErr := storeIdentityAt(f); idErr == nil && StoreIDFromBytes(uuid[:]) != opts.ExpectStoreID {
			_ = f.Close()
			return nil, fmt.Errorf("%w: the store holds %x, the record names %x", ErrStoreNotRecorded, uuid[:], opts.ExpectStoreID[:])
		}
	}
	if !creating {
		if err := refuseIfFaultMarked(opts.FaultMarkerDir, path, f); err != nil {
			_ = f.Close()
			return nil, err
		}
		if err := refuseIfDirtyThisBoot(opts.FaultMarkerDir, path); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	progressCtx := WithRecoveryProgress(context.Background(), opts.RecoveryProgress)
	if err := refuseLegacyWALStore(f); err != nil {
		_ = f.Close()
		return nil, err
	}
	accept := metadataSlotAcceptorV3(opts)
	a := make([]byte, slotSizeV3)
	b := make([]byte, slotSizeV3)
	_, errA := f.ReadAt(a, slotAOffsetV3)
	_, errB := f.ReadAt(b, slotBOffsetV3)
	if err := errors.Join(errA, errB); err != nil {
		_ = f.Close()
		return nil, err
	}
	d, id, err := selectSlotV3(a, b, accept)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	// Side files are discarded only by an open that selected a slot: an open
	// refused at slot selection (a newer format, no valid descriptor) leaves
	// the directory as it was. A later refusal (a corrupt map) may follow the
	// discard, as before.
	if !creating {
		if err := discardCutCOWFiles(path); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	var other *descriptorV3
	otherRaw := b
	if id == slotB {
		otherRaw = a
	}
	if od, oerr := decodeSlotV3(otherRaw, accept); oerr == nil && od.MigrationPhase == MigrationNormal {
		other = &od
	}
	// (D) the open rule: only an enrolled store
	// opens, and a current-boot intent excludes the slot it names.
	// A test fixture's per-store factory allowance lets that UN-enrolled
	// factory-hook store open, with or without its factory (production:
	// never set; every store takes the rule).
	var cellPendingDst *slotIDV3
	// One verified read of this boot, used by the open rule and by every
	// intent this publisher writes.
	cellBoot, cellBootErr := cellBootIdentity()
	if creating && opts.createBoot != "" {
		cellBoot, cellBootErr = opts.createBoot, nil // the create path's one read
	}
	if !(opts.unenrolledFactoryForTest && d.ChunkStateFormat&chunkStateCellBit == 0) {
		if cellBootErr != nil && d.ChunkStateFormat&chunkStateCellBit != 0 {
			// A writable enrolled store brackets every publication with
			// records naming this boot: an unknown boot cannot write them.
			// A never-enrolled store writes no records, as before.
			_ = f.Close()
			return nil, fmt.Errorf("storage: open: %w", cellBootErr)
		}
		if d, id, other, cellPendingDst, err = intentCellOpenRule(f, d, id, other, slotFenced(otherRaw, accept), cellBoot, cellBootErr); err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	var ownedMap *chunkLSNMapV3
	var mapCurrent *chunkMapCandidateV3
	var fallbackEvent *RecoveryEvent
	openProgress := newRecoveryReporter(progressCtx, RecoveryOpenMap)
	// Earlier dark row5 fixtures have no map tuple. A real immutable root is
	// never optional: missing metadata is not a clean map.
	if requireMap || d.MapRootHash != [32]byte{} {
		ownedMap, mapCurrent, err = openDescriptorMapV3Progress(path+".chunkmap", d, other, openProgress)
		// An old writer can reuse pages named only by the marked half of a
		// fence, then crash before overwriting that descriptor. Only an intact
		// UNMARKED slot can restart this upgrade; a marked fallback may hide
		// acknowledged writes and is never eligible.
		if err != nil && coverageHalfFenceFallbackEligible(d, other, err) {
			back, candidate, backErr := openDescriptorMapV3Progress(path+".chunkmap", *other, nil, openProgress)
			if backErr == nil {
				fallbackEvent = &RecoveryEvent{Kind: RecoveryHalfFenceFallback, DiscardedSlotGeneration: d.SlotGen, SelectedSlotGeneration: other.SlotGen}
				d = *other
				if id == slotA {
					id = slotB
				} else {
					id = slotA
				}
				// The discarded slot is not a live map dependency. Recover will
				// replace it through the existing single descriptor publisher.
				other = nil
				ownedMap, mapCurrent, err = back, candidate, nil
				ownedMap.live.halfFenceFallbacks.Add(1)
			} else {
				err = errors.Join(err, fmt.Errorf("half-fence fallback map: %w", backErr))
			}
		}
		if err != nil {
			_ = f.Close()
			return nil, err
		}
	}
	// The shared store reads its geometry from sb; WAL bounds and the
	// checkpoint come from the selected descriptor.
	sb := superblock{
		Version: superblockVersionV3, UUID: d.UUID, VolumeSize: d.VolumeSize,
		ExtentSize: d.ExtentSize, BlockSize: d.BlockSize, WALOffset: d.WALOffset, WALSize: d.WALSize,
		WALHead: d.RetainedHead, WALTail: d.RetainedTail, WALCheckpointLSN: d.CheckpointLSN,
		CreatedAt: d.CreatedAt, ImplKind: d.ImplKind, ImplVersion: d.ImplVersion,
	}
	copy(sb.Magic[:], superblockMagic)
	if !creating && opts.MetadataFactory != nil {
		metadata, _, err = bindBlockMetadata(f, &sb, opts, false, false)
		if err != nil {
			if ownedMap != nil {
				_ = ownedMap.Close()
			}
			_ = f.Close()
			return nil, err
		}
	}
	s, err := openInitializedV3(path, f, &sb, metadata, func(s *WALStore) error {
		v := &walStoreV3State{}
		v.layoutFresh.Store(d.LayoutSet && d.LayoutFresh)
		cellOff, cellErr := cellOffsetFor(d)
		v.pub = newDescriptorPublisherV3(d, id, other, descriptorIOV3{
			writeCell: func(buf []byte) error {
				if cellErr != nil {
					return cellErr
				}
				n, err := f.WriteAt(buf, cellOff)
				if err == nil && n != len(buf) {
					err = fmt.Errorf("storage: intent cell short write %d of %d", n, len(buf))
				}
				return err
			},
			readSlot: func(off int64, buf []byte) error {
				_, err := f.ReadAt(buf, off)
				return err
			},
			writeSlot: func(off int64, buf []byte) error {
				if h := s.v3.testBeforeSlotWrite; h != nil {
					if err := h(); err != nil {
						return err
					}
				}
				if h := descIOEventForTest; h != nil {
					slot := int(slotA)
					if off == slotBOffsetV3 {
						slot = int(slotB)
					}
					h("slot-write", slot)
				}
				end := s.ckpt.enter(ckptSlotWrite)
				n, err := f.WriteAt(buf, off)
				end(n)
				if err == nil && n != len(buf) {
					err = fmt.Errorf("storage: v3 slot short write %d of %d", n, len(buf))
				}
				return err
			},
			fsync: func() error {
				end := s.ckpt.enter(ckptSlotFsync)
				err := walFsyncSeam(s.path)
				if err == nil {
					err = f.Sync()
				}
				end(0)
				if h := descIOEventForTest; h != nil && err == nil {
					h("slot-sync", -1)
				}
				return err
			},
			fsyncCell: func() error { return f.Sync() },
			syncFile:  s.syncFile,
			sticky:    s.stickyIOFault,
			latch:     s.latchV3,
		})
		v.pub.accept = accept
		// (D) the writer's cell cursor, snapshotted once at open: the last
		// sequence the cell holds (0 when it holds none yet).
		v.pub.cellUUID, v.pub.cellBoot = hex.EncodeToString(d.UUID[:]), cellBoot
		if d.ChunkStateFormat&chunkStateCellBit != 0 && cellErr == nil {
			if page, err := readIntentCellPage(f, cellOff); err == nil {
				if rec, st, _ := decodeIntentCell(page, d.UUID); st == cellValid {
					v.pub.cellSeq = rec.Q
				}
			}
		}
		// A reset stopped between its two publications (DESIGN 8.6) binds no
		// writer across the two nonces: Recover's head publication completes
		// the new incarnation in the other slot and creates the writer then;
		// until then every append is refused. A pending intent of this boot is
		// held the same way (nothing is admitted while the head is pending):
		// Recover's head publication goes INTO the excluded destination
		// through the bracket, and creates the writer then.
		if cellPendingDst != nil {
			v.pub.cellHeadPending, v.pub.cellHeadDst = true, *cellPendingDst
		}
		if !v.pub.halfResetV3() && !v.pub.cellHeadPending {
			w, err := newWALWriterV3(f, v.pub)
			if err != nil {
				return err
			}
			v.w = w
			v.w.instr = &s.instr
		}
		v.wack.Store(d.W)
		if ownedMap != nil {
			v.mapProof = newMapProofEpochV3()
			if err := v.pub.bindMapV3Progress(mapCurrent, v.mapProof, openProgress); err != nil {
				return err
			}
			openProgress.finish()
			v.ownedMap = ownedMap
			ownedMap.steps = &s.ckpt
			v.mapEntries, err = v.mapEntries.recover(progressCtx, RecoveryOpenCopy, mapCurrent.entries)
			if err != nil {
				return err
			}
			ownedMap.latchPersistence = s.latchV3
		}
		s.v3 = v
		// The fault fields before the background workers start (they start
		// right after init): a fault they meet at once is recorded under the
		// configured marker directory and FailStop.
		cur := v.pub.current()
		s.storeUUIDHex = hex.EncodeToString(cur.UUID[:])
		s.faultMarkerDir = opts.FaultMarkerDir
		s.failStop = opts.FailStop
		return nil
	})
	if err != nil {
		if ownedMap != nil {
			_ = ownedMap.Close()
		}
		_ = f.Close()
		return nil, err
	}
	if fallbackEvent != nil && opts.RecoveryEvent != nil {
		opts.RecoveryEvent(*fallbackEvent)
	}
	return s, nil
}

// A fallback is a half-fence recovery decision, never general corruption
// recovery to an older checkpoint. Identity, incarnation and map lineage must
// agree, and operational I/O errors do not authorize another slot.
func coverageHalfFenceFallbackEligible(selected descriptorV3, other *descriptorV3, cause error) bool {
	integrityFailure := mapIntegrityFailureOnly(cause)
	return integrityFailure && chunkStateChunk(selected.ChunkStateFormat) && selected.MapFormatID == mapFormatIDCoverage &&
		other != nil && !chunkStateChunk(other.ChunkStateFormat) && other.MapFormatID == mapFormatIDV1 &&
		other.MigrationPhase == MigrationNormal && other.SlotGen < selected.SlotGen &&
		other.UUID == selected.UUID && sameGeometryV3(*other, selected) && other.Nonce == selected.Nonce && other.MapLineage == selected.MapLineage
}

// Every leaf must be an integrity failure. errors.Is on a joined error is
// insufficient: a short root read joined with a failed close still contains an
// operational I/O failure and cannot authorize another slot.
func mapIntegrityFailureOnly(cause error) bool {
	if cause == nil {
		return false
	}
	switch wrapped := cause.(type) {
	case interface{ Unwrap() []error }:
		found := false
		for _, child := range wrapped.Unwrap() {
			if child == nil {
				continue
			}
			found = true
			if !mapIntegrityFailureOnly(child) {
				return false
			}
		}
		return found
	case interface{ Unwrap() error }:
		return mapIntegrityFailureOnly(wrapped.Unwrap())
	default:
		return cause == ErrMapInvalid || cause == io.EOF || cause == io.ErrUnexpectedEOF
	}
}

// recoverV3 is Recover for a v3 store (DESIGN 6.5, 6.6). The caller holds
// captureMu, lifecycleMu and s.mu, as v2 Recover does.
func (s *WALStore) recoverV3(ctx context.Context) (uint64, error) {
	v := s.v3
	v.recoverGen.Add(1)       // under syncMu and s.mu (see recoverGen); odd now
	defer v.recoverGen.Add(1) // even again at the end, on every path
	if h := v.testRecoverAfterBump; h != nil {
		h()
	}
	d := v.pub.current()
	scan, err := scanWALV3AcceptedProgress(ctx, s.fd, d, v.pub.accept)
	if h := v.testScanErr; h != nil && err == nil {
		err = h()
	}
	if err != nil {
		if d.BaseState == BaseInstalling {
			// Installing keeps its typed not-ready outcome; the cause is a
			// substrate error, not proven install-log damage.
			return 0, fmt.Errorf("%w: scan: %w", ErrBaseIncomplete, err)
		}
		return 0, err
	}
	recs := make([]trustedRecordV3, 0, len(scan.Records))
	projectProgress := newRecoveryReporter(ctx, RecoveryProject)
	for _, r := range scan.Records {
		last := r.Entry.LSN
		if r.Entry.Type == walEntryWriteBatch {
			last += r.Entry.BatchCount - 1
		}
		recs = append(recs, trustedRecordV3{FirstLSN: r.Entry.LSN, LastLSN: last, End: r.End})
		projectProgress.advance(1)
	}
	projectProgress.finish()
	o, err := decideRecoveryV3Progress(d, recs, scan.MaxDurableLSN, newRecoveryReporter(ctx, RecoveryDecide))
	if err != nil {
		return 0, err // R < W*: fail closed (wal_corrupt)
	}
	if o.Installing {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		s.dm.clear()
		// The recovered bounds of an installing reopen (DESIGN 8.3), kept for
		// a covering supersession: E, R and whether the suffix is damaged.
		// Nothing is fenced, published or admitted here; the allocator
		// state continues above every trusted record so a later install
		// never reuses an LSN the WAL still holds.
		//
		// Only a physical reopen records them: when this open began the
		// installing ID, its handle stays valid (until the next begin) and
		// may append and acknowledge past this cut, so a cached E would be
		// stale and fencing from it could erase acknowledged records. A
		// resume or a fenced supersession then refuses before any I/O; the
		// live install continues.
		if d.BaseInstallID != v.liveInstallID {
			installProgress := newRecoveryReporter(ctx, RecoveryInstall)
			ro := &installReopenV3{id: d.BaseInstallID, E: o.E, R: o.R, damaged: o.Damaged, walSize: d.WALSize}
			for _, r := range scan.Records {
				if r.Entry.LSN > o.R {
					break
				}
				if r.Entry.Type == walEntryWrite || r.Entry.Type == walEntryWriteBatch {
					ro.records = append(ro.records, r)
				}
				installProgress.advance(1)
			}
			installProgress.finish()
			v.installReopen = ro
			if v.w != nil {
				kept := scan
				kept.End, kept.Frontier = o.E, o.R
				if err := v.w.rememberReclaimScanV3Progress(kept, newRecoveryReporter(ctx, RecoveryReclaim)); err != nil {
					return 0, err
				}
			}
		} else if o.Damaged || v.w == nil || o.E != v.w.logicalHeadV3() {
			// A same-open Recover of this open's live install that finds the
			// WAL cut short of the live writer (damage under a live install):
			// the handle cannot safely continue past it, so the store fails
			// closed; a physical reopen then decides intact or damaged.
			s.latchV3(fmt.Errorf("storage: v3 same-open installing recovery: recovered cut E %d is not the live writer head", o.E))
		} else {
			// The live install continues. Its trusted install-lane
			// records are republished in the dirty map, which this Recover
			// cleared, so the completed image serves them and not older BASE
			// bytes; the volatile map coverage (the BASE writes' UNKNOWN) is
			// kept as it is.
			installProgress := newRecoveryReporter(ctx, RecoveryInstall)
			for _, r := range scan.Records {
				if r.Entry.LSN > o.R {
					break
				}
				s.replayRecordV3(r, d.WALSize, d.BlockSize)
				installProgress.advance(1)
			}
			installProgress.finish()
		}
		v.appended.Store(max(v.appended.Load(), o.R))
		s.nextLSN = max(s.nextLSN, o.R+1)
		s.walHead = max(s.walHead, o.R)
		return 0, installingErrorV3(o)
	}
	// Reconstruct volatile map coverage from the authoritative immutable root,
	// then replay only the retained prefix. A same-open Recover must not keep
	// speculative cache changes from a dropped suffix.
	if v.ownedMap != nil {
		v.pub.descMu.Lock()
		if v.pub.mapCurrent.formatID() == mapFormatIDCoverage {
			for index := 0; index < v.pub.mapCurrent.entries.len(); index++ {
				entry := v.pub.mapCurrent.entries.at(index)
				if index%256 == 0 {
					if err := ctx.Err(); err != nil {
						v.pub.descMu.Unlock()
						return 0, err
					}
				}
				if entry.LSN > o.R {
					v.pub.descMu.Unlock()
					return 0, NewWALIntegrityFailure(nil, fmt.Sprintf("coverage chunk %d position %d exceeds retained WAL frontier %d", index, entry.LSN, o.R))
				}
			}
		}
		var err error
		v.mapEntries, err = v.mapEntries.recover(ctx, RecoveryMap, v.pub.mapCurrent.entries)
		v.pub.descMu.Unlock()
		if err != nil {
			return 0, err
		}
	}
	// Cancellation is accepted only before replacing the live maps. Once
	// replay begins, finish the existing fence/publication/admission sequence;
	// returning halfway would expose a partial dirty map to direct callers.
	s.dm.clear()
	// Replay the records <= R into the dirty map (last writer wins); the
	// rest are dropped and fenced below.
	progress := newRecoveryReporter(ctx, RecoveryReplay)
	for _, r := range scan.Records {
		e := r.Entry
		if e.LSN > o.R {
			break
		}
		if !s.replayRecordV3(r, d.WALSize, d.BlockSize) {
			s.dm.clear()
			return 0, fmt.Errorf("%w: replay of v3 record type %#x", errV3NotYet, e.Type)
		}
		// Records at/below the selected checkpoint are already represented by
		// its durable map. Re-resolving those same logical bytes is not a new
		// lower/equal mutation; conservatively account only the retained suffix.
		count := uint64(1)
		if e.Type == walEntryWriteBatch {
			count = e.BatchCount
		}
		for i := uint64(0); i < count; i++ {
			if e.LSN+i > d.CheckpointLSN {
				s.recordMapReplayV3(e.LBA+i, e.LSN+i)
			}
		}
		progress.advance(1)
	}
	progress.finish()
	if h := v.testRecoverHold; h != nil {
		h()
	}
	// The drop fence, then the recovered head, then the writer and admission.
	floor, sameNonce := v.pub.reuseFloor()
	// Each synced fence slice is recovery progress. The hook runs under the
	// store lock and only records a frontier (the watchdog's leaf lock); a
	// hook already set keeps being called and is restored afterwards.
	fence := newRecoveryReporter(ctx, RecoveryFence)
	prevHook := v.fenceSliceHook
	v.fenceSliceHook = func(n uint64) {
		if prevHook != nil {
			prevHook(n)
		}
		fence.advance(n)
	}
	err = s.fenceV3(o.E, floor, d.WALSize, sameNonce, d.WALOffset)
	v.fenceSliceHook = prevHook
	fence.finish()
	if err != nil {
		s.dm.clear()
		return 0, err
	}
	if _, err := v.pub.publish(nil, nil, func(n *descriptorV3) error {
		n.RetainedHead = o.E
		return nil
	}); err != nil {
		s.dm.clear()
		return 0, err
	}
	if v.w == nil {
		// A half-published reset, resolved by the head publication above.
		w, err := newWALWriterV3(s.fd, v.pub)
		if err != nil {
			s.dm.clear()
			return 0, err
		}
		v.w = w
		v.w.instr = &s.instr
	}
	restore := scan
	restore.End = o.E
	if err := v.w.restoreScanV3Progress(restore, newRecoveryReporter(ctx, RecoveryReclaim)); err != nil {
		s.dm.clear()
		return 0, err
	}
	s.checkpointLSN = d.CheckpointLSN
	s.nextLSN = o.R + 1
	s.walHead, s.syncedLSN = o.R, o.R
	if s.walTail == 0 && o.R > 0 {
		s.walTail = 1
	}
	// The volatile acknowledged frontier is the recovered prefix, never an
	// older in-memory maximum: a same-open recovery that dropped mode C's
	// newest batch must not let a later refresh publish a W the WAL no
	// longer holds.
	v.appended.Store(o.R)
	v.wack.Store(o.R)
	return s.syncedLSN, nil
}

// fenceV3 zeroes exactly the fence ranges and syncs them through the leaf
// before any admission (DESIGN 6.6), in slices of fenceSliceBytes: each is
// zero writes, then its own data sync (fdatasync: data and device cache),
// and only then counts and reaches fenceSliceHook. The aligned part of each
// slice is written O_DIRECT where the filesystem allows it, so the slice
// never waits behind other writers' page writeback; the rest, and every
// slice where O_DIRECT is refused, goes through the page cache. The WAL
// stays allocated (zero-filled, not punched), so the next lap's appends are
// overwrites. A write or sync error latches inside the leaf.
func (s *WALStore) fenceV3(E, floor, walSize uint64, sameNonce bool, walOffset uint64) error {
	ranges, err := fenceRangesV3(E, floor, walSize, sameNonce)
	if err != nil {
		return err
	}
	if len(ranges) == 0 || testSkipFenceOnRecoverV3 {
		return nil
	}
	v := s.v3
	var rec *fenceRecordV3 // nil: no open store state to key a repeat on
	if v != nil && v.pub != nil {
		rec = &fenceRecordV3{nonce: v.pub.current().Nonce, E: E, floor: floor, walSize: walSize, walOffset: walOffset, writer: v.w}
		if last := v.lastFence; last != nil && rec.writer != nil && last.writer == rec.writer &&
			last.nonce == rec.nonce && last.E == E && last.floor == floor && last.walSize == walSize && last.walOffset == walOffset &&
			rec.writer.writeCountV3() == last.writesAtFence {
			// The same range was fenced and fsynced in this open, and nothing
			// has written the WAL region since: the fence would change no byte
			// (a new volume's second recovery).
			s.fenceSkips.Add(1)
			return nil
		}
		if rec.writer != nil {
			rec.writesAtFence = rec.writer.writeCountV3()
		}
	}
	zero := alignedZeros(64 * 1024)
	direct := s.openFenceDirectV3() // nil: every fence write goes through the page cache
	if direct != nil {
		defer func() { _ = direct.Close() }()
	}
	for _, r := range ranges {
		for done := uint64(0); done < r.Len; {
			n := min(r.Len-done, fenceSliceBytes)
			off := int64(walOffset + r.Off + done)
			err := s.syncFile(func() error {
				return s.writeFenceSliceV3(direct, zero, off, int64(n))
			}, func() error {
				if h := s.testFenceSliceWritten; h != nil {
					h(off, int64(n))
				}
				if h := s.testBeforeFenceFsync; h != nil {
					if err := h(); err != nil {
						return err
					}
				}
				if err := fenceDataSync(s.fd); err != nil {
					return err
				}
				if h := s.testAfterFenceFsync; h != nil {
					h()
				}
				return nil
			})
			if err != nil {
				return err
			}
			// A slice counts only after its data sync.
			s.fenceZeroBytes.Add(n)
			if v != nil && v.fenceSliceHook != nil {
				v.fenceSliceHook(n)
			}
			done += n
		}
	}
	if rec != nil {
		v.lastFence = rec
	}
	return nil
}

// openFenceDirectV3 opens the store's file again for O_DIRECT fence writes,
// or returns nil (the page-cache path). The descriptor is used only when it
// is the very file the store holds open (same device and inode as s.fd): a
// path that was replaced or that resolves elsewhere is never written.
func (s *WALStore) openFenceDirectV3() *os.File {
	if s.path == "" || s.fd == nil {
		return nil
	}
	f, err := openFenceDirect(s.path)
	if err != nil {
		return nil
	}
	owned, err1 := s.fd.Stat()
	opened, err2 := f.Stat()
	if err1 != nil || err2 != nil || !os.SameFile(owned, opened) {
		_ = f.Close()
		return nil
	}
	return f
}

// writeFenceSliceV3 writes zeros over [off, off+n): the fenceDirectAlign-
// aligned middle through direct (O_DIRECT) when it is open, the unaligned
// edges, or all of it without direct, through the page cache. A direct
// write the filesystem refuses (EINVAL) is redone through the page cache.
// Any other write error latches the store.
func (s *WALStore) writeFenceSliceV3(direct *os.File, zero []byte, off, n int64) error {
	end := off + n
	lo, hi := end, end // [lo, hi) goes direct; empty without direct
	if direct != nil {
		a := int64(fenceDirectAlign)
		if l, h := (off+a-1)/a*a, end/a*a; l < h {
			lo, hi = l, h
		}
	}
	first := true
	write := func(f *os.File, from, to int64) error {
		for p := from; p < to; {
			k := min(to-p, int64(len(zero)))
			var err error
			if h := s.testBeforeFenceWrite; h != nil && first {
				err = h() // an injected write error takes the real one's path
			}
			first = false
			if err == nil {
				_, err = f.WriteAt(zero[:k], p)
			}
			if err != nil && f != s.fd && errors.Is(err, syscall.EINVAL) {
				_, err = s.fd.WriteAt(zero[:k], p) // O_DIRECT refused here
			} else if err == nil && f != s.fd {
				s.fenceDirectBytes.Add(uint64(k))
			}
			if err != nil {
				err = fmt.Errorf("storage: v3 drop fence: %w", err)
				s.latchV3(err)
				return err
			}
			p += k
		}
		return nil
	}
	if err := write(s.fd, off, lo); err != nil {
		return err
	}
	if err := write(direct, lo, hi); err != nil {
		return err
	}
	return write(s.fd, hi, end)
}

// appendWriteV3 is the v3 body of Write's append, under s.mu. DurableLSN is
// the acknowledged W at append time; a pwrite failure latches the store.
// budget (nil = none) is the guest command's budget: checked after a
// checkpoint rollover (whose metadata I/O completes) and before any new
// payload WAL I/O, so an expired command never starts one.
func (s *WALStore) appendWriteV3(lba uint32, data []byte, lsn uint64, budget func() error) (uint64, error) {
	e := walEntryV3{LSN: lsn, Type: walEntryWrite, LBA: uint64(lba), Length: uint32(len(data)), Data: data}
	if s.v3.w == nil {
		return 0, errWALBindingV3 // a half-published reset before its Recover
	}
	// A strictly newer append stays in the retained WAL suffix. It cannot
	// invalidate coverage of an older checkpoint prefix. BASE writes, capture
	// UNKNOWN clearing and lifecycle mutations still invalidate at their seams.
	if p := s.v3.mapProof; p != nil && p.mutation.Load() >= counterMaxV3 {
		return 0, ErrCounterExhausted
	}
	if err := s.rolloverCheckpointV3Locked(); err != nil {
		return 0, err
	}
	if err := s.v3BudgetAfterRollover(budget); err != nil {
		return 0, err
	}
	phys, err := s.v3.w.append(e, s.v3.wack.Load(), budget)
	if err != nil {
		if errors.Is(err, errWALPwrite) {
			s.latchV3(err)
		}
		return 0, err
	}
	s.recordMapWriteV3(uint64(lba), lsn)
	s.v3.appended.Store(lsn)
	return phys, nil
}

// writeBatchV3Locked is WriteBatch on a v3 store, under WALStore.mu: one
// multi-block record (type 0x04) of len(blocks) consecutive LBAs with the
// LSNs firstLSN.. firstLSN+n-1, so a crash keeps the whole batch or none of
// it (one CRC32C); the writer consumes the whole LSN range (DESIGN 6.7,
// r16). A single block is an ordinary write record. Each block's dirty
// entry names its data offset inside the record.
func (s *WALStore) writeBatchV3Locked(startLBA uint32, blocks [][]byte, firstLSN uint64, budget func() error) ([]uint64, error) {
	start := time.Now()
	if len(blocks) == 1 {
		phys, err := s.appendWriteV3(startLBA, blocks[0], firstLSN, budget)
		s.instr.appendLatency.Observe(time.Since(start))
		s.walMutation.Add(1)
		if err != nil {
			return nil, fmt.Errorf("storage: WAL append: %w", err)
		}
		dirtyStart := time.Now()
		s.dm.put(uint64(startLBA), phys, firstLSN, uint32(len(blocks[0])))
		s.instr.recordDirtyMapUpdate(1, time.Since(dirtyStart))
		s.noteChunkMutation(uint64(startLBA), firstLSN)
		s.advanceAfterAppendV3(firstLSN, firstLSN)
		return []uint64{firstLSN}, nil
	}
	if s.v3.w == nil {
		return nil, errWALBindingV3 // a half-published reset before its Recover
	}
	bs := int(s.sb.BlockSize)
	payload := make([]byte, 0, len(blocks)*bs)
	copyStart := time.Now()
	for _, b := range blocks {
		payload = append(payload, b...)
	}
	s.instr.recordWALCopy(len(payload), time.Since(copyStart))
	n := uint64(len(blocks))
	lastLSN := firstLSN + n - 1
	if p := s.v3.mapProof; p != nil && p.mutation.Load() >= counterMaxV3 {
		return nil, ErrCounterExhausted
	}
	e := walEntryV3{LSN: firstLSN, BatchCount: n, Type: walEntryWriteBatch, LBA: uint64(startLBA), Length: uint32(len(payload)), Data: payload}
	if err := s.rolloverCheckpointV3Locked(); err != nil {
		return nil, err
	}
	if err := s.v3BudgetAfterRollover(budget); err != nil {
		return nil, err
	}
	phys, err := s.v3.w.append(e, s.v3.wack.Load(), budget)
	s.instr.appendLatency.Observe(time.Since(start))
	s.walMutation.Add(1)
	if err != nil {
		if errors.Is(err, errWALPwrite) {
			s.latchV3(err)
		}
		return nil, fmt.Errorf("storage: WAL batch append: %w", err)
	}
	lsns := make([]uint64, n)
	dirtyStart := time.Now()
	for i := uint64(0); i < n; i++ {
		lba := uint64(startLBA) + i
		lsns[i] = firstLSN + i
		s.recordMapWriteV3(lba, lsns[i])
		s.dm.putAt(lba, phys, uint32(i)*uint32(bs), lsns[i], uint32(bs))
		s.noteChunkMutation(lba, lsns[i])
	}
	s.instr.recordDirtyMapUpdate(len(blocks), time.Since(dirtyStart))
	s.v3.appended.Store(lastLSN)
	s.advanceAfterAppendV3(firstLSN, lastLSN)
	return lsns, nil
}

// advanceAfterAppendV3 moves the volatile frontier past an appended range.
// Caller holds WALStore.mu.
func (s *WALStore) advanceAfterAppendV3(first, last uint64) {
	s.nextLSN = last + 1
	if last > s.walHead {
		s.walHead = last
	}
	if s.walTail == 0 {
		s.walTail = first
	}
}

// replayRecordV3 republishes one trusted write or batch record in the dirty
// map (last writer wins per LBA). It reports false for other types.
func (s *WALStore) replayRecordV3(r walScannedRecordV3, walSize uint64, blockSize uint32) bool {
	e := r.Entry
	count := uint64(1)
	switch e.Type {
	case walEntryWrite:
	case walEntryWriteBatch:
		count = e.BatchCount
	default:
		return false
	}
	size := uint64(walEntryHeaderSizeV3 + len(e.Data))
	phys := (r.End - size) % walSize
	for i := uint64(0); i < count; i++ {
		s.dm.putAtIfNewer(e.LBA+i, phys, uint32(i)*blockSize, e.LSN+i, blockSize)
	}
	return true
}

// syncWALBatchV3 is the committer leader's batch for a v3 store (DESIGN 6.2,
// 6.3). The cut H is every record pwritten before the leader starts.
func (s *WALStore) syncWALBatchV3() error {
	return s.syncWALBatchV3Internal(false)
}

// Called only by the flusher, without capture/lifecycle/store locks. Pressure
// cannot depend on a guest Flush: persist locally before checkpointing, using
// the same physical sync and final fault gate as an ordinary sync batch.
func (s *WALStore) syncWALPressureV3() error {
	return s.syncWALBatchV3Internal(true)
}

func (s *WALStore) syncWALBatchV3Internal(pressureOnly bool) error {
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	v := s.v3
	// An idle flusher must not queue behind an unrelated Sync leader before
	// preparing its map. This is only a scheduling hint: pressure eligibility
	// and the mutation/frontier cut are still rechecked together under syncMu.
	// A concurrent append missed here is picked up by the next notified cycle.
	if pressureOnly && s.walUsedFraction() < 0.70 {
		return nil
	}
	// The leader role: SetWMode holds it while it changes the mode, so no
	// batch acknowledges under a stale mode selection (the mode is read
	// only after the role is taken).
	if h := v.testLeaderWaiting; h != nil && !pressureOnly {
		h()
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	if pressureOnly {
		// Recheck under the same leader interval as the mutation/frontier cut.
		// Installing uses receiver-owned SyncInstallLog, never this normal path.
		s.mu.RLock()
		closed := s.closed
		s.mu.RUnlock()
		if closed || v.pub.current().BaseState == BaseInstalling || s.walUsedFraction() < 0.70 || v.appended.Load() <= v.wack.Load() {
			return nil
		}
	}
	cut := s.walMutation.Load()
	if !s.bypassSyncDedup.Load() && s.chunk.Load() == nil && cut <= s.durableMutation.Load() {
		return nil
	}
	H, prev := v.appended.Load(), v.wack.Load()
	// One sample per covering WAL batch, as on v2. In mode C the slot
	// publication is the physical sync; mode A also settles its W slot.
	syncStart := time.Now()
	defer func() { s.fileSyncLatency.Observe(time.Since(syncStart)) }()
	switch v.pub.current().WMode {
	case WModeStrict:
		// A: fsync the WAL, then publish W = H with its own fsync.
		if err := s.syncFile(nil, func() error { return s.syncWALFile() }); err != nil {
			return err
		}
		if _, err := v.pub.publish(nil, nil, func(n *descriptorV3) error { n.W = H; return nil }); err != nil {
			return err
		}
	default:
		// C: the fallback slot carries the PREVIOUS batch's acknowledged
		// W, and the publication's one fsync covers this batch's records
		// and the slot. The slot never names an LSN beyond a completed fsync.
		s.walSyncCalls.Add(1)
		if _, err := v.pub.publish(nil, nil, func(n *descriptorV3) error { n.W = prev; return nil }); err != nil {
			return err
		}
	}
	if h := v.testBatchBeforeAck; h != nil {
		h()
	}
	// The acknowledgement boundary: a queued append may
	// have failed and latched the store fault while this batch's slot I/O
	// was in flight. Recheck under the store lock, which that append holds
	// until it has latched, before acknowledging anything.
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.stickyIOFault(); err != nil {
		return err
	}
	if H > prev {
		v.wack.Store(H)
	}
	s.durableMutation.Store(cut)
	return nil
}

// refreshW is the mode-C idle refresh (DESIGN 6.2): publish W = the
// acknowledged W when the slot lags it.
func (s *WALStore) refreshW() error {
	v := s.v3
	if v == nil {
		return errV3NotYet
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	s.mu.Lock()
	rolloverErr := s.rolloverCheckpointV3Locked()
	s.mu.Unlock()
	if rolloverErr != nil {
		return rolloverErr
	}
	wack := v.wack.Load()
	if wack <= v.pub.current().W {
		return nil
	}
	if h := v.testRefreshCached; h != nil {
		h()
	}
	_, err := v.pub.publish(nil, nil, func(n *descriptorV3) error { n.W = wack; return nil })
	return err
}

// ErrLayoutFresh: a guest write to a local root still marked fresh (no
// acknowledged write and no durable base yet). The start clears fresh
// before it serves: after the base on a restore, right after the claim
// when there is nothing to restore.
var ErrLayoutFresh = errors.New("storage: the local root is still fresh; a guest write is refused until it is not")

// SetLayoutIdentity records this local root's layout identity: the claim
// id its marker carries and whether it is still fresh. It is one atomic
// descriptor publication, durable when it returns; a start calls it before
// any claim, and again with fresh = false once the root may hold an
// acknowledged write. The claim id never changes once set, and fresh
// never comes back.
func (s *WALStore) SetLayoutIdentity(claimID string, fresh bool) error {
	v := s.v3
	if v == nil {
		return errV3NotYet
	}
	if claimID == "" || len(claimID) > MaxLayoutClaimIDBytes || !utf8.ValidString(claimID) {
		return fmt.Errorf("storage: layout claim id %q: 1-%d bytes of UTF-8", claimID, MaxLayoutClaimIDBytes)
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	_, err := v.pub.publish(nil, nil, func(n *descriptorV3) error {
		if n.LayoutSet && n.LayoutClaimID != claimID {
			return fmt.Errorf("storage: the local root carries claim id %q; it never changes (to %q)", n.LayoutClaimID, claimID)
		}
		if n.LayoutSet && !n.LayoutFresh && fresh {
			return errors.New("storage: the local root is no longer fresh; it never becomes fresh again")
		}
		n.LayoutSet, n.LayoutFresh, n.LayoutClaimID = true, fresh, claimID
		return nil
	})
	if err == nil {
		v.layoutFresh.Store(fresh)
	}
	return err
}

// LayoutIdentity returns this local root's layout identity (ok false when
// none was ever recorded).
func (s *WALStore) LayoutIdentity() (claimID string, fresh bool, ok bool) {
	v := s.v3
	if v == nil {
		return "", false, false
	}
	d := v.pub.current()
	return d.LayoutClaimID, d.LayoutFresh, d.LayoutSet
}

// SetWMode changes the W mode (DESIGN 6.4). It runs a Sync first, so every
// write admitted before it is acknowledged under the old mode, then
// publishes the new mode with W = the actual acknowledged W while holding
// the v3 leader role. Every later batch uses the new mode.
func (s *WALStore) SetWMode(m WMode) error {
	v := s.v3
	if v == nil {
		return errV3NotYet
	}
	if _, err := s.Sync(); err != nil {
		return err
	}
	v.syncMu.Lock()
	defer v.syncMu.Unlock()
	if h := v.testSetWModeHoldingRole; h != nil {
		h()
	}
	wack := v.wack.Load()
	_, err := v.pub.publish(nil, nil, func(n *descriptorV3) error { n.WMode, n.W = m, wack; return nil })
	return err
}

// readDirtyV3 serves a v3 read from the dirty map, if the LBA has an entry
// (handled false: read the extent). A reader holds no lock across its WAL
// read, so the position it resolved may be reused before the pread: after a
// reset (cursor 0 again) or a same-open recovery that
// fenced and reused it. The read therefore validates the WHOLE record it
// read, payload included (CRC, footer, write type, LBA and LSN against the
// resolving entry), and re-resolves on a mismatch. LSN allocation runs on
// across a reset, so a matching LBA and LSN identify the resolved write;
// no nonce is checked. A same-open recovery can re-allocate a dropped LSN
// to the same LBA at the same position, so the "entry unchanged" damage
// verdict also requires the same recovery generation before and after the
// whole attempt. A recovery bumps it at its start and its end, so any
// overlap changes it (see recoverGen).
// A generation captured while a recovery runs can match only if the
// verdict also falls inside that recovery, which holds s.mu: no write can
// re-allocate the tuple, and the replay installs only validated records. A pread error is a
// substrate I/O failure, never WAL integrity: only a record that fails
// validation within one stable lifetime is damage. No lock is taken: the
// lock graph is unchanged.
func (s *WALStore) readDirtyV3(lba uint32) (data []byte, handled bool, err error) {
	return s.readDirtyV3Observed(lba, nil)
}

// Optional per-operation accounting; the validation/re-resolution contract is
// identical for guest readers and local COW owners.
func (s *WALStore) readDirtyV3Observed(lba uint32, recordAttempt func()) (data []byte, handled bool, err error) {
	return s.readDirtyV3Into(lba, nil, recordAttempt)
}

func (s *WALStore) readDirtyV3Into(lba uint32, dst []byte, recordAttempt func()) (data []byte, handled bool, err error) {
	const attempts = 8
	for i := 0; i < attempts; i++ {
		if h := s.v3.testReadAdmitted; h != nil {
			h()
		}
		gen := s.v3.recoverGen.Load()
		off, dataOff, lsn, _, ok := s.dm.get(uint64(lba))
		if !ok {
			return nil, false, nil
		}
		if h := s.v3.testReadResolved; h != nil {
			h()
		}
		if recordAttempt != nil {
			recordAttempt()
		}
		data, ioErr, verr := s.readRecordIntoV3(lba, off, dataOff, lsn, dst)
		if ioErr != nil {
			return nil, true, NewSubstrateIOFailure(ioErr, "v3 WAL read")
		}
		if verr == nil {
			return data, true, nil
		}
		if h := s.v3.testReadInvalid; h != nil {
			h()
		}
		off2, dataOff2, lsn2, _, ok2 := s.dm.get(uint64(lba))
		if ok2 && off2 == off && dataOff2 == dataOff && lsn2 == lsn && s.v3.recoverGen.Load() == gen {
			return nil, true, NewWALIntegrityFailure(verr, "v3 WAL read of a live dirty entry")
		}
	}
	return nil, true, fmt.Errorf("storage: v3 WAL read of LBA %d did not settle in %d attempts", lba, attempts)
}

// readRecordV3 reads and validates the whole v3 write record at walRelOff.
// ioErr is a failed or short pread: the WAL region lies inside the file, so
// io.EOF (a file shorter than its geometry) is substrate I/O too. verr is a
// record that was read but does not validate as the resolved write.
func (s *WALStore) readRecordV3(lba uint32, walRelOff uint64, dataOff uint32, lsn uint64) (data []byte, ioErr, verr error) {
	return s.readRecordIntoV3(lba, walRelOff, dataOff, lsn, nil)
}

func (s *WALStore) readRecordIntoV3(lba uint32, walRelOff uint64, dataOff uint32, lsn uint64, dst []byte) (data []byte, ioErr, verr error) {
	// Validate the entire record while retaining only one block of scratch.
	// A legal batch can be much larger than the capturing chunk and its budget.
	if walRelOff+walEntryHeaderSizeV3 > s.sb.WALSize {
		return nil, nil, errEntryTruncated
	}
	var prefix [walEntryPrefixSizeV3]byte
	base := int64(s.sb.WALOffset + walRelOff)
	if _, err := s.fd.ReadAt(prefix[:], base); err != nil {
		return nil, err, nil
	}
	e := entryPrefixV3(prefix[:])
	n, err := e.payloadSizeV3(s.sb.BlockSize, s.sb.VolumeSize/uint64(s.sb.BlockSize))
	if err != nil {
		return nil, nil, err
	}
	if walRelOff+walEntryHeaderSizeV3+n > s.sb.WALSize {
		return nil, nil, errEntryTruncated
	}
	count := uint64(1)
	if e.Type == walEntryWriteBatch {
		count = e.BatchCount
	} else if e.Type != walEntryWrite {
		return nil, nil, errInvalidEntry
	}
	idx := uint64(dataOff) / uint64(s.sb.BlockSize)
	if dataOff%s.sb.BlockSize != 0 || idx >= count || e.LBA+idx != uint64(lba) || e.LSN+idx != lsn {
		return nil, nil, fmt.Errorf("%w: v3 dirty record identity", errInvalidEntry)
	}
	scratch := make([]byte, s.sb.BlockSize)
	data = dst
	if data == nil {
		data = make([]byte, s.sb.BlockSize)
	}
	if len(data) != int(s.sb.BlockSize) {
		return nil, nil, errInvalidEntry
	}
	crc := crc32.Update(0, walEntryCRC32CV3, prefix[:])
	for off := uint64(0); off < n; off += uint64(len(scratch)) {
		part := scratch[:min(uint64(len(scratch)), n-off)]
		if _, err := s.fd.ReadAt(part, base+walEntryPrefixSizeV3+int64(off)); err != nil {
			return nil, err, nil
		}
		crc = crc32.Update(crc, walEntryCRC32CV3, part)
		if off == uint64(dataOff) {
			copy(data, part)
		}
	}
	var footer [8]byte
	if _, err := s.fd.ReadAt(footer[:], base+walEntryPrefixSizeV3+int64(n)); err != nil {
		return nil, err, nil
	}
	if binary.LittleEndian.Uint32(footer[4:]) != uint32(walEntryHeaderSizeV3+n) {
		return nil, nil, fmt.Errorf("%w: v3 EntrySize", errInvalidEntry)
	}
	if binary.LittleEndian.Uint32(footer[:4]) != crc {
		return nil, nil, errCRCMismatch
	}
	return data, nil, nil
}

// readWholeRecordV3 reads the prefix at walRelOff, sizes the record from
// its type and Length (a batch carries BatchCount blocks), reads and
// decodes the whole record (CRC32C, footer, geometry). An append never lets
// a record cross the ring end (padding fills the suffix), so one crossing
// it is invalid. A pread error is substrate I/O (ioErr), never integrity.
// recordGeometryV3 is what a whole-record read needs of the format.
type recordGeometryV3 struct {
	WALOffset, WALSize uint64
	BlockSize          uint32
	VolumeSize         uint64
}

func readWholeRecordV3(fd *os.File, sb recordGeometryV3, walRelOff uint64) (walEntryV3, uint64, error, error) {
	return readWholeRecordProfiledV3(fd, sb, walRelOff, nil)
}

func readWholeRecordProfiledV3(fd *os.File, sb recordGeometryV3, walRelOff uint64, profile *flusherInstrumentation) (e walEntryV3, size uint64, ioErr, verr error) {
	if walRelOff+walEntryHeaderSizeV3 > sb.WALSize {
		return e, 0, nil, fmt.Errorf("storage: v3 WAL record at %d crosses the ring end", walRelOff)
	}
	prefix := make([]byte, walEntryPrefixSizeV3)
	var start time.Time
	if profile != nil {
		start = time.Now()
	}
	n, readErr := fd.ReadAt(prefix, int64(sb.WALOffset+walRelOff))
	if profile != nil {
		profile.recordWALHeaderRead(n, time.Since(start), readErr)
	}
	if readErr != nil {
		return e, 0, fmt.Errorf("storage: v3 WAL read at %d: %w", walRelOff, readErr), nil
	}
	size = uint64(walEntryHeaderSizeV3)
	switch prefix[16] {
	case walEntryWrite, walEntryWriteBatch:
		size += uint64(binary.LittleEndian.Uint32(prefix[26:30]))
	default:
		return e, 0, nil, fmt.Errorf("storage: v3 WAL record at %d has type %#x, not a write", walRelOff, prefix[16])
	}
	if walRelOff+size > sb.WALSize {
		return e, 0, nil, fmt.Errorf("storage: v3 WAL record at %d crosses the ring end", walRelOff)
	}
	full := make([]byte, size)
	if profile != nil {
		start = time.Now()
	}
	n, readErr = fd.ReadAt(full, int64(sb.WALOffset+walRelOff))
	if profile != nil {
		profile.recordWALRecordRead(n, time.Since(start), readErr)
	}
	if readErr != nil {
		return e, 0, fmt.Errorf("storage: v3 WAL read at %d: %w", walRelOff, readErr), nil
	}
	if profile != nil {
		start = time.Now()
	}
	e, err := decodeWALEntryV3(full, sb.BlockSize, sb.VolumeSize/uint64(sb.BlockSize))
	if profile != nil {
		profile.recordWALRecordDecode(len(full), time.Since(start), err)
	}
	if err != nil {
		return e, 0, nil, err
	}
	return e, size, nil, nil
}

// blockOfRecordV3 returns the block of a validated write or batch record
// that the dirty entry (lba, dataOff, lsn) names: a single write is block 0
// at the record's LBA and LSN; a batch's block i is at LBA+i with LSN+i and
// data offset i * blockSize.
func blockOfRecordV3(e walEntryV3, lba uint64, dataOff uint32, lsn uint64, blockSize uint32) ([]byte, error) {
	if dataOff%blockSize != 0 {
		return nil, fmt.Errorf("data offset %d not block aligned", dataOff)
	}
	idx := uint64(dataOff / blockSize)
	count := uint64(1)
	switch e.Type {
	case walEntryWrite:
	case walEntryWriteBatch:
		count = e.BatchCount
	default:
		return nil, fmt.Errorf("record type %#x is not a write", e.Type)
	}
	if idx >= count || e.LBA+idx != lba || e.LSN+idx != lsn || uint64(len(e.Data)) != count*uint64(blockSize) {
		return nil, fmt.Errorf("record is LBA %d LSN %d count %d, want block %d at LBA %d LSN %d", e.LBA, e.LSN, count, idx, lba, lsn)
	}
	off := idx * uint64(blockSize)
	return e.Data[off : off+uint64(blockSize)], nil
}

// readDirtyRecordV3 is the flusher's record read for a v3 store: it decodes
// and validates the whole record before its data may reach the extent.
type flushRecordCacheV3 struct {
	recoveryGen  uint64
	offset, size uint64
	entry        walEntryV3
	valid        bool
}

func (f *flusher) readDirtyRecordV3(e snapshotEntry) ([]byte, uint64, error) {
	return f.readDirtyRecordV3Cached(e, nil)
}

func (f *flusher) readDirtyRecordV3Cached(e snapshotEntry, cache *flushRecordCacheV3) (data []byte, entrySize uint64, err error) {
	readFailed := false
	defer func() {
		if err == nil {
			f.instr.recordValidatedRecord()
		} else if !readFailed {
			f.instr.recordValidationFailure()
		}
	}()
	store := f.store
	d := store.v3.pub.current()
	if cache != nil && !store.v3.flushLifetimeValidV3(cache.recoveryGen) {
		return nil, 0, mapCoverageRefusal("recovery_lifetime_changed")
	}
	var entry walEntryV3
	var size uint64
	if cache != nil && cache.valid && cache.offset == e.WALOffset {
		entry, size = cache.entry, cache.size
	} else {
		var ioErr, verr error
		entry, size, ioErr, verr = readWholeRecordProfiledV3(store.fd, recordGeometryV3{store.sb.WALOffset, store.sb.WALSize, store.sb.BlockSize, store.sb.VolumeSize}, e.WALOffset, &f.instr)
		if ioErr != nil {
			readFailed = true
			return nil, 0, fmt.Errorf("flusher: read v3 WAL record at %d: %w", e.WALOffset, ioErr)
		}
		if verr != nil {
			return nil, 0, fmt.Errorf("flusher: invalid v3 WAL record LBA %d offset %d: %w", e.LBA, e.WALOffset, verr)
		}
		if cache != nil {
			cache.entry, cache.size, cache.offset, cache.valid = entry, size, e.WALOffset, true
		}
	}
	if entry.Nonce != d.Nonce || e.Length != store.sb.BlockSize {
		return nil, 0, fmt.Errorf("flusher: v3 WAL slot mismatch LBA %d offset %d", e.LBA, e.WALOffset)
	}
	data, err = blockOfRecordV3(entry, e.LBA, e.DataOffset, e.LSN, store.sb.BlockSize)
	if err != nil {
		return nil, 0, fmt.Errorf("flusher: v3 WAL slot mismatch LBA %d offset %d: %w", e.LBA, e.WALOffset, err)
	}
	return data, size, nil
}

// persistCheckpointV3 is the v3 checkpoint/tail publication. It goes
// through the row-3 publisher with the row-7 map candidate; without one,
// the checkpoint and tail do not move (no coverage is fabricated) and the
// flushed bytes stay retained in the WAL.
//
// A v3 checkpoint never exceeds W (DESIGN 2.2 item 5, 9.1 predicate 2:
// CheckpointLSN <= mapCoveredCheckpoint <= W). The flusher may have flushed
// dirty entries that no Sync has acknowledged yet, so the candidate is
// clamped to the acknowledged W; those records stay retained in the WAL
// until a Sync covers them. The map candidate is prepared first, outside
// every lock; the publication is a W publisher, so it runs under the v3
// leader role (syncMu), like Sync, refreshW and SetWMode, and cannot
// straddle a recovery. If a recovery lowered the acknowledged W below the
// prepared candidate meanwhile, this cycle publishes nothing.
// flushLifetimeValidV3 is checked under syncMu at publication and store.mu
// at retirement. Recover/reset advance the same start/end generation.
func (v *walStoreV3State) flushLifetimeValidV3(gen uint64) bool {
	return gen%2 == 0 && v.recoverGen.Load() == gen
}

func (s *WALStore) persistCheckpointV3(highestLSN, recoveryGen uint64) error {
	v := s.v3
	if v.ownedMap != nil {
		return s.persistOwnedMapCheckpointV3(highestLSN, recoveryGen)
	}
	if v.mapCandidate == nil {
		return nil
	}
	checkpoint := min(highestLSN, v.wack.Load())
	if hold := s.ckptHoldBelow.Load(); hold > 0 {
		checkpoint = min(checkpoint, hold-1)
	}
	if checkpoint <= v.pub.current().CheckpointLSN {
		return nil
	}
	mutateMap, err := v.mapCandidate(checkpoint)
	if err != nil {
		return err
	}
	endWait := s.ckpt.enter(ckptLeaderWait)
	v.syncMu.Lock()
	endWait(0)
	defer v.syncMu.Unlock()
	if !v.flushLifetimeValidV3(recoveryGen) {
		return mapCoverageRefusal("recovery_lifetime_changed")
	}
	if hold := s.ckptHoldBelow.Load(); hold > 0 && checkpoint >= hold {
		return nil // a hold installed after the candidate; retry next cycle under it
	}
	wack := v.wack.Load()
	if wack < checkpoint {
		return nil // a recovery lowered the frontier; retry next cycle
	}
	d, err := v.pub.publish(&s.mu, nil, func(n *descriptorV3) error {
		n.W = max(n.W, wack)
		n.CheckpointLSN = checkpoint
		return mutateMap(n)
	})
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.checkpointedV3Locked(d.CheckpointLSN)
	s.mu.Unlock()
	return nil
}

// checkpointedV3Locked is the one step after every checkpoint the flusher
// publishes or keeps (the owned map's, the map candidate's, and the cycle's
// own retirement): the store's checkpoint becomes cp and every dirty entry
// at or below it retires, not only the cycle's batch. A pass may have
// written an entry to the extent in an earlier cycle while the checkpoint
// was held below it; left dirty under a checkpoint that has since jumped
// past it, it would still point at a WAL record the released tail lets the
// writer reuse. The caller holds s.mu and has checked that cp belongs to the
// current recovery lifetime (under the leader role or s.mu).
func (s *WALStore) checkpointedV3Locked(cp uint64) {
	s.checkpointLSN = max(s.checkpointLSN, cp)
	end := s.ckpt.enter(ckptRetire)
	s.retireCheckpointDirtyV3Locked(cp)
	end(0)
}

// v3BudgetAfterRollover is the last budget check of a v3 write: after the
// rollover's metadata I/O (completed, owned) and before the payload append.
func (s *WALStore) v3BudgetAfterRollover(budget func() error) error {
	if h := s.v3.testAfterRollover; h != nil {
		h()
	}
	if budget == nil {
		return nil
	}
	return budget()
}
