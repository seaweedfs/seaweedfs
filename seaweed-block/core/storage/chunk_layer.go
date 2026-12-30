package storage

// Chunk layer: the implementation of the seam in chunk_seam.go.
//
// Lock order (never reversed):
//
//	installMu (BASE transitions only) -> capMu -> WALStore.captureMu -> WALStore.lifecycleMu -> WALStore.mu
//	extentMu[i] -> stMu
//	WALStore.mu -> presMu -> stMu (BeforeCheckpointAdvance runs under mu)
//
// stMu guards the layer's in-memory state and is never held across a
// WALStore call, a bitmap store call or a remote call.

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/logging"
)

// chunkHooks is what the WALStore holds for an attached layer.
type chunkHooks struct {
	beforeMutation    func(first, count uint64)
	beforeDestructive func() func()

	sink   chunkSink
	closer func() error
	// mutated runs after every dirty-map insert (a write, a batch write,
	// a replica apply) with the LBA: O(1), lock-free, on the write path.
	mutated func(lba, lsn uint64)
	// recovered runs when Recover republished the dirty map (any chunk
	// may have changed), before reads resume.
	recovered func()
	// Acquired only under installMu exclusive, before every lower store lock.
	baseTransitionV3 func() (release func(), err error)
}

const defaultReadMissTimeout = 30 * time.Second

// attachProgress batches an attach's completed local work for
// chunkLayerConfig.AttachProgress: a report once 256 entries completed.
type attachProgress struct {
	report  func(uint64)
	pending uint64
	last    time.Time        // the last report
	now     func() time.Time // nil: time.Now (a test's clock otherwise)
}

func (a *attachProgress) clock() time.Time {
	if a.now != nil {
		return a.now()
	}
	return time.Now()
}

// add counts n completed entries: reported at the first completion, every
// 256, and about once a second while entries keep completing slowly (as
// the recovery reporter does). Nothing is reported for work not completed.
func (a *attachProgress) add(n uint64) {
	if a.report == nil {
		return
	}
	a.pending += n
	if a.pending >= 256 || a.last.IsZero() || a.clock().Sub(a.last) >= time.Second {
		a.flush()
	}
}

func (a *attachProgress) flush() {
	if a.report != nil && a.pending > 0 {
		a.report(a.pending)
		a.pending, a.last = 0, a.clock()
	}
}

type chunkLayerImpl struct {
	// v11: this layer runs the v1.1 format (decided once at attach from its
	// config's FormatLevel and the store's marker; attachFormatV11).
	v11 bool
	// formatBehind: attached at level 0 to a store and HEAD already on v1.1
	// (a master fault; served as v1.1, reported on status and log).
	formatBehind   bool
	attachProgress attachProgress // attach only; loadPresence reports through it
	// capMu serializes pre-copy admission and its recent measurements.
	precopyFreeze  func(uint64, time.Time, chunkCutStats) bool
	precopyPrepare func(context.Context) (func(), error)
	precopySamples []precopySample
	precopyPause   func(time.Duration)

	s      *WALStore
	remote chunkRemote
	cfg    chunkLayerConfig

	// freshKnownZero: the mutation tokens RULE-FRESH-KNOWN-ZERO sampled at a
	// fresh attach; applied once by ApplyFreshKnownZero.
	freshKnownZero map[uint64]uint64

	blockSize   int
	chunkBlocks uint64
	numChunks   uint64
	nonce       string

	// Cut-trigger status (stMu): the last moment known at which nothing was
	// unsaved (the barrier of the last committed cut, or a later look that found
	// nothing to save: Unsaved), the local head at attach, and the last copy
	// window's saved chunks. openedAt: when this layer was made.
	unprotectedSince time.Time
	openedAt         time.Time
	headAtAttach     uint64
	lastWindowSaved  atomic.Int64

	ctx    context.Context // cancelled by Close
	cancel context.CancelFunc
	// settled: confirmed publications not yet reported to
	// cfg.OnPublishSettled, in publication order; settledDraining: a caller
	// is delivering them (both stMu).
	settled         []headTransition
	settledDraining bool
	wg              sync.WaitGroup // captures and fills in flight

	cowMu          sync.Mutex // window admission only; never held during reads or joins
	cow            *cutCOWWindow
	cowActive      atomic.Pointer[cutCOWWindow]
	cowTransitions int
	cowClosed      bool

	capMu captureMutex // serializes Capture, Evict, Begin/EndBaseInstall

	presMu sync.Mutex // serializes a whole presence save: snapshot, fsync, replace, version

	hydration        map[uint64]*chunkHydrationFlight // under stMu
	hydrationWake    chan struct{}
	hydrationStarted bool
	closeDone        chan struct{} // closed when Close has finished

	cutAttempt uint64            // stMu; process-local observational attempt identity
	currentCut *CurrentCutStatus // stMu; nil outside captureLocked
	stMu       sync.Mutex
	closed     bool
	head       chunkHead
	// refs is the ref table of head on the v1.1 format (nil on v1.0): headRef
	// reads it; setHeadLocked and setHeadChangedLocked keep it head's.
	refs    *refTable
	pending *chunkHead // a proposal whose CAS outcome is unresolved
	// pendingInvocation tags the call that made the unresolved proposal.
	// It is process-local and cannot make an inherited result this call's.
	pendingInvocation *cutInvocation
	fenced            bool
	detached          *chunkCutResult // set by a successful Detach
	// pendingDetach says the unresolved proposal in pending is a Detach;
	// pendingCut is its cut result, installed as the detach result if the
	// re-read shows it applied.
	pendingDetach bool
	// pendingAborted says the unresolved detach in pending was settled
	// by its caller (ForgetAbortedDetach): it is never proposed again.
	pendingAborted bool
	// pendingCaptured: the unresolved proposal's captured chunks (index,
	// captured version and hash, no bytes): the record's Commit for them
	// waits for the settlement that finds the proposal landed.
	pendingCaptured []capturedChunk
	// pendingChanges is the unresolved commit's change set when it was a
	// commit by change (nil: a full commit): the settlement re-proposes the
	// SAME changes at the same base, never a recomputed set. Owned: nothing
	// writes it after the commit that made it.
	pendingChanges map[uint64]*chunkRef
	// pendingMarked is that commit's equal-marked set (commitMarks): with
	// pendingChanges, what a settlement compares to decide it landed.
	pendingMarked map[uint64]*chunkRef
	pendingCut    chunkCutResult
	// pendingBase is the version the unresolved CAS expected. While HEAD is
	// still at it, that CAS may still land, so a read alone never settles it.
	pendingBase chunkHeadVersion
	// stats holds the cumulative cut counters (under stMu).
	stats chunkLayerStats
	// remoteLSN is the RemoteLSN of the HEAD this layer last installed or
	// loaded: the log position the last committed cut covers.
	remoteLSN uint64
	hdr       chunkBitmapHeader // last header written or loaded
	dirty     map[uint64]bool   // chunks dirtied since the cut in progress or the last HEAD
	inflight  map[uint64]bool   // chunks captured by a cut whose HEAD is not yet installed
	allDirty  bool              // a BASE block landed: every chunk is dirty
	// own names the chunks OwnBatch re-uploads under this layer's own keys in
	// the cut it runs (set and cleared under capMu, read under stMu).
	own map[uint64]bool
	// paused is set from a capture's barrier lock to its release, and
	// pauseOps counts per-candidate operations done meanwhile (pauseOp);
	// both are touched only by the capturing goroutine.
	paused   bool
	pauseOps int64

	// touched holds the chunks whose candidacy may have changed since a
	// capture last took them: a map entry change (OnMapEntryChange), a HEAD
	// ref change of a clean fill, and, once per layer, every entry UNKNOWN
	// or above remoteLSN (seedTouched). The candidate step judges only these
	// members against the same predicate the map scan used, so it never
	// walks the map; the barrier takes the set whole. unkMu is a leaf lock.
	// The set is a chunk bitmap with a per-word summary (candidateSet: 1 bit
	// a chunk, 32 KiB at 1 TiB), and touchedSpare is its cleared twin, so
	// the barrier's take is a pointer swap.
	unkMu        sync.Mutex
	touched      *candidateSet
	touchedSpare *candidateSet
	touchedSeed  sync.Once // the once-per-layer seed (seedTouched)
	// touchFilled asks the next set user to touch every clean fill: a
	// recovery moved every chunk's version (noteAllMutated), ending their
	// knownEqual proofs, at a point that may hold the layer's locks. It holds
	// the pending request's generation (0: none, from touchFilledSeq): a
	// reader clears it only after its touches are in the set, and only if no
	// newer request replaced it, so a cut always sees the request or the
	// touches.
	touchFilled    atomic.Uint64
	touchFilledSeq atomic.Uint64
	// testResolveFilled, when set, runs in resolveTouchFilled after the fills
	// are listed and before they are touched. Tests only.
	testResolveFilled func()
	// testBetweenTakes, when set, runs in the barrier between taking the
	// fill request and taking the touched set. Tests only.
	testBetweenTakes func()

	cutLSN uint64 // H of the latest cut taken (in flight or installed)
	// chunkMut counts the mutations of each chunk: every dirty-map insert
	// (any LSN, a replica apply's lower LSN included) and every BASE
	// block. Flushing moves bytes without changing them and never counts.
	// A chunk staged at count n is unchanged while its count is n.
	chunkMut []atomic.Uint64
	keySeq   uint64

	// Test-only scheduling hooks; nil in production.
	testHydrationWait            func(uint64) // after promise registration, outside locks
	testHydrateAllPause          func()       // HydrateAll yielded to a guest waiter, outside locks
	testCOWWait                  func()
	testCOWSaverWait             func()
	testCOWRead                  func(idx uint64, saved bool)
	testCOWSave                  func() error
	testPresenceSnapshotHook     func()                 // after a presence snapshot, before it is written
	testBaseTransitionBeforeLock func()                 // test handshake before capMu drain
	testBeforeTailScanHook       func()                 // diagnostic tail scan cost witness
	testFrozenNow                func() time.Time       // controlled guest elapsed at admission
	testAfterAdmitHook           func()                 // right after a capture is admitted
	testAfterStageHook           func(round int)        // after each pre-copy staging round
	testAfterStageReadHook       func(idx uint64)       // after a staging read, before its result is kept
	testAfterBarrierSyncHook     func(h uint64)         // under the capture barrier, right after Sync fixed H
	testBeforeBarrierLockHook    func()                 // right before the capture barrier's Lock request
	testBarrierUnlockHook        func()                 // in the release span, right before the barrier's Unlock (a stand-in for its wake work)
	testBeforeRecordMarksHook    func()                 // after a cut's compare, before it records its marks
	testAfterCompareHook         func(idx uint64)       // after a captured chunk is compared (and marked if equal)
	syncDirFn                    func(dir string) error // directory fsync after a rename; syncDir in production

	// Absence: chunks whose local bytes are not authoritative (fresh host,
	// evicted), and blocks written locally inside such chunks since.
	absent      map[uint64]bool
	absentGen   map[uint64]uint64 // bumped on every eviction; binds a fill to its generation
	localBlocks map[uint64]bool
	// filledClean: chunks whose local bytes are known to equal a HEAD ref
	// at a chunk version: written entirely by a fill from HEAD (no local
	// block, no mutation during the fill), or compared equal to HEAD by a
	// cut that then did not publish. While the version and HEAD's ref are
	// both unchanged the local bytes are that HEAD's, so an UNKNOWN map
	// entry alone does not make the chunk a cut candidate, and a rerun of a
	// cut that ran out of time does not compare it again. Memory only:
	// after a restart the next cut compares them once.
	filledClean  map[uint64]filledMark
	presenceVer  uint64
	savedPresVer uint64
	dirtyVer     uint64

	// shadow is the chunk record driven beside the maps above (set at
	// attach, before the hooks publish; nil only in a layer built by hand).
	shadow *chunkRecordShadow
	// pass is the upgrade compare pass when the store needs one (nil: none);
	// passStatus is the state reported without one; passErr latches a pass
	// that stopped on an error; passHurry hurries it once a request waits.
	// pass, passStatus and passErr are guarded by stMu.
	pass       *upgradePass
	passStatus UpgradePassStatus
	passErr    error
	passHurry  sync.Once
	// passSuperseded counts chunks written during their own compare.
	passSuperseded atomic.Uint64
	// testShadowCheck receives each barrier's misses and extra record
	// candidates; set, it also makes the barrier collect the extras.
	testShadowCheck func(miss, extra []uint64)
	// closeErr is the result of the first Close's final record writes,
	// returned to every caller (under stMu).
	closeErr error
	// markMu serializes a batch of fill marks with an evict's page and clear:
	// a mark taken before an evict must not land after its clear.
	markMu sync.Mutex
}

func attachChunkLayerImpl(s *WALStore, remote chunkRemote, cfg chunkLayerConfig) (chunkLayer, error) {
	if s.v3 == nil || s.v3.mapProof == nil {
		return nil, fmt.Errorf("%w: chunk layer requires the native owned map", ErrMapInvalid)
	}
	if remote == nil || cfg.ChunkBlocks == 0 {
		return nil, errors.New("storage: chunk layer needs a remote and ChunkBlocks > 0")
	}
	var localBase bool
	s.captureMu.Lock()
	defer s.captureMu.Unlock()
	if s.attachClosed {
		return nil, errChunkLayerClosed
	}
	{

		// Serialize hook publication with begin/complete. Their outer hook
		// snapshot is rechecked after taking this same barrier.
		d := s.v3.pub.current()
		if d.BaseState == BaseInstalling {
			return nil, ErrBaseIncomplete
		}
		localBase = d.BaseState == BaseInstalled
		if localBase {
			cfg.FreshFromHead = false
		}
	}

	if s.v3.ownedMap != nil && uint64(cfg.ChunkBlocks) != s.v3.ownedMap.chunkBlocks {
		return nil, fmt.Errorf("%w: chunk layer geometry differs from owned map", ErrMapInvalid)
	}
	if cfg.UploadConcurrency < 0 || cfg.UploadConcurrency > 64 {
		return nil, errors.New("storage: upload concurrency must be between 1 and 64 (0 defaults to 8)")
	}
	if cfg.UploadConcurrency == 0 {
		cfg.UploadConcurrency = 8
	}
	if cfg.HydrationWorkers < 0 || cfg.HydrationWorkers > 64 || cfg.HydrationQueueDepth < 0 || cfg.HydrationQueueDepth > 65536 {
		return nil, errors.New("storage: hydration workers must be 1..64 and queue depth 1..65536 (0 uses defaults)")
	}
	if cfg.HydrationWorkers == 0 {
		cfg.HydrationWorkers = defaultHydrationWorkers
	}
	if cfg.HydrationQueueDepth == 0 {
		cfg.HydrationQueueDepth = defaultHydrationQueueDepth
	}
	if cfg.ReadMissTimeout <= 0 {
		cfg.ReadMissTimeout = defaultReadMissTimeout
	}
	chunkBytes := uint64(s.BlockSize()) * uint64(cfg.ChunkBlocks)
	if chunkBytes > math.MaxInt64/6 || cfg.PayloadMemoryBudget < 0 {
		return nil, errors.New("storage: invalid payload memory budget or chunk geometry")
	}
	minimumPayload := 6 * int64(chunkBytes) // one uploader and one saver
	if cfg.PayloadMemoryBudget == 0 {
		cfg.PayloadMemoryBudget = max(DefaultCutPayloadMemoryBudget, minimumPayload)
	} else if cfg.PayloadMemoryBudget < minimumPayload {
		return nil, fmt.Errorf("storage: payload memory budget must hold at least six chunks (%d bytes)", minimumPayload)
	}
	if cfg.COWSpillLimit < 0 {
		return nil, errors.New("storage: COW spill limit must not be negative (0 defaults to 1 GiB)")
	}
	if cfg.COWSpillLimit == 0 {
		cfg.COWSpillLimit = defaultCOWSpillLimit
	}
	nb := uint64(s.NumBlocks())
	l := &chunkLayerImpl{
		openedAt:    time.Now(),
		s:           s,
		remote:      remote,
		cfg:         cfg,
		blockSize:   s.BlockSize(),
		chunkBlocks: uint64(cfg.ChunkBlocks),
		numChunks:   (nb + uint64(cfg.ChunkBlocks) - 1) / uint64(cfg.ChunkBlocks),
		dirty:       map[uint64]bool{},
		inflight:    map[uint64]bool{},
		absent:      map[uint64]bool{},
		absentGen:   map[uint64]uint64{},
		localBlocks: map[uint64]bool{},
		filledClean: map[uint64]filledMark{},
		closeDone:   make(chan struct{}),
		syncDirFn:   syncDir,
	}
	l.chunkMut = make([]atomic.Uint64, l.numChunks)
	storeMarked, _ := s.ChunkStateMarker()
	l.v11 = attachLevelV11(cfg.FormatLevel)
	levelZero := !l.v11 // HEAD decides the format (levelZeroFormat)
	formatter, _ := remote.(ChunkHeadFormatter)
	l.attachProgress = attachProgress{report: cfg.AttachProgress}
	defer l.attachProgress.flush() // work completed by a failed attempt still counts
	var nb8 [8]byte
	if _, err := rand.Read(nb8[:]); err != nil {
		return nil, err
	}
	l.nonce = hex.EncodeToString(nb8[:])
	l.ctx, l.cancel = context.WithCancel(context.Background())

	head, err := l.readAttachHead(remote)
	if err != nil {
		l.cancel()
		return nil, fmt.Errorf("storage: chunk layer attach: read HEAD: %w", err)
	}
	if levelZero {
		v11, behind, ferr := levelZeroFormat(formatter != nil && formatter.HeadV11(), storeMarked)
		if ferr != nil {
			l.cancel()
			return nil, ferr
		}
		if v11 {
			// HEAD was read whole (the v1.0 read): it moves to the ref table.
			l.v11, l.formatBehind = true, behind
			l.setHeadLocked(head)
			head = l.head
			if !cfg.NamedVolume {
				log.Printf("level=WARN storage: chunk layer attach: format_level_behind_volume: assigned format level 0, HEAD is on v1.1; served as v1.1")
			}
		}
	}
	// Once the format is known, before anything local is written: a v1.1
	// attach over a remote that does not take the HEAD format (none, or a
	// wrapper over one) is refused with nothing written.
	accepted := formatter != nil && formatter.SetHeadFormat(l.v11, attachLevel(cfg.FormatLevel))
	if l.v11 && !accepted {
		l.cancel()
		return nil, ErrHeadFormatUnsupported
	}
	l.remoteLSN = head.RemoteLSN
	// Written-bytes status counts from here: a fresh copy's head is raised
	// to RemoteLSN by its seed, which is not a write.
	l.headAtAttach = max(s.NextLSN()-1, head.RemoteLSN)
	// A HEAD that already belongs to a newer epoch or a competing holder is
	// never used as this holder's publication guard.
	l.fenced = l.supersededBy(head)

	// Dirt is derived from the owned LSN map against the actual remote HEAD;
	// no local HEAD-period bitmap header is loaded or created for impl3.
	l.hdr = chunkBitmapHeader{BaseLSN: head.RemoteLSN, HeadGen: head.Gen, Epoch: head.Epoch}

	if localBase {
		// The completed BASE image is local authority, including ZERO blocks.
		// Never revive old HEAD absence after a crash before its first cut.
		l.hdr.Base = chunkBaseInstalledAwaitingCut
		l.allDirty = true
		l.presenceVer++
	} else if cfg.FreshFromHead {
		// An existing HEAD defines the fresh host's lazy image. With no HEAD,
		// local writes may already have checkpointed out of the WAL dirty map:
		// preserve ALL chunks as candidates for the first hash-comparing cut.
		// Persist that obligation before publishing hooks/readiness.
		l.hdr = chunkBitmapHeader{BaseLSN: head.RemoteLSN, HeadGen: head.Gen, Epoch: cfg.Epoch}
		l.dirty = map[uint64]bool{}

		l.eachHeadChunkLocked(func(idx uint64) {
			l.absent[idx] = true
			l.absentGen[idx]++
			l.attachProgress.add(1)
		})
		l.presenceVer++
		if cfg.CreatedThisStart {
			l.freshKnownZero = l.freshKnownZeroCandidates()
		}
	} else if storeMarked {
		// The v1.1 record and the store's bits hold presence: a leftover
		// .chunkpresence is never read (the open removes it).
	} else if err := l.loadPresence(); err != nil {
		l.cancel()
		return nil, err
	}
	upgradedNow := false
	if l.v11 {
		upgradedNow = !storeMarked
		l.shadow, err = l.openChunkRecordV11()
		_ = s.noteLocalSync(err)
	} else {
		l.shadow, err = newChunkRecordShadow(l)
	}
	if err != nil {
		l.cancel()
		return nil, err
	}
	if err := l.prepareUpgradePass(upgradedNow); err != nil {
		l.cancel()
		return nil, fmt.Errorf("storage: chunk layer attach: upgrade compare pass: %w", err)
	}
	hooks := &chunkHooks{sink: l, closer: l.Close, mutated: l.noteMutation, recovered: l.noteAllMutated}

	hooks.baseTransitionV3 = l.holdBaseTransitionV3
	hooks.beforeMutation = l.beforeCOWMutation
	hooks.beforeDestructive = l.holdCOWDestructive

	// The live touched set exists before the hooks are published: the first
	// map entry change (under WALStore.mu) only sets a bit, never allocates a
	// volume-sized bitmap.
	l.unkMu.Lock()
	l.touchedLocked(false)
	l.unkMu.Unlock()
	if !s.chunk.CompareAndSwap(nil, hooks) {
		l.cancel()
		return nil, errors.New("storage: a chunk layer is already attached")
	}
	if err := l.persistPresenceEach(l.attachProgress.add); err != nil {
		s.chunk.CompareAndSwap(hooks, nil)
		l.cancel()
		return nil, err
	}
	if sh := l.shadow; sh != nil && sh.v11 {
		if h := dueLoopStartTestHook; h != nil {
			h()
		}
		l.wg.Add(1)
		go l.writeDueLoop(l.ctx, sh)
	}
	l.runUpgradePass()
	// Every later drain reaches OnExtentWrite: release a held drain.
	s.drainHeld.Store(false)
	if s.flusher != nil {
		s.flusher.Notify()
	}

	return l, nil
}

func copyHead(h chunkHead) chunkHead { return copyHeadEach(h, nil) }

// copyHeadEach is copyHead reporting each copied segment and chunk entry to
// each (nil: none).
func copyHeadEach(h chunkHead, each func(uint64)) chunkHead {
	out := h
	if h.DetachedBy != nil {
		d := *h.DetachedBy
		out.DetachedBy = &d
	}
	if h.Segments != nil {
		out.Segments = make(map[uint64]ChunkSegment, len(h.Segments))
		for k, v := range h.Segments {
			out.Segments[k] = v
			if each != nil {
				each(1)
			}
		}
	}
	out.Chunks = make(map[uint64]chunkRef, len(h.Chunks))
	for k, v := range h.Chunks {
		out.Chunks[k] = v
		if each != nil {
			each(1)
		}
	}
	return out
}

func (l *chunkLayerImpl) chunkOf(lba uint64) uint64 { return lba / l.chunkBlocks }

// headRef is the reference HEAD names at chunk idx, and whether it names one:
// every single-chunk reader of HEAD goes through it (and headChunk), so the
// flat map behind it can be replaced (V4-B PR 4). Caller holds stMu.
func (l *chunkLayerImpl) headRef(idx uint64) (chunkRef, bool) {
	if l.refs != nil {
		return l.refs.Get(idx)
	}
	r, ok := l.head.Chunks[idx]
	return r, ok
}

// setHeadLocked installs h as the layer's HEAD. On the v1.1 format HEAD's
// chunks live in the ref table only: it is refilled from h whole (a HEAD
// read whole: settlement, adoption, a fence) and the layer keeps h's
// identity, no flat map (V4-B PR 4). Caller holds stMu or owns the layer.
func (l *chunkLayerImpl) setHeadLocked(h chunkHead) {
	if !l.v11 {
		l.head, l.refs = h, nil
		l.touchRefChangedLocked()
		return
	}
	if l.refs == nil || uint64(len(l.refs.prefix)) != l.numChunks {
		l.refs = newRefTable(l.numChunks)
	}
	l.refs.fillAll(h.Chunks)
	h.Chunks = nil
	l.head = h
	l.touchRefChangedLocked()
}

// touchRefChangedLocked adds to the touched set every clean fill whose HEAD
// ref no longer matches its mark (a whole HEAD install): its knownEqual
// proof is gone, so the next candidate step must judge it. Caller holds stMu.
func (l *chunkLayerImpl) touchRefChangedLocked() {
	var gone []uint64
	for idx, m := range l.filledClean {
		if l.headChunk(idx) != m.ref {
			gone = append(gone, idx)
		}
	}
	l.touch(gone...)
}

// resolveTouchFilled touches every clean fill if a recovery asked for it.
// The caller holds neither stMu nor WALStore.mu. byCapture is true only on
// the capturing goroutine: the pause accounting (paused, pauseOps) is its
// own, so a reader's work (status, pre-copy, the shadow) is never charged to
// a cut nor touches those fields.
func (l *chunkLayerImpl) resolveTouchFilled(byCapture bool) {
	g := l.touchFilled.Load()
	if g == 0 {
		return
	}
	l.stMu.Lock()
	filled := make([]uint64, 0, len(l.filledClean))
	for idx := range l.filledClean {
		filled = append(filled, idx)
	}
	l.stMu.Unlock()
	if h := l.testResolveFilled; h != nil {
		h()
	}
	if byCapture {
		l.pauseOp(len(filled))
	}
	l.touch(filled...)
	// Clear the request only now that its touches are in the set, and only
	// if no newer one replaced it: a cut that took the set before these
	// touches still finds the request (and covers every chunk).
	l.touchFilled.CompareAndSwap(g, 0)
}

// requestTouchFilled records a pending clean-fill touch request under a new
// generation (a recovery, or a capture that gives its taken request back).
func (l *chunkLayerImpl) requestTouchFilled() {
	l.touchFilled.Store(l.touchFilledSeq.Add(1))
}

// newTouchedSet allocates a touched set (its words and summary: size
// dependent, counted as pause work when the capturing goroutine allocates it
// while the guest is paused).
func (l *chunkLayerImpl) newTouchedSet(byCapture bool) *candidateSet {
	if byCapture {
		l.pauseOp(int(l.numChunks/64) + 1)
	}
	return newCandidateSet(l.numChunks)
}

// candidateOracle, when set (by this package's tests), receives every chunk
// the full predicate scan finds that a barrier's touched-set candidate step
// missed. Production leaves it nil: the scan is O(chunks).
var candidateOracle func(string)

// candidateOracleScan is the oracle's half at the barrier (tests only, nil
// in production, never counted as pause work): the full scan of the old
// candidate step, the chunks it would make candidates now.
func (l *chunkLayerImpl) candidateOracleScan() map[uint64]bool {
	if candidateOracle == nil {
		return nil
	}
	l.stMu.Lock()
	base := l.remoteLSN
	l.stMu.Unlock()
	want := map[uint64]bool{}
	l.s.mu.RLock()
	defer l.s.mu.RUnlock()
	l.stMu.Lock()
	defer l.stMu.Unlock()
	pendingFilled := l.touchFilled.Load() != 0
	for idx := 0; idx < l.s.v3.mapEntries.len(); idx++ {
		i := uint64(idx)
		if l.absent[i] && !l.chunkHasLocalLocked(i) {
			continue
		}
		e := l.s.v3.mapEntries.at(idx)
		if (e.Unknown && !l.knownEqualToHeadLocked(i)) || e.LSN > base {
			if pendingFilled && l.filledClean[i] != (filledMark{}) {
				continue // a recovery's touches are pending: the next cut's
			}
			want[i] = true
		}
	}
	return want
}

// candidateOracleCompare is the oracle's half after the judgement: a chunk
// the barrier's full scan makes a candidate that the judged candidates miss
// is a finding.
func candidateOracleCompare(want, got map[uint64]bool) {
	report := candidateOracle
	if report == nil {
		return
	}
	for i := range want {
		if !got[i] {
			report(fmt.Sprintf("candidate oracle: chunk %d is a candidate by the full scan at the barrier but not by the judged touched set", i))
			return
		}
	}
}

// requeueTaken returns a cut's taken sets when it ends before judging them
// (a refusal in or right after the pause): the touched members are touched
// again, the dirty set rejoins l.dirty, and a BASE write's allDirty stays.
func (l *chunkLayerImpl) requeueTaken(taken *candidateSet, dirty map[uint64]bool, all bool) {
	var back []uint64
	taken.each(func(c uint64) { back = append(back, c) })
	l.touch(back...)
	l.returnTouched(taken)
	l.stMu.Lock()
	for idx := range dirty {
		l.dirty[idx] = true
	}
	if all {
		l.allDirty = true
	}
	l.dirtyVer++
	l.stMu.Unlock()
}

// writtenSinceTake reports whether chunk idx was touched since the barrier
// took the set: a write after the barrier (the live set holds it).
func (l *chunkLayerImpl) writtenSinceTake(idx uint64) bool {
	l.unkMu.Lock()
	defer l.unkMu.Unlock()
	return l.touched != nil && idx < l.numChunks && l.touched.has(idx)
}

// pauseOp counts n per-candidate operations if the guest is paused.
func (l *chunkLayerImpl) pauseOp(n int) {
	if l.paused {
		l.pauseOps += int64(n)
	}
}

// touch adds chunks to the touched set (leaf lock).
func (l *chunkLayerImpl) touch(chunks ...uint64) {
	if len(chunks) == 0 {
		return
	}
	l.unkMu.Lock()
	set := l.touchedLocked(false) // any goroutine
	for _, c := range chunks {
		if c < l.numChunks {
			set.set(c)
		}
	}
	l.unkMu.Unlock()
}

// touchedLocked is the live touched set, made on first use. Caller holds
// unkMu; byCapture as in resolveTouchFilled.
func (l *chunkLayerImpl) touchedLocked(byCapture bool) *candidateSet {
	if l.touched == nil {
		l.touched = l.newTouchedSet(byCapture)
	}
	return l.touched
}

// readAttachHead reads HEAD at attach and installs it. On the v1.1 format,
// from a remote that reads HEAD one segment at a time (ChunkSegmentReader),
// each segment's references go to the ref table as it is read: no flat map
// is built, here or in the remote. Otherwise HEAD is read whole and
// installed (setHeadLocked). Every reference is reported as attach progress.
// It returns HEAD as installed (identity only on the v1.1 format).
func (l *chunkLayerImpl) readAttachHead(remote chunkRemote) (chunkHead, error) {
	sr, segmented := remote.(ChunkSegmentReader)
	if !l.v11 || !segmented {
		head, err := remote.GetHead(l.ctx)
		if err != nil {
			return chunkHead{}, err
		}
		l.setHeadLocked(copyHeadEach(head, l.attachProgress.add)) // reports as it copies
		return l.head, nil
	}
	refs := newRefTable(l.numChunks)
	head, err := sr.EachSegment(l.ctx, func(first, end uint64, seg map[uint64]ChunkRef) error {
		if first >= l.numChunks && len(seg) == 0 {
			return nil
		}
		if err := refs.FillSegment(first, min(end, l.numChunks), seg); err != nil {
			return err
		}
		l.attachProgress.add(uint64(len(seg)))
		return nil
	})
	if err != nil {
		return chunkHead{}, err
	}
	head.Chunks = nil
	l.head, l.refs = head, refs
	return head, nil
}

// ChunkSegmentReader is a remote that reads HEAD one segment at a time:
// HEAD's identity (no chunk listed), and fn called for each segment its
// root names with the segment's chunk range [first, end) and its
// references. A HEAD with no image calls fn never.
type ChunkSegmentReader interface {
	EachSegment(ctx context.Context, fn func(first, end uint64, refs map[uint64]ChunkRef) error) (ChunkHead, error)
}

// eachHeadChunkLocked calls f for every chunk HEAD names (O(S): whole-volume
// paths only). Caller holds stMu or owns the layer.
func (l *chunkLayerImpl) eachHeadChunkLocked(f func(idx uint64)) {
	if l.refs != nil {
		l.refs.each(func(i uint64, _ chunkRef) { f(i) })
		return
	}
	for idx := range l.head.Chunks {
		f(idx)
	}
}

// wholeHeadLocked is a copy of HEAD with every chunk listed: from the ref
// table on the v1.1 format (O(S): for the rare paths that need the whole
// image), else the flat map. Caller holds stMu.
func (l *chunkLayerImpl) wholeHeadLocked() chunkHead {
	h := copyHead(l.head)
	if l.refs != nil {
		l.refs.each(func(i uint64, r chunkRef) { h.Chunks[i] = r })
	}
	return h
}

// headChunksLocked is HEAD's chunks as a map: the flat map itself, or on
// the v1.1 format a map built from the ref table (O(S)). Caller holds stMu.
func (l *chunkLayerImpl) headChunksLocked() map[uint64]chunkRef {
	if l.refs == nil {
		return l.head.Chunks
	}
	return l.wholeHeadLocked().Chunks
}

// headChunk is headRef's reference alone: the zero reference when HEAD names
// none (a comparison with a named reference then fails, as a map read's
// zero value did). Caller holds stMu.
func (l *chunkLayerImpl) headChunk(idx uint64) chunkRef {
	r, _ := l.headRef(idx)
	return r
}

// chunkHasLocalLocked reports whether any block of an absent chunk was
// written locally since it became absent. Caller holds stMu.
func (l *chunkLayerImpl) chunkHasLocalLocked(idx uint64) bool {
	for i := uint64(0); i < l.chunkBlocks; i++ {
		if l.localBlocks[idx*l.chunkBlocks+i] {
			return true
		}
	}
	return false
}

// chunkInWAL reports whether the WAL holds a block of chunk idx that is not
// yet in the extent. Such a write is in no localBlocks, and a fill that
// starts after it reads a version that already counts it. A block's entry
// leaves the dirty map only after OnExtentWrite has seen the block.
func (l *chunkLayerImpl) chunkInWAL(idx uint64) bool {
	for i := uint64(0); i < l.chunkBlocks; i++ {
		if _, _, _, _, ok := l.s.dm.get(idx*l.chunkBlocks + i); ok {
			return true
		}
	}
	return false
}

// ---- sink callbacks ----

// OnMapEntryChange is O(1): it only marks memory, under the leaf unkMu.
func (l *chunkLayerImpl) OnMapEntryChange(chunk uint64) { l.touch(chunk) }

// seedTouched adds, once per layer, every chunk whose map entry is UNKNOWN
// or above remoteLSN now (writes a restart left behind, which no
// OnExtentWrite of this layer saw). It runs on the set's first use: before
// the first capture's barrier (outside the guest pause), or at an earlier
// reader. An entry that turns UNKNOWN later arrives through OnMapEntryChange,
// which may already have run (the set is a union). The caller holds neither
// stMu nor WALStore.mu.
func (l *chunkLayerImpl) seedTouched() {
	l.stMu.Lock()
	base := l.remoteLSN
	l.stMu.Unlock()
	var seed []uint64
	l.s.mu.RLock()
	for idx := 0; idx < l.s.v3.mapEntries.len(); idx++ {
		if e := l.s.v3.mapEntries.at(idx); e.Unknown || e.LSN > base {
			seed = append(seed, uint64(idx))
		}
	}
	l.s.mu.RUnlock()
	// An absent chunk with no local write is HEAD's content: it is left out
	// here, outside the pause (a fresh attach makes nearly every chunk so),
	// as the candidate step would drop it.
	kept := seed[:0]
	l.stMu.Lock()
	for _, idx := range seed {
		if !l.absent[idx] || l.chunkHasLocalLocked(idx) {
			kept = append(kept, idx)
		}
	}
	l.stMu.Unlock()
	l.touch(kept...)
}

// peekTouched lists the touched set's members, for a reader.
func (l *chunkLayerImpl) peekTouched() []uint64 {
	l.touchedSeed.Do(l.seedTouched)
	l.resolveTouchFilled(false)
	// Copy the set's non-empty words under unkMu, and list their chunks
	// after releasing it: a barrier's take (which needs unkMu) waits only
	// for the copy, never for a reader's walk of the members.
	l.unkMu.Lock()
	words := l.touchedLocked(false).nonEmptyWords()
	l.unkMu.Unlock()
	return chunksOfWords(words)
}

// takeTouched hands the touched set to a capture's barrier and puts the
// cleared spare in its place, a pointer swap: a chunk marked after the take
// is the next cut's. The caller gives the set back (returnTouched).
func (l *chunkLayerImpl) takeTouched() *candidateSet {
	l.unkMu.Lock()
	defer l.unkMu.Unlock()
	taken := l.touchedLocked(true)
	if l.touchedSpare == nil {
		l.touchedSpare = l.newTouchedSet(true) // only if prepareTouched was skipped
	}
	l.touched, l.touchedSpare = l.touchedSpare, nil
	return taken
}

// prepareTouched readies the touched sets before a barrier, outside the
// pause: the once-per-layer seed, a pending recovery's clean-fill touches,
// and the cleared spare the barrier swaps in. The barrier then only swaps.
func (l *chunkLayerImpl) prepareTouched() {
	l.touchedSeed.Do(l.seedTouched)
	l.resolveTouchFilled(true)
	l.unkMu.Lock()
	l.touchedLocked(true)
	if l.touchedSpare == nil {
		l.touchedSpare = l.newTouchedSet(true)
	}
	l.unkMu.Unlock()
}

// returnTouched clears a taken set (O(members)) and keeps it as the spare.
func (l *chunkLayerImpl) returnTouched(set *candidateSet) {
	set.clear()
	l.unkMu.Lock()
	if l.touchedSpare == nil {
		l.touchedSpare = set
	}
	l.unkMu.Unlock()
}

// OnExtentWrite is O(1): it only marks memory. It runs under extent or
// publication locks.
func (l *chunkLayerImpl) OnExtentWrite(lba uint64, lsn uint64) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	idx := l.chunkOf(lba)
	switch {
	case lsn == 0:
		l.allDirty = true
	case lsn > l.cutLSN:
		l.dirty[idx] = true
		// An entry at or below the latest cut is already in that cut's image
		// (an aborted cut returns its chunks to the dirty set).
	}
	if l.absent[idx] {
		l.localBlocks[lba] = true
		l.presenceVer++
		// On v1.1 the write's own event carries the store's bits (noteMutation).
		if sh := l.shadow; sh != nil && !sh.v11 && l.chunkLocalLocked(idx) {
			sh.landed(idx)
		}
	}
	if lsn == 0 { // a BASE block lands in the extent directly
		l.noteMutation(lba, 0)
	}
	l.dirtyVer++
}

// noteMutation counts a mutation of lba's chunk. It runs after the
// mutation is visible to reads, so a staging read that sampled the count
// first either sees the new bytes or a stale count (never reused).
func (l *chunkLayerImpl) noteMutation(lba, lsn uint64) {
	if idx := l.chunkOf(lba); idx < uint64(len(l.chunkMut)) {
		if sh := l.shadow; sh != nil {
			var cov func() string
			if sh.v11 && lsn != 0 {
				// Under s.mu (the write's insert): the bits it just marked.
				cov = func() string { return localBitsArg(l.s.v3.mapEntries.at(int(idx)).Local) }
			}
			sh.write(idx, lsn, func() { l.chunkMut[idx].Add(1) }, cov)
			l.touch(idx)
			return
		}
		l.chunkMut[idx].Add(1)
		l.touch(idx) // its version moved: a clean fill's proof ends
	}
}

// noteAllMutated counts a mutation of every chunk: Recover republished
// the dirty map, so no staged pre-copy may be reused across it. O(chunks),
// on recovery only.
func (l *chunkLayerImpl) noteAllMutated() {
	for i := range l.chunkMut {
		l.chunkMut[i].Add(1)
	}
	l.requestTouchFilled()
	if sh := l.shadow; sh != nil {
		l.recoveredLocked(sh)
	}
}

// recoveredLocked tells the record which chunks Recover changed: the
// version bump above is bookkeeping, the store fact is the dirt Recover
// republished, a WAL entry or a map position above HEAD's. Each such chunk
// gets Changed with its coverage from the store: all for a present chunk;
// for an absent one, the blocks landed locally or held in the WAL (none,
// some or all). A clean chunk's bytes did not change and get no event.
// Recover holds s.mu (write); the WAL and map are read directly.
func (l *chunkLayerImpl) recoveredLocked(sh *chunkRecordShadow) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	base := l.remoteLSN
	wal := map[uint64]map[uint64]bool{} // chunk -> blocks with a WAL entry above HEAD
	for _, e := range l.s.dm.snapshot() {
		if e.LSN > base {
			idx := l.chunkOf(e.LBA)
			if wal[idx] == nil {
				wal[idx] = map[uint64]bool{}
			}
			wal[idx][e.LBA] = true
		}
	}
	changed := map[uint64]bool{}
	for idx := range wal {
		changed[idx] = true
	}
	for idx := 0; idx < l.s.v3.mapEntries.len(); idx++ {
		e := l.s.v3.mapEntries.at(idx)
		if e.LSN > base {
			changed[uint64(idx)] = true
		}
	}
	// Clean marks Recover's bumps alone killed: the chunk is not dirt, and
	// its version is one above the mark's, or one above the version an
	// earlier Recover left.
	for idx, m := range l.filledClean {
		v := l.chunkVersion(idx)
		prev, again := sh.recoverKilled(idx)
		if !changed[idx] && (v == m.version+1 || (again && v == prev+1)) {
			sh.noteRecoverKilled(idx, v)
		}
	}
	for idx := range changed {
		if idx >= l.numChunks {
			continue
		}
		cov := "all"
		if l.absent[idx] && sh.v11 {
			// The store's bits (durable, or WAL-backed), never the engine's
			// view: a fill not yet marked is not local after a crash.
			cov = localBitsArg(l.s.v3.mapEntries.at(int(idx)).Local)
		} else if l.absent[idx] {
			n, total := uint64(0), uint64(0)
			for i := uint64(0); i < l.chunkBlocks; i++ {
				b := idx*l.chunkBlocks + i
				if b >= uint64(l.s.NumBlocks()) {
					break
				}
				total++
				if l.localBlocks[b] || wal[idx][b] {
					n++
				}
			}
			switch {
			case n == 0:
				cov = "none"
			case n < total:
				cov = "some"
			}
		}
		sh.changed(idx, cov)
	}
}

// captureCandidates includes current WAL entries and impl3 owned-map dirt.
// UNKNOWN never certifies clean; a max LSN beyond HEAD must be captured even
// after the WAL entry has checkpointed and the legacy bitmap says clean.
func (l *chunkLayerImpl) captureCandidates() map[uint64]bool {
	members := l.peekTouched()
	out, _ := l.candidatesFrom(func(f func(uint64)) {
		for _, c := range members {
			f(c)
		}
	}, math.MaxUint64)
	return out
}

// The candidate predicate, per chunk i (INV-WAL-V3-CAPTURE-CANDIDATES-001):
//
//	(entry.Unknown && !knownEqualToHead(i)) || entry.LSN > remoteLSN,
//	unless absent(i) && !chunkHasLocal(i)
//
// The touched set must hold every chunk whose answer can turn true between
// two barriers. Each input that moves, and what touches the chunk:
//
//	input              mover                                    touch
//	entry.LSN up       recordMapWriteV3 (write, replay)         OnMapEntryChange
//	entry.Unknown on   markMapUnknownV3, recordMapWriteV3       OnMapEntryChange
//	                   (reused LSN); map creation, open         seedTouched
//	entry.Unknown off  capture's clear, known-zero clear        none: true to false only
//	                   (persistCapturedMapV3)
//	remoteLSN up       finishCut                                none: true to false only
//	version (proof)    noteMutation                             touch(i)
//	                   noteAllMutated (Recover, BASE resume     touchFilled, resolved at
//	                   under WALStore.mu; BASE transition       the next take or peek
//	                   under capMu)
//	HEAD ref (proof)   setHeadLocked, applyCommitLocked         touchRefChangedLocked,
//	                                                            touch(changed)
//	clean mark added   a fill                                   none: true to false only
//	clean marks gone   BASE install (allDirty: every chunk)     none: allDirty
//	own (proof)        OwnBatch                                 addOwnCandidatesLocked
//	absent off         a fill's install                         touch(i)
//	                   a local write; BASE install              noteMutation; allDirty
//	absent on          an evict                                 none: true to false only
//
// A recovery that lands after a barrier's take is the next cut's, as a write
// after the barrier is. Under tests, every barrier also runs the full scan as
// an oracle (candidateOracle) and reports any chunk the set missed.
//
// candidatesFrom is the candidate step over a touched set (peeked by a
// reader, taken by the barrier). Its work is O(changed): the WAL's dirty
// entries, the own batch, and the set's members, each judged on its own; no
// map of every chunk is walked. visits counts every chunk index it touched.
func (l *chunkLayerImpl) candidatesFrom(members func(func(uint64)), upTo uint64) (map[uint64]bool, int64) {
	out := map[uint64]bool{}
	var base uint64

	l.stMu.Lock()
	base = l.remoteLSN
	l.stMu.Unlock()

	visits := int64(0)
	for _, e := range l.s.dm.snapshot() {
		visits++
		// Retention in the local WAL is not dirt since HEAD. Lower-LSN
		// BASE/direct changes remain conservative through UNKNOWN below.
		if e.LSN > base && e.LSN <= upTo {
			out[l.chunkOf(e.LBA)] = true
		}
	}
	l.s.mu.RLock() // before stMu, the established order
	defer l.s.mu.RUnlock()
	l.stMu.Lock()
	visits += int64(len(l.own))
	l.addOwnCandidatesLocked(out)
	// The map is not scanned. An entry above remoteLSN is a write that is
	// either still in the WAL (the dirty map above), flushed above the last
	// cut (l.dirty, OnExtentWrite) or captured by a cut that did not land
	// (requeued into l.dirty); the first use seeds every entry above
	// remoteLSN at that time (a restart's earlier writes) with the UNKNOWN
	// ones. An absent chunk with no local write is HEAD's content and leaves
	// the set: it becomes present only by a fill (known equal to HEAD) or by
	// local writes (l.dirty). A clean fill still equal to HEAD is not
	// compared again.
	members(func(i uint64) {
		visits++
		if i >= uint64(l.s.v3.mapEntries.len()) || (l.absent[i] && !l.chunkHasLocalLocked(i)) {
			return
		}
		if e := l.s.v3.mapEntries.at(int(i)); (e.Unknown && !l.knownEqualToHeadLocked(i)) || e.LSN > base {
			out[i] = true
		}
	})
	l.stMu.Unlock()
	return out, visits
}

// filledMark is a clean fill: the chunk's version and the HEAD ref it was
// filled from.
type filledMark struct {
	version uint64
	ref     chunkRef
}

// knownEqualToHeadLocked holds only while both the local mutation version
// and HEAD's reference match the proof. Own batches still upload equal bytes.
// Caller holds stMu.
func (l *chunkLayerImpl) knownEqualToHeadLocked(idx uint64) bool {
	m, ok := l.filledClean[idx]
	return ok && !l.own[idx] && l.chunkVersion(idx) == m.version && l.headChunk(idx) == m.ref
}

// chunkVersion is chunk idx's mutation count.
func (l *chunkLayerImpl) chunkVersion(idx uint64) uint64 {
	return l.chunkMut[idx].Load()
}

// BeforeCheckpointAdvance runs inside persistCheckpoint and the direct
// frontier path, under WALStore.mu: it makes the dirty set (and any changed
// absence state) durable before the checkpoint can pass the entries.
func (l *chunkLayerImpl) BeforeCheckpointAdvance(lsn uint64) error {
	if l.s.v3.pub.current().BaseState == BaseInstalling {
		// Serving/capture remain blocked by the installing descriptor. Settle
		// local BASE authority before the installed descriptor can publish;
		// a failure leaves the volume installing, never serving a partial image.
		l.stMu.Lock()
		l.absent = map[uint64]bool{}
		l.localBlocks = map[uint64]bool{}
		l.filledClean = map[uint64]filledMark{}
		l.presenceVer++
		l.stMu.Unlock()
		if sh := l.shadow; sh != nil {
			sh.changedAll()
		}
	}
	return l.persistPresence()
}

func sortedKeys(m map[uint64]bool) []uint64 {
	out := make([]uint64, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// OnReadMiss fetches an absent block's chunk from HEAD and installs every
// block that has no newer local version, then lets the store read its
// extent. It runs with no walstore lock held.
func (l *chunkLayerImpl) OnReadMiss(lba uint64) ([]byte, error) {
	return l.OnReadMissContext(context.Background(), lba)
}

// fillOnce fetches one chunk version and installs every block that has no
// newer local version, as long as the fill still belongs to the chunk's
// current absence (generation and HEAD ref unchanged). It reports whether
// it resolved the absence.
func (l *chunkLayerImpl) fillOnce(ctx context.Context, idx, gen uint64, ref chunkRef) (bool, error) {
	// Read with the end check's lock: a mutation bumps the version after its
	// dirty-map insert, so one that lands during the fill changes it.
	l.stMu.Lock()
	version := l.chunkVersion(idx)
	l.stMu.Unlock()
	// The host's fetch cap: one slot held across the remote read only, not
	// the install. Its wait is bounded by ctx, a context error that the
	// hydration path answers as pending.
	release := func() {}
	if fb, ok := l.cfg.Budget.(BudgetFetch); ok {
		r, err := fb.HoldFetch(ctx, fmt.Sprintf("%s/%d", l.cfg.VolumeID, idx))
		if err != nil {
			return false, fmt.Errorf("storage: chunk %d fetch slot: %w", idx, err)
		}
		release = r
	}
	data, err := l.remote.Get(ctx, ref.Key)
	release()
	if err != nil {
		return false, fmt.Errorf("storage: chunk %d fetch: %w", idx, err)
	}
	if sha256.Sum256(data) != ref.SHA256 || len(data) != int(l.chunkBlocks)*l.blockSize {
		return false, fmt.Errorf("storage: chunk %d fetch: %w", idx, errChunkContentMismatch)
	}
	return l.installFill(idx, gen, version, ref, data)
}

// installFill installs a fetched, verified chunk version: every block with
// no newer local version, as long as the fill still belongs to the chunk's
// current absence (generation and HEAD ref unchanged), and then resolves
// the absence (the record's Fill). version is the chunk's mutation version
// read before the fetch. It reports whether it resolved the absence.
func (l *chunkLayerImpl) installFill(idx, gen, version uint64, ref chunkRef, data []byte) (bool, error) {
	// current reports whether this fill still belongs to the chunk's present
	// absence: same generation, same HEAD ref. Caller holds stMu.
	current := func() bool {
		return l.absent[idx] && l.absentGen[idx] == gen && l.headChunk(idx) == ref
	}
	first := idx * l.chunkBlocks
	for i := uint64(0); i < l.chunkBlocks; i++ {
		b := first + i
		if b >= uint64(l.s.NumBlocks()) {
			break
		}
		block := data[int(i)*l.blockSize : int(i+1)*l.blockSize]
		if err := l.s.installFetchedBlock(uint32(b), block, func() bool {
			l.stMu.Lock()
			defer l.stMu.Unlock()
			return current() && !l.localBlocks[b]
		}); err != nil {
			return false, err
		}
	}
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if !current() {
		return false, nil
	}
	if !l.chunkHasLocalLocked(idx) && !l.chunkInWAL(idx) && l.chunkVersion(idx) == version {
		l.filledClean[idx] = filledMark{version: version, ref: ref}
	}
	if sh := l.shadow; sh != nil {
		sh.fill(idx, ref.SHA256)
	}
	delete(l.absent, idx)
	// Absent to present: the predicate's exclusion ends. Without a fresh
	// clean mark (a local or logged write, or a version moved during the
	// fetch, e.g. by a recovery) the chunk may now be a candidate, so the
	// next candidate step judges it.
	l.touch(idx)
	for i := uint64(0); i < l.chunkBlocks; i++ {
		delete(l.localBlocks, first+i)
	}
	l.presenceVer++
	return true, nil
}

// installFetchedBlock writes a fetched block into the extent under its
// extent lock, unless stillAbsent reports that the block got a local extent
// version since the fetch began. A newer dirty-map (WAL) entry does not
// stop it: reads resolve the dirty map first and the flusher replaces the
// extent later, so installing HEAD's block beneath it is safe, and it keeps
// the extent at HEAD's value if that unsynced write is lost in a crash. It
// never notifies the chunk layer: a fill is not new dirt.
func (s *WALStore) installFetchedBlock(lba uint32, data []byte, stillAbsent func() bool) error {
	s.lifecycleMu.RLock()
	defer s.lifecycleMu.RUnlock()
	s.mu.RLock()
	closed := s.closed
	s.mu.RUnlock()
	if closed {
		return errors.New("storage: chunk fill after Close")
	}
	lock := &s.extentMu[uint64(lba)%uint64(len(s.extentMu))]
	lock.Lock()
	defer lock.Unlock()
	if !stillAbsent() {
		return nil
	}
	return s.writeExtentUnlocked(lba, data)
}

// ---- BASE ----

func (l *chunkLayerImpl) BeginBaseInstall() error {
	l.capMu.Lock()
	defer l.unlockCap()
	return fmt.Errorf("%w: BASE state must be published by the descriptor install protocol", errV3NotYet)
}
func (l *chunkLayerImpl) EndBaseInstall(frontier uint64) error {
	l.capMu.Lock()
	defer l.unlockCap()
	if cp := l.s.CheckpointLSN(); cp < frontier {
		return fmt.Errorf("storage: EndBaseInstall: frontier %d is not durable (checkpoint %d)", frontier, cp)
	}
	return fmt.Errorf("%w: BASE state must be published by the descriptor install protocol", errV3NotYet)
}

// ---- capture ----

func (l *chunkLayerImpl) opCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(l.ctx, cancel)
	return c, func() { stop(); cancel() }
}

// register admits new work and registers it with Close in one critical
// section: once Close has started, no work registers.
func (l *chunkLayerImpl) register() (done func(), err error) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if l.closed {
		return nil, errChunkLayerClosed
	}
	l.wg.Add(1)
	return l.wg.Done, nil
}

func (l *chunkLayerImpl) admit(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			l.abortCOW(err)
		}
	}()
	if l.s.v3.pub.current().BaseState == BaseInstalling {
		return fmt.Errorf("%w: %w", errChunkCaptureRefused, errChunkBaseInstalling)
	}
	l.stMu.Lock()
	closed, fenced, base, detached := l.closed, l.fenced, l.hdr.Base, l.detached != nil
	l.stMu.Unlock()
	switch {
	case closed:
		return errChunkLayerClosed
	case fenced:
		return errChunkLayerFenced
	case detached:
		return errChunkLayerDetached
	case base == chunkBaseInstalling && !l.usesOwnedMapV3():
		return fmt.Errorf("%w: %w", errChunkCaptureRefused, errChunkBaseInstalling)
	}
	if gate := l.cfg.CaptureAllowed; gate != nil {
		if err := gate(ctx); err != nil {
			return fmt.Errorf("%w: %w", errChunkCaptureRefused, err)
		}
	}
	return nil
}

func (l *chunkLayerImpl) Cut(ctx context.Context) (chunkCutResult, error) {
	ctx, stop := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
	defer stop()
	ctx, endPreempt := preemptibleCapture(ctx)
	defer endPreempt()
	if err := l.lockPrecopy(ctx); err != nil {
		return chunkCutResult{}, CutWindowError(ctx, err)
	}
	defer l.unlockCap()
	res, err := l.captureLocked(ctx, false)
	return res, CutWindowError(ctx, err)
}

func (l *chunkLayerImpl) Capture(ctx context.Context) (uint64, error) {
	r, err := l.Cut(ctx)
	if err != nil {
		return 0, err
	}
	return r.H, nil
}

func (l *chunkLayerImpl) MakeRemoteDurable(ctx context.Context, t uint64) error {
	ctx, stop := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
	defer stop()
	ctx, endPreempt := preemptibleCapture(ctx)
	defer endPreempt()
	if err := l.lockPrecopy(ctx); err != nil {
		return CutWindowError(ctx, err)
	}
	defer l.unlockCap()
	l.stMu.Lock()
	fenced, detached := l.fenced, l.detached != nil
	l.stMu.Unlock()
	if fenced {
		return errChunkLayerFenced
	}
	if detached {
		return errChunkLayerDetached
	}
	if last := l.s.NextLSN() - 1; t > last {
		return fmt.Errorf("storage: MakeRemoteDurable(%d): LSN was never written (last %d)", t, last)
	}
	r, err := l.captureLocked(ctx, false)
	if err != nil {
		return CutWindowError(ctx, err)
	}
	if r.H < t {
		return fmt.Errorf("storage: MakeRemoteDurable(%d): cut reached only %d", t, r.H)
	}
	return nil
}

type capturedChunk struct {
	version uint64
	idx     uint64
	data    []byte
	sum     [32]byte
	zero    bool
	key     string // staged: already uploaded under this key (data is nil)
	size    int
	missing []uint64 // local copy awaits the pinned HEAD, after the local entry is released
}

// stagedChunk is a chunk pre-copied outside the barrier at chunk version
// ver against HEAD generation headGen (key empty: nothing to upload).
type stagedChunk struct {
	capturedChunk
	ver     uint64
	headGen uint64
}

// latchIdentityMoved latches the layer fenced on any signal that HEAD's
// identity moved away from this holder (another holder or epoch, another
// claim at this epoch, a detach that needs a new grant, the volume being
// deleted), whichever remote call observed it. Fenced is the one place
// writes are admitted (the durable backend's ready check reads it), so from
// this error on the layer acknowledges nothing it can no longer publish.
func (l *chunkLayerImpl) latchIdentityMoved(err error) error {
	if err == nil || !(errors.Is(err, errChunkLayerFenced) || errors.Is(err, errChunkHeadDeleted)) {
		return err
	}
	l.stMu.Lock()
	l.fenced = true
	l.stMu.Unlock()
	l.abortCOW(errChunkLayerFenced)
	return err
}

// ObserveRemoteError latches the layer fenced when err (from a call on the
// volume's remote made outside the layer, such as the holder's cleaning) is
// an identity-moved signal; it returns err unchanged.
func (l *chunkLayerImpl) ObserveRemoteError(err error) error { return l.latchIdentityMoved(err) }

// recordCapturedEqualMarks shares the success and copy-abort proof rule.
// A mark names the barrier-captured version and base HEAD ref, never bytes
// uploaded but not committed or a version written after that barrier.
// shadowExemptLocked names the engine candidates the record need not name:
// a chunk an own batch re-uploads (a candidate by choice, not by change),
// and a chunk whose clean mark Recover's bookkeeping bump alone killed (its
// bytes did not change: the version is still the one Recover left, and the
// mark still names HEAD's ref). A write since, with or without its event,
// moves the version on and ends the exemption. Caller holds stMu.
func (l *chunkLayerImpl) shadowExemptLocked(idx uint64) bool {
	if l.own[idx] {
		return true
	}
	if v, ok := l.shadow.settledAt(idx); ok && v == l.chunkVersion(idx) {
		return true // committed at a delayed settlement, unchanged since
	}
	if l.shadow.openedCleanRecLocked(idx) {
		return true // clean in its page at open, unchanged since
	}
	v, ok := l.shadow.recoverKilled(idx)
	m, marked := l.filledClean[idx]
	return ok && marked && v == l.chunkVersion(idx) && l.headChunk(idx) == m.ref
}

// shadowCommit is the record's E6: the HEAD just installed names every
// captured chunk's hash at its captured version.
func (l *chunkLayerImpl) shadowCommit(captured []capturedChunk, versions map[uint64]uint64) {
	l.shadowCommitCaptured(pendingCapture(captured, versions), false)
}

// shadowCommitCaptured is E6 for chunks whose captured versions are set: at
// once after a commit, or at the settlement that finds a pending proposal
// landed. A chunk written since its capture is skipped by the guard.
func (l *chunkLayerImpl) shadowCommitCaptured(captured []capturedChunk, delayed bool) {
	sh := l.shadow
	if sh == nil {
		return
	}
	for _, c := range captured {
		if sh.commit(c, func() uint64 { return l.chunkVersion(c.idx) }) && delayed {
			sh.noteSettled(c.idx, c.version)
		}
	}
}

// pendingCapture keeps what the record's Commit needs of each captured
// chunk (index, hash, captured version), without its bytes.
func pendingCapture(captured []capturedChunk, versions map[uint64]uint64) []capturedChunk {
	out := make([]capturedChunk, 0, len(captured))
	for _, c := range captured {
		if v, ok := versions[c.idx]; ok {
			out = append(out, capturedChunk{idx: c.idx, version: v, sum: c.sum, zero: c.zero})
		}
	}
	return out
}

func (l *chunkLayerImpl) recordCapturedEqualMarks(captured []capturedChunk, versions map[uint64]uint64, head chunkHead) {
	for _, c := range captured {
		if v, ok := versions[c.idx]; ok {
			c.version = v
			l.markEqualNow(c, head)
		}
	}
}

// The pre-barrier sync repeats until a pass dirties at most preSyncTailBound
// store-file bytes (WAL appends and extent writes), then runs one last pass
// with the flusher's extent writes held until the barrier is released, so the
// pause's own sync flushes only the guest's WAL tail since that pass began
// (TailBytes, judged against the bound). At most preSyncMaxRounds passes in
// all; past them the cut proceeds anyway (sustained writes faster than the
// device) and reports the tail above the bound. A cut is never starved.
// preSyncTailBound is a variable only so a test can force the bounded path.
var preSyncTailBound uint64 = 1 << 20

// barrierHoldTry bounds how long the barrier tries for its lock while the
// flusher's extent writes are held. Past it, or as soon as a guest write
// waits at the WAL hard mark, the hold is released before the barrier waits:
// the hold is never a wait edge the barrier depends on.
var barrierHoldTry = 5 * time.Millisecond

const preSyncMaxRounds = 6

type cutInvocation struct{ identity byte } // nonzero size: distinct live calls have distinct tags

func (l *chunkLayerImpl) captureLocked(ctx context.Context, detach bool) (chunkCutResult, error) {
	return l.captureInvocationLocked(ctx, detach, new(cutInvocation))
}

func (l *chunkLayerImpl) captureInvocationLocked(ctx context.Context, detach bool, invocation *cutInvocation) (res chunkCutResult, err error) {
	ctx, stopWindow := WithCutProgressWindow(ctx, DefaultCutProgressWindow)
	defer stopWindow()
	defer func() { err = l.latchIdentityMoved(err) }()
	done, err := l.register()
	if err != nil {
		return chunkCutResult{}, err
	}
	defer done()
	// A cut seals and publishes: refused while the upgrade compare pass has
	// not ended (every chunk's hash must be known), typed, with its progress.
	if err := l.admitUpgradePass(); err != nil {
		return chunkCutResult{}, err
	}
	l.startCutStatus()
	defer l.clearCutStatus()
	start := time.Now()
	recoveredPublication := l.pending != nil
	var st chunkCutStats
	// payloadFloor is the cut's payload intervals each floored at a clock
	// tick, for the pre-copy rate only (st.PayloadNs stays as measured).
	var payloadFloor int64
	addPayload := func(d int64) {
		st.PayloadNs += d
		payloadFloor += flooredPayload(d)
	}
	work := &cutAttemptObservation{}
	ctx = context.WithValue(ctx, cutObservationKey{}, work)
	persistCapturedMap := func(versions map[uint64]uint64) {
		l.cutPhase("settle")
		start := time.Now()
		l.persistCapturedMapV3(versions)
		st.MapPersistNs += time.Since(start).Nanoseconds()
	}
	readCapturedHead := func() (chunkHead, error) {
		l.cutPhase("settle")
		start := time.Now()
		head, err := readChunkHead(ctx, l.remote)
		st.HeadReadbackNs += time.Since(start).Nanoseconds()
		return head, err
	}
	// readCapturedRoot is the same read of HEAD's identity alone, when the
	// remote can; each read counts only its own time.
	readCapturedRoot := func() (chunkHead, bool, error) {
		l.cutPhase("settle")
		start := time.Now()
		head, ok, err := readChunkHeadRoot(ctx, l.remote)
		st.HeadReadbackNs += time.Since(start).Nanoseconds()
		return head, ok, err
	}
	finishCapturedCut := func(head chunkHead, h uint64, changed []uint64, keys map[uint64]string, inPlace bool) {
		start := time.Now()
		l.finishCut(head, h, changed, keys, inPlace)
		st.CommitStateNs += time.Since(start).Nanoseconds()
	}
	var pauseStart time.Time
	// barrierAt is when this cut's content was fixed (the barrier's sync of
	// H): the status's UnprotectedSince once the cut commits.
	var barrierAt time.Time
	var payloadBeforeBarrier int64
	defer func() {
		err = CutWindowError(ctx, err)
		var tailBytes uint64
		if err == nil {
			scanStart := time.Now()
			tailBytes = l.candidateTailBytes()
			st.CandidateNs += time.Since(scanStart).Nanoseconds()
		}
		st.TotalNs = time.Since(start).Nanoseconds()
		st.ManifestRootReads, st.ManifestSegmentReads = work.counts[CountRootReads].Load(), work.counts[CountSegmentReads].Load()
		st.ManifestRootWrites, st.ManifestSegmentWrites = work.counts[CountRootWrites].Load(), work.counts[CountSegmentWrites].Load()
		st.ManifestBytesWritten = work.counts[CountManifestBytesWritten].Load()
		if err == nil {
			res.Stats = st
			if !pauseStart.IsZero() {
				fixed := time.Since(pauseStart).Nanoseconds() - st.PayloadNs + payloadBeforeBarrier
				l.samplePrecopy(st, fixed, payloadFloor)
			}
			res.CandidateTail = l.estimateCandidateTail(tailBytes)
		}
		// The one rule: an attempt that ends without a commit and without a
		// pending proposal ends its session (no-op and yield included).
		l.stMu.Lock()
		pending := l.pending != nil
		l.stMu.Unlock()
		if errors.Is(err, errChunkLayerFenced) || (!pending && (err != nil || res.Noop)) {
			l.discardStaged()
		}
		if observe := l.precopyPause; observe != nil {
			observe(time.Duration(st.BarrierPauseNs))
		}
		l.recordCut(res, st, err)
		l.stMu.Lock()
		l.noteCutWorkLocked(work.uploaded.Load(), l.lastWindowSaved.Swap(0), barrierAt, err, err == nil && !res.Noop && !barrierAt.IsZero())
		l.stMu.Unlock()
		errorText := ""
		if err != nil {
			errorText = err.Error()
		}
		// Existing spans overlap (upload includes copy, commit includes its
		// HEAD exchange); report observations, never add them into a new total.
		// Pending recovery can write HEAD even when normal publication is a no-op,
		// and a cut a publication rides on (a snapshot of an unchanged image:
		// its HEAD write follows the cut) is a transition even with nothing
		// to commit: both stay at INFO. Only an idle attempt goes to DEBUG.
		emit := func(format string, args ...any) { log.Printf("level=INFO "+format, args...) }
		if err == nil && res.Noop && !recoveredPublication && !publishingCut(ctx) && st.CandidateChunks == 0 && st.UploadedChunks == 0 && work.compared.Load() == 0 && work.staged.Load() == 0 && work.uploaded.Load() == 0 {
			emit = logging.Debugf
		}
		emit("storage: cut phases phase_scope=publication work_scope=attempt volume=%q holder=%q epoch=%d h=%d noop=%t candidates=%d compared=%d staged=%d uploaded=%d manifest_read_ms=%.3f segment_writes_ms=%.3f commit_check_ms=%.3f root_reads=%d segment_reads=%d root_writes=%d segment_writes=%d manifest_bytes_written=%d candidates_ms=%.3f compare_prepare_ms=%.3f upload_ms=%.3f commit_ms=%.3f head_write_ms=%.3f settle_ms=%.3f total_ms=%.3f err=%q",
			l.cfg.VolumeID, l.cfg.Holder, l.cfg.Epoch, res.H, res.Noop, st.CandidateChunks, work.compared.Load(), work.staged.Load(), work.uploaded.Load(),
			float64(work.spans[CutManifestRead].Load())/1e6, float64(work.spans[CutSegmentWrites].Load())/1e6, float64(work.spans[CutCommitCheck].Load())/1e6,
			st.ManifestRootReads, st.ManifestSegmentReads, st.ManifestRootWrites, st.ManifestSegmentWrites, st.ManifestBytesWritten,
			float64(st.CandidateNs)/1e6, float64(st.PublishPrepareNs)/1e6, float64(st.UploadNs)/1e6,
			float64(st.CASNs)/1e6, float64(st.CASWriteNs)/1e6,
			float64(st.HeadReadbackNs+st.CommitStateNs+st.MapPersistNs)/1e6, float64(st.TotalNs)/1e6, errorText)
	}()
	if err := l.admit(ctx); err != nil {
		return chunkCutResult{}, err
	}
	l.stMu.Lock()
	l.noteCutStartLocked(cutReasonOf(ctx, detach))
	l.stMu.Unlock()
	if hook := l.testAfterAdmitHook; hook != nil {
		hook()
	}

	ctx, cancel := l.opCtx(ctx)
	defer cancel()
	var budget *cutBudgetReservation
	if host := l.cfg.Budget; host != nil {
		budgetCtx, abort := context.WithCancelCause(ctx)
		ctx = budgetCtx
		_, _, payload := l.cutPayloadWorkers()
		ticket, admitErr := host.Admit(ctx, payload, func(cause error) {
			if cause == nil {
				cause = errChunkCaptureRefused
			}
			abort(errors.Join(errCutCOWAborted, errCutBudgetRevoked, cause))
		})
		if admitErr != nil {
			abort(nil)
			return chunkCutResult{}, fmt.Errorf("%w: budget admission: %w", errChunkCaptureRefused, admitErr)
		}
		budget = &cutBudgetReservation{budget: host, ticket: ticket, ctx: ctx}
		work.progress = budgetProgress(host, ticket)
		work.yield = budgetYield(host, ticket)
		defer func() {
			if err != nil {
				err = errors.Join(err, context.Cause(budgetCtx))
			}
			abort(nil)
			host.Release(ticket)
		}()
		if cause := context.Cause(ctx); cause != nil {
			return chunkCutResult{}, cause
		}
	}

	l.cutPhase("recover")
	if err := l.resolvePending(ctx); err != nil {
		return chunkCutResult{}, err
	}
	if r, idle := l.idleTimerCut(ctx, detach); idle {
		return r, nil
	}

	// Pre-copy large native dirty sets outside the barrier, bounded by the
	// remaining COW exposure rather than a fixed candidate count.
	l.cutPhase("stage")
	stageStart := time.Now()
	var staged map[uint64]stagedChunk
	_, guestFrozen := FrozenDetachFromContext(ctx)
	spill := l.readCutSpill()
	if !guestFrozen {
		staged, err = l.stage(ctx, &st, spill.bytes)
	}
	addPayload(time.Since(stageStart).Nanoseconds())
	if err != nil {
		return chunkCutResult{}, err
	}

	if cause := context.Cause(ctx); cause != nil {
		return chunkCutResult{}, cause
	}
	// No barrier before the remote acknowledged this attempt's begin (and
	// with it the abort an earlier attempt owes).
	if _, err := l.remote.Begin(ctx); err != nil {
		return chunkCutResult{}, fmt.Errorf("storage: capture session: %w: %w", errChunkRemoteUnavailable, err)
	}

	// Before the pause: the once-per-layer UNKNOWN seed, and the pre-barrier
	// sync, so the pause's own sync flushes only what came after it. The first
	// cut after a fill pays the fill's write-back here, and what the guest
	// writes meanwhile would be the pause's work, so the sync repeats until the
	// bytes dirtied during its last pass are at most preSyncTailBound (at most
	// preSyncMaxRounds passes): the pause then flushes at most about that tail,
	// whatever the fill. The in-pause sync still fixes H.
	l.prepareTouched()
	preSync := time.Now()
	preSyncPass := func() error {
		st.PreSyncRounds++
		if _, err := l.s.syncWithPhases(nil); err != nil {
			st.PreSyncNs = time.Since(preSync).Nanoseconds()
			return fmt.Errorf("storage: capture sync (before the barrier): %w", err)
		}
		return nil
	}
	for st.PreSyncRounds < preSyncMaxRounds-1 && ctx.Err() == nil {
		start := l.s.storeFileDirtiedBytes()
		if err := preSyncPass(); err != nil {
			return chunkCutResult{}, err
		}
		if l.s.storeFileDirtiedBytes()-start <= preSyncTailBound {
			break
		}
	}
	if cause := context.Cause(ctx); cause != nil { // ended during an unheld pass
		st.PreSyncNs = time.Since(preSync).Nanoseconds()
		return chunkCutResult{}, cause
	}
	// The last pass runs with the flusher's extent writes held until the
	// barrier is released: the pause then flushes the guest's WAL tail since
	// this pass began, never a drain burst. The hold lasts one pass and the
	// pause (milliseconds); the cut needs the WAL only up to H.
	releaseExtentHold := l.s.holdExtentWrites()
	defer releaseExtentHold()
	lastPass := l.s.storeFileDirtiedBytes()
	if err := preSyncPass(); err != nil {
		return chunkCutResult{}, err
	}
	st.PreSyncNs = time.Since(preSync).Nanoseconds()

	// Quiesced cut. The guest pause starts at the Lock REQUEST: a pending
	// writer blocks new readers of captureMu, so a write arriving while the cut
	// waits for writers already holding it (e.g. parked in WAL admission) is
	// paused too. LockWaitNs reports that wait on its own.
	payloadBeforeBarrier = st.PayloadNs
	l.cutPhase("barrier")
	pauseStart = time.Now()
	var releasePrecopy func()
	if prepare := l.precopyPrepare; prepare != nil {
		releasePrecopy, _ = prepare(ctx)
		st.DrainNs = time.Since(pauseStart).Nanoseconds()
	}
	defer func() {
		if releasePrecopy != nil && !detach {
			releasePrecopy()
		}
	}()
	if cause := context.Cause(ctx); cause != nil {
		if releasePrecopy != nil {
			releasePrecopy()
			releasePrecopy = nil
		}
		return chunkCutResult{}, cause
	}
	// Resume rejected tentative admission before any ordinary COW upload.
	// unlockBarrier reads the pause's end clock right before the barrier's
	// Unlock: Unlock admits the parked readers and then wakes each of them
	// before it returns, and that wake work belongs to the release
	// (BarrierReleaseNs), not to the guest pause.
	unlockBarrier := func() time.Time {
		at := time.Now()
		if hook := l.testBarrierUnlockHook; hook != nil {
			hook()
		}
		l.s.captureMu.Unlock()
		return at
	}
	unlockCapture := func() {
		l.paused = false
		drainedHere := !detach && releasePrecopy != nil
		at := unlockBarrier()
		releaseExtentHold()
		if drainedHere {
			releasePrecopy()
			releasePrecopy = nil
			st.BarrierPauseNs = time.Since(pauseStart).Nanoseconds() // a drained guest is back only now
		} else {
			st.BarrierPauseNs = at.Sub(pauseStart).Nanoseconds()
		}
		st.BarrierReleaseNs = time.Since(at).Nanoseconds()
	}
	if hook := l.testBeforeBarrierLockHook; hook != nil {
		hook()
	}
	// A writer holding captureMu.RLock may be parked in WAL admission waiting
	// for the flusher, which the hold stops: so the barrier only tries for its
	// lock while the hold is on, and gives the hold up first otherwise.
	if cause := l.s.tryCaptureLockWhileHeld(barrierHoldTry); cause != "" {
		releaseExtentHold()
		l.s.captureMu.Lock()
		st.TailCause = cause
	}
	// The pause's sync flushes everything dirtied since the last pre-barrier
	// pass started: that is the tail judged against the bound.
	st.TailBytes = l.s.storeFileDirtiedBytes() - lastPass
	if st.TailCause == "" && st.TailBytes > preSyncTailBound {
		st.TailCause = "tail"
	}
	st.TailOverBound = st.TailCause != "" // a finding: the cut proceeds anyway
	l.paused, l.pauseOps = true, 0
	defer func() { st.PauseCandidateOps = l.pauseOps }()
	barrier := time.Now()
	st.LockWaitNs = barrier.Sub(pauseStart).Nanoseconds()
	h, err := l.s.syncWithPhases(&st.SyncPhases)
	if err == nil {
		barrierAt = barrier // the content of this cut is fixed here
	}
	st.SyncNs = time.Since(barrier).Nanoseconds()
	if hook := l.testAfterBarrierSyncHook; hook != nil && err == nil {
		hook(h)
	}
	if err != nil {
		unlockCapture()
		return chunkCutResult{}, fmt.Errorf("storage: capture sync: %w", err)
	}
	l.cutPhase("candidates")
	candidateStart := time.Now()
	// The pause does O(1) work: the touched set and the dirty set are taken
	// by pointer swaps and the copy window opens over what they name (a
	// superset of the candidates). Every per-candidate step runs after the
	// pause, under the window: the judgement, the versions (atomic with the
	// write path), staged reuse, the base refs and the copy-order hint.
	// A recovery that landed after prepareTouched moved every clean fill's
	// version: its request is taken here as a flag (O(1)); the window covers
	// every chunk until it narrows, and the fills are judged after the pause.
	// The flag is taken BEFORE the set: a reader clears the flag only after
	// its touches are in the set, so either this take sees the request or the
	// set taken next holds the touches.
	filledTaken := l.touchFilled.Swap(0) != 0
	if h := l.testBetweenTakes; h != nil {
		h()
	}
	taken := l.takeTouched()
	oracleWant := l.candidateOracleScan() // tests only (nil in production)
	l.stMu.Lock()
	dirtyTaken, all := l.dirty, l.allDirty
	l.dirty, l.allDirty = map[uint64]bool{}, false
	l.cutLSN = h
	l.stMu.Unlock()
	own := l.own // stable for the cut (set and cleared under capMu)
	covers := func(idx uint64) bool { return all || filledTaken || taken.has(idx) || dirtyTaken[idx] || own[idx] }
	windowStart := time.Now()
	w, installErr := l.installCOWWindow(ctx, covers, spill)
	if installErr == nil {
		w.budget = budget
	}
	// The barrier ends here. A pre-copy attempt's drained frontend stays
	// drained until its freeze decision below, made on the judged tail: its
	// guest pause runs to that release, as before. An ordinary cut's guest
	// is back now, and its pause did O(1) work.
	drained := releasePrecopy != nil
	// An ordinary cut's guest is back from the Unlock on: the pause ends there.
	// The Unlock's own wakes, the hold's release and the flusher's wake are
	// reported apart (BarrierReleaseNs).
	unlocked := unlockBarrier()
	st.WindowSetupNs += unlocked.Sub(windowStart).Nanoseconds()
	if !drained {
		st.BarrierPauseNs = unlocked.Sub(pauseStart).Nanoseconds()
	}
	releaseExtentHold()
	if !drained {
		l.paused = false
	}
	st.BarrierReleaseNs = time.Since(unlocked).Nanoseconds()
	releaseDrain := func() {
		if drained {
			if releasePrecopy != nil && !detach {
				releasePrecopy()
				releasePrecopy = nil
			}
			l.paused = false
			st.BarrierPauseNs = time.Since(pauseStart).Nanoseconds()
			drained = false
		}
	}
	if installErr != nil {
		releaseDrain()
		if filledTaken {
			l.requestTouchFilled()
		}
		l.requeueTaken(taken, dirtyTaken, all)
		return chunkCutResult{}, fmt.Errorf("storage: capture copy: %w", installErr)
	}

	// After the pause. The judgement: the touched set's members with the
	// map scan's predicate, the WAL entries up to H, the own batch, the
	// taken dirty set, and every chunk after a BASE write.
	members := taken.each
	if filledTaken {
		l.stMu.Lock()
		filled := make([]uint64, 0, len(l.filledClean))
		for idx := range l.filledClean {
			filled = append(filled, idx)
		}
		l.stMu.Unlock()
		members = func(f func(uint64)) {
			taken.each(f)
			for _, idx := range filled {
				f(idx)
			}
		}
	}
	candidates, visits := l.candidatesFrom(members, h)
	visits += int64(len(taken.summary)) // the summary words the walk read
	for idx := range dirtyTaken {
		visits++
		candidates[idx] = true
	}
	l.stMu.Lock()
	if all {
		for i := uint64(0); i < l.numChunks; i++ {
			visits++
			// An absent chunk with no local write is HEAD's content by
			// definition: comparing it would only fetch it back.
			if l.absent[i] && !l.chunkHasLocalLocked(i) {
				continue
			}
			candidates[i] = true
		}
	}
	l.stMu.Unlock()
	// Charged after every walk (the touched set, the dirty set, a BASE's
	// whole-volume pass): a drained pre-copy frontend is still paused here.
	l.pauseOp(int(visits))
	candidateOracleCompare(oracleWant, candidates) // tests only
	// A chunk known to hold HEAD's bytes at its current version (a clean
	// fill, or a compare by a cut that did not publish) is not compared
	// again, whatever returned it to the dirty set: any write since raises
	// its version, and a newer HEAD changes its ref. A chunk an own batch
	// re-uploads under this layer's key stays: equal bytes are its point.
	l.stMu.Lock()
	l.pauseOp(len(candidates))
	for idx := range candidates {
		if l.knownEqualToHeadLocked(idx) {
			delete(candidates, idx)
		}
	}
	l.stMu.Unlock()
	// Each candidate's version at the barrier: the version a guest write's
	// save recorded with its bytes, else the live one, read atomically with
	// the write path; the window closes on a chunk only after this and its
	// upload. A staged chunk stands for the barrier copy while its version
	// is the barrier's and HEAD is the one it was compared against.
	var captured []capturedChunk
	capturedVersions := make(map[uint64]uint64, len(candidates))
	l.pauseOp(2 * len(candidates)) // versions, staged reuse
	for idx := range candidates {
		capturedVersions[idx] = w.versionAt(idx)
	}
	useStaged := map[uint64]bool{}
	l.stMu.Lock()
	for idx := range candidates {
		if sc, ok := staged[idx]; ok && sc.ver == capturedVersions[idx] && sc.headGen == l.head.Gen && l.stagedInSession(sc) {
			useStaged[idx] = true
			captured = append(captured, sc.capturedChunk)
		}
	}
	if sh := l.shadow; sh != nil {
		// Extras are judged only for a cut that can proceed: a store behind
		// HEAD (H below its RemoteLSN) is refused before any upload, and its
		// writes are not dirt above HEAD to the engine. A chunk written since
		// the barrier is in the live touched set: the record counts its write.
		proceeds := h >= l.head.RemoteLSN
		after := l.writtenSinceTake
		skip := func(idx uint64) bool { return l.shadowExemptLocked(idx) || after(idx) }
		miss, extra := sh.checkAfter(candidates, skip, after, l.testShadowCheck != nil && proceeds, proceeds)
		if hook := l.testShadowCheck; hook != nil {
			hook(miss, extra)
		}
	}
	st.CandidateVisits = visits
	l.inflight = candidates
	l.pauseOp(2 * len(candidates)) // the shadow check, the base refs
	baseHead := l.cutBaseLocked(candidates)
	l.stMu.Unlock()
	w.narrow(candidates, useStaged, baseHead.Chunks)
	l.returnTouched(taken)
	l.cutPhase("compare")
	l.pauseOp(len(candidates))
	recent := l.chunkRecency(candidates, h)
	st.CandidateNs += time.Since(candidateStart).Nanoseconds()
	// The owner callback is nonblocking and may stop only an already drained
	// frontend; rejected attempts remain ordinary COW cuts.
	if freeze := l.precopyFreeze; freeze != nil && context.Cause(ctx) == nil {
		tail := uint64(len(candidates)) * uint64(l.blockSize) * l.chunkBlocks
		detach = freeze(tail, pauseStart, st)
	}
	releaseDrain()
	if guestFrozen && !detach {
		l.endCOWWindow(w)
		l.requeueCut(all)
		return chunkCutResult{}, errors.Join(ErrFrozenTailTooLarge, context.Cause(ctx), l.admit(ctx))
	}

	if h < baseHead.RemoteLSN && !l.supersededBy(baseHead) {
		l.endCOWWindow(w)
		// HEAD holds the image of a later LSN than this host's log has
		// reached: publishing would move remote_lsn backwards. Refused
		// before any upload. (A HEAD of a newer holder fences below.)
		l.requeueCut(all)
		return chunkCutResult{}, fmt.Errorf("%w: %w: cut LSN %d, HEAD remote_lsn %d", errChunkCaptureRefused, errChunkLSNBehind, h, baseHead.RemoteLSN)
	}

	st.CandidateChunks = max(st.CandidateChunks, len(candidates))
	copyStart := time.Now()
	bytesBeforeCopy := st.UploadedBytes
	copied, copyErr := l.copyCOWWindow(ctx, w, recent, capturedVersions, baseHead)
	for _, c := range copied {
		if c.key != "" {
			st.UploadedChunks++
			st.UploadedBytes += int64(c.size)
		}
	}
	captured = append(captured, copied...)
	st.COWWALReadAttempts, st.COWLocalReadNs = w.walReads.Load(), w.localReadNs.Load()
	st.COWSavedChunks = int(w.saved.Load())
	st.COWSaveNs, st.COWWaitNs = w.saveNs.Load(), w.waitNs.Load()
	st.COWWaitMaxNs = w.waitMaxNs.Load()

	st.CopyNs = time.Since(copyStart).Nanoseconds()
	if st.UploadedBytes > bytesBeforeCopy {
		addPayload(st.CopyNs)
	} else {
		st.NonPayloadCopyNs += st.CopyNs
	}
	st.UploadNs = st.CopyNs
	if copyErr != nil {
		l.recordCapturedEqualMarks(captured, capturedVersions, baseHead)
		l.requeueCut(all)
		return chunkCutResult{}, fmt.Errorf("storage: capture copy: %w", copyErr)
	}
	if b := l.cfg.BarrierBound; b > 0 && st.BarrierCopyChunks > b {
		st.BarrierOverBound = true
	}

	// Upload only what changed against HEAD.
	prepareStart := time.Now()
	next := copyHead(baseHead)
	next.Epoch, next.Holder, next.RemoteLSN = l.cfg.Epoch, l.cfg.Holder, h
	next.State, next.DetachedBy = chunkHeadActive, nil
	if detach {
		next.State = chunkHeadDetached
		next.DetachedBy = &chunkDetachedBy{Holder: l.cfg.Holder, Epoch: l.cfg.Epoch, Gen: baseHead.Gen + 1}
	}
	var changed []uint64
	newKeys := map[uint64]string{}
	type upload struct {
		c   capturedChunk
		key string
	}
	var uploads []upload
	for _, c := range captured {
		ref, had := baseHead.Chunks[c.idx]
		switch {
		case c.zero && !had, unchangedFromHead(c, ref, had):
			st.UnchangedChunks++
			continue
		case c.zero:
			delete(next.Chunks, c.idx)
			changed = append(changed, c.idx)
			st.ZeroedChunks++
			continue
		}
		if c.key != "" && !l.keyInSession(c.key) {
			// A staged key of an ended session is never selected above (its
			// bytes are not kept): reaching here is a projection fault.
			l.requeueCut(all)
			return chunkCutResult{}, fmt.Errorf("storage: chunk %d staged under an ended session's key %q", c.idx, c.key)
		}
		if c.key != "" { // staged: uploaded before the barrier
			next.Chunks[c.idx] = chunkRef{Key: c.key, SHA256: c.sum, Encoding: "full"}
			newKeys[c.idx] = c.key
			changed = append(changed, c.idx)
			if useStaged[c.idx] {
				st.StagedChunksUsed++
			}
			continue
		}
		uploads = append(uploads, upload{c: c}) // keyed after the begin
	}
	if hook := l.testBeforeRecordMarksHook; hook != nil {
		hook()
	}
	l.recordCapturedEqualMarks(captured, capturedVersions, baseHead)
	// The holder's session is begun before the first upload: every object
	// the cut writes belongs to it until the commit (CASHead) or Abort.
	l.cutPhase("upload")
	uploadStart := time.Now()
	if len(uploads) > 0 {
		if _, err := l.remote.Begin(ctx); err != nil {
			l.requeueCut(all)
			return chunkCutResult{}, fmt.Errorf("storage: capture session: %w: %w", errChunkRemoteUnavailable, err)
		}
		// Keys are made only once the session's begin returned: a
		// session-named remote's key carries that session.
		for i := range uploads {
			uploads[i].key = l.keyFor(uploads[i].c.idx, uploads[i].c.sum, l.newKey(uploads[i].c.idx))
		}
	}
	st.PublishPrepareNs += time.Since(prepareStart).Nanoseconds()
	payloadStart := time.Now()
	put := l.beginPutRound(len(uploads))
	if err := l.uploadBatch(ctx, len(uploads), func(ctx context.Context, i int) error {
		u := uploads[i]
		err := l.putCapturedWith(ctx, u.key, u.c.data, func(ctx context.Context) error { return put(ctx, i, u.key, u.c.data) })
		if err == nil {
			work.uploaded.Add(1)
			work.progressed()
		}
		return err
	}); err != nil {
		l.requeueCut(all)
		return chunkCutResult{}, fmt.Errorf("storage: capture upload: %w", errors.Join(errChunkRemoteUnavailable, errCutUpload, err))
	}
	if len(uploads) > 0 {
		addPayload(time.Since(payloadStart).Nanoseconds())
	}
	prepareStart = time.Now()
	for _, u := range uploads {
		next.Chunks[u.c.idx] = chunkRef{Key: u.key, SHA256: u.c.sum, Encoding: "full"}
		newKeys[u.c.idx] = u.key
		changed = append(changed, u.c.idx)
		st.UploadedChunks++
		st.UploadedBytes += int64(max(len(u.c.data), u.c.size))
	}
	st.PublishPrepareNs += time.Since(prepareStart).Nanoseconds()
	st.UploadNs += time.Since(uploadStart).Nanoseconds()
	// A cut a publication rides on is never a no-op: an unchanged image
	// commits with no change under this cut's capture, so the publication's
	// name is written by this cut's own commit.
	if !detach && !publishingCut(ctx) && len(changed) == 0 && h == baseHead.RemoteLSN && baseHead.Gen != 0 && !chunkHeadIsDetached(baseHead) {
		// A no-op cut still observes authority: a fresh host may have
		// claimed HEAD without uploading a single chunk since our last cut.
		cur, fromBase, err := noopCutHead(baseHead, readCapturedRoot, readCapturedHead)
		if err != nil {
			l.requeueCut(all)
			return chunkCutResult{}, fmt.Errorf("storage: no-op cut authority read: %w: %w", errChunkRemoteUnavailable, err)
		}
		// Fence only when HEAD's identity or image differs from ours, as
		// the CAS path does. Its generation alone may move without either
		// (a settlement that aborts this holder's session rewrites HEAD as
		// it was): the cut then completes on the newer generation.
		// On the v1.1 format the image compared is the cut's: its captured
		// chunks, every one equal to its base (the proposal by change).
		byChange := l.commitByChange()
		same := sameProposal(cur, baseHead)
		if byChange {
			same = sameByChange(cur, baseHead, headLookup(cur), nil, commitMarks(baseHead, captured, capturedVersions, map[uint64]*chunkRef{}))
			if same && !fromBase {
				// HEAD read whole: its chunk root must be the one the layer
				// holds (the ref table), as the full comparison required; a
				// HEAD moved at this identity to another root is fenced.
				l.stMu.Lock()
				same = sameChunkRoot(l.headChunksLocked(), cur.Chunks)
				l.stMu.Unlock()
			}
		}
		if !same {
			l.requeueCut(all)
			l.fencePublication(cur)
			return chunkCutResult{}, errChunkLayerFenced
		}
		// A no-op success leaves no session open on the record: the
		// attempt's abort is written and read back first, under the capture.
		if err := l.endSessionConfirmed(ctx); err != nil {
			l.requeueCut(all)
			return chunkCutResult{}, err
		}
		inPlace := byChange && fromBase              // cur is the cut's base: its candidates only
		finishCapturedCut(cur, h, nil, nil, inPlace) // nothing new: no CAS
		persistCapturedMap(capturedVersions)
		return chunkCutResult{H: h, Head: l.resultHead(cur), Noop: true, FullHash: all}, nil
	}
	expected := chunkHeadVersion{Gen: baseHead.Gen, Epoch: baseHead.Epoch}
	// On the v1.1 format the commit goes by change: one owned change set,
	// built once from the captured chunks, for the check, the CAS and an
	// unresolved commit's settlement alike (nil: the full commit).
	changes := l.commitChanges(next, changed)
	marked := commitMarks(next, captured, capturedVersions, changes)
	// A lookup failure writes nothing and leaves the session open; the dirty
	// set returns for the next cut.
	// ManifestNs is the manifest work of the commit check only: the check
	// runs outside every other measured part, while a HEAD re-read (a
	// settlement) reads the manifest inside HeadReadbackNs.
	manifestBefore := work.spans[CutManifestRead].Load() + work.spans[CutSegmentWrites].Load()
	checkErr := l.checkCommitFirstBy(ctx, expected, proposalOf(next, changes), changes)
	st.ManifestNs += work.spans[CutManifestRead].Load() + work.spans[CutSegmentWrites].Load() - manifestBefore
	if err := checkErr; err != nil {
		l.requeueCut(all)
		return chunkCutResult{}, fmt.Errorf("storage: commit check: %w: %w", errChunkRemoteUnavailable, err)
	}
	if err := l.admit(ctx); err != nil { // admission re-checked right before the CAS
		l.requeueCut(all)
		return chunkCutResult{}, err
	}
	if l.supersededBy(baseHead) {
		l.requeueCut(all)
		l.stMu.Lock()
		l.fenced = true
		l.stMu.Unlock()
		l.abortCOW(errChunkLayerFenced)
		return chunkCutResult{}, errChunkLayerFenced
	}
	l.cutPhase("commit")
	casStart := time.Now()
	gen, casErr := casAndConfirmChunkHeadBy(ctx, l.remote, expected, proposalOf(next, changes), changes, &st)
	st.CASNs = time.Since(casStart).Nanoseconds()
	st.CASResult = "ok"
	if errors.Is(casErr, errChunkHeadPrecondition) {
		st.CASResult = "precondition"
	} else if casErr != nil {
		st.CASResult = "unknown"
	}
	if casErr == nil {
		l.cutPhase("settle")
		next.Gen = gen
		finishCapturedCut(next, h, changed, newKeys, changes != nil)
		l.shadowCommit(captured, capturedVersions)
		persistCapturedMap(capturedVersions)
		return l.cutDone(chunkCutResult{H: h, Head: l.resultHead(next), FullHash: all}, detach), nil
	}
	if errors.Is(casErr, errChunkHeadWriteRefused) && !errors.Is(casErr, errChunkCASOutcomeUnknown) {
		// An answered pre-write refusal cannot land later: no pending
		// proposal and no settlement wait; the attempt's session ends.
		st.CASResult = "refused"
		l.requeueCut(all)
		return chunkCutResult{}, casErr
	}
	// Precondition or unknown outcome: resolve by re-reading HEAD, never by
	// a blind retry.
	keepPending := func() {
		l.stMu.Lock()
		p := copyHead(next)
		l.pending = &p
		l.pendingInvocation = invocation
		l.pendingDetach, l.pendingCut, l.pendingBase, l.pendingAborted = detach, chunkCutResult{H: h, FullHash: all, fixed: barrier}, expected, false
		l.pendingCaptured = pendingCapture(captured, capturedVersions)
		l.pendingChanges, l.pendingMarked = changes, marked
		l.stMu.Unlock()
		// The session stays open: the commit may still land, and the
		// settlement replays it in the same session (resolvePending).
		l.requeueCut(all)
	}
	if errors.Is(casErr, errChunkLayerFenced) {
		keepPending()
		l.fencePublication(chunkHead{}) // confirmChunkHead already logged the observed root.
		return chunkCutResult{}, casErr
	}
	cur, gerr := readCapturedHead()
	if gerr != nil {
		keepPending()
		return chunkCutResult{}, fmt.Errorf("storage: capture CAS outcome unresolved (%v): %w: %w", casErr, errChunkCASOutcomeUnknown, gerr)
	}
	landedNext := proposalLanded(cur, next, expected.Gen, changes, marked)
	if !landedNext && l.publicationOwnerChanged(cur) {
		keepPending() // Close must keep these roots as well.
		l.fencePublication(cur)
		return chunkCutResult{}, errors.Join(errChunkLayerFenced, casErr)
	}
	if !errors.Is(casErr, errChunkHeadPrecondition) && !landedNext && cur.Gen == expected.Gen && cur.Epoch == expected.Epoch {
		// HEAD is still the CAS's base and the server gave no definite
		// refusal: the CAS may still land. Settle it before any later
		// capture or durability point (resolvePending re-proposes it).
		keepPending()
		return chunkCutResult{}, fmt.Errorf("storage: capture CAS outcome unresolved (%v): HEAD unchanged: %w", casErr, errChunkCASOutcomeUnknown)
	}
	if landedNext {
		st.CASResult = "resolved-by-reread"
		finishCapturedCut(cur, h, changed, newKeys, false) // cur is HEAD as read: whole
		l.shadowCommit(captured, capturedVersions)
		persistCapturedMap(capturedVersions)
		return l.cutDone(chunkCutResult{H: h, Head: l.resultHead(cur), FullHash: all}, detach), nil
	}
	// HEAD moved past the CAS's base without it: it can never land, and
	// what it staged was compared against a HEAD that is gone.
	l.requeueCut(all)
	l.discardStaged()
	if l.supersededBy(cur) {
		l.stMu.Lock()
		l.fenced = true
		l.setHeadLocked(copyHead(cur))
		l.stMu.Unlock()
		l.abortCOW(errChunkLayerFenced)
		return chunkCutResult{}, errors.Join(errChunkLayerFenced, casErr)
	}
	l.stMu.Lock()
	foreign := l.adoptHeadLocked(cur)
	l.stMu.Unlock()
	if foreign != nil {
		l.abortCOW(errChunkLayerFenced)
		return chunkCutResult{}, errors.Join(foreign, casErr)
	}
	// HEAD moved past the CAS's base without it, and not to a holder that
	// supersedes this one: a head conflict, whatever error the CAS returned.
	if !errors.Is(casErr, errChunkHeadPrecondition) {
		casErr = fmt.Errorf("%w (%w)", errChunkHeadPrecondition, casErr)
	}
	return chunkCutResult{}, fmt.Errorf("storage: capture CAS not applied: %w", casErr)
}

func (l *chunkLayerImpl) Detach(ctx context.Context) (chunkCutResult, error) {
	l.capMu.Lock()
	CutCaptureAdmitted(ctx) // a held (queued) owner's window starts at its admission
	defer l.unlockCap()
	if r, ok := l.storedDetach(); ok {
		return r, nil
	}

	r, err := l.captureLocked(ctx, true)
	if errors.Is(err, errChunkLayerDetached) {
		if d, ok := l.storedDetach(); ok {
			return d, nil // an earlier, unresolved detach CAS had applied
		}
	}
	return r, err
}

// SettleDetach: see chunkLayer. Only an unresolved DETACH proposal needs a
// remote decision: if HEAD is still that CAS's base, it is cancelled by a CAS
// at the same base to the non-detached base image (this holder, this epoch),
// so whichever lands first decides and the detach can never land after a
// successful cancel. resolvePending would re-propose the detach instead.
func (l *chunkLayerImpl) SettleDetach(ctx context.Context) (settled detachSettlement, result chunkCutResult, err error) {
	l.capMu.Lock()
	CutCaptureAdmitted(ctx) // a held (queued) owner's window starts at its admission
	defer l.unlockCap()
	defer func() { err = l.latchIdentityMoved(err) }()
	if r, ok := l.storedDetach(); ok {
		return detachApplied, r, nil
	}
	l.stMu.Lock()
	fenced, pending, isDetach, base := l.fenced, l.pending, l.pendingDetach, l.pendingBase
	changes, marked := l.pendingChanges, l.pendingMarked
	baseHead := l.cutBaseLocked(nil) // the cancel's base: identity only on the v1.1 format, whole before
	l.stMu.Unlock()
	if fenced {
		return detachFenced, chunkCutResult{}, nil
	}
	// cancelled: this settlement's cancel CAS landed; cur is that cancel.
	cancelled := false
	if pending == nil || !isDetach {
		// Nothing of this detach can land: it failed before its CAS or was
		// definitely refused (an unresolved ordinary cut settles as usual).
		return detachNotPublished, chunkCutResult{}, nil
	}
	cur, err := readChunkHead(ctx, l.remote)
	if err != nil {
		return 0, chunkCutResult{}, fmt.Errorf("storage: detach outcome unresolved: %w: %w", errChunkCASOutcomeUnknown, err)
	}
	if !proposalLanded(cur, *pending, base.Gen, changes, marked) && !l.publicationOwnerChanged(cur) && cur.Gen == base.Gen && cur.Epoch == base.Epoch {
		if err := l.admit(ctx); err != nil {
			return 0, chunkCutResult{}, fmt.Errorf("storage: detach outcome unresolved (%w); cancel refused: %w", errChunkCASOutcomeUnknown, err)
		}
		cancel := copyHead(baseHead)
		cancel.Epoch, cancel.Holder = l.cfg.Epoch, l.cfg.Holder
		cancel.State, cancel.DetachedBy = chunkHeadActive, nil
		// On the v1.1 format the cancel is a commit by change with no
		// change: the base's chunks stay as HEAD has them; only the identity
		// and the state move (nil changes: the whole base image, before).
		var none map[uint64]*chunkRef
		if changes != nil {
			none = map[uint64]*chunkRef{}
		}
		if err := l.checkCommitFirstBy(ctx, base, proposalOf(cancel, none), none); err != nil {
			return 0, chunkCutResult{}, fmt.Errorf("storage: detach outcome unresolved (%w); cancel check failed: %w", errChunkCASOutcomeUnknown, err)
		}
		gen, casErr := casAndConfirmChunkHeadBy(ctx, l.remote, base, proposalOf(cancel, none), none, nil)
		if casErr == nil {
			cancel.Gen = gen
			cur = cancel
			cancelled = none != nil
		} else if errors.Is(casErr, errChunkLayerFenced) {
			l.fencePublication(chunkHead{})
			return detachFenced, chunkCutResult{}, nil
		} else if cur, err = readChunkHead(ctx, l.remote); err != nil {
			return 0, chunkCutResult{}, fmt.Errorf("storage: detach outcome unresolved (cancel: %v): %w: %w", casErr, errChunkCASOutcomeUnknown, err)
		} else if !proposalLanded(cur, *pending, base.Gen, changes, marked) && !l.publicationOwnerChanged(cur) && cur.Gen == base.Gen && cur.Epoch == base.Epoch {
			return 0, chunkCutResult{}, fmt.Errorf("storage: detach outcome unresolved (cancel: %v): HEAD unchanged: %w", casErr, errChunkCASOutcomeUnknown)
		}
	}
	if !proposalLanded(cur, *pending, base.Gen, changes, marked) && l.publicationOwnerChanged(cur) {
		l.fencePublication(cur)
		return detachFenced, chunkCutResult{}, nil
	}
	// Settled: the detach landed, or it can never land.
	l.discardStaged() // a landed proposal's commit already ended its session
	l.stMu.Lock()
	defer l.stMu.Unlock()
	cut := l.pendingCut
	l.pending = nil
	l.pendingInvocation = nil
	l.pendingDetach, l.pendingCut, l.pendingBase, l.pendingAborted = false, chunkCutResult{}, chunkHeadVersion{}, false
	landed := l.pendingCaptured
	l.pendingCaptured, l.pendingChanges, l.pendingMarked = nil, nil, nil
	switch {
	case proposalLanded(cur, *pending, base.Gen, changes, marked):
		l.noteSettledFromHeadLocked(cur)
		l.setHeadLocked(copyHead(cur))
		l.remoteLSN = cur.RemoteLSN
		l.unprotectedSince = cut.fixed
		l.shadowCommitCaptured(landed, true)
		cut.Head = l.resultHead(cur)
		l.detached = &cut
		r := cut
		r.Head = l.resultHead(cur)
		return detachApplied, r, nil
	case l.supersededBy(cur):
		l.fenced = true
		l.setHeadLocked(copyHead(cur))
		return detachFenced, chunkCutResult{}, nil
	case cancelled:
		// The cancel by change landed: HEAD is the base's chunks at this
		// holder's identity, active. Installed in place (identity only); its
		// chunks are the table's already.
		l.applyCommitLocked(cur, nil)
		return detachNotPublished, chunkCutResult{}, nil
	default:
		if l.adoptHeadLocked(cur) != nil {
			return detachFenced, chunkCutResult{}, nil
		}
		return detachNotPublished, chunkCutResult{}, nil
	}
}

// ForgetAbortedDetach records that an unresolved detach proposal was settled
// by its caller: the layout stop settlement aborted the session the detach
// ran in and read HEAD live at this holder's claim, and serving resumed. The
// detach must then never land, but a re-proposal could: the commit adopts
// this volume's objects from an earlier session. The next settlement
// (resolvePending) still reads HEAD and takes it as the base, but proposes
// nothing and keeps what the detach staged, so the next proposal does not
// upload it again. An unresolved ordinary cut is not affected.
func (l *chunkLayerImpl) ForgetAbortedDetach() {
	l.capMu.Lock()
	defer l.unlockCap()
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if l.pending != nil && l.pendingDetach {
		l.pendingAborted = true
	}
}

func (l *chunkLayerImpl) storedDetach() (chunkCutResult, bool) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if d := l.detached; d != nil {
		r := *d
		r.Head = copyResultHead(d.Head)
		return r, true
	}
	return chunkCutResult{}, false
}

// cutDone records a successful detach cut; the layer is detached from then on.
func (l *chunkLayerImpl) cutDone(r chunkCutResult, detach bool) chunkCutResult {
	if detach {
		l.stMu.Lock()
		keep := r
		keep.Head = copyResultHead(r.Head)
		l.detached = &keep
		l.stMu.Unlock()
	}
	return r
}

// supersededBy reports whether cur belongs to a newer or competing holder.
func (l *chunkLayerImpl) supersededBy(cur chunkHead) bool {
	return cur.Epoch > l.cfg.Epoch || (cur.Epoch == l.cfg.Epoch && cur.Holder != l.cfg.Holder && cur.Gen != 0)
}

// sameProposal reports whether HEAD cur is the image next proposed, by
// durable identity and image only: epoch, holder, position, detached state
// and who detached; the segments; per chunk its key, content hash and
// encoding. A value the store does not keep (a chunk's birth) or that it
// owns (a generation) would make an applied commit look foreign.
// noopCutHead is a no-op cut's authority read. When rootRead reads HEAD's
// identity alone (a ChunkHeadRootReader remote) and HEAD is still the image baseHead
// names (the same generation token, epoch, holder, position and detach
// state; the token changes whenever HEAD's root does), it is baseHead with
// its chunks, and no manifest is read (fromBase). Otherwise it is the whole
// HEAD (full).
func noopCutHead(baseHead chunkHead, rootRead func() (chunkHead, bool, error), full func() (chunkHead, error)) (head chunkHead, fromBase bool, err error) {
	root, ok, err := rootRead()
	if err != nil {
		return chunkHead{}, false, err
	}
	if ok && root.Gen == baseHead.Gen && root.Epoch == baseHead.Epoch && root.Holder == baseHead.Holder &&
		root.RemoteLSN == baseHead.RemoteLSN && chunkHeadIsDetached(root) == chunkHeadIsDetached(baseHead) {
		return copyHead(baseHead), true, nil
	}
	head, err = full()
	return head, false, err
}

func sameProposal(cur, next chunkHead) bool {
	if (cur.Segments == nil) != (next.Segments == nil) || cur.ChunkBytes != next.ChunkBytes || cur.ManifestChunkCount != next.ManifestChunkCount || len(cur.Segments) != len(next.Segments) {
		return false
	}
	for k, v := range next.Segments {
		if cur.Segments[k] != v {
			return false
		}
	}

	if cur.Epoch != next.Epoch || cur.Holder != next.Holder || cur.RemoteLSN != next.RemoteLSN || len(cur.Chunks) != len(next.Chunks) {
		return false
	}
	// Who detached is identity; the detach's generation is the store's, not
	// part of the proposal.
	if chunkHeadIsDetached(cur) != chunkHeadIsDetached(next) || (cur.DetachedBy == nil) != (next.DetachedBy == nil) ||
		(cur.DetachedBy != nil && (cur.DetachedBy.Holder != next.DetachedBy.Holder || cur.DetachedBy.Epoch != next.DetachedBy.Epoch)) {
		return false
	}
	// A chunk is its key, content hash and encoding. Its birth is not a fact
	// the store keeps (the layout records none), so it is never compared.
	for k, v := range next.Chunks {
		c, ok := cur.Chunks[k]
		if !ok || c.Key != v.Key || c.SHA256 != v.SHA256 || c.Encoding != v.Encoding {
			return false
		}
	}
	return true
}

// resolvePending re-reads HEAD when an earlier CAS outcome is unresolved.
// checkCommitFirst runs a HEAD commit's object check (chunkCommitChecker)
// before its CAS, with the caller's budget: inside the CAS it would run in
// the HEAD step's fixed limit, and its lookups grow with the volume. Every
// HEAD commit of this layer calls it first. A remote without the check
// passes. A precondition or fence goes on to the CAS, which answers it from
// HEAD (before any lookup) and resolves it as without the check.
func (l *chunkLayerImpl) checkCommitFirst(ctx context.Context, expected chunkHeadVersion, next chunkHead) error {
	return l.checkCommitFirstBy(ctx, expected, next, nil)
}

// checkCommitFirstBy is checkCommitFirst by change when changes is not nil:
// CheckCommitDelta with the change set the CAS will carry.
func (l *chunkLayerImpl) checkCommitFirstBy(ctx context.Context, expected chunkHeadVersion, next chunkHead, changes map[uint64]*chunkRef) error {
	defer MeasureCutWork(ctx, CutCommitCheck)()
	c, ok := l.remote.(chunkCommitChecker)
	if !ok {
		return nil
	}
	var err error
	if changes != nil {
		err = c.CheckCommitDelta(ctx, expected, next, changes)
	} else {
		err = c.CheckCommit(ctx, expected, next)
	}
	if err != nil && !errors.Is(err, errChunkHeadPrecondition) && !errors.Is(err, errChunkLayerFenced) {
		return err
	}
	return nil
}

// commitByChange reports whether this layer's cuts commit by change: on the
// draft v1.1 format (its chunk record is open there); release builds keep
// the full commit until the format is declared.
func (l *chunkLayerImpl) commitByChange() bool { return l.shadow != nil && l.shadow.v11 }

// commitChanges is the change set of a cut's commit by change (nil when the
// layer commits in full): each changed chunk's new reference, or nil for a
// chunk now read as zeros, from next. Owned (each reference copied): the
// check, the CAS and a later settlement read the same set.
func (l *chunkLayerImpl) commitChanges(next chunkHead, changed []uint64) map[uint64]*chunkRef {
	if !l.commitByChange() {
		return nil
	}
	out := make(map[uint64]*chunkRef, len(changed))
	for _, idx := range changed {
		if ref, ok := next.Chunks[idx]; ok {
			r := ref
			out[idx] = &r
		} else {
			out[idx] = nil
		}
	}
	return out
}

// commitMarks is a commit by change's equal-marked set: each captured chunk
// the change leaves as it was, with the reference the proposal names there
// (nil: nothing, a zero chunk equal to an absent base). nil when the layer
// commits in full (changes nil). Every index in it is one the full
// comparison also compares.
func commitMarks(next chunkHead, captured []capturedChunk, versions map[uint64]uint64, changes map[uint64]*chunkRef) map[uint64]*chunkRef {
	if changes == nil {
		return nil
	}
	out := make(map[uint64]*chunkRef)
	for _, c := range captured {
		if _, ok := versions[c.idx]; !ok {
			continue
		}
		if _, ok := changes[c.idx]; ok {
			continue
		}
		if ref, ok := next.Chunks[c.idx]; ok {
			r := ref
			out[c.idx] = &r
		} else {
			out[c.idx] = nil
		}
	}
	return out
}

// proposalLanded reports whether HEAD cur is the proposal next made at base
// generation baseGen: by change (sameProposalByChange, O(changed + marked))
// when the commit went by change, else the full comparison.
func proposalLanded(cur, next chunkHead, baseGen uint64, changes, marked map[uint64]*chunkRef) bool {
	if changes == nil {
		return sameProposal(cur, next)
	}
	return sameProposalByChange(cur, next, baseGen, headLookup(cur), changes, marked)
}

// cutBaseLocked is a cut's base: HEAD's identity, and its chunks: on the
// v1.1 format only the candidates' references (O(C): the commit by change,
// its marks and the COW window read no other chunk), else a copy of all.
// Caller holds stMu.
func (l *chunkLayerImpl) cutBaseLocked(candidates map[uint64]bool) chunkHead {
	if !l.commitByChange() {
		return l.wholeHeadLocked()
	}
	b := l.head
	b.Chunks, b.Segments = nil, nil
	b = copyHead(b)
	b.Segments = l.head.Segments // shared, never written: every install replaces the map
	for idx := range candidates {
		if r, ok := l.headRef(idx); ok {
			b.Chunks[idx] = r
		}
	}
	return b
}

// proposalOf is the HEAD a commit sends: by change (changes not nil) its
// identity alone, the remote applying the changes to its own chunks; else
// next whole.
func proposalOf(next chunkHead, changes map[uint64]*chunkRef) chunkHead {
	if changes != nil {
		next.Chunks = nil
	}
	return next
}

// cutResultHead is the HEAD a cut reports: h whole, or on the v1.1 format
// (byChange, h naming the cut's chunks only) HEAD's identity alone, Chunks
// nil: a cut's result is read for its generation, epoch and holder, and a
// whole copy per cut is the map the ref table replaces
// (TestNoProductionReaderOfACutResultsChunks).
func cutResultHead(h chunkHead, byChange bool) chunkHead {
	out := copyHead(h)
	if byChange {
		out.Chunks, out.Segments = nil, nil
	}
	return out
}

// resultHead is the HEAD every cut, settlement and detach outcome reports and
// keeps: identity only on the v1.1 format, on every path (a whole read's,
// a re-proposal's, a no-op's), so no result holds a chunk map; whole before.
func (l *chunkLayerImpl) resultHead(h chunkHead) chunkHead { return cutResultHead(h, l.v11) }

// noteSettledFromHeadLocked records the publication from the layer's HEAD,
// whole (the ref table's image on the v1.1 format), to next, before next is
// installed. Caller holds stMu.
func (l *chunkLayerImpl) noteSettledFromHeadLocked(next chunkHead) {
	if l.cfg.OnPublishSettled == nil {
		return
	}
	l.noteSettled(l.wholeHeadLocked(), next) // it drops a report of an unchanged generation
}

// copyResultHead copies a cut's reported HEAD as it was reported: a result
// that reports identity only (Chunks nil) stays so.
func copyResultHead(h chunkHead) chunkHead {
	return cutResultHead(h, h.Chunks == nil)
}

// changedIndices is a change set's indices.
func changedIndices(changes map[uint64]*chunkRef) []uint64 {
	out := make([]uint64, 0, len(changes))
	for idx := range changes {
		out = append(out, idx)
	}
	return out
}

// headLookup reads h's chunks as sameProposalByChange's ref.
func headLookup(h chunkHead) func(uint64) (chunkRef, bool) {
	return func(i uint64) (chunkRef, bool) { r, ok := h.Chunks[i]; return r, ok }
}

// applyCommitLocked installs a landed commit by change onto HEAD in place
// (O(C)): id's identity (generation, epoch, holder, position, state, who
// detached, chunk size and count) and each changed chunk's reference from
// id (none: zeros); every other chunk is HEAD's already, as the commit left
// it. The publication report, when one is wanted, gets whole HEADs. Caller
// holds stMu.
func (l *chunkLayerImpl) applyCommitLocked(id chunkHead, changed []uint64) {
	report := l.cfg.OnPublishSettled != nil // noteSettled drops an unchanged generation
	var prev chunkHead
	if report {
		prev = l.wholeHeadLocked()
	}
	h := l.head
	h.Gen, h.Epoch, h.Holder, h.RemoteLSN, h.State = id.Gen, id.Epoch, id.Holder, id.RemoteLSN, id.State
	h.ChunkBytes, h.ManifestChunkCount = id.ChunkBytes, id.ManifestChunkCount
	h.DetachedBy = nil
	if id.DetachedBy != nil {
		d := *id.DetachedBy
		h.DetachedBy = &d
	}
	l.touch(changed...) // their refs changed: the next candidate step judges them
	for _, idx := range changed {
		r, ok := id.Chunks[idx]
		switch {
		case l.refs != nil && ok:
			_ = l.refs.Set(idx, r)
		case l.refs != nil:
			l.refs.Delete(idx)
		case ok:
			if h.Chunks == nil {
				h.Chunks = map[uint64]chunkRef{}
			}
			h.Chunks[idx] = r
		default:
			delete(h.Chunks, idx)
		}
	}
	l.head = h
	if report {
		l.noteSettled(prev, l.wholeHeadLocked())
	}
}

func (l *chunkLayerImpl) resolvePending(ctx context.Context) (err error) {
	return l.resolvePendingWithProgress(ctx, nil)
}

func (l *chunkLayerImpl) resolvePendingWithProgress(ctx context.Context, completedRead func()) (err error) {
	// Registered before the state unlock, so invalidation runs without stMu.
	defer func() {
		if errors.Is(err, errChunkLayerFenced) {
			l.abortCOW(err)
		}
	}()
	l.stMu.Lock()
	pending, base, aborted, changes, marked := l.pending, l.pendingBase, l.pendingAborted, l.pendingChanges, l.pendingMarked
	l.stMu.Unlock()
	if pending == nil {
		return nil
	}
	// reproposed: cur is the re-proposal this settlement landed, not HEAD
	// as read; by change it names the cut's chunks only.
	reproposed := false
	read := func() (chunkHead, error) {
		head, err := readChunkHead(ctx, l.remote)
		// A foreign owner ends settlement, whether the proposal is proved
		// landed or definitively fenced. Neither terminal read renews W.
		if err == nil && completedRead != nil && !l.publicationOwnerChanged(head) {
			completedRead()
		}
		return head, err
	}
	cur, err := read()
	if err != nil {
		return fmt.Errorf("storage: capture: earlier CAS outcome still unresolved: %w: %w", errChunkCASOutcomeUnknown, err)
	}
	if !aborted && !proposalLanded(cur, *pending, base.Gen, changes, marked) && !l.publicationOwnerChanged(cur) && cur.Gen == base.Gen && cur.Epoch == base.Epoch {
		// HEAD is still the unresolved CAS's base, so that CAS may still
		// land. Settle it by issuing the same proposal at the same base:
		// whichever lands first, HEAD ends at this proposal and the other
		// fails its precondition. That is a new publication, so it passes
		// the capture admission again first: the HEAD read above may have
		// blocked across a demotion or a lineage change. A refusal keeps
		// the CAS unresolved.
		if err := l.admit(ctx); err != nil {
			return fmt.Errorf("storage: capture: earlier CAS outcome still unresolved (%w); re-proposal refused: %w", errChunkCASOutcomeUnknown, err)
		}
		if err := l.checkCommitFirstBy(ctx, base, proposalOf(*pending, changes), changes); err != nil {
			return fmt.Errorf("storage: capture: earlier CAS outcome still unresolved (%w); re-proposal check failed: %w", errChunkCASOutcomeUnknown, err)
		}
		gen, casErr := casAndConfirmChunkHeadBy(ctx, l.remote, base, proposalOf(copyHead(*pending), changes), changes, nil)
		if casErr == nil {
			cur = copyHead(*pending)
			cur.Gen = gen
			reproposed = true
		} else if errors.Is(casErr, errChunkLayerFenced) {
			l.fencePublication(chunkHead{})
			return errChunkLayerFenced
		} else if cur, err = read(); err != nil {
			return fmt.Errorf("storage: capture: earlier CAS outcome still unresolved (%v): %w: %w", casErr, errChunkCASOutcomeUnknown, err)
		} else if !proposalLanded(cur, *pending, base.Gen, changes, marked) && !l.publicationOwnerChanged(cur) && cur.Gen == base.Gen && cur.Epoch == base.Epoch {
			return fmt.Errorf("storage: capture: earlier CAS outcome still unresolved (%v): HEAD unchanged: %w", casErr, errChunkCASOutcomeUnknown)
		}
	}
	if !proposalLanded(cur, *pending, base.Gen, changes, marked) && l.publicationOwnerChanged(cur) {
		l.fencePublication(cur)
		return errChunkLayerFenced
	}
	// Settled: the proposal landed or can never land. An aborted detach's
	// uploads stay staged for the next proposal, which adopts them.
	if !aborted {
		l.discardStaged() // a landed proposal's commit already ended its session
	}
	l.stMu.Lock()
	defer l.stMu.Unlock()
	l.pending = nil
	l.pendingInvocation = nil
	wasDetach, cut := l.pendingDetach, l.pendingCut
	l.pendingDetach, l.pendingCut, l.pendingBase, l.pendingAborted = false, chunkCutResult{}, chunkHeadVersion{}, false
	landed := l.pendingCaptured
	l.pendingCaptured, l.pendingChanges, l.pendingMarked = nil, nil, nil
	switch {
	case proposalLanded(cur, *pending, base.Gen, changes, marked):
		inPlace := reproposed && changes != nil
		if inPlace {
			l.applyCommitLocked(cur, changedIndices(changes))
		} else {
			l.noteSettledFromHeadLocked(cur)
			l.setHeadLocked(copyHead(cur))
		}
		l.remoteLSN = cur.RemoteLSN
		l.unprotectedSince = cut.fixed
		l.shadowCommitCaptured(landed, true)
		if wasDetach {
			cut.Head = l.resultHead(cur)
			l.detached = &cut
			return errChunkLayerDetached
		}
	case l.supersededBy(cur):
		l.fenced = true
		l.setHeadLocked(copyHead(cur))
		return errChunkLayerFenced
	default:
		// HEAD moved past the unresolved CAS's base without it: that CAS
		// can never land.
		return l.adoptHeadLocked(cur)
	}
	return nil
}

// errChunkForeignRoot fences a layer whose HEAD moved, without superseding
// it, to a chunk root it did not propose. The only writers that may move
// HEAD past this holder without superseding it write metadata (snapshot
// delete, cleaning) and keep the root: every chunk the layer holds clean
// still has the bytes HEAD names. A changed root breaks that, so the layer
// stops publishing rather than serve chunks it calls clean against a root
// that no longer names them.
var errChunkForeignRoot = fmt.Errorf("%w: HEAD moved to a chunk root this holder did not propose, without superseding it", errChunkLayerFenced)

// adoptHeadLocked installs a HEAD that moved past this holder's base
// without superseding it and is not its own proposal. Its chunk root must be
// the one the layer holds; otherwise the layer is fenced
// (errChunkForeignRoot). Caller holds stMu.
func (l *chunkLayerImpl) adoptHeadLocked(cur chunkHead) error {
	same := sameChunkRoot(l.headChunksLocked(), cur.Chunks)
	l.setHeadLocked(copyHead(cur))
	if !same {
		l.fenced = true
		log.Printf("level=WARN storage: chunk layer fenced: HEAD gen %d moved the chunk root without superseding holder %q epoch %d", cur.Gen, l.cfg.Holder, l.cfg.Epoch)
		return errChunkForeignRoot
	}
	return nil
}

func sameChunkRoot(a, b map[uint64]chunkRef) bool {
	if len(a) != len(b) {
		return false
	}
	for idx, ra := range a {
		if rb, ok := b[idx]; !ok || rb != ra {
			return false
		}
	}
	return true
}

// recordCut updates the cumulative counters after one cut attempt.
func (l *chunkLayerImpl) recordCut(r chunkCutResult, st chunkCutStats, err error) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	switch st.CASResult {
	case "precondition":
		l.stats.CASConflicts++
	case "unknown":
		if l.pending != nil { // the HEAD re-read did not settle it
			l.stats.CASUnknown++
		}
	}
	abortReason := CutAbortCause(err)
	if abortReason == "other" {
		abortReason = "" // counted by class only (CutsAbortedByClass)
	}
	if abortReason != "" {
		if l.stats.CutsAborted == nil {
			l.stats.CutsAborted = map[string]uint64{}
		}
		l.stats.CutsAborted[abortReason]++
	}
	reason := ""
	switch {
	case err == nil && r.Noop:
		l.stats.CutsNoop++
	case err == nil:
		l.stats.CutsOK++
	case errors.Is(err, errChunkReconciling):
		reason = "reconciling"
	case errors.Is(err, errChunkCaptureRefused):
		reason = "admission"
	case errors.Is(err, errChunkLayerFenced):
		reason = "fenced"
	case errors.Is(err, errChunkLayerDetached):
		reason = "detached"
	case errors.Is(err, ErrCutYielded):
		l.stats.CutsYielded++ // its own outcome: never a failed cut
	default:
		l.stats.CutsFailed++
		l.noteCutFailureLocked(err, abortReason)
	}
	if reason != "" {
		if l.stats.CutsRefused == nil {
			l.stats.CutsRefused = map[string]uint64{}
		}
		l.stats.CutsRefused[reason]++
	}
	if err == nil {
		l.stats.LastCut, l.stats.LastCutH, l.stats.LastCutNs = st, r.H, time.Now().UnixNano()
		l.stats.CutSeq++
		if !r.Noop && st.UploadedChunks > 0 {
			// Only a committed cut that uploaded clears a store_not_synced
			// refusal; a no-op cut uploaded nothing under the rule.
			l.stats.StoreSyncRefused = false
		}
		if l.stats.LastCutFailure != nil {
			log.Printf("level=INFO storage: cuts succeed again after %d failure(s) with code %s", l.stats.LastCutFailure.Repeats, l.stats.LastCutFailure.Code)
			l.stats.LastCutFailure = nil
		}
	}
	if st.BarrierOverBound {
		l.stats.BarrierOverBound++
	}
}

// noteCutFailureLocked records a failed cut in LastCutFailure and logs
// one WARN each time the failure's code changes (not one per retry).
// Caller holds stMu.
func (l *chunkLayerImpl) noteCutFailureLocked(err error, abortReason string) {
	code := cutFailureCode(err, abortReason)
	cause := ""
	if err != nil {
		cause = err.Error()
	}
	if len(cause) > chunkCutFailureCauseMax {
		cause = cause[:chunkCutFailureCauseMax]
	}
	if code == "store_not_synced" {
		l.stats.StoreSyncRefused = true
	}
	prev := l.stats.LastCutFailure
	f := &ChunkCutFailure{Code: code, Cause: cause, Ns: time.Now().UnixNano(), Repeats: 1}
	if prev != nil && prev.Code == code {
		f.Repeats = prev.Repeats + 1
	} else {
		log.Printf("level=WARN storage: cuts failing: code=%s cause=%q", code, cause)
	}
	l.stats.LastCutFailure = f
}

// cutFailureCode names a failed cut's cause for status: a full chunk store
// first, then an unreachable one, then a local abort's reason.
func cutFailureCode(err error, abortReason string) string {
	switch {
	case errors.Is(err, errChunkStoreNotSynced):
		return "store_not_synced"
	case errors.Is(err, errChunkRemoteFull):
		return "remote_full"
	case errors.Is(err, ErrCutStalled):
		return "cut_stalled"
	case abortReason != "" && abortReason != "upload":
		return abortReason
	case errors.Is(err, errChunkRemoteUnavailable):
		return "remote_unavailable"
	case abortReason != "":
		return abortReason
	}
	return "cut_failed"
}

func (l *chunkLayerImpl) Stats() chunkLayerStats {
	// The local head is read before stMu: NextLSN takes WALStore.mu, which
	// orders before stMu (Recover holds it while it takes stMu).
	head := l.s.NextLSN() - 1
	var remoteSends uint64
	if r, ok := l.remote.(ChunkObjectSends); ok {
		remoteSends = r.ObjectSendsIssued()
	}
	l.stMu.Lock()
	out := l.stats
	out.PutsIssued += remoteSends
	if f := l.stats.LastCutFailure; f != nil {
		failure := *f
		out.LastCutFailure = &failure
	}
	if l.currentCut != nil {
		current := *l.currentCut
		out.CurrentCut = &current
	}
	out.UpgradePass = l.upgradePassStatusLocked()
	out.FormatLevelBehindVolume = l.formatBehind
	out.FormatV11 = l.v11
	out.Hydration.WorkerLimit = l.cfg.HydrationWorkers
	out.Hydration.QueueDepth = l.cfg.HydrationQueueDepth
	for _, f := range l.hydration {
		if !f.running {
			out.Hydration.Queued++
		}
	}
	out.CutsRefused = make(map[string]uint64, len(l.stats.CutsRefused))
	for k, v := range l.stats.CutsRefused {
		out.CutsRefused[k] = v
	}
	out.CutsAborted = make(map[string]uint64, len(l.stats.CutsAborted))
	for k, v := range l.stats.CutsAborted {
		out.CutsAborted[k] = v
	}
	out.CutsStarted = make(map[string]uint64, len(l.stats.CutsStarted))
	for k, v := range l.stats.CutsStarted {
		out.CutsStarted[k] = v
	}
	out.CutsAbortedByClass = make(map[string]uint64, len(l.stats.CutsAbortedByClass))
	for k, v := range l.stats.CutsAbortedByClass {
		out.CutsAbortedByClass[k] = v
	}
	if !l.unprotectedSince.IsZero() {
		out.UnprotectedSinceNs = l.unprotectedSince.UnixNano()
	}
	out.Covered = head == l.remoteLSN && l.head.Gen != 0 && !l.fenced && l.pending == nil &&
		l.hdr.Base == chunkBaseNone && (!l.cfg.FreshFromHead || l.stats.CutSeq > 0)
	if h := head; h >= l.remoteLSN {
		out.UnprotectedBytes = (h - l.remoteLSN) * uint64(l.blockSize)
		if h >= l.headAtAttach {
			out.WrittenBytesTotal = (h - l.headAtAttach) * uint64(l.blockSize)
		}
	}
	if out.WrittenBytesTotal > 0 {
		out.UploadedPerWritten = float64(out.UploadedBytesTotal) / float64(out.WrittenBytesTotal)
	}
	out.PendingUnresolved = l.pending != nil
	out.DirtyChunks = len(l.dirty)
	out.Reconciling = false
	out.ReconcileTotal = 0
	out.ReconcileDone = 0
	l.stMu.Unlock()

	dirty := l.captureCandidates()
	// A cut's judged candidates stay counted until its HEAD installs: one the
	// flush checkpointed out of the dirty map meanwhile is in neither source
	// above. Read under stMu; the cut keeps its own taken set.
	l.stMu.Lock()
	for idx := range l.inflight {
		dirty[idx] = true
	}
	l.stMu.Unlock()
	out.DirtyChunks = len(dirty)
	out.AbsentChunks = l.absentHydratable()

	return out
}

// readChunk copies chunk idx from the store (the barrier copy, the
// pre-copy staging and the reconciler use it).
func (l *chunkLayerImpl) readChunk(idx uint64) ([]byte, error) {
	buf := make([]byte, int(l.chunkBlocks)*l.blockSize)
	for i := uint64(0); i < l.chunkBlocks; i++ {
		lba := idx*l.chunkBlocks + i
		if lba >= uint64(l.s.NumBlocks()) {
			break
		}
		b, err := l.s.Read(uint32(lba))
		if err != nil {
			return nil, err
		}
		copy(buf[int(i)*l.blockSize:], b)
	}
	return buf, nil
}

// stage uploads large native dirty sets through logical reads, before fixing H.
// It stops when the spill-budget remainder is reached or a round makes no
// progress. Versions/HEAD generation bind every reusable immutable result.
func (l *chunkLayerImpl) stage(ctx context.Context, st *chunkCutStats, spillCap int64) (map[uint64]stagedChunk, error) {
	// Leave at most half the side budget exposed at the barrier. Streaming
	// staging uses no local payload file, even for a much larger image.
	bound := int(spillCap / (2 * int64(l.blockSize) * int64(l.chunkBlocks)))

	staged := map[uint64]stagedChunk{}
	previous := int(^uint(0) >> 1)
	for round := 0; ; round++ {
		wal := l.captureCandidates()
		l.stMu.Lock()
		need := map[uint64]bool{}
		consider := func(idx uint64) {
			if l.knownEqualToHeadLocked(idx) {
				return
			}
			if sc, ok := staged[idx]; ok && sc.ver == l.chunkVersion(idx) && sc.headGen == l.head.Gen && l.stagedInSession(sc) {
				return // still current
			}
			need[idx] = true
		}
		for idx := range wal {
			consider(idx)
		}
		for idx := range l.dirty {
			consider(idx)
		}
		if l.allDirty {
			for i := uint64(0); i < l.numChunks; i++ {
				if l.absent[i] && !l.chunkHasLocalLocked(i) {
					continue
				}
				consider(i)
			}
		}
		if len(need) <= bound || (len(need) >= previous) {
			l.stMu.Unlock()
			break
		}
		previous = len(need)
		// A batch boundary with another round needed: a long hold gives its
		// slot to a waiting cut here. What it staged ends with the attempt.
		if round > 0 && cutObservation(ctx).shouldYield() {
			l.stMu.Unlock()
			return nil, ErrCutYielded
		}
		recent := make(map[uint64]uint64, len(need))
		// Release layer state before sampling the store; never invert store -> stMu.
		l.stMu.Unlock()
		l.s.mu.RLock()

		for idx := range need {
			recent[idx] = l.s.v3.mapEntries.at(int(idx)).LSN
		}

		l.s.mu.RUnlock()
		l.stMu.Lock()
		batch := hotChunkKeys(need, recent)

		vers := make(map[uint64]uint64, len(batch))
		for _, idx := range batch {
			vers[idx] = l.chunkVersion(idx) // before the read: a later mutation raises it
		}
		inBatch := make(map[uint64]bool, len(batch))
		for _, idx := range batch {
			inBatch[idx] = true
		}
		head := l.cutBaseLocked(inBatch)
		l.stMu.Unlock()
		st.StageRounds++
		st.CandidateChunks = max(st.CandidateChunks, len(batch))
		roundChunks, err := l.stagePayloadRound(ctx, batch, vers, head, st)
		if err != nil {
			return nil, err
		}
		for idx, sc := range roundChunks {
			staged[idx] = sc
		}
		st.StagedChunks += len(batch)
		if hook := l.testAfterStageHook; hook != nil {
			hook(round)
		}
	}
	return staged, nil
}

// discardStaged ends the attempt's session (Abort: non-blocking; the
// remote writes the rollback at its next Begin or HEAD read). Every
// attempt that ends without a commit and without a pending proposal ends
// here: nothing it staged or uploaded is reused by a later attempt.
// Caller does not hold stMu.
func (l *chunkLayerImpl) discardStaged() {
	l.remote.Abort()
}

// endSessionConfirmed ends the attempt's session and reads the record back
// (the remote writes its rollback on that read): a no-op cut reports success
// only once no session of it is open. An unconfirmed end keeps the abort owed
// and is an error. A remote without a root read ends its session in Abort.
func (l *chunkLayerImpl) endSessionConfirmed(ctx context.Context) error {
	l.remote.Abort()
	reader, ok := l.remote.(ChunkHeadRootReader)
	if !ok {
		return nil
	}
	rctx, cancel := context.WithTimeout(ctx, chunkHeadOperationTimeout)
	defer cancel()
	if _, err := reader.GetHeadRoot(rctx); err != nil {
		l.remote.Abort()
		return fmt.Errorf("storage: ending the no-op cut's session: %w: %w", errChunkRemoteUnavailable, err)
	}
	return nil
}

// requeueCut returns a cut that ended without a commit to the dirty set.
// Its session ends with the attempt unless a proposal is pending.
func (l *chunkLayerImpl) requeueCut(all bool) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	for idx := range l.inflight {
		if !l.knownEqualToHeadLocked(idx) {
			l.dirty[idx] = true
		}
	}
	l.inflight = map[uint64]bool{}
	if all {
		l.allDirty = true
	}
	l.dirtyVer++
}

// finishCut installs HEAD in memory and rolls the bitmap over: only chunks
// dirtied after the cut (and WAL entries above it) stay set.
func (l *chunkLayerImpl) finishCut(head chunkHead, h uint64, changed []uint64, newKeys map[uint64]string, inPlace bool) {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if inPlace {
		l.applyCommitLocked(head, changed)
	} else {
		l.noteSettledFromHeadLocked(head)
		l.setHeadLocked(copyHead(head))
	}
	l.remoteLSN, l.pending = h, nil
	l.pendingInvocation = nil
	l.pendingCaptured, l.pendingChanges, l.pendingMarked = nil, nil, nil
	l.inflight = map[uint64]bool{}
	l.hdr = chunkBitmapHeader{BaseLSN: h, HeadGen: head.Gen, Epoch: head.Epoch, Base: chunkBaseNone}
	l.dirtyVer++
}

// ChunkObjectSends is implemented by a remote that creates objects of its
// own during a cut (a record store's segments and roots, a snapshot's
// fresh root): ObjectSendsIssued counts those creates, each counted before
// its call (a lost reply counts). The layer adds it to PutsIssued.
type ChunkObjectSends interface {
	ObjectSendsIssued() uint64
}

// ChunkKeyer is implemented by a content-named remote: it names a chunk's
// key from its index and its bytes' hash, and the engine uses that key in
// place of a fresh one, so every key the engine holds resolves by name.
type ChunkKeyer interface {
	ChunkKey(idx uint64, sum [32]byte) string
}

// ChunkSessionKeyer is a content-named remote whose keys carry the session
// they were made in: a key staged in an ended session is uploaded again in
// the open one, never committed from the ended one.
type ChunkSessionKeyer interface {
	KeyInSession(key string) bool
}

// stagedInSession reports whether a staged chunk may stand for the barrier
// copy: its key (if any) names the open session. One of an ended session is
// captured again (its bytes were not kept), never re-sent from metadata.
func (l *chunkLayerImpl) stagedInSession(sc stagedChunk) bool {
	return sc.key == "" || l.keyInSession(sc.key)
}

// keyInSession reports whether a staged key may be committed in this cut.
func (l *chunkLayerImpl) keyInSession(key string) bool {
	if k, ok := l.remote.(ChunkSessionKeyer); ok {
		return k.KeyInSession(key)
	}
	return true
}

// keyFor is the key a chunk with bytes hashing to sum is uploaded under:
// the remote's name when it is content-named, else fresh.
func (l *chunkLayerImpl) keyFor(idx uint64, sum [32]byte, fresh string) string {
	if k, ok := l.remote.(ChunkKeyer); ok {
		return k.ChunkKey(idx, sum)
	}
	return fresh
}

func (l *chunkLayerImpl) newKey(idx uint64) string {
	l.stMu.Lock()
	l.keySeq++
	seq := l.keySeq
	l.stMu.Unlock()
	return fmt.Sprintf("chunks/e%d/c%d/%s-%d", l.cfg.Epoch, idx, l.nonce, seq)
}

func isAllZero(b []byte) bool {
	for _, x := range b {
		if x != 0 {
			return false
		}
	}
	return true
}

// ---- eviction and presence ----

func (l *chunkLayerImpl) EvictChunk(idx uint64) error {
	l.capMu.Lock()
	defer l.unlockCap()
	v11 := l.shadow != nil && l.shadow.v11
	if v11 {
		// On the v1.1 format the evict clears the store's local bits: guest
		// writes and fills are kept out from the clean check through the
		// clear (the store's destructive barrier), and so is a batch of fill
		// marks (markMu): a mark taken before the evict cannot land after
		// its clear.
		release := l.s.holdChunkDestructive(true)
		defer release()
		l.markMu.Lock()
		defer l.markMu.Unlock()
	}
	if idx >= l.numChunks {
		return fmt.Errorf("%w: chunk %d out of range", errChunkEvictRefused, idx)
	}
	// The same owned-map/WAL dirt that capture must publish also forbids
	// eviction: a later fill from the older HEAD must not overwrite it.
	dirtyCandidate := l.captureCandidates()[idx]
	l.stMu.Lock()
	if dirtyCandidate || l.changedSinceHeadLocked(idx) {
		l.stMu.Unlock()
		return fmt.Errorf("%w: chunk %d is dirty since HEAD or HEAD is unknown", errChunkEvictRefused, idx)
	}
	if _, inHead := l.headRef(idx); !inHead {
		l.stMu.Unlock()
		return nil // ZERO in HEAD: nothing to make absent
	}
	l.absent[idx] = true
	l.absentGen[idx]++
	first := idx * l.chunkBlocks
	for i := uint64(0); i < l.chunkBlocks; i++ {
		delete(l.localBlocks, first+i)
	}
	l.presenceVer++
	recorded, pageErr := true, error(nil)
	if sh := l.shadow; sh != nil && !v11 {
		recorded, pageErr = sh.evict(idx)
	}
	l.stMu.Unlock()
	if v11 {
		// Outside stMu (the absent page may sync the WAL first, which takes
		// the store's lock); the destructive barrier keeps writes and fills
		// out, so no event falls between the clean check and this one.
		recorded, pageErr = l.shadow.evict(idx)
		// No durable absent page, no clear: the bytes stay, and the bits
		// still say local (a failed or refused page write is the result).
		if pageErr != nil {
			return fmt.Errorf("storage: chunk %d evict: absent page: %w", idx, pageErr)
		}
		if !recorded {
			return fmt.Errorf("%w: chunk %d changed before its absent page", errChunkEvictRefused, idx)
		}
		// The page says A; only then do the store's bits clear (the store's
		// order: page, clear, then the bytes may go). A failed clear keeps
		// the bytes: the page's A only costs a refetch.
		return l.s.ClearChunkLocal(idx)
	}
	return l.persistPresence()
}

func (l *chunkLayerImpl) presencePath() string { return l.s.path + ".chunkpresence" }

// persistPresence makes the absence state durable. It fsyncs the volume
// first, so a chunk recorded as present has its filled bytes on disk.
func (l *chunkLayerImpl) persistPresence() error { return l.persistPresenceEach(nil) }

// persistPresenceEach is persistPresence reporting each serialized entry to
// each (the attach's progress; nil elsewhere).
func (l *chunkLayerImpl) persistPresenceEach(each func(uint64)) error {
	if sh := l.shadow; sh != nil && sh.v11 {
		return nil // v1.1: the record and the store's bits hold presence
	}
	// The whole save runs under presMu, so a snapshot can never be written
	// after a newer one. Lock order: WALStore.mu -> presMu -> stMu.
	l.presMu.Lock()
	defer l.presMu.Unlock()
	l.stMu.Lock()
	ver := l.presenceVer
	if ver == l.savedPresVer {
		l.stMu.Unlock()
		return nil
	}
	var b strings.Builder
	absent, local := sortedKeys(l.absent), sortedKeys(l.localBlocks)
	if each != nil { // the key collection and sort, completed
		each(uint64(len(absent) + len(local)))
	}
	for _, idx := range absent {
		fmt.Fprintf(&b, "absent %d\n", idx)
		if each != nil {
			each(1)
		}
	}
	for _, lba := range local {
		fmt.Fprintf(&b, "local %d\n", lba)
		if each != nil {
			each(1)
		}
	}
	l.stMu.Unlock()
	if hook := l.testPresenceSnapshotHook; hook != nil {
		hook()
	}
	if fd := l.s.fd; fd != nil {
		// The store's fsync rule: refused once a fault is latched, and a
		// failure latches it, so a failed fsync stays failed.
		if err := l.s.syncFile(nil, fd.Sync); err != nil {
			return fmt.Errorf("storage: chunk presence: fsync volume: %w", err)
		}
	}
	if err := writeFileDurable(l.presencePath(), []byte(b.String())); err != nil {
		return l.s.noteLocalSync(err)
	}
	// The rename itself must be durable before the presence counts as saved;
	// on failure the version stays unsaved and the caller (a checkpoint
	// advance or an eviction) is refused.
	if err := l.syncDirFn(filepath.Dir(l.presencePath())); err != nil {
		return l.s.noteLocalSync(fmt.Errorf("storage: chunk presence: fsync directory: %w: %w", errLocalSync, err))
	}
	l.stMu.Lock()
	if ver > l.savedPresVer {
		l.savedPresVer = ver
	}
	l.stMu.Unlock()
	return nil
}

func (l *chunkLayerImpl) loadPresence() error {
	data, err := os.ReadFile(l.presencePath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("storage: chunk presence: %w", err)
	}
	sc := bufio.NewScanner(bytes.NewReader(data))
	for sc.Scan() {
		kind, num, ok := strings.Cut(sc.Text(), " ")
		if !ok {
			return fmt.Errorf("storage: chunk presence: bad line %q", sc.Text())
		}
		n, err := strconv.ParseUint(num, 10, 64)
		if err != nil {
			return fmt.Errorf("storage: chunk presence: bad line %q", sc.Text())
		}
		switch kind {
		case "absent":
			l.absent[n] = true
		case "local":
			l.localBlocks[n] = true
		default:
			return fmt.Errorf("storage: chunk presence: bad line %q", sc.Text())
		}
		l.attachProgress.add(1)
	}
	l.savedPresVer = l.presenceVer
	return sc.Err()
}

// syncSmallFile and syncRecordDir are replaced by tests of a failed sync only.
var (
	syncSmallFile = (*os.File).Sync
	syncRecordDir = syncDir
)

func writeFileDurable(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := syncSmallFile(f); err != nil {
		f.Close()
		return fmt.Errorf("%w: %w", errLocalSync, err)
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// syncDir makes a rename in dir durable. Windows cannot fsync a directory
// handle (NTFS orders the rename itself), so there it is a no-op; the
// block volume runs on Linux.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// ---- status and lifetime ----

func (l *chunkLayerImpl) RemoteLSN() uint64 {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	return l.remoteLSN
}

func (l *chunkLayerImpl) Fenced() bool {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	return l.fenced
}

// Close cancels the layer's remote calls and joins its captures and fills.
// Idempotent; called by WALStore.Close before the store closes.
func (l *chunkLayerImpl) Close() error {
	l.stMu.Lock()
	if l.closed {
		l.stMu.Unlock()
		<-l.closeDone // every caller returns only after shutdown completes
		l.stMu.Lock()
		defer l.stMu.Unlock()
		return l.closeErr
	}
	l.closed = true
	l.closeHydrationLocked()
	l.stMu.Unlock()
	l.cowMu.Lock()
	l.cowClosed = true
	w := l.cow
	if w != nil {
		w.abort(errChunkLayerClosed)
	}
	l.cowMu.Unlock()
	l.cancel()
	if w != nil {
		w.join()
	}
	if h := testCloseJoinHook; h != nil {
		h() // tests: Close has cancelled the layer and now joins its owners, the drainer among them
	}
	l.wg.Wait()
	if h := testCloseJoinedHook; h != nil {
		h() // tests: the join returned
	}
	l.stMu.Lock()
	unresolved := l.pending != nil
	l.stMu.Unlock()
	// A clean stop writes the record's dirty pages and its header: work in
	// the pages changed, never in the volume's size. Each page syncs the WAL
	// through what it shows before it is written; the header claims no more
	// than the WAL's last sync. A failure is the stop's result, not a log line.
	var finalErr error
	if sh := l.shadow; sh != nil && sh.v11 {
		if err := l.markFills(sh); err != nil {
			finalErr = errors.Join(finalErr, fmt.Errorf("storage: chunk record: final fill marks: %w", err))
		}
		if err := sh.rec.Flush(); err != nil {
			finalErr = errors.Join(finalErr, fmt.Errorf("storage: chunk record: final pages: %w", err))
		}
	}
	l.stMu.Lock()
	l.closeErr = finalErr
	l.stMu.Unlock()
	// Layer cancellation has joined all owners. A cut left open ends here;
	// an unresolved commit keeps its session (its re-proposal, or the next
	// holder, settles it).
	if !unresolved {
		l.remote.Abort()
	}
	close(l.closeDone)
	return finalErr
}
