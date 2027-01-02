package replication

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// LocalWrite carries one acked primary-side write across the layer
// boundary from the Backend wrapper into ReplicationVolume's fan-out.
// LSN is assigned by LogicalStorage.Write and is the authoritative
// order key for replica delivery.
type LocalWrite struct {
	LBA  uint32
	Data []byte
	LSN  uint64
}

type RuntimeRecoveryRequest struct {
	ReplicaID       string
	TargetDataAddr  string
	SessionID       uint64
	Epoch           uint64
	EndpointVersion uint64
	FromLSN         uint64
	FrontierHintLSN uint64
	BasePinLSN      uint64
}

// VolumeStats is a read-only contention and queue snapshot for write-path
// gates. The counters do not affect acknowledgement or ordering semantics.
type VolumeStats struct {
	WriteOps           uint64
	WriteLockWaitNanos uint64
	WriteFanoutNanos   uint64
	WriteAckWaitNanos  uint64
	PeerQueueMaxDepth  uint64
	PeerQueueSaturated uint64
	SyncOps            uint64
	SyncOrderWaitNanos uint64
	SyncLockWaitNanos  uint64
	SyncDurationNanos  uint64
}

type orderedLocalWrite struct {
	write  LocalWrite
	result chan error
}

type localSyncResult struct {
	err error
}

type RuntimeRecoveryStatus struct {
	State       string
	ReplicaID   string
	SessionID   uint64
	AchievedLSN uint64
	FailureKind string
	FailReason  string
}

// ReplicationVolume is the per-volume fan-out owner. It:
//   - tracks the authoritative replica set (peers) from master
//     assignments;
//   - resequences concurrent local callbacks by global LSN;
//   - dispatches writes and barriers through one bounded FIFO per peer
//     lineage, preserving wire order without holding a whole-volume network
//     lock.
//
// Lifecycle: borrowed LogicalStorage — Provider owns the engine;
// ReplicationVolume must NEVER call store.Close() (BUG-005 discipline).
// Executors created by newExec/newDualExec are owned and stopped here.
// newReplicaSessionIDs starts a replica's session order (a test seam: a
// run against long-lived remote replicas starts it above earlier runs).
var newReplicaSessionIDs = func() *adapter.SessionIDs { return &adapter.SessionIDs{} }

type ReplicationVolume struct {
	volumeID    string
	store       storage.LogicalStorage  // borrowed, NEVER closed by us
	newExec     executorFactory         // test seam; default dials real TCP
	newDualExec dualLaneExecutorFactory // optional dual-lane override; nil = use newExec
	// executorChosen: the executor choice is made (SetDualLaneExecutorFactory
	// or UseLegacyExecutors), one condition of Configured.
	executorChosen bool
	// epochs is this volume's epoch table (nil = none: length checks only).
	// A new peer is counted only when its barrier's (last data epoch, end)
	// is in sync with this table; an entry's identity is (epoch, LSN).
	epochs *transport.EpochTable

	updateMu sync.Mutex // serializes membership replacement with Close
	mu       sync.Mutex // protects membership, lineage, and lifecycle snapshots
	peers    map[string]*ReplicaPeer
	// sessionIDs is each replica's session order, kept across its peers
	// and executors: a peer re-added (a lineage change) continues it.
	sessionIDs map[string]*adapter.SessionIDs
	// requireAttest: peers count toward write ACKs only while their barrier
	// store is the one the master recorded (RequireAttestedStores).
	requireAttest         bool
	executors             map[string]*transport.BlockExecutor
	peerQueues            map[string]*peerWorkQueue
	peerQueueDepth        int
	closed                bool
	membershipUpdating    bool
	lastAppliedGeneration uint64         // monotonic guard; 0 means "no generation applied yet"
	durabilityMode        DurabilityMode // set via SetDurabilityMode; default is BestEffort

	// replayedGens counts UpdateReplicaSet calls dropped as stale
	// (generation > 0 && generation <= lastAppliedGeneration).
	replayedGens atomic.Uint64

	// Write/sync counters expose snapshot, dispatch, queue, and ACK costs.
	writeOps      atomic.Uint64
	writeWait     atomic.Uint64
	writeFanout   atomic.Uint64
	writeAckWait  atomic.Uint64
	queueMaxDepth atomic.Uint64
	queueFull     atomic.Uint64
	syncOps       atomic.Uint64
	syncOrderWait atomic.Uint64
	syncWait      atomic.Uint64
	syncDuration  atomic.Uint64

	orderMu     sync.Mutex
	nextShipLSN uint64

	// epochStartLSN is the own-epoch entry the primary wrote before it
	// served (WriteEpochStart); no Sync is acknowledged below it.
	// epochStartEpoch is the epoch it was written for.
	epochStartLSN, epochStartEpoch uint64
	epochStartAcked                bool // a Sync covering epochStartLSN was acknowledged

	// startMu serializes WriteEpochStart (its two callers, the readiness
	// replay and the assignment stream, may run at once) with the release
	// of the hold it installs. confirmWG joins the background barriers
	// (confirmEpochStart) on Close.
	startMu   sync.Mutex
	confirmWG sync.WaitGroup

	// localSyncs counts the local store Syncs Sync has started and not seen
	// return (a timed-out acknowledgement wait leaves its local Sync
	// running).
	localSyncs atomic.Int64

	// testAfterEpochStartPublish, when set (tests), runs right after an
	// epoch start is published.
	testAfterEpochStartPublish func()

	// membershipSerial counts membership replacements, generation 0
	// included; it moves when a replacement starts (before any peer is
	// detached), so a barrier issued to the old membership is recognisable.
	membershipSerial uint64

	inflightLSN uint64
	pending     map[uint64]*orderedLocalWrite
	draining    bool
	orderClosed bool
	progress    chan struct{}
	lifecycle   context.Context
	cancel      context.CancelFunc

	// Probe loop integration. Set once via ConfigureProbeLoop;
	// started via StartProbeLoop after primary admit; stopped FIRST
	// during Close (before peer teardown) so an in-flight probe
	// callback never lands on a closed volume / closed peer set.
	// Read+written under v.mu.
	probeLoop   *ProbeLoop
	probeCfg    ProbeLoopConfig // remembered for SetProbeCooldownConfig push-down on UpdateReplicaSet
	probeCfgSet bool            // true after ConfigureProbeLoop succeeds

	// Peer-lifecycle hook. Optional pair of callbacks invoked from
	// UpdateReplicaSet on peer add / remove (including the
	// lineage-bump teardown + recreate path). Used by the host to
	// maintain a per-peer adapter registry in lockstep with the
	// authoritative peer set.
	onPeerAdded   func(*ReplicaPeer)
	onPeerRemoved func(string) // by ReplicaID
}

const promotionSeedBarrierTimeout = 5 * time.Second
const defaultPeerWorkQueueDepth = 1024

// executorFactory lets tests inject a BlockExecutor constructor that
// binds to a specific replica address. Production uses the real
// transport.NewBlockExecutor.
type executorFactory func(store storage.LogicalStorage, replicaAddr string) *transport.BlockExecutor

// dualLaneExecutorFactory is an optional alternative factory used
// when the daemon is started in --recovery-mode=dual-lane. When non-nil,
// `UpdateReplicaSet` calls it instead of `executorFactory` for each new
// peer, giving the factory both the peer's data address AND its
// replica ID so it can construct a BlockExecutor configured for the
// dual-lane recovery package (per docs/recovery-wiring-plan.md §2).
//
// Default (legacy mode): nil; falls back to executorFactory.
type dualLaneExecutorFactory func(store storage.LogicalStorage, replicaAddr, replicaID string) *transport.BlockExecutor

// NewReplicationVolume constructs a per-volume fan-out coordinator.
// The returned volume borrows store — it is a read-only handle from
// the volume's perspective and is never closed here (Provider owns
// the engine).
//
// Called by: DurableProvider / Host composition root at volume
// lifecycle start, after LogicalStorage is recovered and ready.
// Owns: the peers map; all *ReplicaPeer and BlockExecutor lifecycles;
// the LSN resequencer and lineage-scoped work queues.
// Borrows: store (LogicalStorage). Provider owns engine lifecycle;
// ReplicationVolume MUST NOT call store.Close() (BUG-005).
func NewReplicationVolume(volumeID string, store storage.LogicalStorage) *ReplicationVolume {
	lifecycle, cancel := context.WithCancel(context.Background())
	return &ReplicationVolume{
		volumeID:       volumeID,
		store:          store,
		newExec:        transport.NewBlockExecutor,
		peers:          make(map[string]*ReplicaPeer),
		sessionIDs:     make(map[string]*adapter.SessionIDs),
		executors:      make(map[string]*transport.BlockExecutor),
		peerQueues:     make(map[string]*peerWorkQueue),
		peerQueueDepth: defaultPeerWorkQueueDepth,
		durabilityMode: DurabilityBestEffort, // zero value; explicit for clarity
		nextShipLSN:    store.NextLSN(),
		pending:        make(map[uint64]*orderedLocalWrite),
		progress:       make(chan struct{}),
		lifecycle:      lifecycle,
		cancel:         cancel,
	}
}

// SetDualLaneExecutorFactory injects the dual-lane BlockExecutor
// constructor so subsequent `UpdateReplicaSet` calls build per-peer
// executors via the recovery package's PrimaryBridge instead of the
// legacy single-lane path. Idempotent; pass nil to revert to legacy.
//
// Caller (cmd/blockvolume) is responsible for:
//   - Building a per-volume `recovery.PeerShipCoordinator` ONCE and
//     capturing it in the closure (so MinPinAcrossActiveSessions
//     reports the true minimum across all peers).
//   - Translating peer.replicaAddr (data port) → dual-lane port via
//     deployment convention.
//   - Starting the local dual-lane listener (see
//     `recovery.AcceptDualLaneLoop`).
//
// MUST be called BEFORE the first `UpdateReplicaSet` so the very
// first peer is built with the right factory; later switches DO NOT
// retroactively re-construct existing peers.
//
// Per docs/recovery-wiring-plan.md §3 (lifecycle alignment) — mode is
// exclusive: tests don't mix legacy and dual-lane on the same volume.
func (v *ReplicationVolume) SetDualLaneExecutorFactory(f func(store storage.LogicalStorage, replicaAddr, replicaID string) *transport.BlockExecutor) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.newDualExec = f
	v.executorChosen = true
}

// UseLegacyExecutors records that this volume's peers use the legacy
// executor (no dual-lane factory): the executor choice is made, one
// condition of Configured.
func (v *ReplicationVolume) UseLegacyExecutors() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.executorChosen = true
}

// ErrNotConfigured is a replication volume published before it is complete.
var ErrNotConfigured = errors.New("replication: volume not configured")

// Configured reports nil once the volume is complete for publication to a
// host: its executor choice is made (SetDualLaneExecutorFactory or
// UseLegacyExecutors) and its epoch table installed (SetEpochTable). A fact
// replayed at the publication builds its peers with that factory and starts
// its epoch against that table; otherwise it names what is missing.
func (v *ReplicationVolume) Configured() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	var missing []string
	if !v.executorChosen {
		missing = append(missing, "executor factory")
	}
	if v.epochs == nil {
		missing = append(missing, "epoch table")
	}
	if len(missing) > 0 {
		return fmt.Errorf("%w: %s not installed", ErrNotConfigured, strings.Join(missing, ", "))
	}
	return nil
}

// SetDurabilityMode configures the per-volume write and Sync
// acknowledgement semantic. Safe to call at any time; each operation uses the
// mode captured with its membership snapshot.
//
// Called by: Host / Provider composition root at volume lifecycle
// start, or on operator reconfiguration.
// Owns: durabilityMode field under v.mu.
// Borrows: nothing.
// SetEpochTable installs the volume's epoch table (the replica listener's).
// Call before the first UpdateReplicaSet.
func (v *ReplicationVolume) SetEpochTable(t *transport.EpochTable) {
	v.mu.Lock()
	v.epochs = t
	v.mu.Unlock()
}

// EpochTableStatus is the volume's epoch table as the promotion probe reads it.
type EpochTableStatus struct {
	Rows    []transport.EpochRow
	Invalid bool // a recovery left the table without a known history
	Present bool // the volume keeps a table at all
}

// EpochTableStatus reports the volume's epoch table.
func (v *ReplicationVolume) EpochTableStatus() EpochTableStatus {
	v.mu.Lock()
	t := v.epochs
	v.mu.Unlock()
	if t == nil {
		return EpochTableStatus{}
	}
	return EpochTableStatus{Rows: t.Rows(), Invalid: t.Invalid(), Present: true}
}

// LocalPrimaryEvidence is this volume's epoch table and durable end, as a
// primary line's target checks them before adopting the role.
func (v *ReplicationVolume) LocalPrimaryEvidence() (EpochTableStatus, uint64, error) {
	// Sync first, then read the table: a row appended in between is then
	// read with an end that already covers it (never an old row with a
	// newer end).
	end, err := v.store.Sync()
	st := v.EpochTableStatus()
	return st, end, err
}

// WriteEpochStart writes the primary's first entry of its own epoch before
// it serves (PromoSelect W2). A guest Sync must not be acknowledged through
// inherited entries alone: an inherited entry acknowledged before any entry
// of this epoch can be outranked, at the next failover, by another
// survivor's longer tail of a later failed epoch (Raft's figure 8). Every
// Sync targets at least this entry (Sync), so an acknowledgement implies an
// entry of this epoch on K replicas.
//
// There is no WAL entry without guest data, so the entry rewrites LBA 0
// with its current bytes (zeros when it was never written or is trimmed):
// the guest's data is unchanged, and it ships as an ordinary entry of this
// epoch, which creates the epoch's row on the replicas.
//
// Until the entry is acknowledged on K replicas, the store's checkpoint is
// held below the entry (at most the inherited end, where the survivors
// stand), so a survivor that attaches after a flush is caught up from the
// WAL rather than rebuilt (the default recovery mode refuses a rebuild).
// The hold is installed before the entry is written, under the store's
// checkpoint leader role, so no checkpoint can pass it. On a restart into
// the same epoch the entry may already be checkpointed: nothing is held
// then, and the Sync floor still needs the entry on K replicas, so nothing
// is acknowledged until survivors without it are rebuilt. The acknowledgement is a guest Sync covering the
// entry, or the volume's own barrier to the entry, retried in the
// background until it is acknowledged, so a guest that never syncs does
// not pin the checkpoint.
//
// It is skipped when the store holds no entry at all (nothing is
// inherited, synced or not, so the first guest write is this epoch's first
// entry; a volume's creation writes nothing before its replicas' stores
// are learned), when the epoch already has an entry at or below the
// durable end (a restart into the same epoch after it wrote; that entry
// becomes the Sync floor and is confirmed the same way) or was written for
// this epoch by this process. A row reserved above the end
// (a crash between the row and its entry) gets the entry at that LSN, or the
// admission is refused. It returns the entry's LSN (0 when skipped); the entry is
// locally durable when it returns. A peer that cannot take it now is not an
// error here: the entry is in the log and a Sync needs it on K replicas.
// Caller: the host's primary admission, before any guest write or Sync is
// admitted.
func (v *ReplicationVolume) WriteEpochStart(ctx context.Context, epoch uint64) (uint64, error) {
	v.startMu.Lock()
	defer v.startMu.Unlock()
	if v.lifecycle.Err() != nil {
		return 0, fmt.Errorf("replication: epoch %d start: volume %s closed", epoch, v.volumeID)
	}
	end, err := v.store.Sync()
	if err != nil {
		return 0, fmt.Errorf("replication: epoch %d start: local sync: %w", epoch, err)
	}
	if v.store.NextLSN() == 1 {
		return 0, nil // no entry at all
	}
	v.mu.Lock()
	t, done := v.epochs, v.epochStartEpoch == epoch
	v.mu.Unlock()
	if done {
		return 0, nil
	}
	// The entry's epoch is recorded by the epoch table: without it, the
	// entry would carry no epoch, and nothing is written.
	if t == nil {
		return 0, fmt.Errorf("replication: epoch %d start: no epoch table installed", epoch)
	}
	// The row is made durable before its entries (EpochTable.Note), so a
	// crash can leave this epoch's row reserved above the recovered end
	// with no entry: the entry is then written at the reserved LSN. A row at
	// or below the end has an entry of this epoch; it is not written again,
	// but every Sync still has to cover it.
	var reserved uint64
	for _, r := range t.Rows() {
		if r.Epoch != epoch {
			continue
		}
		if r.FirstLSN <= end {
			// The hold is installed before the start is published (a release
			// decides from the published start, without the start lock: one
			// landing in between must find the hold to remove).
			if !v.holdCheckpointBelow(epochStartHoldFor(r.FirstLSN)) {
				// Already checkpointed: nothing to hold. The Sync floor
				// still needs the entry on K replicas.
				v.cancelCheckpointHold(r.FirstLSN)
				log.Printf("replication: volume %s epoch %d start entry lsn=%d already checkpointed; no hold (a Sync still needs it on K replicas)", v.volumeID, epoch, r.FirstLSN)
			}
			v.mu.Lock()
			if r.FirstLSN > v.epochStartLSN {
				v.epochStartLSN = r.FirstLSN
			}
			v.epochStartEpoch = epoch
			v.epochStartAcked = false
			v.mu.Unlock()
			if h := v.testAfterEpochStartPublish; h != nil {
				h()
			}
			v.startConfirm(epoch, r.FirstLSN)
			return 0, nil
		}
		reserved = r.FirstLSN
	}
	rw, ok := v.store.(storage.BlockRewriter)
	if !ok {
		return 0, fmt.Errorf("replication: epoch %d start: the store cannot rewrite a block atomically", epoch)
	}
	next := v.store.NextLSN()
	// A reserved row must get the entry at its LSN: refused before anything
	// is held or written when the next LSN is another.
	if reserved != 0 && reserved != next {
		return 0, fmt.Errorf("replication: epoch %d start: the epoch's reserved first lsn %d is not the next lsn %d", epoch, reserved, next)
	}
	// Held before the write, under the checkpoint leader role, so no flush
	// can checkpoint past the entry. The checkpoint cannot be at or past an
	// entry not yet written; if it is, the store is not what it claims.
	if !v.holdCheckpointBelow(epochStartHoldFor(next)) {
		v.cancelCheckpointHold(next)
		return 0, fmt.Errorf("replication: epoch %d start: the checkpoint is at or past the next lsn %d", epoch, next)
	}
	// One atomic store step: a guest write to LBA 0 lands before it (copied)
	// or after it (newer), never between its read and its append. A reserved
	// row is checked inside it: refused, with nothing appended, when a write
	// took the reserved LSN since the check above.
	lsn, data, err := rw.RewriteBlock(ctx, 0, reserved)
	if err != nil {
		v.cancelCheckpointHold(next) // nothing appended
		return 0, fmt.Errorf("replication: epoch %d start: rewrite LBA 0: %w", epoch, err)
	}
	if lsn != next {
		// A guest write took the LSN in between: hold the entry's own LSN.
		v.holdCheckpointBelow(epochStartHoldFor(lsn))
		v.cancelCheckpointHold(next)
	}
	if err := v.Observe(ctx, 0, lsn, data); err != nil {
		log.Printf("replication: volume %s epoch %d start entry lsn=%d not shipped now: %v (it is in the log; a Sync needs it on K replicas)", v.volumeID, epoch, lsn, err)
	}
	if _, err := v.store.Sync(); err != nil {
		return 0, fmt.Errorf("replication: epoch %d start: local sync of lsn %d: %w", epoch, lsn, err)
	}
	v.mu.Lock()
	if lsn > v.epochStartLSN {
		v.epochStartLSN = lsn
	}
	v.epochStartEpoch = epoch
	v.epochStartAcked = false
	v.mu.Unlock()
	if h := v.testAfterEpochStartPublish; h != nil {
		h()
	}
	v.startConfirm(epoch, lsn)
	return lsn, nil
}

// epochStartConfirmInterval paces the volume's own barrier to its
// epoch-start entry (confirmEpochStart).
const epochStartConfirmInterval = 500 * time.Millisecond

// startConfirm starts the volume's own barrier to the epoch-start entry
// (confirmEpochStart), owned by the volume: cancelled and joined on Close.
func (v *ReplicationVolume) startConfirm(epoch, lsn uint64) {
	v.confirmWG.Add(1)
	go func() {
		defer v.confirmWG.Done()
		v.confirmEpochStart(epoch, lsn)
	}()
}

// confirmEpochStart issues the volume's own barrier to the epoch-start entry
// (a Sync with no guest data) until an acknowledgement that counts releases
// the checkpoint hold (Sync); it stops then, when a later epoch starts, or
// when the volume closes.
func (v *ReplicationVolume) confirmEpochStart(epoch, lsn uint64) {
	t := time.NewTicker(epochStartConfirmInterval)
	defer t.Stop()
	for {
		v.mu.Lock()
		done := v.closed || v.epochStartAcked || v.epochStartEpoch != epoch
		v.mu.Unlock()
		if done || v.lifecycle.Err() != nil {
			return
		}
		// At most one local Sync of this loop unfinished at a time: a Sync
		// whose acknowledgement wait timed out may leave its local Sync
		// running.
		if v.localSyncs.Load() == 0 {
			ctx, cancel := context.WithTimeout(v.lifecycle, 5*time.Second)
			_ = v.Sync(ctx, lsn) // releases the hold when the acknowledgement counts
			cancel()
		}
		select {
		case <-v.lifecycle.Done():
			return
		case <-t.C:
		}
	}
}

// epochStartHoldFor is the checkpoint hold for an epoch-start entry at
// start: the checkpoint stays below the entry.
func epochStartHoldFor(start uint64) uint64 { return start }

// holdCheckpointBelow holds the store's checkpoint below lsn, when the store
// has a checkpoint, and reports whether the published checkpoint is below
// it (a checkpoint already at or past lsn is not lowered).
func (v *ReplicationVolume) holdCheckpointBelow(lsn uint64) bool {
	if h, ok := v.store.(storage.CheckpointHolder); ok {
		return h.HoldCheckpointBelow(lsn) < lsn
	}
	return true
}

// releaseCheckpointHold releases, after an acknowledgement through the
// epoch-start entry at start, the holds at or below it; a later epoch's
// hold, set after this release was decided, stays.
func (v *ReplicationVolume) releaseCheckpointHold(start uint64) {
	if h, ok := v.store.(storage.CheckpointHolder); ok {
		h.ReleaseCheckpointHold(epochStartHoldFor(start))
	}
}

// cancelCheckpointHold withdraws exactly the provisional hold for an entry
// at start that no acknowledgement covers (not appended, already
// checkpointed, or moved to another LSN); every other hold stays.
func (v *ReplicationVolume) cancelCheckpointHold(start uint64) {
	if h, ok := v.store.(storage.CheckpointHolder); ok {
		h.CancelCheckpointHold(epochStartHoldFor(start))
	}
}

// reconcilePeer asks the peer for its (last data epoch, end) in a barrier
// and answers from the epoch table: in sync, diverged (entries this primary
// never had), or neither (behind, or no answer).
//
// The live lane goes on from the end that the peer reports, before the peer is
// Healthy (seen: its degrades when the heal began; see ReplicaPeer.live). A
// peer that lacks the last entries is sent them and asked again. While a guest
// writes there always are some: a recovery session ends at its cut, and a write
// is in the store before it is on its way to the peer.
//
// A Healthy peer is asked only for what its lane has sent. The writes after
// that follow without the heal, and nothing keeps the log for them.
//
// A peer that ends above this store has entries that this primary never had. The
// store is read before the barrier: the guest's next writes take those LSNs. What
// the lane sent the peer meanwhile, on the barrier's connection, is this
// primary's all the same.
func (v *ReplicationVolume) reconcilePeer(ctx context.Context, peer *ReplicaPeer, seen uint64) (inSync, diverged bool, reason string) {
	if _, err := v.store.Sync(); err != nil {
		return false, false, fmt.Sprintf("local sync: %v", err)
	}
	epoch := peer.Target().Epoch
	// One turn of the peer's worker: every write that it has handled is at or
	// below head, and those after it find the lane open.
	var end uint64
	ack, err := peer.exchange(ctx, func(ctx context.Context) (transport.BarrierAck, error) {
		_, _, end = v.store.Boundaries()
		head := end
		if sent, ok := peer.laneEnd(); ok {
			head = sent
		}
		onLane := peer.liveLaneOn()
		ack, err := peer.barrier(ctx, head)
		if err == nil && ack.AchievedLSN > end {
			replicaID := peer.Target().ReplicaID
			if peer.executor.HasRecoverySession(replicaID) {
				return ack, errors.New("a recovery session has begun")
			}
			if !onLane || ack.AchievedLSN > peer.executor.WalShipperFor(replicaID).Cursor() {
				return ack, errDivergentTail
			}
		}
		if err == nil && v.liveLaneMayFollow(ack, head, epoch) {
			if err := peer.resumeLive(ack.AchievedLSN, head, seen); err != nil {
				return ack, err
			}
			if ack.AchievedLSN < head {
				ack, err = peer.barrier(ctx, head)
			}
		}
		if err == nil && ack.AchievedLSN < head {
			err = fmt.Errorf("%w: achieved %d below head %d", ErrBarrierBelowTargetLSN, ack.AchievedLSN, head)
		}
		return ack, err
	})
	if errors.Is(err, errDivergentTail) {
		return false, true, fmt.Sprintf("%v (end %d above this store's %d)", err, ack.AchievedLSN, end)
	}
	if err != nil && !errors.Is(err, ErrBarrierBelowTargetLSN) {
		return false, false, fmt.Sprintf("barrier: %v", err)
	}
	if shared, ok := v.epochs.SharedEnd(ack.LastDataEpoch, ack.LastDataFirstLSN, ack.AchievedLSN); !ok {
		return false, true, fmt.Sprintf("divergent (last data epoch %d, end %d; shared up to %d)", ack.LastDataEpoch, ack.AchievedLSN, shared)
	}
	if err != nil {
		return false, false, err.Error()
	}
	return true, false, ""
}

// liveLaneMayFollow reports whether the live lane may go on from what a peer
// attached at epoch reports: its entries are this primary's, and those that it
// lacks, up to head, are of that epoch. A live entry is stamped with the peer's
// epoch: a peer that ends in an older one lacks entries that are not of it, and
// only a recovery session carries those.
func (v *ReplicationVolume) liveLaneMayFollow(ack transport.BarrierAck, head, epoch uint64) bool {
	if v.epochs.LastEpoch() > epoch || (ack.AchievedLSN < head && ack.LastDataEpoch != epoch) {
		return false
	}
	_, shared := v.epochs.SharedEnd(ack.LastDataEpoch, ack.LastDataFirstLSN, ack.AchievedLSN)
	return shared
}

// errDivergentTail is reconcilePeer's: the peer ends above what this primary has.
var errDivergentTail = errors.New("divergent tail")

// markDiverged takes a peer whose entries are not this primary's out of
// every count: degraded, then NeedsRebuild, which nothing heals but a rebuild.
func markDiverged(peer *ReplicaPeer, reason string) {
	peer.Invalidate(reason)
	peer.SetState(ReplicaNeedsRebuild)
}

func (v *ReplicationVolume) SetDurabilityMode(mode DurabilityMode) {
	v.mu.Lock()
	v.durabilityMode = mode
	v.mu.Unlock()
}

// DurabilityMode returns the currently-configured mode. Read-only
// accessor for tests and diagnostics.
func (v *ReplicationVolume) DurabilityMode() DurabilityMode {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.durabilityMode
}

// Sync queues one barrier behind every write through targetLSN, runs the local
// fsync in parallel, and applies the configured acknowledgement policy. The
// membership mutex is held only long enough to snapshot lineage-scoped queues.
// A sync-quorum call may return after the local fsync plus enough peer barriers
// succeed; queued work for a slow non-quorum peer continues in its own FIFO.
func (v *ReplicationVolume) Sync(ctx context.Context, targetLSN uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	start := time.Now()
	// A Sync covers the primary's own-epoch entry: its barrier reaches at
	// least that entry on K replicas before anything is acknowledged.
	v.mu.Lock()
	if targetLSN < v.epochStartLSN {
		targetLSN = v.epochStartLSN
	}
	v.mu.Unlock()
	orderStart := time.Now()
	if err := v.waitUntilShipped(ctx, targetLSN); err != nil {
		return err
	}
	v.syncOrderWait.Add(replicationDurationNanos(time.Since(orderStart)))
	// A full peer queue is waited on here, before v.mu (see
	// waitForPeerCapacity); the barrier still follows every write up to
	// targetLSN, all of them dispatched before waitUntilShipped returned. The
	// caller's cancellation ends the wait without degrading the peer.
	if err := v.waitForPeerCapacity(ctx); err != nil {
		return err
	}
	lockStart := time.Now()
	v.mu.Lock()
	v.syncOps.Add(1)
	v.syncWait.Add(replicationDurationNanos(time.Since(lockStart)))
	if v.closed {
		v.mu.Unlock()
		return fmt.Errorf("replication: Sync: volume %s closed", v.volumeID)
	}
	if v.membershipUpdating {
		v.mu.Unlock()
		return refuseForNow("replication: Sync: volume %s membership transition in progress", v.volumeID)
	}
	mode := v.durabilityMode
	// After a replicated admission (an epoch-start entry), a sync mode with
	// no peer attached would count zero acknowledgements as K: refused.
	if mode != DurabilityBestEffort && v.epochStartLSN != 0 && len(v.peerQueues) == 0 {
		v.mu.Unlock()
		return refuseForNow("replication: Sync: volume %s has no peer to acknowledge in %s", v.volumeID, mode)
	}
	membership := v.membershipSerial
	localResult := make(chan localSyncResult, 1)
	v.localSyncs.Add(1)
	go func() {
		defer v.localSyncs.Add(-1)
		_, err := v.store.Sync()
		localResult <- localSyncResult{err: err}
	}()

	peerCount := len(v.peerQueues)
	results := make(chan peerWorkResult, peerCount)
	work := peerWork{kind: peerWorkBarrier, targetLSN: targetLSN, result: results}
	onErr := func(q *peerWorkQueue, err error) { // under v.mu
		v.observeQueueError(err)
		results <- peerWorkResult{peerID: q.peerID, err: err}
		v.replaceTerminalPeerQueueLocked(q.peerID, q)
	}
	full := v.tryEnqueueAllLocked(work, onErr)
	v.mu.Unlock()
	v.retryFullEnqueues(ctx, full, work, results, onErr)
	defer func() {
		v.syncDuration.Add(replicationDurationNanos(time.Since(start)))
	}()
	if err := waitForSyncAcks(ctx, mode, targetLSN, peerCount, localResult, results); err != nil {
		return err
	}
	v.releaseAfterAck(targetLSN, mode, peerCount, membership)
	return nil
}

// releaseAfterAck releases the epoch-start hold after an acknowledged Sync
// to targetLSN, if that acknowledgement counts: it covers the entry, a peer
// took part (in a replicated mode), and the membership it went to is still
// the current one, with no replacement in progress (a barrier issued to
// the old peers proves nothing about the new). It does not wait for an epoch
// start in progress (which holds startMu across store I/O): the decision is
// taken under v.mu, and the release through the decided entry's LSN leaves
// any later epoch's hold, set meanwhile, in place.
func (v *ReplicationVolume) releaseAfterAck(targetLSN uint64, mode DurabilityMode, peerCount int, membership uint64) {
	v.mu.Lock()
	epochStart := v.epochStartLSN
	release := epochStart != 0 && targetLSN >= epochStart && !v.epochStartAcked &&
		(mode == DurabilityBestEffort || peerCount > 0) &&
		v.membershipSerial == membership && !v.membershipUpdating
	if release {
		v.epochStartAcked = true
	}
	v.mu.Unlock()
	if release {
		v.releaseCheckpointHold(epochStart)
	}
}

// UpdateReplicaSet applies the authoritative replica set from a master
// assignment event. Adds new peers, removes deleted ones, and tears
// down + recreates peers whose lineage (Epoch / EndpointVersion) has
// bumped. Lineage-bump tear-down is the current shape; in-place
// lineage update on existing peers is a future refinement when
// recovery sessions thread through.
//
// Generation rule:
//   - generation == 0: unversioned apply. Peer map IS mutated, but
//     lastAppliedGeneration is NOT advanced. Intended for test /
//     fake-master use only; production master MUST emit >= 1.
//   - generation > 0 && generation > lastAppliedGeneration: apply and
//     advance lastAppliedGeneration.
//   - generation > 0 && generation <= lastAppliedGeneration: stale
//     replay. Peer map NOT mutated; replayedGens counter increments;
//     debug log emits a peer-ID-set delta diff for forensics. Returns
//     nil (idempotent replay is success, not error — consistent with
//     Ship's epoch-== silent-drop pattern).
//     The same generation may still attach a peer it did not name before;
//     it never removes one.
//
// The empty-peer-set case (targets == [] with any generation) flows
// through the same teardown path as N → M-1 removal, just iterated to
// completion. No special branch. Standalone / RF=1 / operator-drained
// volumes are legal authoritative state.
//
// Called by: Host authority-callback path, on every assignment event
// that carries a replica-set delta.
// Owns: peers map mutations under v.mu; *ReplicaPeer lifecycle (New
// on add, Close on remove / lineage bump); the per-peer BlockExecutor
// created via newExec; the lastAppliedGeneration monotonic guard.
// Borrows: targets slice — caller retains; we read-only copy the
// fields we need.
func (v *ReplicationVolume) UpdateReplicaSet(generation uint64, targets []ReplicaTarget) error {
	v.updateMu.Lock()
	defer v.updateMu.Unlock()

	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return fmt.Errorf("replication: UpdateReplicaSet: volume %s closed", v.volumeID)
	}

	// Generation guard (three-way rule).
	if generation > 0 && generation <= v.lastAppliedGeneration {
		v.replayedGens.Add(1)
		var learn []*ReplicaPeer
		if generation == v.lastAppliedGeneration {
			var err error
			if learn, err = v.attachLatePeersLocked(targets); err != nil {
				v.mu.Unlock()
				return err
			}
		}
		// Log peer-ID-set delta for forensics (Q2 binding — IDs only,
		// not full target structs). `had` is the current in-memory
		// peer ID set; `got` is the incoming set. Equal sets are the
		// normal replay case; unequal sets indicate a master-side
		// oddity worth a grep.
		// The master's store record for a peer may change without a new
		// generation (it records a rebuilt replica's store): apply it.
		v.applyExpectedStoresLocked(targets)
		had := peerIDSet(v.peers)
		got := targetIDSet(targets)
		if !stringSetEqual(had, got) {
			log.Printf("replication: volume %s stale-gen replay (gen=%d, lastApplied=%d) with differing peers — had=%s got=%s",
				v.volumeID, generation, v.lastAppliedGeneration,
				formatIDSet(had), formatIDSet(got))
		}
		v.mu.Unlock()
		v.learnPeerStores(learn)
		return nil
	}

	want := make(map[string]ReplicaTarget, len(targets))
	for _, t := range targets {
		if t.ReplicaID == "" {
			v.mu.Unlock()
			return fmt.Errorf("replication: UpdateReplicaSet: empty ReplicaID in targets")
		}
		want[t.ReplicaID] = t
	}

	membershipChanged := len(want) != len(v.peers)
	if !membershipChanged {
		for id, peer := range v.peers {
			target, keep := want[id]
			current := peer.Target()
			if !keep ||
				current.Epoch != target.Epoch ||
				current.EndpointVersion != target.EndpointVersion ||
				current.DataAddr != target.DataAddr {
				membershipChanged = true
				break
			}
		}
	}
	v.membershipUpdating = membershipChanged
	if membershipChanged {
		v.membershipSerial++
	}

	// Detach removed and lineage-replaced peers while holding membership
	// state, then stop their executors without v.mu. Replacements are not
	// admitted until the old executor has fully released the borrowed
	// store.
	executorsToStop := make([]*transport.BlockExecutor, 0, len(v.peers))
	for id, peer := range v.peers {
		target, keep := want[id]
		if keep {
			current := peer.Target()
			if current.Epoch == target.Epoch &&
				current.EndpointVersion == target.EndpointVersion &&
				current.DataAddr == target.DataAddr {
				continue
			}
		}
		v.closePeerQueueLocked(id)
		_ = peer.Close()
		if executor := v.detachExecutorLocked(id); executor != nil {
			executorsToStop = append(executorsToStop, executor)
		}
		delete(v.peers, id)
		if v.onPeerRemoved != nil {
			v.onPeerRemoved(id)
		}
	}
	v.mu.Unlock()
	for _, executor := range executorsToStop {
		executor.Stop()
	}

	v.mu.Lock()
	addedPeers := make([]*ReplicaPeer, 0, len(want))
	for id, t := range want {
		if _, exists := v.peers[id]; exists {
			continue
		}
		peer, err := v.attachPeerLocked(t)
		if err != nil {
			v.mu.Unlock()
			return err
		}
		addedPeers = append(addedPeers, peer)
	}

	learn := v.seedNewPeerLiveCursorsLocked(addedPeers)
	v.applyExpectedStoresLocked(targets)

	// Advance the monotonic guard only for real (non-zero) generations.
	if generation > 0 {
		v.lastAppliedGeneration = generation
	}
	v.membershipUpdating = false
	v.mu.Unlock()
	v.learnPeerStores(learn)
	return nil
}

// attachPeerLocked creates and installs the peer of target t with its
// executor. Caller holds v.mu.
func (v *ReplicationVolume) attachPeerLocked(t ReplicaTarget) (*ReplicaPeer, error) {
	id := t.ReplicaID
	var executor *transport.BlockExecutor
	if v.newDualExec != nil {
		executor = v.newDualExec(v.store, t.DataAddr, id)
	} else {
		executor = v.newExec(v.store, t.DataAddr)
	}
	ids, ok := v.sessionIDs[id]
	if !ok {
		ids = newReplicaSessionIDs()
		v.sessionIDs[id] = ids
	}
	executor.UseSessionIDs(ids)
	peer, err := newReplicaPeer(t, executor, v.peerQueueDepth)
	if err != nil {
		executor.Stop()
		return nil, fmt.Errorf("replication: UpdateReplicaSet: add peer %s: %w", id, err)
	}
	peer.setOnHealthy(func() {
		v.resetTerminalPeerQueue(peer)
	})
	if v.requireAttest {
		peer.setRequireAttest()
	}
	if v.epochs != nil {
		peer.setReconcile(func(ctx context.Context, seen uint64) (bool, bool, string) { return v.reconcilePeer(ctx, peer, seen) })
		executor.SetEpochTable(v.epochs)
	}
	// Push the volume-level probe cooldown config onto the fresh
	// peer. A new peer (whether first add or post-lineage-bump
	// recreate) starts with cooldown reset to defaults; the prior
	// peer's cooldown state cannot leak across the lineage
	// boundary because that state lived on the now-closed
	// *ReplicaPeer.
	if v.probeCfgSet {
		peer.SetProbeCooldownConfig(PeerProbeCooldown{
			Base: v.probeCfg.CooldownBase,
			Cap:  v.probeCfg.CooldownCap,
		})
	}
	v.peers[id] = peer
	v.executors[id] = executor
	v.peerQueues[id] = peer.queue
	// Notify peer-lifecycle hook AFTER the peer is installed in
	// the map so the host's registry can construct the per-peer
	// adapter and prime it with the peer's identity.
	if v.onPeerAdded != nil {
		v.onPeerAdded(peer)
	}
	return peer, nil
}

// attachLatePeersLocked attaches the targets that are not peers yet: the
// master names a replica it had no fresh heartbeat and no published line of
// only once it reports, without a new generation. Such a peer missed the
// writes so far, so it starts degraded and the probe loop brings it up to
// date. In an empty volume it missed none, and a probe has nothing to compare:
// it starts like any new peer. It returns the peers whose store is to be
// learned. Caller holds v.mu.
func (v *ReplicationVolume) attachLatePeersLocked(targets []ReplicaTarget) ([]*ReplicaPeer, error) {
	var learn []*ReplicaPeer
	for _, t := range targets {
		if _, attached := v.peers[t.ReplicaID]; attached || t.ReplicaID == "" {
			continue
		}
		peer, err := v.attachPeerLocked(t)
		if err != nil {
			return nil, err
		}
		v.membershipSerial++
		if _, _, head := v.store.Boundaries(); head > 0 {
			peer.Invalidate("reported after the line was adopted")
		} else if v.requireAttest {
			learn = append(learn, peer)
		}
	}
	return learn, nil
}

// learnPeerStores runs a barrier at LSN 0 to each peer, in parallel and
// without v.mu (only the UpdateReplicaSet call waits, at most one barrier
// timeout): the answer carries the peer's store. A peer that does not answer
// is degraded like any failed barrier; its store is learned at the barrier
// that heals it.
func (v *ReplicationVolume) learnPeerStores(peers []*ReplicaPeer) {
	for _, peer := range peers {
		go v.learnPeerStore(peer)
	}
}

// learnPeerStore retries learnStore with a growing pause (up to
// storeLearnMaxPause) until the peer's store is known, or the peer is
// closed, replaced or no longer Healthy (a heal's barrier then teaches it),
// or the volume closes. Nothing waits for it.
func (v *ReplicationVolume) learnPeerStore(peer *ReplicaPeer) {
	pause := storeLearnFirstPause
	for attempt := 1; ; attempt++ {
		if !peer.learningStore() {
			return
		}
		q, ok := v.peerQueueFor(peer)
		if !ok {
			return
		}
		if v.learnThroughQueue(q) {
			return
		}
		if attempt == 1 || attempt%20 == 0 {
			log.Printf("replication: volume %s peer=%s store not learned yet (attempt %d); retrying", v.volumeID, peer.Target().ReplicaID, attempt)
		}
		time.Sleep(pause)
		if pause *= 2; pause > storeLearnMaxPause {
			pause = storeLearnMaxPause
		}
	}
}

// peerQueueFor returns peer's work queue while peer is still this open
// volume's peer.
func (v *ReplicationVolume) peerQueueFor(peer *ReplicaPeer) (*peerWorkQueue, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	id := peer.Target().ReplicaID
	if v.closed || v.peers[id] != peer || v.peerQueues[id] == nil {
		return nil, false
	}
	return v.peerQueues[id], true
}

// learnThroughQueue runs one store-learning attempt on the peer's queue
// worker (the connection's single writer) and reports whether the store is
// now known. A full or closed queue is an attempt that did not run.
func (v *ReplicationVolume) learnThroughQueue(q *peerWorkQueue) bool {
	result := make(chan peerWorkResult, 1)
	if !q.tryLearnStore(result) {
		return false
	}
	r := <-result
	return r.err == nil && r.eligible
}

// The store-learning retry pauses: short first (a replica that starts a
// moment after the primary), capped so a replica that is down costs one
// barrier attempt per cap.
const (
	storeLearnFirstPause = 100 * time.Millisecond
	storeLearnMaxPause   = 2 * time.Second
)

func (v *ReplicationVolume) closePeerQueueLocked(replicaID string) {
	if q := v.peerQueues[replicaID]; q != nil {
		q.closeAndWait()
		delete(v.peerQueues, replicaID)
	}
}

func (v *ReplicationVolume) detachExecutorLocked(replicaID string) *transport.BlockExecutor {
	executor := v.executors[replicaID]
	delete(v.executors, replicaID)
	return executor
}

func (v *ReplicationVolume) resetTerminalPeerQueue(peer *ReplicaPeer) {
	id := peer.Target().ReplicaID
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed || v.peers[id] != peer {
		return
	}
	v.replaceTerminalPeerQueueLocked(id, v.peerQueues[id])
}

func (v *ReplicationVolume) replaceTerminalPeerQueueLocked(id string, old *peerWorkQueue) *peerWorkQueue {
	if old == nil || v.peerQueues[id] != old || !old.isTerminal() {
		return v.peerQueues[id]
	}
	peer := v.peers[id]
	if peer == nil || v.closed {
		old.closeAndWait()
		delete(v.peerQueues, id)
		return nil
	}
	// Saturation degrades the peer before this call returns. Recovery must
	// close the LSN gap before a fresh queue can accept steady writes.
	if peer.State() != ReplicaHealthy {
		return old
	}
	old.closeAndWait()
	replacement := newPeerWorkQueue(peer, v.peerQueueDepth)
	peer.mu.Lock()
	peer.queue = replacement
	peer.mu.Unlock()
	v.peerQueues[id] = replacement
	return replacement
}

// seedNewPeerLiveCursorsLocked verifies that newly installed peers have
// durably reached this node's local frontier, then seeds their live
// ship cursor so the first post-promotion write starts at frontier+1.
// This is the promoted-primary handoff proof: peers that cannot answer
// the barrier, or answer below the frontier, are degraded and therefore
// cannot satisfy sync-quorum/sync-all write acknowledgement. A peer that
// answers above the frontier holds a divergent old-epoch tail and is
// degraded too (it needs a rebuild, never counts by length).
//
// It returns the peers whose store is still to be learned (a new volume
// where stores are required): the caller runs learnPeerStores on them after
// releasing v.mu.
func (v *ReplicationVolume) seedNewPeerLiveCursorsLocked(peers []*ReplicaPeer) []*ReplicaPeer {
	if len(peers) == 0 {
		return nil
	}
	frontier, err := v.store.Sync()
	if err != nil {
		log.Printf("replication: volume %s live cursor seed skipped: local sync failed: %v",
			v.volumeID, err)
		return nil
	}
	if frontier == 0 {
		// Nothing to seed. Where stores are required, a barrier at 0 still
		// teaches the primary each new peer's store, so it can attest it
		// before any write (a new volume serves nothing until then).
		if v.requireAttest {
			return peers
		}
		return nil
	}
	for _, peer := range peers {
		if peer == nil {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), promotionSeedBarrierTimeout)
		ack, err := peer.Barrier(ctx, frontier)
		cancel()
		if err != nil {
			peer.Invalidate(fmt.Sprintf("promotion seed barrier failed: required=%d err=%v",
				frontier, err))
			log.Printf("replication: volume %s live cursor seed failed peer=%s frontier=%d: %v",
				v.volumeID, peer.Target().ReplicaID, frontier, err)
			continue
		}
		if v.epochs != nil {
			if shared, ok := v.epochs.SharedEnd(ack.LastDataEpoch, ack.LastDataFirstLSN, ack.AchievedLSN); !ok {
				markDiverged(peer, fmt.Sprintf("promotion seed barrier: divergent entries (last data epoch %d, end %d; shared up to %d)",
					ack.LastDataEpoch, ack.AchievedLSN, shared))
				log.Printf("replication: volume %s live cursor seed rejected peer=%s: divergent (epoch %d, end %d) shared to %d",
					v.volumeID, peer.Target().ReplicaID, ack.LastDataEpoch, ack.AchievedLSN, shared)
				continue
			}
		}
		if ack.AchievedLSN < frontier {
			peer.Invalidate(fmt.Sprintf("promotion seed barrier below frontier: achieved=%d required=%d",
				ack.AchievedLSN, frontier))
			log.Printf("replication: volume %s live cursor seed rejected peer=%s achieved=%d required=%d",
				v.volumeID, peer.Target().ReplicaID, ack.AchievedLSN, frontier)
			continue
		}
		if ack.AchievedLSN > frontier {
			// Above this node's frontier the survivor holds entries this
			// node never had: a tail of the old epoch that was never
			// acknowledged. Length is not agreement; it needs a rebuild.
			markDiverged(peer, fmt.Sprintf("promotion seed barrier above frontier: divergent tail achieved=%d frontier=%d",
				ack.AchievedLSN, frontier))
			log.Printf("replication: volume %s live cursor seed rejected peer=%s: divergent tail achieved=%d above frontier=%d",
				v.volumeID, peer.Target().ReplicaID, ack.AchievedLSN, frontier)
			continue
		}
		peer.SeedLiveShipCursor(frontier, "assignment frontier barrier")
	}
	return nil
}

// peerIDSet extracts the set of peer IDs from the current peers map.
// Caller must hold v.mu.
func peerIDSet(peers map[string]*ReplicaPeer) map[string]struct{} {
	out := make(map[string]struct{}, len(peers))
	for id := range peers {
		out[id] = struct{}{}
	}
	return out
}

// targetIDSet extracts the set of replica IDs from an incoming targets
// slice.
func targetIDSet(targets []ReplicaTarget) map[string]struct{} {
	out := make(map[string]struct{}, len(targets))
	for _, t := range targets {
		out[t.ReplicaID] = struct{}{}
	}
	return out
}

// stringSetEqual compares two string sets.
func stringSetEqual(a, b map[string]struct{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if _, ok := b[k]; !ok {
			return false
		}
	}
	return true
}

// formatIDSet renders a string set in deterministic brace form for
// diff logs: {id1,id2} with IDs sorted ascending. Empty → {}.
func formatIDSet(s map[string]struct{}) string {
	if len(s) == 0 {
		return "{}"
	}
	ids := make([]string, 0, len(s))
	for id := range s {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return "{" + strings.Join(ids, ",") + "}"
}

// OnLocalWrite orders one acked local write by its storage-assigned LSN and
// fans it out to every tracked peer.
//
// Caller arrival order is not trusted: concurrent StorageBackend writes can
// allocate LSN N before LSN N+1 but reach this method in the opposite order.
// The resequencer retains owned buffers until every preceding LSN has been
// dispatched to the lineage-scoped peer queues. Each queue then preserves the
// same order independently.
//
// Best-effort semantics: per-peer ship errors are logged and the
// offending peer is marked Degraded (by ReplicaPeer.ShipEntry's own
// error-handling path). A peer error does NOT fail this OnLocalWrite
// call — the remaining peers still receive the entry. Stricter
// durability closure (sync_all / sync_quorum) is layered above this.
//
// Called by: Backend.Write wrapper immediately after
// LogicalStorage.Write returns with the assigned LSN.
// Owns: an immutable copy of w.Data while queued; per-peer error aggregation
// and logging.
func (v *ReplicationVolume) OnLocalWrite(ctx context.Context, w LocalWrite) error {
	req, err := v.enqueueLocalWrite(w)
	if err != nil {
		return err
	}

	select {
	case err := <-req.result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (v *ReplicationVolume) enqueueLocalWrite(w LocalWrite) (*orderedLocalWrite, error) {
	if w.LSN == 0 {
		return nil, errors.New("replication: OnLocalWrite: LSN must be nonzero")
	}
	owned := append([]byte(nil), w.Data...)
	req := &orderedLocalWrite{
		write:  LocalWrite{LBA: w.LBA, Data: owned, LSN: w.LSN},
		result: make(chan error, 1),
	}

	v.orderMu.Lock()
	if v.orderClosed {
		v.orderMu.Unlock()
		return nil, fmt.Errorf("replication: OnLocalWrite: volume %s closed", v.volumeID)
	}
	if w.LSN < v.nextShipLSN {
		next := v.nextShipLSN
		v.orderMu.Unlock()
		return nil, fmt.Errorf("replication: OnLocalWrite: stale LSN %d below next ship LSN %d", w.LSN, next)
	}
	if _, exists := v.pending[w.LSN]; exists {
		v.orderMu.Unlock()
		return nil, fmt.Errorf("replication: OnLocalWrite: duplicate pending LSN %d", w.LSN)
	}
	if w.LSN == v.inflightLSN {
		v.orderMu.Unlock()
		return nil, fmt.Errorf("replication: OnLocalWrite: duplicate in-flight LSN %d", w.LSN)
	}
	v.pending[w.LSN] = req
	leader := !v.draining
	if leader {
		v.draining = true
	}
	v.orderMu.Unlock()

	if leader {
		go v.drainOrderedWrites()
	}
	return req, nil
}

// FenceLocalWrites is storage.LocalWriteFencer's, on the volume's store: this
// host does not number the volume's entries, another replica does.
// AdmitLocalWrites ends it. A store without the fence is left alone.
func (v *ReplicationVolume) FenceLocalWrites() {
	if f, ok := v.store.(storage.LocalWriteFencer); ok {
		f.FenceLocalWrites()
	}
}

// AdmitLocalWrites: see FenceLocalWrites.
func (v *ReplicationVolume) AdmitLocalWrites() {
	if f, ok := v.store.(storage.LocalWriteFencer); ok {
		f.AdmitLocalWrites()
	}
}

// RebaseShipToStore moves the ship order to the store's next LSN, for a
// node taking the primary role after applying entries as a replica.
func (v *ReplicationVolume) RebaseShipToStore() error {
	return v.RebaseShipLSN(v.store.NextLSN())
}

// RebaseShipLSN moves the next LSN to ship forward to lsn. The volume
// orders writes from the store's next LSN, captured when it was built; a
// restored host's frontier seed (its WAL continues at HEAD.remote_lsn+1)
// moves that LSN later, and whoever moves it calls this before the volume
// serves I/O. It is refused while any write is pending or in flight, never
// dropping one, and lsn never moves backwards; equal is a no-op. It moves
// only the ordering cursor: entries already dispatched to peer queues
// carry LSNs below it and are untouched (an RF=1 volume has no peers).
func (v *ReplicationVolume) RebaseShipLSN(lsn uint64) error {
	v.orderMu.Lock()
	defer v.orderMu.Unlock()
	switch {
	case v.orderClosed:
		return fmt.Errorf("replication: RebaseShipLSN: volume %s closed", v.volumeID)
	case len(v.pending) > 0 || v.inflightLSN != 0 || v.draining:
		return fmt.Errorf("replication: RebaseShipLSN(%d): volume %s has %d pending writes (in flight %d)", lsn, v.volumeID, len(v.pending), v.inflightLSN)
	case lsn < v.nextShipLSN:
		return fmt.Errorf("replication: RebaseShipLSN(%d): volume %s would move back from %d", lsn, v.volumeID, v.nextShipLSN)
	case lsn == v.nextShipLSN:
		return nil
	}
	v.nextShipLSN = lsn
	close(v.progress) // Sync waiters re-check against the new LSN
	v.progress = make(chan struct{})
	return nil
}

func (v *ReplicationVolume) drainOrderedWrites() {
	for {
		v.orderMu.Lock()
		if v.orderClosed {
			v.draining = false
			v.orderMu.Unlock()
			return
		}
		req := v.pending[v.nextShipLSN]
		if req == nil {
			v.draining = false
			v.orderMu.Unlock()
			return
		}
		delete(v.pending, v.nextShipLSN)
		v.inflightLSN = req.write.LSN
		v.orderMu.Unlock()

		acks := v.dispatchLocalWrite(req.write)

		v.orderMu.Lock()
		v.inflightLSN = 0
		v.nextShipLSN++
		if !v.orderClosed {
			close(v.progress)
			v.progress = make(chan struct{})
		}
		v.orderMu.Unlock()

		go func(req *orderedLocalWrite, acks writeAckSet) {
			req.result <- v.waitForWriteAcks(v.lifecycle, acks)
		}(req, acks)
	}
}

func (v *ReplicationVolume) waitUntilShipped(ctx context.Context, targetLSN uint64) error {
	for {
		v.orderMu.Lock()
		if targetLSN < v.nextShipLSN {
			v.orderMu.Unlock()
			return nil
		}
		if v.orderClosed {
			v.orderMu.Unlock()
			return fmt.Errorf("replication: Sync: volume %s closed", v.volumeID)
		}
		progress := v.progress
		v.orderMu.Unlock()

		select {
		case <-progress:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type writeAckSet struct {
	mode      DurabilityMode
	rf        int
	peerCount int
	results   <-chan peerWorkResult
	directErr error
}

func (v *ReplicationVolume) dispatchLocalWrite(w LocalWrite) writeAckSet {
	start := time.Now()
	// The one drainer waits here for a full peer queue, before v.mu, so a
	// slow peer delays this write without holding the volume (Sync,
	// membership, status) behind it; closing the volume ends the wait.
	if err := v.waitForPeerCapacity(v.lifecycle); err != nil {
		return writeAckSet{directErr: fmt.Errorf("replication: OnLocalWrite: volume %s: %w", v.volumeID, err)}
	}
	lockStart := time.Now()
	v.mu.Lock()
	v.writeOps.Add(1)
	v.writeWait.Add(replicationDurationNanos(time.Since(lockStart)))
	if v.closed {
		v.mu.Unlock()
		return writeAckSet{directErr: fmt.Errorf("replication: OnLocalWrite: volume %s closed", v.volumeID)}
	}
	if v.membershipUpdating {
		v.mu.Unlock()
		return writeAckSet{directErr: refuseForNow("replication: OnLocalWrite: volume %s membership transition in progress", v.volumeID)}
	}
	mode := v.durabilityMode
	peerCount := len(v.peerQueues)
	results := make(chan peerWorkResult, peerCount)
	work := peerWork{kind: peerWorkWrite, write: w, result: results}
	onErr := func(q *peerWorkQueue, err error) { // under v.mu
		v.observeQueueError(err)
		results <- peerWorkResult{peerID: q.peerID, err: err}
		replacement := v.replaceTerminalPeerQueueLocked(q.peerID, q)
		if replacement != nil && replacement != q {
			shadowDepth, full, shadowErr := replacement.tryEnqueue(peerWork{kind: peerWorkWrite, write: w})
			if full {
				shadowErr = fmt.Errorf("%w: peer %s depth %d", ErrPeerQueueSaturated, q.peerID, v.peerQueueDepth)
			}
			v.observeQueueDepth(shadowDepth)
			if shadowErr != nil {
				v.observeQueueError(shadowErr)
				log.Printf("replication: retained write enqueue failed peer=%s lsn=%d: %v",
					q.peerID, w.LSN, shadowErr)
			}
		}
	}
	full := v.tryEnqueueAllLocked(work, onErr)
	v.mu.Unlock()
	v.retryFullEnqueues(v.lifecycle, full, work, results, onErr)

	// No per-write log line here (#204): at RF=1 it filled the volume log under
	// sustained writes. Per-write evidence is in the counters (Stats).
	v.writeFanout.Add(replicationDurationNanos(time.Since(start)))
	return writeAckSet{
		mode:      mode,
		rf:        peerCount + 1,
		peerCount: peerCount,
		results:   results,
	}
}

// waitForPeerCapacity waits, holding no volume lock, until every current
// peer queue has a slot or is terminal (a queue whose worker frees no slot
// for its no-progress window saturates: waitForSlot), or ctx ends: then it
// returns ctx's error and degrades no peer. Writes are enqueued by the one
// drainer (drainOrderedWrites) and a barrier only after every write up to
// its target was dispatched, so waiting here keeps each peer's order.
func (v *ReplicationVolume) waitForPeerCapacity(ctx context.Context) error {
	for {
		v.mu.Lock()
		var full []*peerWorkQueue
		for _, q := range v.peerQueues {
			if !q.hasRoom() {
				full = append(full, q)
			}
		}
		v.mu.Unlock()
		if len(full) == 0 {
			return nil
		}
		for _, q := range full {
			_ = q.waitForSlot(ctx) // a saturated queue is terminal: its enqueue reports it
			if err := ctx.Err(); err != nil {
				return err
			}
		}
	}
}

type fullPeerEnqueue struct {
	id string
	q  *peerWorkQueue
}

// tryEnqueueAllLocked enqueues work to every peer queue without waiting
// (v.mu held) and returns the queues that were full: a store-learning job
// or an exchange, which do not take v.mu, took a slot after
// waitForPeerCapacity. onErr handles a terminal queue, under v.mu.
func (v *ReplicationVolume) tryEnqueueAllLocked(work peerWork, onErr func(*peerWorkQueue, error)) []fullPeerEnqueue {
	var full []fullPeerEnqueue
	for id, q := range v.peerQueues {
		depth, isFull, err := q.tryEnqueue(work)
		if isFull {
			full = append(full, fullPeerEnqueue{id: id, q: q})
			continue
		}
		v.observeQueueDepth(depth)
		if err != nil {
			onErr(q, err)
		}
	}
	return full
}

// retryFullEnqueues enqueues work to the queues tryEnqueueAllLocked found
// full: it waits for each outside v.mu, then enqueues to the same queue
// under v.mu (the one drainer is the only writer, so the peer's order
// holds). A peer whose queue was replaced or removed meanwhile, or a closed
// volume, gets ErrPeerQueueClosed as its result; when ctx ends, every peer
// still waiting gets ctx's error and no peer is degraded.
func (v *ReplicationVolume) retryFullEnqueues(ctx context.Context, full []fullPeerEnqueue, work peerWork, results chan<- peerWorkResult, onErr func(*peerWorkQueue, error)) {
	for len(full) > 0 {
		for _, f := range full {
			_ = f.q.waitForSlot(ctx)
		}
		if err := ctx.Err(); err != nil {
			for _, f := range full {
				results <- peerWorkResult{peerID: f.id, err: err}
			}
			return
		}
		v.mu.Lock()
		var again []fullPeerEnqueue
		for _, f := range full {
			if v.closed || v.peerQueues[f.id] != f.q {
				results <- peerWorkResult{peerID: f.id, err: fmt.Errorf("%w: peer %s", ErrPeerQueueClosed, f.id)}
				continue
			}
			depth, isFull, err := f.q.tryEnqueue(work)
			if isFull {
				again = append(again, f)
				continue
			}
			v.observeQueueDepth(depth)
			if err != nil {
				onErr(f.q, err)
			}
		}
		v.mu.Unlock()
		full = again
	}
}

func (v *ReplicationVolume) waitForWriteAcks(ctx context.Context, acks writeAckSet) error {
	if acks.directErr != nil {
		return acks.directErr
	}
	start := time.Now()
	defer func() {
		v.writeAckWait.Add(replicationDurationNanos(time.Since(start)))
	}()
	return waitForPeerAcks(ctx, acks.mode, acks.rf, acks.peerCount, acks.results, "write")
}

// Stop is the canonical lifecycle entry point. Tears down all peers and
// their executors, closes ordered work queues, and is idempotent. Does
// NOT close the borrowed store
// (`INV-REPL-LIFECYCLE-HANDLE-BORROWED-001`).
//
// Stop and Close are equivalent (Stop delegates to Close); the
// alias clarifies semantic intent. Future expansions (drain pending
// I/O, stop background goroutines) land here under the Stop name.
//
// Pinned by: TestReplicationVolume_Stop_Idempotent,
// TestReplicationVolume_Stop_DoesNotCloseBorrowedStore.
//
// Called by: Provider teardown.
// Owns: peer-set teardown via peer.Close() and executor.Stop().
// Borrows: nothing (store is BORROWED — never closed).
func (v *ReplicationVolume) Stop() error {
	return v.Close()
}

// Close releases all peers' registered sessions. Idempotent. Does
// NOT close the borrowed store (INV-REPL-LIFECYCLE-HANDLE-BORROWED-001).
//
// Stop() is the canonical entry point; Close() is retained for
// backward compatibility with existing callers. Both do the same thing.
//
// Called by: Provider teardown when the volume shuts down.
// Owns: close flag; peer session invalidation and executor shutdown.
// Borrows: nothing.
func (v *ReplicationVolume) Close() error {
	v.updateMu.Lock()
	defer v.updateMu.Unlock()

	// Cancelled first (a later epoch start is refused); then an epoch start in
	// progress is joined (it may register a barrier, which sees the cancelled
	// lifecycle), then the barriers, before the borrowed store is released.
	v.cancel()
	v.startMu.Lock()
	v.startMu.Unlock() //nolint:staticcheck // the empty section joins an epoch start in progress
	v.confirmWG.Wait() // the background barriers end on the cancelled lifecycle
	v.orderMu.Lock()
	if !v.orderClosed {
		v.orderClosed = true
		close(v.progress)
		for lsn, req := range v.pending {
			req.result <- fmt.Errorf("replication: OnLocalWrite: volume %s closed before LSN %d shipped", v.volumeID, lsn)
			delete(v.pending, lsn)
		}
	}
	v.orderMu.Unlock()

	// Ordering: stop the
	// probe loop FIRST, before acquiring v.mu and tearing down
	// peers. This ensures any in-flight probe callback completes /
	// is cancelled before peers are closed; without this, a probeFn
	// blocked on transport could observe a peer.Close() race or
	// deadlock against UpdateReplicaSet's own peer teardown path.
	//
	// Snapshot the loop pointer under v.mu, then Stop with the lock
	// released — Stop waits for the loop's goroutine, which itself
	// calls peersFn that needs v.mu.
	v.mu.Lock()
	loop := v.probeLoop
	v.mu.Unlock()
	if loop != nil {
		loop.Stop()
	}

	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return nil
	}
	v.closed = true
	for id := range v.peerQueues {
		v.closePeerQueueLocked(id)
	}
	executorsToStop := make([]*transport.BlockExecutor, 0, len(v.peers))
	for id, peer := range v.peers {
		_ = peer.Close()
		if executor := v.detachExecutorLocked(id); executor != nil {
			executorsToStop = append(executorsToStop, executor)
		}
		delete(v.peers, id)
	}
	v.mu.Unlock()
	for _, executor := range executorsToStop {
		executor.Stop()
	}
	return nil
}

// Observe satisfies the durable.WriteObserver seam by wrapping
// the caller's params into a LocalWrite and delegating to
// OnLocalWrite. This lets StorageBackend call ReplicationVolume
// without importing LocalWrite, and without ReplicationVolume
// importing core/frontend/durable (one-way data-plane coupling:
// frontend → replication, control flow only).
//
// Called by: core/frontend/durable.StorageBackend.writeBytes
// after a successful LogicalStorage.Write.
// Owns: same resequencing and fan-out semantics as OnLocalWrite.
// Borrows: data slice; see OnLocalWrite for the full contract.
func (v *ReplicationVolume) Observe(ctx context.Context, lba uint32, lsn uint64, data []byte) error {
	return v.OnLocalWrite(ctx, LocalWrite{LBA: lba, Data: data, LSN: lsn})
}

// ObserveBatch submits a contiguous storage batch to the LSN resequencer
// before waiting for any individual acknowledgement. This preserves storage
// batching while each peer FIFO retains the wire-order invariant.
func (v *ReplicationVolume) ObserveBatch(ctx context.Context, startLBA uint32, lsns []uint64, blocks [][]byte) error {
	if len(lsns) != len(blocks) {
		return fmt.Errorf("replication: ObserveBatch: %d LSNs for %d blocks", len(lsns), len(blocks))
	}
	if len(lsns) == 0 {
		return nil
	}
	for i, lsn := range lsns {
		if lsn == 0 {
			return fmt.Errorf("replication: ObserveBatch: zero LSN at index %d", i)
		}
		if i > 0 && lsn != lsns[i-1]+1 {
			return fmt.Errorf("replication: ObserveBatch: non-contiguous LSN %d after %d", lsn, lsns[i-1])
		}
	}

	requests := make([]*orderedLocalWrite, 0, len(lsns))
	for i, lsn := range lsns {
		req, err := v.enqueueLocalWrite(LocalWrite{
			LBA:  startLBA + uint32(i),
			LSN:  lsn,
			Data: blocks[i],
		})
		if err != nil {
			return err
		}
		requests = append(requests, req)
	}

	for _, req := range requests {
		select {
		case err := <-req.result:
			if err != nil {
				return err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

// PeerCount returns the current number of tracked peers. Test helper
// and diagnostic accessor.
func (v *ReplicationVolume) PeerCount() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.peers)
}

// Stats returns a stable diagnostic snapshot without exposing mutable state.
func (v *ReplicationVolume) Stats() VolumeStats {
	return VolumeStats{
		WriteOps:           v.writeOps.Load(),
		WriteLockWaitNanos: v.writeWait.Load(),
		WriteFanoutNanos:   v.writeFanout.Load(),
		WriteAckWaitNanos:  v.writeAckWait.Load(),
		PeerQueueMaxDepth:  v.queueMaxDepth.Load(),
		PeerQueueSaturated: v.queueFull.Load(),
		SyncOps:            v.syncOps.Load(),
		SyncOrderWaitNanos: v.syncOrderWait.Load(),
		SyncLockWaitNanos:  v.syncWait.Load(),
		SyncDurationNanos:  v.syncDuration.Load(),
	}
}

func (v *ReplicationVolume) observeQueueDepth(depth int) {
	if depth <= 0 {
		return
	}
	value := uint64(depth)
	for {
		current := v.queueMaxDepth.Load()
		if value <= current || v.queueMaxDepth.CompareAndSwap(current, value) {
			return
		}
	}
}

func (v *ReplicationVolume) observeQueueError(err error) {
	if errors.Is(err, ErrPeerQueueSaturated) {
		v.queueFull.Add(1)
	}
}

func replicationDurationNanos(d time.Duration) uint64 {
	if d <= 0 {
		return 1
	}
	return uint64(d.Nanoseconds())
}

// LocalStoreID is the id of the store this volume replicates from (zero
// when the store carries none).
func (v *ReplicationVolume) LocalStoreID() storage.StoreID { return storage.StoreIDOf(v.store) }

// LocalStoreStopped is the failed write or sync after which the local store
// takes nothing more in this process (storage.WALStore.Stopped), or nil.
func (v *ReplicationVolume) LocalStoreStopped() error {
	if s, ok := v.store.(interface{ Stopped() error }); ok {
		return s.Stopped()
	}
	return nil
}

// AnotherCanTakeOver reports whether the volume can go on without this replica.
// So many peers are up to date that blockmaster, which asks the peers alone,
// finds every acknowledged write on one of them (its
// unknownFrontierSurvivorsNeeded), and that the others are enough to acknowledge
// the writes of that one. With two copies, or under sync-all, each write needs
// this replica too: it is false there. It counts all replicas of the volume, so
// also one that is no peer yet because it has no address. It is false where no
// peer has to acknowledge a write: a volume's only copy, and best-effort.
func (v *ReplicationVolume) AnotherCanTakeOver(replicas int) bool {
	v.mu.Lock()
	defer v.mu.Unlock()
	n, acks := max(len(v.peers), replicas-1), 0
	switch v.durabilityMode {
	case DurabilitySyncAll:
		acks = n
	case DurabilitySyncQuorum:
		acks = (n + 1) / 2
	}
	upToDate := 0
	for _, peer := range v.peers {
		if peer.countsTowardAcks() {
			upToDate++
		}
	}
	return acks > 0 && upToDate > max(n-acks, acks)
}

// applyExpectedStoresLocked sets each kept peer's expected store from its
// target, when the target names the peer's current lineage.
func (v *ReplicationVolume) applyExpectedStoresLocked(targets []ReplicaTarget) {
	for _, t := range targets {
		p, ok := v.peers[t.ReplicaID]
		if !ok {
			continue
		}
		cur := p.Target()
		if cur.Epoch == t.Epoch && cur.EndpointVersion == t.EndpointVersion && cur.DataAddr == t.DataAddr {
			if p.setExpectedStore(t.StoreID) {
				// A barrier answered by the old store proves nothing about
				// the new one: it must not release an epoch-start hold.
				v.membershipSerial++
			}
		}
	}
}

// RequireAttestedStores makes every peer count toward write ACKs only while
// its barrier reports the store the master recorded for it (the target's
// StoreID). A host that attests its stores to a master sets it.
func (v *ReplicationVolume) RequireAttestedStores() {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.requireAttest = true
	for _, p := range v.peers {
		p.setRequireAttest()
	}
}

// AttestedStores is the primary's attestation of its write-ACK set: each
// Healthy peer with the store its last barrier reported (replica id ->
// store id). A peer that is not Healthy, or has not answered a barrier
// since it became Healthy, is absent: the master never takes it as a
// survivor on this primary's word.
func (v *ReplicationVolume) AttestedStores() map[string]storage.StoreID {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := map[string]storage.StoreID{}
	for id, peer := range v.peers {
		if sid, ok := peer.AttestedStore(); ok {
			out[id] = sid
		}
	}
	return out
}

// PeerExpectedStore reports the store the master recorded for a peer (the
// one its barrier must report for the peer to count), and whether the peer
// is in the set. A read: it changes nothing.
func (v *ReplicationVolume) PeerExpectedStore(replicaID string) (storage.StoreID, bool) {
	v.mu.Lock()
	p := v.peers[replicaID]
	v.mu.Unlock()
	if p == nil {
		return storage.StoreID{}, false
	}
	return p.expectedStore(), true
}

// PeerStatuses returns a stable, sorted diagnostic snapshot of all
// currently tracked peers. This is intentionally a status surface, not
// a control surface: callers cannot mutate the returned peer state.
func (v *ReplicationVolume) PeerStatuses() []ReplicaPeerStatus {
	v.mu.Lock()
	defer v.mu.Unlock()
	out := make([]ReplicaPeerStatus, 0, len(v.peers))
	for _, peer := range v.peers {
		out = append(out, peer.Status())
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ReplicaID < out[j].ReplicaID
	})
	return out
}

func (v *ReplicationVolume) StartRuntimeRecovery(ctx context.Context, req RuntimeRecoveryRequest) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if req.ReplicaID == "" {
		return fmt.Errorf("replication: runtime recovery: replicaID is required")
	}
	if req.SessionID == 0 || req.Epoch == 0 || req.EndpointVersion == 0 || req.FrontierHintLSN == 0 {
		return fmt.Errorf("replication: runtime recovery: nonzero sessionID, epoch, endpointVersion, and frontierHintLsn are required")
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return fmt.Errorf("replication: runtime recovery: volume %s closed", v.volumeID)
	}
	peer := v.peers[req.ReplicaID]
	v.mu.Unlock()
	if peer == nil {
		return fmt.Errorf("replication: runtime recovery: peer %s not found", req.ReplicaID)
	}
	return peer.StartRuntimeRecovery(req)
}

func (v *ReplicationVolume) RuntimeRecoveryStatus(ctx context.Context, req RuntimeRecoveryRequest) (RuntimeRecoveryStatus, error) {
	if err := ctx.Err(); err != nil {
		return RuntimeRecoveryStatus{}, err
	}
	if req.ReplicaID == "" {
		return RuntimeRecoveryStatus{}, fmt.Errorf("replication: runtime recovery status: replicaID is required")
	}
	if req.SessionID == 0 || req.Epoch == 0 || req.EndpointVersion == 0 {
		return RuntimeRecoveryStatus{}, fmt.Errorf("replication: runtime recovery status: nonzero sessionID, epoch, and endpointVersion are required")
	}
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return RuntimeRecoveryStatus{}, fmt.Errorf("replication: runtime recovery status: volume %s closed", v.volumeID)
	}
	peer := v.peers[req.ReplicaID]
	v.mu.Unlock()
	if peer == nil {
		return RuntimeRecoveryStatus{}, fmt.Errorf("replication: runtime recovery status: peer %s not found", req.ReplicaID)
	}
	return peer.RuntimeRecoveryStatus(req)
}

func runtimeStatusFromTransport(status transport.RecoverySessionStatus) RuntimeRecoveryStatus {
	return RuntimeRecoveryStatus{
		State:       status.State,
		ReplicaID:   status.ReplicaID,
		SessionID:   status.SessionID,
		AchievedLSN: status.AchievedLSN,
		FailureKind: status.FailureKind,
		FailReason:  status.FailReason,
	}
}

// ConfigureProbeLoop installs the per-volume degraded-peer probe loop.
// NOT idempotent — calling Configure twice is rejected to prevent
// silent replacement of an active loop. Configure once at volume
// composition time; Start when primary role is admitted; Stop is
// implicit in volume Close().
//
// The probeFn is host-injected: in production it dials executor.Probe
// and forwards the ProbeResult to the per-(volume, replica) adapter
// via OnProbeResult so the engine drives Decision (catch-up / rebuild
// / none). Tests inject a stub that records the dispatch.
//
// Cooldown gating is wired automatically using DefaultProbeCooldownFn
// + DefaultProbeResultFn over each peer's ProbeIfDegraded /
// OnProbeAttempt. Newly-added peers (UpdateReplicaSet) receive the
// cooldown config via SetProbeCooldownConfig.
//
// peersFn snapshots v.peers under v.mu; never enumerates network-
// discoverable addresses (the authority boundary stays at the volume).
//
// Called by: host composition root after constructing
// ReplicationVolume and choosing a probeFn.
// Owns: probeLoop field; probeCfg copy.
// Borrows: probeFn — caller retains.
func (v *ReplicationVolume) ConfigureProbeLoop(cfg ProbeLoopConfig, probeFn ProbeFn, now func() time.Time) error {
	if probeFn == nil {
		return fmt.Errorf("replication: ConfigureProbeLoop: probeFn is nil")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return fmt.Errorf("replication: ConfigureProbeLoop: volume %s closed", v.volumeID)
	}
	if v.probeLoop != nil {
		return fmt.Errorf("replication: ConfigureProbeLoop: volume %s already configured (Configure-once contract)", v.volumeID)
	}

	// PeerSourceFn snapshots v.peers under v.mu. Lock ordering: v.mu
	// always acquired BEFORE peer.mu, never the reverse. The probe
	// loop's tick takes v.mu in peersFn, releases it, then takes
	// peer.mu in ProbeIfDegraded — no nested locking, no inversion.
	//
	// HARD RULE: code on the probe path (peersFn → ProbeIfDegraded →
	// probeFn → OnProbeAttempt) MUST NOT re-enter v.mu while holding
	// peer.mu. Any future "peer callback into volume" that needs
	// v.mu must release peer.mu first. Violating this introduces a
	// peer → v reverse lock order and risks deadlock against
	// UpdateReplicaSet / Sync paths that hold v.mu and call into
	// peers.
	peersFn := func() []*ReplicaPeer {
		v.mu.Lock()
		defer v.mu.Unlock()
		if v.closed {
			return nil
		}
		out := make([]*ReplicaPeer, 0, len(v.peers))
		for _, p := range v.peers {
			out = append(out, p)
		}
		return out
	}

	cooldownFn := DefaultProbeCooldownFn(now)
	resultFn := DefaultProbeResultFn(now)

	loop, err := NewProbeLoop(cfg, peersFn, probeFn, cooldownFn, resultFn)
	if err != nil {
		return fmt.Errorf("replication: ConfigureProbeLoop: %w", err)
	}

	v.probeLoop = loop
	v.probeCfg = cfg
	v.probeCfgSet = true

	// Push cooldown config onto already-existing peers. Future peers
	// added via UpdateReplicaSet pick up the config in that path.
	for _, peer := range v.peers {
		peer.SetProbeCooldownConfig(PeerProbeCooldown{
			Base: cfg.CooldownBase,
			Cap:  cfg.CooldownCap,
		})
	}
	return nil
}

// StartProbeLoop starts the configured probe loop. Returns an error
// if ConfigureProbeLoop was not called, or if the volume is closed.
// Idempotent — second and later calls are no-ops (delegated to
// ProbeLoop.Start which uses sync.Once).
//
// Architect 2026-04-27 guidance #1: only start after primary role is
// admitted and cooldown config is in place. The loop will simply
// observe an empty peer set if started early; no panic. But starting
// before peers exist is a wasted goroutine wakeup, so production
// callers SHOULD defer Start until at least one assignment fact has
// been applied.
//
// Called by: host composition root once primary admit is complete.
// Owns: nothing additional (delegates to ProbeLoop.Start).
func (v *ReplicationVolume) StartProbeLoop() error {
	v.mu.Lock()
	loop := v.probeLoop
	closed := v.closed
	v.mu.Unlock()
	if closed {
		return fmt.Errorf("replication: StartProbeLoop: volume %s closed", v.volumeID)
	}
	if loop == nil {
		return fmt.Errorf("replication: StartProbeLoop: volume %s probe loop not configured", v.volumeID)
	}
	return loop.Start()
}

// ConfigurePeerLifecycleHook registers callbacks invoked from
// UpdateReplicaSet when peers are added (initial admit OR lineage-
// bump recreate) or removed (set diff OR lineage-bump teardown).
//
// onAdded fires AFTER the new *ReplicaPeer is installed in v.peers
// so callbacks can call peer.Target() / peer.Executor() without
// racing the peer set. onRemoved fires AFTER peer.Close() and
// delete-from-map for the SAME reason.
//
// Configure-once contract: a second call returns an error rather
// than silently replacing the prior hook (matches ConfigureProbeLoop
// discipline). Caller must Close() and reconstruct a new
// ReplicationVolume to swap hooks.
//
// Lock-order discipline: hooks are called UNDER v.mu (the same lock
// UpdateReplicaSet holds). Callbacks MUST NOT re-enter
// ReplicationVolume methods that take v.mu (UpdateReplicaSet, Sync,
// Close, ConfigureProbeLoop, StartProbeLoop, etc.) — that would
// self-deadlock. Callbacks may safely take their own internal locks
// (e.g., PeerAdapterRegistry.mu).
//
// Pinned by:
//   - INV-G5-5C-PER-PEER-ADAPTER-PER-PEER-ENGINE
//
// Called by: host composition root after constructing
// ReplicationVolume + PeerAdapterRegistry.
// Owns: onPeerAdded / onPeerRemoved fields; nothing else.
// Borrows: callbacks — caller retains.
func (v *ReplicationVolume) ConfigurePeerLifecycleHook(onAdded func(*ReplicaPeer), onRemoved func(string)) error {
	if onAdded == nil || onRemoved == nil {
		return fmt.Errorf("replication: ConfigurePeerLifecycleHook: callbacks must be non-nil")
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.closed {
		return fmt.Errorf("replication: ConfigurePeerLifecycleHook: volume %s closed", v.volumeID)
	}
	if v.onPeerAdded != nil || v.onPeerRemoved != nil {
		return fmt.Errorf("replication: ConfigurePeerLifecycleHook: volume %s already configured (Configure-once contract)", v.volumeID)
	}
	v.onPeerAdded = onAdded
	v.onPeerRemoved = onRemoved
	// Replay current peer set so the host registry can catch up to
	// any peers that were added BEFORE the hook was configured.
	for _, peer := range v.peers {
		onAdded(peer)
	}
	return nil
}

// ProbeLoopForTest exposes the underlying loop pointer for in-package
// test introspection (lifecycle assertions). Not part of the public
// surface; renamed if exported elsewhere is needed.
func (v *ReplicationVolume) probeLoopForTest() *ProbeLoop {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.probeLoop
}
