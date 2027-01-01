// Package replication implements per-volume replication coordination:
// fan-out of live writes from primary to replicas (ReplicationVolume),
// per-replica runtime state (ReplicaPeer), and the seam to the master
// authority callback.
//
// Scope: best-effort single-replica live ship plus recovery pipeline
// (probe, catch-up, rebuild). Durability closure (sync_all,
// sync_quorum, barriers) is layered above this package.
package replication

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/core/transport"
	"github.com/seaweedfs/seaweed-block/internal/logging"
)

// ReplicaTarget carries the authoritative per-replica addressing and
// lineage information from a master assignment event. Produced by the
// Host authority-callback wire and consumed by
// ReplicationVolume.UpdateReplicaSet.
type ReplicaTarget struct {
	ReplicaID       string
	DataAddr        string
	ControlAddr     string
	Epoch           uint64
	EndpointVersion uint64
	// StoreID is the replica's store the master recorded. Where stores are
	// required, the peer counts toward write ACKs only while its barrier
	// reports this store; zero never matches.
	StoreID storage.StoreID
}

// ReplicaState is the coarse peer health state. The state machine
// covers Healthy ↔ Degraded (live-ship failures) plus CatchingUp +
// NeedsRebuild (recovery pipeline).
//
// Transitions:
//
//	Healthy → CatchingUp        (probe classifies as catch-up-required)
//	CatchingUp → Healthy         (catch-up done-ack received)
//	CatchingUp → NeedsRebuild    (ErrWALRecycled OR retry budget exhausted)
//	Degraded → CatchingUp        (probe after transient drop)
//	Degraded → NeedsRebuild      (probe classifies as gap-too-large)
//	NeedsRebuild → CatchingUp    (its rebuild has started)
//
// Transitions are coordinator-driven, not in-shipper.
type ReplicaState int

const (
	ReplicaUnknown ReplicaState = iota
	ReplicaHealthy
	ReplicaDegraded
	// ReplicaCatchingUp — peer is in active catch-up streaming.
	// Higher layers MUST NOT retry barrier or fence while in this
	// state; the catch-up sender owns the conn until it completes
	// (transitions to Healthy) or escalates (transitions to
	// NeedsRebuild).
	ReplicaCatchingUp
	// ReplicaNeedsRebuild — the peer holds entries that the primary never
	// had (markDiverged). Only the start of a recovery session leaves it:
	// the probe loop reports it to the engine, which starts a rebuild.
	ReplicaNeedsRebuild
)

func (s ReplicaState) String() string {
	switch s {
	case ReplicaHealthy:
		return "healthy"
	case ReplicaDegraded:
		return "degraded"
	case ReplicaCatchingUp:
		return "catching_up"
	case ReplicaNeedsRebuild:
		return "needs_rebuild"
	default:
		return "unknown"
	}
}

// liveShipTargetLSN is the placeholder TargetLSN stamped into every
// live steady-state lineage. It is > 0 (required by the replica's
// acceptMutationLineage gate) and stable across all ShipEntry calls
// within a peer's lifetime so the replica's "same-authority ⇒ same
// TargetLSN" fence holds. Distinct from recovery TargetLSNs, which
// come from engine-frozen recovery contracts.
const liveShipTargetLSN uint64 = 1

// PeerProbeCooldown holds the per-peer backoff parameters used by
// ProbeIfDegraded / OnProbeAttempt.
//
// IMPORTANT: this is per-peer cooldown / backoff, NOT the global probe
// loop interval. Two distinct time concepts:
//
//   - Loop interval (ProbeLoopConfig.Interval, default 5s): how often
//     the probe loop wakes up and iterates over peers. Applies to the
//     whole volume's probe loop, not to any single peer.
//   - Per-peer cooldown (Base, Cap): how long a peer is gated AFTER a
//     probe attempt before the loop will dispatch the next probe to
//     that same peer. Starts at Base on first attempt or after a
//     success; doubles on each consecutive failure up to Cap; resets
//     to Base on success.
//
// These are independent. A peer can be in cooldown longer than one
// loop interval; the loop simply skips it on subsequent ticks until
// cooldown elapses.
type PeerProbeCooldown struct {
	// Base is the initial cooldown after a probe attempt and the
	// reset value after a successful probe. Default 5s.
	Base time.Duration
	// Cap is the maximum cooldown after consecutive failures.
	// Default 60s. Cap >= Base is enforced (Cap < Base normalizes
	// to Cap = Base).
	Cap time.Duration
}

// DefaultPeerProbeCooldown returns the default cooldown values
// (5s base, 60s cap).
func DefaultPeerProbeCooldown() PeerProbeCooldown {
	return PeerProbeCooldown{
		Base: 5 * time.Second,
		Cap:  60 * time.Second,
	}
}

// ReplicaPeer is the per-remote-replica runtime handle. Owns its
// coarse health state, the peer-scoped live-ship RecoveryLineage, and
// the lifecycle of its registered session in the executor. Bridges
// ReplicationVolume fan-out to the transport layer.
//
// Also owns per-peer probe cooldown state (cooldown deadline,
// consecutive-failure count, in-flight flag) so the degraded-peer
// probe loop can gate / dispatch probes idempotently. All probe
// state is mutated under p.mu; the actual probe transport call MUST
// run with p.mu released to avoid lock-order crossings.
type ReplicaPeer struct {
	target    ReplicaTarget
	executor  *transport.BlockExecutor
	sessionID uint64
	lineage   transport.RecoveryLineage

	mu     sync.Mutex
	state  ReplicaState
	closed bool
	queue  *peerWorkQueue
	// storeID is the store the peer's last successful barrier reported,
	// cleared whenever the peer leaves Healthy: a store is attested only
	// by a barrier it answered while counting toward write ACKs.
	storeID storage.StoreID
	// degrades counts the times the peer was moved to, or kept in, a state
	// other than Healthy (Invalidate, SetState). A heal reads it before its
	// reconcile and marks the peer Healthy only if it has not moved since
	// (HealIfInSync), so a heal never overwrites a fact it did not see.
	degrades uint64
	// live: the reconcile of a heal put the live lane right behind the peer's
	// end (resumeLive); degrades was liveAt when that heal began. Writes then
	// ship although the peer is not Healthy yet, or those between the heal's
	// verdict and its commit would be missing from a Healthy peer. Any degrade
	// ends it.
	live   bool
	liveAt uint64
	// seeded: see SeededInSync.
	seeded bool
	// beforeHealCommit, nil in production, runs in HealIfInSync between the
	// heal's verdict and its commit: tests land a newer fact there.
	beforeHealCommit func()
	// rebuildRefused is the typed reason the primary refuses this peer's
	// rebuild with (InvalidateRebuildRefused), cleared when the peer turns
	// Healthy; "" while no refusal stands. A refusal is a degrade: it bumps
	// degrades, so a heal that began before it is dropped.
	rebuildRefused string
	// requireAttest: the peer counts toward write ACKs only while its
	// barrier-reported store equals expected, the store the master recorded
	// for it (set by the volume when a host attests).
	requireAttest bool
	expected      storage.StoreID
	// counts is the answer of countsTowardAcks, for readers that must not
	// wait for mu. updateCountsLocked stores it at each change of a field
	// that it depends on.
	counts atomic.Bool
	// onHealthy lets the owning ReplicationVolume reopen a terminal work
	// queue only after recovery has returned this peer to Healthy.
	onHealthy func()
	// reconcile, installed by the owning ReplicationVolume, compares the
	// peer's (last data epoch, end) with the primary's epoch table in a
	// barrier of this session. nil = no table (length only).
	reconcile func(ctx context.Context, seen uint64) (inSync, diverged bool, reason string)

	// Probe cooldown / in-flight state. All fields read+written
	// under p.mu only.
	cooldownCfg       PeerProbeCooldown // policy (Base, Cap); defaults set in NewReplicaPeer
	probeNextEligible time.Time         // wall-clock; before this, ProbeIfDegraded returns false
	probeFailureCount int               // consecutive failures (0 after success or initial); drives backoff doubling
	probeInFlight     bool              // true while a probe attempt is dispatched and not yet recorded
}

// ReplicaPeerStatus is a diagnostic snapshot of one peer tracked by a
// primary-side ReplicationVolume. It is intentionally read-only and
// append-only: status endpoints and TestOps gates use it to assert
// peer recovery state without scraping logs.
type ReplicaPeerStatus struct {
	ReplicaID       string // the peer replica
	State           string // the peer state (the replica peer table, M3)
	Epoch           uint64 // the epoch the peer was assigned at
	EndpointVersion uint64 // the peer's endpoint version within the epoch
	DataAddr        string // the peer's data-path address
	CtrlAddr        string // the peer's control-path address
	SessionID       uint64 // the current recovery or shipping session; 0 when none
	ProbeInFlight   bool   // a reachability probe of the peer is running
	Closed          bool   // the peer handle was closed (it no longer ships)
	RebuildRefused  string // the typed reason the primary refuses this peer's rebuild (legacy_rebuild_refused); "" when it does not
}

// NewReplicaPeer constructs a per-replica runtime handle and registers
// a live-ship session against the given executor. The session's
// lineage is derived from target.{Epoch, EndpointVersion}, a freshly
// minted peer-local SessionID, and a constant liveShipTargetLSN.
// Recovery-minted sessions (with engine-frozen TargetLSNs) come from
// the recovery command chain.
//
// Called by: ReplicationVolume.UpdateReplicaSet when adding a new
// peer to the authoritative replica set.
// Owns: ReplicaState; the peer's registered session in the executor
// (released by Close via InvalidateSession); the peer-scoped
// RecoveryLineage.
// Borrows: *transport.BlockExecutor — caller retains ownership and
// is responsible for executor lifecycle. Peer does not close the
// executor.
func NewReplicaPeer(target ReplicaTarget, executor *transport.BlockExecutor) (*ReplicaPeer, error) {
	return newReplicaPeer(target, executor, defaultPeerWorkQueueDepth)
}

func newReplicaPeer(target ReplicaTarget, executor *transport.BlockExecutor, depth int) (*ReplicaPeer, error) {
	if executor == nil {
		return nil, fmt.Errorf("replication: NewReplicaPeer: executor is nil")
	}
	if target.Epoch == 0 || target.EndpointVersion == 0 {
		return nil, fmt.Errorf(
			"replication: NewReplicaPeer: target needs nonzero epoch (got %d) and endpointVersion (got %d)",
			target.Epoch, target.EndpointVersion)
	}
	sessionID := executor.SessionIDs().Next()
	lineage := transport.RecoveryLineage{
		SessionID:       sessionID,
		Epoch:           target.Epoch,
		EndpointVersion: target.EndpointVersion,
		TargetLSN:       liveShipTargetLSN,
	}
	if err := executor.RegisterLiveShipSession(lineage); err != nil {
		return nil, fmt.Errorf("replication: NewReplicaPeer: register session: %w", err)
	}
	p := &ReplicaPeer{
		target:      target,
		executor:    executor,
		sessionID:   sessionID,
		lineage:     lineage,
		state:       ReplicaHealthy,
		cooldownCfg: DefaultPeerProbeCooldown(),
		expected:    target.StoreID,
	}
	p.updateCountsLocked()
	p.queue = newPeerWorkQueue(p, depth)
	return p, nil
}

// RefreshLiveShipSessionAfter rotates the peer's steady live-ship
// session after a recovery session has completed. Recovery establishes
// a newer replica-side lineage and may leave the old steady TCP conn
// broken; reusing the pre-recovery live session would either write to a
// dead socket or be rejected by the replica's monotonic lineage gate.
//
// The new live session ID is strictly greater than completedSessionID
// so post-recovery steady MsgShipEntry traffic can advance the replica
// from the recovery lineage back into the live lane.
func (p *ReplicaPeer) RefreshLiveShipSessionAfter(completedSessionID, achievedLSN uint64, reason string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return nil
	}

	oldSessionID := p.sessionID
	newSessionID := p.executor.SessionIDs().NextAfter(completedSessionID)
	newLineage := transport.RecoveryLineage{
		SessionID:       newSessionID,
		Epoch:           p.target.Epoch,
		EndpointVersion: p.target.EndpointVersion,
		TargetLSN:       liveShipTargetLSN,
	}
	if err := p.executor.RegisterLiveShipSession(newLineage); err != nil {
		return fmt.Errorf("replication: refresh live ship session: %w", err)
	}
	p.executor.AdvanceLiveShipCursor(p.target.ReplicaID, achievedLSN)
	p.executor.InvalidateSession(p.target.ReplicaID, oldSessionID, reason)
	p.sessionID = newSessionID
	p.lineage = newLineage
	log.Printf("replication: peer %s refreshed live session old=%d new=%d after session=%d (%s)",
		p.target.ReplicaID, oldSessionID, newSessionID, completedSessionID, reason)
	return nil
}

// SeedLiveShipCursor records that an already-authoritative peer has
// proven durability through achievedLSN before this primary emits its
// first post-assignment live write. Promotion uses this after a barrier
// proof so the first write after failover starts at frontier+1 instead
// of tripping the WalShipper tail-gap guard.
func (p *ReplicaPeer) SeedLiveShipCursor(achievedLSN uint64, reason string) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.seeded = true
	replicaID := p.target.ReplicaID
	executor := p.executor
	p.mu.Unlock()

	executor.AdvanceLiveShipCursor(replicaID, achievedLSN)
	log.Printf("replication: peer %s seeded live cursor lsn=%d reason=%s",
		replicaID, achievedLSN, reason)
}

// SeededInSync reports whether the seed barrier found the peer in sync. All
// that such a peer has taken since came from this primary.
func (p *ReplicaPeer) SeededInSync() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.seeded
}

// SetProbeCooldownConfig overrides the default probe cooldown config
// for this peer. Safe to call from any goroutine; takes effect from
// the next ProbeIfDegraded / OnProbeAttempt call. Cap < Base
// normalizes to Cap = Base. A zero Base or Cap leaves the existing
// value unchanged for that field.
//
// Called by: ReplicationVolume after creating a peer, to push the
// volume-level probe loop config down. Tests inject custom values to
// shorten test wall-clock without flakiness.
func (p *ReplicaPeer) SetProbeCooldownConfig(cfg PeerProbeCooldown) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if cfg.Base > 0 {
		p.cooldownCfg.Base = cfg.Base
	}
	if cfg.Cap > 0 {
		p.cooldownCfg.Cap = cfg.Cap
	}
	if p.cooldownCfg.Cap < p.cooldownCfg.Base {
		p.cooldownCfg.Cap = p.cooldownCfg.Base
	}
}

// ProbeIfDegraded gates whether the probe loop should dispatch a probe
// for this peer right now. Returns true and atomically marks the peer
// in-flight iff ALL of:
//
//   - peer is not closed (closed peers are torn-down lineage)
//   - peer.state is ReplicaDegraded or ReplicaNeedsRebuild: the two that
//     only a recovery session ends
//   - now >= probeNextEligible (per-peer cooldown elapsed)
//   - !probeInFlight (single in-flight per peer)
//
// On returning true, the caller MUST eventually call OnProbeAttempt
// to release the in-flight flag and advance cooldown. If the caller
// fails to call OnProbeAttempt (e.g., panic up the stack), the peer
// stays in-flight forever — callers MUST defer OnProbeAttempt
// immediately after the true return. ProbeLoop.dispatchProbe handles
// this via deferred resultFn invocation.
//
// CRITICAL: this method runs entirely under p.mu. The actual probe
// transport call (executor.Probe via the host-injected probeFn) MUST
// run with p.mu RELEASED to avoid lock-order crossings with shipper /
// other peers. The probe loop's dispatchProbe respects this —
// ProbeIfDegraded is the CooldownFn (synchronous, peer.mu-held);
// probeFn is dispatched after the gate returns.
//
// Called by: ProbeLoop.tick via the default CooldownFn wrapper
// (DefaultProbeCooldownFn).
// Owns: probeInFlight transition false → true on success.
// Borrows: now from caller (testable wall-clock injection).
func (p *ReplicaPeer) ProbeIfDegraded(now time.Time) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed {
		return false
	}
	if p.state != ReplicaDegraded && p.state != ReplicaNeedsRebuild {
		return false
	}
	if p.probeInFlight {
		return false
	}
	if !p.probeNextEligible.IsZero() && now.Before(p.probeNextEligible) {
		return false
	}
	p.probeInFlight = true
	return true
}

// OnProbeAttempt records the outcome of a probe dispatched after a
// successful ProbeIfDegraded. Releases the in-flight flag and advances
// cooldown:
//
//   - success: probeFailureCount = 0; nextEligible = now + Base.
//   - failure: probeFailureCount++; nextEligible = now + min(Base * 2^(failureCount-1), Cap).
//
// Idempotent on a closed peer: if the peer was Closed during the
// in-flight window (lineage teardown), this method clears the
// in-flight flag and returns silently — no cooldown update on a
// torn-down peer. This guarantees Close() semantics: a peer Close()
// followed by a delayed OnProbeAttempt does not leak in-flight or
// cooldown state into a fresh peer that may share the same
// underlying address.
//
// CRITICAL: like ProbeIfDegraded, runs entirely under p.mu. Must NOT
// call into the engine, the executor, or any other peer's lock. The
// engine-side recovery FSM advance (driving Decision via probe R/S/H)
// is the responsibility of the host's probeFn → adapter.OnProbeResult
// path, not this method.
//
// Backoff schedule: Base, 2×Base, 4×Base, ... up to Cap (default
// 5s, 10s, 20s, 40s, 60s).
//
// Called by: ProbeLoop.dispatchProbe via the default ResultFn wrapper
// (DefaultProbeResultFn).
// Owns: probeInFlight transition true → false; probeFailureCount
// monotonic update; probeNextEligible deadline update.
// Borrows: now from caller; success bool.
func (p *ReplicaPeer) OnProbeAttempt(now time.Time, success bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// Always clear in-flight, even on closed: prevents leaks.
	p.probeInFlight = false
	if p.closed {
		return
	}
	if success {
		p.probeFailureCount = 0
		p.probeNextEligible = now.Add(p.cooldownCfg.Base)
		return
	}
	p.probeFailureCount++
	// Compute backoff: Base * 2^(failureCount-1), capped at Cap.
	// Use multiplicative loop to avoid overflow on large counts;
	// once we reach Cap we stop doubling.
	delay := p.cooldownCfg.Base
	for i := 1; i < p.probeFailureCount; i++ {
		next := delay * 2
		if next > p.cooldownCfg.Cap || next < delay /* overflow guard */ {
			delay = p.cooldownCfg.Cap
			break
		}
		delay = next
	}
	if delay > p.cooldownCfg.Cap {
		delay = p.cooldownCfg.Cap
	}
	p.probeNextEligible = now.Add(delay)
}

// IsProbeInFlight reports whether a probe is currently dispatched
// against this peer. Test/diagnostic accessor.
func (p *ReplicaPeer) IsProbeInFlight() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.probeInFlight
}

// ProbeNextEligibleAt returns the wall-clock time at which the next
// probe attempt is allowed (after the current cooldown). Zero time
// means "no cooldown, eligible immediately". Test/diagnostic
// accessor.
func (p *ReplicaPeer) ProbeNextEligibleAt() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.probeNextEligible
}

// DefaultProbeCooldownFn returns a CooldownFn that delegates to each
// peer's ProbeIfDegraded(now) using the supplied clock function. The
// clock indirection is the standard testability seam (production
// passes time.Now; tests pass a controlled clock).
func DefaultProbeCooldownFn(now func() time.Time) CooldownFn {
	if now == nil {
		now = time.Now
	}
	return func(p *ReplicaPeer) bool {
		return p.ProbeIfDegraded(now())
	}
}

// DefaultProbeResultFn returns a ResultFn that delegates to each
// peer's OnProbeAttempt(now, err == nil) using the supplied clock.
func DefaultProbeResultFn(now func() time.Time) ResultFn {
	if now == nil {
		now = time.Now
	}
	return func(p *ReplicaPeer, err error) {
		p.OnProbeAttempt(now(), err == nil)
	}
}

// Target returns the peer's ReplicaTarget. Read-only accessor for
// callers that need to inspect the authoritative lineage or address.
func (p *ReplicaPeer) Target() ReplicaTarget { return p.target }

// Executor returns the peer's *transport.BlockExecutor. Read-only
// accessor used by the production probe path — the probeFn dials
// executor.Probe with a fresh sessionID + the peer's target fields.
// Callers MUST NOT call Close on the returned executor (peer borrows
// executor; ReplicationVolume owns its lifecycle).
func (p *ReplicaPeer) Executor() *transport.BlockExecutor { return p.executor }

func (p *ReplicaPeer) StartRuntimeRecovery(req RuntimeRecoveryRequest) error {
	_, executor, err := p.runtimeRecoveryTarget(req)
	if err != nil {
		return err
	}
	if req.FromLSN > 0 {
		return executor.StartCatchUp(req.ReplicaID, req.SessionID, req.Epoch, req.EndpointVersion, req.FromLSN, req.FrontierHintLSN)
	}
	if req.BasePinLSN > 0 {
		return executor.StartRebuildPinned(req.ReplicaID, req.SessionID, req.Epoch, req.EndpointVersion, req.BasePinLSN, req.FrontierHintLSN)
	}
	return executor.StartRebuild(req.ReplicaID, req.SessionID, req.Epoch, req.EndpointVersion, req.FrontierHintLSN)
}

func (p *ReplicaPeer) RuntimeRecoveryStatus(req RuntimeRecoveryRequest) (RuntimeRecoveryStatus, error) {
	_, executor, err := p.runtimeRecoveryTarget(req)
	if err != nil {
		return RuntimeRecoveryStatus{}, err
	}
	return runtimeStatusFromTransport(executor.RecoverySessionStatus(req.ReplicaID, req.SessionID)), nil
}

func (p *ReplicaPeer) runtimeRecoveryTarget(req RuntimeRecoveryRequest) (ReplicaTarget, *transport.BlockExecutor, error) {
	if p == nil {
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: peer %s is not configured", req.ReplicaID)
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: peer %s closed", req.ReplicaID)
	}
	target := p.target
	executor := p.executor
	p.mu.Unlock()
	if target.ReplicaID != req.ReplicaID {
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: replicaID drift target=%s request=%s", target.ReplicaID, req.ReplicaID)
	}
	if target.DataAddr != "" && req.TargetDataAddr != "" && target.DataAddr != req.TargetDataAddr {
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: target data address drift target=%s request=%s", target.DataAddr, req.TargetDataAddr)
	}
	if target.Epoch != req.Epoch || target.EndpointVersion != req.EndpointVersion {
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: lineage drift target=%d/%d request=%d/%d",
			target.Epoch, target.EndpointVersion, req.Epoch, req.EndpointVersion)
	}
	if executor == nil {
		return ReplicaTarget{}, nil, fmt.Errorf("replication: runtime recovery: executor is not configured for replica %s", req.ReplicaID)
	}
	return target, executor, nil
}

// probeSessionIDCounter mints SessionIDs for runtime-driven probes (the
// probe loop's fresh probe against a degraded peer). A probe is
// non-mutating: the replica checks its lineage without comparing it to the
// mutation lineage it holds, so its ids need no order with the replica's
// sessions. Live and recovery sessions take theirs from the replica's
// session order (adapter.SessionIDs on the peer's executor).
var probeSessionIDCounter atomic.Uint64

// MintProbeSessionID returns a fresh SessionID for use in a
// runtime-driven probe (see core/replication/probe_loop.go's
// production probeFn wiring). Always > 0.
func MintProbeSessionID() uint64 {
	return probeSessionIDCounter.Add(1)
}

// State returns the peer's current coarse health state. Thread-safe.
func (p *ReplicaPeer) State() ReplicaState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.state
}

// Status returns a point-in-time diagnostic snapshot of the peer.
// It does not mutate peer state and is safe to call concurrently with
// write, barrier, probe, recovery, and close paths.
func (p *ReplicaPeer) Status() ReplicaPeerStatus {
	p.mu.Lock()
	defer p.mu.Unlock()
	return ReplicaPeerStatus{
		ReplicaID:       p.target.ReplicaID,
		State:           p.state.String(),
		Epoch:           p.target.Epoch,
		EndpointVersion: p.target.EndpointVersion,
		DataAddr:        p.target.DataAddr,
		CtrlAddr:        p.target.ControlAddr,
		SessionID:       p.sessionID,
		ProbeInFlight:   p.probeInFlight,
		Closed:          p.closed,
		RebuildRefused:  p.rebuildRefused,
	}
}

// ShipEntry ships one live WAL entry to this peer via its BlockExecutor.
// Returns error on transport failure; on error the peer is marked
// Degraded via Invalidate. A Degraded peer rejects subsequent
// ShipEntry calls until the recovery pipeline drives it back to
// Healthy.
//
// The peer ships under its own registered lineage (peer owns its
// live-ship session); the caller-supplied lineage is informational
// only.
//
// Called by: ReplicationVolume.OnLocalWrite fan-out loop.
// Owns: peer-state mutation on ship error (via Invalidate).
// Borrows: data slice — caller retains, ShipEntry does not mutate
// and does not retain past return.
func (p *ReplicaPeer) ShipEntry(ctx context.Context, lineage transport.RecoveryLineage, lba uint32, lsn uint64, data []byte) error {
	_ = lineage // the peer owns its live lineage
	if err := ctx.Err(); err != nil {
		return err
	}
	// The caller may stop waiting on cancellation; the worker must then have
	// its own immutable copy until the exchange completes.
	data = append([]byte(nil), data...)
	p.mu.Lock()
	q, closed := p.queue, p.closed
	p.mu.Unlock()
	if closed {
		return ErrPeerQueueClosed
	}
	result := make(chan peerWorkResult, 1)
	if _, err := q.enqueueWrite(ctx, LocalWrite{LBA: lba, LSN: lsn, Data: data}, result); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r := <-result:
		return r.err
	}
}

// reopenIfHealthy runs the owner's reopen (onHealthy) when the peer is
// healthy; used once a saturated queue turned terminal.
func (p *ReplicaPeer) reopenIfHealthy() {
	p.mu.Lock()
	healthy, fn := p.state == ReplicaHealthy, p.onHealthy
	p.mu.Unlock()
	if healthy && fn != nil {
		fn()
	}
}

// emittedFramesProgress is the peer queue's in-job progress op: it resolves
// the executor's frame counter for this replica once, here, and the returned
// func loads it without any lock (the queue calls it holding q.mu). nil
// without an executor.
func (p *ReplicaPeer) emittedFramesProgress() func() uint64 {
	p.mu.Lock()
	ex, id := p.executor, p.target.ReplicaID
	p.mu.Unlock()
	if ex == nil {
		return nil
	}
	return ex.EmittedFrames(id).Load
}

func (p *ReplicaPeer) shipEntry(ctx context.Context, lineage transport.RecoveryLineage, lba uint32, lsn uint64, data []byte) error {
	_ = lineage // peer-owned lineage; caller param is informational.
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		log.Printf("replication: ship gate-close peer=%s lba=%d lsn=%d (peer closed)",
			p.target.ReplicaID, lba, lsn)
		return fmt.Errorf("replication: ShipEntry: peer %s closed", p.target.ReplicaID)
	}
	peerLineage := p.lineage
	targetID := p.target.ReplicaID
	executor := p.executor
	allowSteady := p.state == ReplicaHealthy || (p.live && p.liveAt == p.degrades)
	p.mu.Unlock()

	disposition, err := executor.FeedLiveWrite(targetID, peerLineage, allowSteady, lba, lsn, data)
	if err != nil {
		log.Printf("replication: ship FAILED peer=%s addr=%s lba=%d lsn=%d: %v",
			targetID, p.target.DataAddr, lba, lsn, err)
		p.Invalidate(fmt.Sprintf("ship error: %v", err))
		return err
	}
	if disposition == transport.LiveWriteRetained {
		logging.Debugf("replication: ship retained peer=%s lba=%d lsn=%d (state disallows steady; recovery will replay)",
			targetID, lba, lsn)
		return nil
	}
	if disposition == transport.LiveWriteNotEmitted {
		logging.Debugf("replication: ship not emitted peer=%s lba=%d lsn=%d (the shipper wrote nothing)",
			targetID, lba, lsn)
		return nil
	}
	logging.Debugf("replication: ship ok peer=%s lba=%d lsn=%d",
		targetID, lba, lsn)
	return nil
}

// Barrier runs a per-peer durability barrier and returns the
// replica's validated ack. On any transport / lineage-mismatch /
// short-payload error, translates error → peer.Invalidate +
// state=Degraded per INV-REPL-BARRIER-FAILURE-DEGRADES-PEER, then
// surfaces the error to the caller. This preserves V2's
// per-peer-execution-layer locality (V2 WALShipper.Barrier mutated
// peer state internally via failBarrier → markDegraded; V3 puts
// that mutation at the V2-faithful V3 location: ReplicaPeer.Barrier).
//
// MUST NOT gate the attempt on p.state == Degraded. The V2 "always
// attempt BarrierAll, even when all shippers are Disconnected or
// Degraded" invariant applies: an in-flight barrier may succeed
// and transition the peer back to a healthy posture; gating it
// out would make Degraded a one-way trap. Only the post-Close
// gate applies.
//
// Wire payload: sends MsgBarrierReq with the peer's registered
// lineage (unchanged from session registration). The caller-supplied
// targetLSN is passed through to BlockExecutor.Barrier but does NOT
// overwrite lineage.TargetLSN — replica's acceptMutationLineage
// requires same-authority messages to carry the same TargetLSN as
// the session was registered with, so overriding would self-reject.
// Caller uses targetLSN at the coordinator layer (comparing against
// ack.AchievedLSN) to decide per-mode durability arithmetic.
//
// Called by: reconciliation, promotion seeding and the durability coordinator.
// All callers use the peer's one worker; the ordered durability queue invokes
// barrier directly from that worker, never recursively queues itself.
// Owns: the error → Invalidate translation (peer state mutation).
// Borrows: ctx + targetLSN from caller; lineage is read from peer's
// own registered state.
func (p *ReplicaPeer) Barrier(ctx context.Context, targetLSN uint64) (transport.BarrierAck, error) {
	return p.exchange(ctx, func(ctx context.Context) (transport.BarrierAck, error) {
		return p.barrier(ctx, targetLSN)
	})
}

func (p *ReplicaPeer) exchange(ctx context.Context, fn func(context.Context) (transport.BarrierAck, error)) (transport.BarrierAck, error) {
	p.mu.Lock()
	q := p.queue
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return transport.BarrierAck{}, ErrPeerQueueClosed
	}
	return q.exchange(ctx, fn)
}

func (p *ReplicaPeer) barrier(ctx context.Context, targetLSN uint64) (transport.BarrierAck, error) {
	if err := ctx.Err(); err != nil {
		return transport.BarrierAck{}, err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return transport.BarrierAck{}, fmt.Errorf("replication: Barrier: peer %s closed", p.target.ReplicaID)
	}
	lineage := p.lineage
	p.mu.Unlock()

	logging.Debugf("replication: barrier wait peer=%s addr=%s targetLSN=%d epoch=%d",
		p.target.ReplicaID, p.target.DataAddr, targetLSN, lineage.Epoch)
	ack, err := p.executor.Barrier(p.target.ReplicaID, lineage, targetLSN)
	if err != nil {
		log.Printf("replication: barrier FAILED peer=%s addr=%s targetLSN=%d: %v",
			p.target.ReplicaID, p.target.DataAddr, targetLSN, err)
		p.Invalidate(fmt.Sprintf("barrier error: %v", err))
		return transport.BarrierAck{}, err
	}
	logging.Debugf("replication: barrier ack peer=%s targetLSN=%d achievedLSN=%d",
		p.target.ReplicaID, targetLSN, ack.AchievedLSN)
	p.mu.Lock()
	p.storeID = ack.StoreID
	p.updateCountsLocked()
	p.mu.Unlock()
	return ack, nil
}

// syncBarrier is barrier for a sync, of a Healthy peer. A write during a
// membership change is offered to no peer: a peer that lacks only what its
// live lane has not sent gets it, up to targetLSN, and is asked again.
// Worker-only, like barrier.
func (p *ReplicaPeer) syncBarrier(ctx context.Context, targetLSN uint64) (transport.BarrierAck, error) {
	p.mu.Lock()
	seen := p.degrades
	p.mu.Unlock()
	sent, _ := p.laneEnd()
	ack, err := p.barrier(ctx, targetLSN)
	if err != nil || ack.AchievedLSN >= targetLSN || ack.AchievedLSN < sent {
		return ack, err
	}
	// The shipper's timer may have sent some of it meanwhile.
	if sent, ok := p.laneEnd(); !ok || ack.AchievedLSN > sent {
		return ack, nil
	}
	if err := p.resumeLive(ack.AchievedLSN, targetLSN, seen); err != nil {
		log.Printf("replication: peer %s is not sent what it lacks: %v", p.target.ReplicaID, err)
		return ack, nil
	}
	return p.barrier(ctx, targetLSN)
}

// resumeLive sends the peer, on its live session, the entries above endLSN,
// the end it has just reported in a barrier, through head, and lets the writes
// after them follow (see live; seen is its degrades when the heal began).
// Worker-only, like barrier.
func (p *ReplicaPeer) resumeLive(endLSN, head, seen uint64) error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return fmt.Errorf("replication: resume live: peer %s closed", p.target.ReplicaID)
	}
	lineage := p.lineage
	p.mu.Unlock()
	if err := p.executor.ResumeLive(p.target.ReplicaID, lineage, endLSN, head); err != nil {
		return err
	}
	p.mu.Lock()
	if seen == p.degrades { // else a newer heal may have opened the lane
		p.live, p.liveAt = true, seen
	}
	p.mu.Unlock()
	log.Printf("replication: peer %s live lane resumed from lsn=%d", p.target.ReplicaID, endLSN+1)
	return nil
}

// laneEnd returns the last entry that the live lane has sent to a Healthy peer;
// ok is false for any other one, which may lack earlier entries. Worker-only,
// like barrier.
func (p *ReplicaPeer) laneEnd() (lsn uint64, ok bool) {
	if p.State() != ReplicaHealthy {
		return 0, false
	}
	return p.executor.WalShipperFor(p.target.ReplicaID).Cursor(), true
}

// liveLaneOn reports whether the live lane writes to the connection that a
// barrier asks on. Worker-only, like barrier.
func (p *ReplicaPeer) liveLaneOn() bool {
	p.mu.Lock()
	lineage := p.lineage
	p.mu.Unlock()
	return p.executor.LiveLaneOn(p.target.ReplicaID, lineage)
}

// learnStore asks the peer for its store with a barrier at LSN 0 and
// records it. Unlike Barrier, a failure does not degrade the peer: a
// replica that does not answer yet (it starts after the primary installed
// it) holds nothing to be wrong about, and nothing re-probes a degraded
// peer while no write runs. It reports whether the store is now known.
func (p *ReplicaPeer) learnStore() bool {
	p.mu.Lock()
	if p.closed || p.state != ReplicaHealthy {
		p.mu.Unlock()
		return false
	}
	lineage := p.lineage
	p.mu.Unlock()
	ack, err := p.executor.Barrier(p.target.ReplicaID, lineage, 0)
	if err != nil || ack.StoreID.IsZero() {
		return false
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.state != ReplicaHealthy {
		return false
	}
	p.storeID = ack.StoreID
	p.updateCountsLocked()
	return true
}

// learningStore reports whether a store-learning retry should go on: the
// peer is open, Healthy and its store is still unknown.
func (p *ReplicaPeer) learningStore() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return !p.closed && p.state == ReplicaHealthy && p.storeID.IsZero()
}

// Fence issues a synchronous fence exchange against this peer using
// the caller-supplied lineage. Returns nil on success or a
// descriptive error on any failure. On error, marks the peer
// Degraded via Invalidate (parallel to Barrier).
//
// Lineage is caller-supplied (not peer-owned) because fence is used
// to confirm a SPECIFIC authority tuple was received — typically
// when the coordinator wants to verify an old lineage was acked
// before advancing. The caller knows which lineage matters; the
// peer doesn't drive the choice.
//
// Called by: DurabilityCoordinator on quorum-loss recovery; recovery
// pipeline.
// Owns: error → Invalidate translation on failure.
// Borrows: ctx + lineage from caller.
func (p *ReplicaPeer) Fence(ctx context.Context, lineage transport.RecoveryLineage) error {
	_, err := p.exchange(ctx, func(ctx context.Context) (transport.BarrierAck, error) {
		return transport.BarrierAck{}, p.fence(ctx, lineage)
	})
	return err
}

func (p *ReplicaPeer) fence(ctx context.Context, lineage transport.RecoveryLineage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return fmt.Errorf("replication: Fence: peer %s closed", p.target.ReplicaID)
	}
	p.mu.Unlock()

	if err := p.executor.FenceSync(p.target.ReplicaID, lineage); err != nil {
		p.Invalidate(fmt.Sprintf("fence error: %v", err))
		return err
	}
	return nil
}

// SetState transitions the peer to the given state per the
// ReplicaState machine. Invalid transitions log a warning but DO NOT
// panic — silent rejection lets the coordinator keep running while
// the misbehavior is investigated. The caller MUST hold appropriate
// context (e.g., ack observation or ErrWALRecycled detection) before
// requesting a transition.
//
// Allowed transitions:
//
//	any        → Healthy        (initial / ack-confirmed steady)
//	Healthy    → Degraded       (ship/barrier failure)
//	Degraded   → Healthy        (recovery completed)
//	Healthy    → CatchingUp     (probe → catch-up decision)
//	Degraded   → CatchingUp     (probe after transient drop)
//	CatchingUp → Healthy        (catch-up done-ack)
//	CatchingUp → NeedsRebuild   (ErrWALRecycled OR retry exhausted)
//	Degraded   → NeedsRebuild   (probe → rebuild decision)
//	NeedsRebuild → CatchingUp   (its rebuild has started)
//
// Called by: coordinator (catch-up flow, ErrWALRecycled escalation)
// and engine SessionClose handler (close-with-success returns to
// Healthy).
// Owns: peer-state mutation under internal lock.
func (p *ReplicaPeer) SetState(next ReplicaState) {
	p.setState(next, nil)
}

// setState is SetState; with healSeen it is a heal's Healthy, applied only
// if no degrade reached the peer since *healSeen was read (HealIfInSync).
// It reports whether this call applied next.
func (p *ReplicaPeer) setState(next ReplicaState, healSeen *uint64) bool {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return false
	}
	prev := p.state
	if healSeen != nil && *healSeen != p.degrades {
		refused := p.rebuildRefused
		p.mu.Unlock()
		log.Printf("replication: peer %s heal dropped: a degrade reached the peer after the heal began (now %s, rebuild refused %q)",
			p.target.ReplicaID, prev, refused)
		return false
	}
	if !replicaStateTransitionAllowed(prev, next) {
		p.mu.Unlock()
		log.Printf("replication: peer %s rejected illegal state transition %s → %s",
			p.target.ReplicaID, prev, next)
		return false
	}
	p.state = next
	if next != ReplicaHealthy {
		p.storeID = storage.StoreID{}
		p.degrades++
	} else {
		p.rebuildRefused = ""
	}
	p.updateCountsLocked()
	onHealthy := p.onHealthy
	p.mu.Unlock()
	log.Printf("replication: peer %s state %s → %s", p.target.ReplicaID, prev, next)
	if prev != ReplicaHealthy && next == ReplicaHealthy && onHealthy != nil {
		onHealthy()
	}
	return true
}

// AttestedStore is the store this peer counts toward write ACKs with: its
// last successful barrier's store id while the peer is Healthy. false while
// the peer is not Healthy, or no barrier has reported a store since it
// became Healthy (a peer healed without a barrier is attested by its next
// one).
func (p *ReplicaPeer) AttestedStore() (storage.StoreID, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.closed || p.state != ReplicaHealthy || p.storeID.IsZero() {
		return storage.StoreID{}, false
	}
	return p.storeID, true
}

// countsTowardAcks reports whether a write or barrier this peer answers
// counts toward the volume's write ACKs: it is Healthy and, where stores
// are required, its barrier-reported store is the one the master recorded
// for it. A peer rebuilt onto a new store answers barriers (that is how its
// store is learned) but does not count until the master records that store:
// otherwise it could hold the only copy of an acknowledged write that no
// promotion could verify. It takes no lock: RefreshLiveShipSessionAfter holds
// p.mu while it waits for a frame on the wire, and a guest write asks this.
func (p *ReplicaPeer) countsTowardAcks() bool { return p.counts.Load() }

func (p *ReplicaPeer) updateCountsLocked() {
	p.counts.Store(!p.closed && p.state == ReplicaHealthy &&
		(!p.requireAttest || (!p.storeID.IsZero() && p.expected == p.storeID)))
}

func (p *ReplicaPeer) setRequireAttest() {
	p.mu.Lock()
	p.requireAttest = true
	p.updateCountsLocked()
	p.mu.Unlock()
}

// setExpectedStore records the store the master recorded for the peer and
// reports whether it changed.
func (p *ReplicaPeer) setExpectedStore(id storage.StoreID) bool {
	p.mu.Lock()
	changed := p.expected != id
	p.expected = id
	p.updateCountsLocked()
	p.mu.Unlock()
	return changed
}

func (p *ReplicaPeer) expectedStore() storage.StoreID {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.expected
}

func (p *ReplicaPeer) setOnHealthy(fn func()) {
	p.mu.Lock()
	p.onHealthy = fn
	p.mu.Unlock()
}

func (p *ReplicaPeer) setBeforeHealCommit(fn func()) {
	p.mu.Lock()
	p.beforeHealCommit = fn
	p.mu.Unlock()
}

func (p *ReplicaPeer) setReconcile(fn func(ctx context.Context, seen uint64) (inSync, diverged bool, reason string)) {
	p.mu.Lock()
	p.reconcile = fn
	p.mu.Unlock()
}

// HealIfInSync is the only way a recovery verdict returns a peer to
// Healthy: a reconciliation in this session must say its entries are the
// primary's (an entry's identity is (epoch, LSN); a length or a probe never
// decides it). Diverged -> NeedsRebuild; behind or unanswered -> Degraded.
// Without a reconcile (no epoch table) the verdict is applied as before.
func (p *ReplicaPeer) HealIfInSync(ctx context.Context, why string) bool {
	p.mu.Lock()
	fn := p.reconcile
	seen := p.degrades
	beforeCommit := p.beforeHealCommit
	p.mu.Unlock()
	// Each commit is checked against seen, and the heal reports its own
	// commit, not the peer's state: a later heal may have healed the peer.
	if fn == nil {
		if beforeCommit != nil {
			beforeCommit()
		}
		return p.setState(ReplicaHealthy, &seen)
	}
	inSync, diverged, reason := fn(ctx, seen)
	switch {
	case inSync:
		if beforeCommit != nil {
			beforeCommit()
		}
		// The reconcile ran outside the lock: a degrade, a new session or
		// a divergence since seen is newer than its verdict, and stands.
		return p.setState(ReplicaHealthy, &seen)
	case diverged:
		markDiverged(p, why+": "+reason)
	default:
		p.Invalidate(why + ": not in sync: " + reason)
	}
	return false
}

// replicaStateTransitionAllowed is the table-driven transition gate.
// See SetState godoc for the rule list. Only the start of a recovery
// session leaves NeedsRebuild: neither a heal nor a failure does.
func replicaStateTransitionAllowed(prev, next ReplicaState) bool {
	if prev == next {
		return true // idempotent reset is harmless
	}
	if next == ReplicaHealthy {
		// Anything but NeedsRebuild can resume Healthy. That one goes
		// through the session of its rebuild.
		return prev != ReplicaNeedsRebuild
	}
	switch prev {
	case ReplicaUnknown, ReplicaHealthy:
		return next == ReplicaDegraded || next == ReplicaCatchingUp
	case ReplicaDegraded:
		return next == ReplicaCatchingUp || next == ReplicaNeedsRebuild
	case ReplicaCatchingUp:
		return next == ReplicaNeedsRebuild || next == ReplicaDegraded
	case ReplicaNeedsRebuild:
		return next == ReplicaCatchingUp
	}
	return false
}

// Invalidate marks the peer Degraded and logs the reason. Healthy ↔
// Degraded transitions happen on ship / barrier failure; the richer
// transitions (CatchingUp, NeedsRebuild) flow through SetState.
// Calling Invalidate on an already-Degraded peer is a no-op (beyond
// the log line — still useful because the reason string may be new).
// Calling it on a NeedsRebuild peer keeps NeedsRebuild: Invalidate obeys
// replicaStateTransitionAllowed like SetState.
//
// Called by: ShipEntry on transport error; ReplicationVolume on
// explicit peer-down from authority updates.
// Owns: peer-state mutation under internal lock.
// Borrows: reason string — caller retains.
func (p *ReplicaPeer) Invalidate(reason string) {
	p.invalidate(reason, false)
}

// InvalidateRebuildRefused is Invalidate for a refused rebuild: under the
// same lock it also records reason as the peer's RebuildRefused, so no
// status shows the refusal's degradation without its reason, and a heal
// cannot land between the two and leave a Healthy peer carrying it. A
// NeedsRebuild peer keeps its state and records the reason. A later
// degraded reason keeps it; turning Healthy clears it (SetState).
func (p *ReplicaPeer) InvalidateRebuildRefused(reason string) {
	p.invalidate(reason, true)
}

func (p *ReplicaPeer) invalidate(reason string, rebuildRefused bool) {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.degrades++
	if rebuildRefused {
		// Never Healthy after this call: the state below is Degraded or
		// NeedsRebuild, both under this lock.
		p.rebuildRefused = reason
	}
	prev := p.state
	// Invalidate goes through the same transition gate as SetState, so
	// it can never move a peer out of NeedsRebuild.
	// Every other state may move to Degraded, so their behaviour is
	// unchanged. The log line is Invalidate's only other effect and is
	// kept either way: the reason may be new.
	if !replicaStateTransitionAllowed(prev, ReplicaDegraded) {
		p.mu.Unlock()
		log.Printf("replication: peer %s invalidated, state kept (prev=%s, reason=%s)",
			p.target.ReplicaID, prev, reason)
		return
	}
	p.state = ReplicaDegraded
	p.storeID = storage.StoreID{}
	p.updateCountsLocked()
	p.mu.Unlock()
	log.Printf("replication: peer %s invalidated (prev=%s, reason=%s)",
		p.target.ReplicaID, prev, reason)
}

// Close tears down the peer's registered session in the executor and
// prevents further ShipEntry calls. Idempotent — second and later
// calls are no-ops and return nil. Does NOT close the executor
// (caller owns executor lifecycle, BUG-005 discipline).
//
// Called by: ReplicationVolume.UpdateReplicaSet when removing this
// peer from the authoritative replica set.
// Owns: invalidation of the peer's session in the executor; setting
// the closed flag.
// Borrows: nothing.
func (p *ReplicaPeer) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	queue := p.queue
	sessionID := p.sessionID
	replicaID := p.target.ReplicaID
	p.state = ReplicaUnknown
	p.updateCountsLocked()
	p.mu.Unlock()
	p.executor.InvalidateSession(replicaID, sessionID, "replica peer closed")
	queue.closeAndWait()
	return nil
}
