package volume

import (
	"context"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
	"github.com/seaweedfs/seaweed-block/core/engine"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/transport"
)

// PeerCommandExecutor adapts a *replication.ReplicaPeer's transport
// BlockExecutor + ReplicaState mutators to satisfy
// adapter.CommandExecutor for a per-peer VolumeReplicaAdapter.
//
// Most methods are pure delegation to the peer's transport executor
// (Probe / StartCatchUp / StartRebuild / StartRecoverySession /
// InvalidateSession / Fence). The two value-adds:
//
//  1. SetOnSessionStart / SetOnSessionClose intercept the underlying
//     callbacks to ALSO drive peer.SetState transitions
//     (Degraded → CatchingUp on SessionStart; CatchingUp → Healthy
//     on SessionClose with Success=true). Without this, the peer
//     would stay Degraded after a successful catch-up and the probe
//     loop would keep probing a healthy peer forever.
//
//  2. PublishHealthy / PublishDegraded translate the engine's
//     "operator-visible publication" verdict into runtime peer state
//     mutations (peer.SetState(Healthy) / peer.Invalidate(reason)).
//     The transport executor logs them only; the runtime peer state
//     machine is what gates Ship + ProbeIfDegraded.
//
// Lifecycle: PeerCommandExecutor borrows both the *ReplicaPeer and
// the underlying *transport.BlockExecutor. It does NOT close
// either — caller (PeerAdapterRegistry) owns lifecycle.
type PeerCommandExecutor struct {
	peer  *replication.ReplicaPeer
	inner *transport.BlockExecutor // == peer.Executor(); cached for clarity
}

// NewPeerCommandExecutor wraps a peer's transport executor with peer
// state-mutation interceptors. Returns an adapter.CommandExecutor
// suitable for adapter.NewVolumeReplicaAdapter.
//
// Called by: PeerAdapterRegistry.OnPeerAdded.
func NewPeerCommandExecutor(peer *replication.ReplicaPeer) *PeerCommandExecutor {
	return &PeerCommandExecutor{
		peer:  peer,
		inner: peer.Executor(),
	}
}

// SessionIDs is the peer's session order (adapter.SessionIDSource): the
// adapter's recovery sessions and the peer's live session share it.
func (p *PeerCommandExecutor) SessionIDs() *adapter.SessionIDs { return p.inner.SessionIDs() }

// --- Session-lifecycle callback interceptors (peer state translation) ---

// SetOnSessionStart wraps the adapter-supplied callback so a session
// start ALSO transitions peer.state Degraded → CatchingUp. The
// adapter's own bookkeeping still runs after.
func (p *PeerCommandExecutor) SetOnSessionStart(fn adapter.OnSessionStart) {
	p.inner.SetOnSessionStart(func(r adapter.SessionStartResult) {
		// Best-effort transition: SetState rejects illegal transitions.
		// A rejected transition logs but does not panic. This is also how
		// a peer leaves NeedsRebuild; a catch-up that starts there fails,
		// because it compares the histories first.
		p.peer.SetState(replication.ReplicaCatchingUp)
		if fn != nil {
			fn(r)
		}
	})
}

// SetOnSessionClose wraps the adapter-supplied callback so a
// successful recovery session first rotates the peer's steady live
// session, then transitions peer.state CatchingUp → Healthy. The
// rotation is the EndSession → steady-capable handoff: post-recovery
// live traffic must not reuse a pre-recovery broken TCP conn or stale
// session ID.
func (p *PeerCommandExecutor) SetOnSessionClose(fn adapter.OnSessionClose) {
	p.inner.SetOnSessionClose(func(r adapter.SessionCloseResult) {
		r = p.afterSessionClose(r)
		// Failure path (after the re-draw above): the adapter feeds engine
		// SessionClosedFailed which (per FailureKind) may emit
		// PublishDegraded; that lands at our PublishDegraded
		// override and calls peer.Invalidate. We do NOT
		// pre-mutate peer state on session close failure here
		// to avoid double-mutation.
		if fn != nil {
			fn(r)
		}
	})
}

// afterSessionClose re-draws the peer's live session above the closed
// recovery session, whatever its outcome: a session the replica admitted
// moved its held lineage even when its close failed (a lost final ack),
// and a live frame below it would be refused as stale. A completed one
// also advances the cursor and heals the peer when it is in sync.
func (p *PeerCommandExecutor) afterSessionClose(r adapter.SessionCloseResult) adapter.SessionCloseResult {
	if !r.Success {
		if err := p.peer.RefreshLiveShipSessionAfter(r.SessionID, 0, "recovery session failed"); err != nil {
			p.peer.Invalidate("live session refresh failed: " + err.Error())
		}
		return r
	}
	if err := p.peer.RefreshLiveShipSessionAfter(r.SessionID, r.AchievedLSN, "recovery session completed"); err != nil {
		r.Success = false
		r.FailReason = err.Error()
		p.peer.Invalidate("live session refresh failed: " + err.Error())
		return r
	}
	ctx, cancel := context.WithTimeout(context.Background(), healReconcileTimeout)
	p.peer.HealIfInSync(ctx, "recovery session completed")
	cancel()
	return r
}

// SetOnFenceComplete wraps the adapter-supplied callback so a completed
// fence first re-draws the peer's live session above the fence's, then
// lets the engine advance Reachability.FencedEpoch (the ack-gate for
// Healthy). A fence mints its own session from the peer's one session
// order, and the replica holds the fence's lineage once it acknowledges
// it: the live session, drawn earlier, would be below it, and every later
// barrier or ship on it refused as stale. The re-draw runs only once the
// fence's exchange is over (this callback), so the replica never holds a
// live lineage above an in-flight fence; and it runs on a failed fence too,
// since the replica may have admitted the fence and only its reply was lost.
func (p *PeerCommandExecutor) SetOnFenceComplete(fn adapter.OnFenceComplete) {
	p.inner.SetOnFenceComplete(func(r adapter.FenceResult) {
		r = p.afterFence(r)
		if fn != nil {
			fn(r)
		}
	})
}

// afterFence re-draws the peer's live session above the fence's session,
// whatever the fence's outcome.
func (p *PeerCommandExecutor) afterFence(r adapter.FenceResult) adapter.FenceResult {
	reason := "fence completed"
	if !r.Success {
		reason = "fence failed"
	}
	if err := p.peer.RefreshLiveShipSessionAfter(r.SessionID, 0, reason); err != nil {
		p.peer.Invalidate("live session refresh after fence failed: " + err.Error())
		if r.Success {
			r.Success = false
			r.FailReason = err.Error()
		}
	}
	return r
}

// --- Wire-level command delegation (verbatim to inner) ---

// Probe adds what only this primary knows to the answer: its last barrier
// found the peer's history to be another one.
func (p *PeerCommandExecutor) Probe(replicaID, dataAddr, ctrlAddr string, sessionID, epoch, endpointVersion uint64) adapter.ProbeResult {
	r := p.inner.Probe(replicaID, dataAddr, ctrlAddr, sessionID, epoch, endpointVersion)
	r.ObservedAt = p.SessionIDs().Next()
	r.Diverged = p.peer.State() == replication.ReplicaNeedsRebuild
	return r
}

func (p *PeerCommandExecutor) StartCatchUp(replicaID string, sessionID, epoch, endpointVersion, fromLSN, frontierHint uint64) error {
	return p.inner.StartCatchUp(replicaID, sessionID, epoch, endpointVersion, fromLSN, frontierHint)
}

// RebuildRefusal forwards the transport's typed refusal of every rebuild
// (a legacy single-lane executor), so the adapter records it once per need.
func (p *PeerCommandExecutor) RebuildRefusal() string { return p.inner.RebuildRefusal() }

func (p *PeerCommandExecutor) StartRebuild(replicaID string, sessionID, epoch, endpointVersion, frontierHint uint64) error {
	return p.inner.StartRebuild(replicaID, sessionID, epoch, endpointVersion, frontierHint)
}

func (p *PeerCommandExecutor) StartRecoverySession(
	replicaID string,
	sessionID, epoch, endpointVersion, frontierHint uint64,
	contentKind engine.RecoveryContentKind,
	policy engine.RecoveryRuntimePolicy,
) error {
	return p.inner.StartRecoverySession(replicaID, sessionID, epoch, endpointVersion, frontierHint, contentKind, policy)
}

func (p *PeerCommandExecutor) InvalidateSession(replicaID string, sessionID uint64, reason string) {
	p.inner.InvalidateSession(replicaID, sessionID, reason)
}

func (p *PeerCommandExecutor) Fence(replicaID string, sessionID, epoch, endpointVersion uint64) error {
	return p.inner.Fence(replicaID, sessionID, epoch, endpointVersion)
}

// --- Operator-visible publication (translate to peer state) ---

// PublishHealthy translates the engine's "this peer is operator-
// visible healthy" verdict into peer.SetState(Healthy). The
// underlying transport executor's PublishHealthy is a log-only stub;
// without this translation, the runtime peer state stays Degraded
// after a successful catch-up and the probe loop keeps polling a
// peer that's already caught up.
func (p *PeerCommandExecutor) PublishHealthy(replicaID string) {
	ctx, cancel := context.WithTimeout(context.Background(), healReconcileTimeout)
	defer cancel()
	if !p.peer.HealIfInSync(ctx, "engine published healthy") {
		return // not in sync by (epoch, LSN): not counted, never healed on length
	}
	p.inner.PublishHealthy(replicaID)
}

// healReconcileTimeout bounds the reconciliation barrier a heal runs.
const healReconcileTimeout = 5 * time.Second

// PublishDegraded translates the engine's degraded-publication
// verdict into peer.Invalidate(reason). Same rationale as
// PublishHealthy: the transport executor logs only. A refused rebuild
// also records its reason on the peer, which /status/peers serves.
func (p *PeerCommandExecutor) PublishDegraded(replicaID string, reason string) {
	if reason == transport.LegacyRebuildRefusedReason {
		p.peer.InvalidateRebuildRefused(reason)
	} else {
		p.peer.Invalidate(reason)
	}
	p.inner.PublishDegraded(replicaID, reason)
}
