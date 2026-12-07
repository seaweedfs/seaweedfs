package volume

import (
	"context"
	"fmt"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"time"
)

// RunWorkspaceLease is the one-shot workspace lease lifecycle for this process.
// The view is gated from Host.New, including the interval before assignment or
// the first lease. A new assignment after fencing requires a new process.
// Stop must drain/close frontend, capture and replication, then observe the
// stored detached HEAD. It must not take a final cut on revocation or expiry.
func (h *Host) RunWorkspaceLease(ctx context.Context, stop func(context.Context, *control.WorkspaceIdentity) (uint64, error)) error {
	return h.runWorkspaceLease(ctx, stop, nil)
}

// beforeInstall is a deterministic test seam before guard publication.
func (h *Host) runWorkspaceLease(ctx context.Context, stop func(context.Context, *control.WorkspaceIdentity) (uint64, error), beforeInstall func()) error {
	if !h.cfg.WorkspaceLease || stop == nil {
		return fmt.Errorf("workspace lease runtime is not configured")
	}
	if !h.workspaceLeaseStarted.CompareAndSwap(false, true) {
		return fmt.Errorf("workspace lease runtime already started")
	}
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	var heartbeatWaitStart time.Time
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		p := h.view.Projection()
		// The first renewal waits for this process's first answered heartbeat:
		// before it the master holds only a predecessor's report. No guard is
		// installed while it waits, so the view stays gated (no renewal, no
		// serving). Past one lease validity the wait is a typed master-wait
		// reason; it is not a fence, so a later answer (the master's store
		// back, the host re-registered) still installs the guard without a
		// restart.
		if p.Epoch > 0 && !h.firstHeartbeatAnswered() {
			if heartbeatWaitStart.IsZero() {
				heartbeatWaitStart = time.Now()
				if hook := firstHeartbeatWaitStarted; hook != nil {
					hook(heartbeatWaitStart)
				}
			}
			if time.Since(heartbeatWaitStart) >= firstHeartbeatWait {
				h.mw.firstHeartbeatOverdue(heartbeatWaitStart)
			}
		}
		if p.Epoch > 0 && h.firstHeartbeatAnswered() {
			h.mw.firstHeartbeatOverdue(time.Time{})
			id := &control.WorkspaceIdentity{VolumeId: h.cfg.VolumeID, ReplicaId: h.cfg.ReplicaID, ServerId: h.cfg.ServerID, Epoch: p.Epoch}
			guard, err := NewWorkspaceLeaseGuard(h.view, control.NewWorkspaceServiceClient(h.conn), id, func(c context.Context) (uint64, error) { return stop(c, id) }, nil)
			if err != nil {
				return err
			}
			guard.observe, guard.barrierAt, guard.adoptLevel = h.mw.renewal, h.mw.barrierTime, h.adoptFormatLevel
			if beforeInstall != nil {
				beforeInstall()
			}
			h.workspaceLeaseMu.Lock()
			// The guard is not yet shared: publish it already fenced if a
			// synchronous shutdown won the race with this installer.
			if prior := h.view.workspaceGuard.Load(); prior != nil {
				// Before this one-shot install, only FenceWorkspaceLease can
				// publish a guard: its terminal cause must survive installation.
				guard.fenceLocked(prior.FenceCause())
			}
			if ctx.Err() != nil {
				guard.fenceLocked("shutdown requested (context cancelled)")
			}
			guard.stopPending = h.workspaceStopPending
			h.view.workspaceGuard.Store(guard)
			h.workspaceLeaseMu.Unlock()
			return guard.Run(ctx)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// firstHeartbeatWait is how long the wait for the first answered heartbeat
// lasts before it is reported as the master-wait reason
// first_heartbeat_unanswered (one lease validity). The lease runtime's wait
// has no bound of its own and never fences or exits; the chunk startup wait
// keeps its own bound (MasterWaitLimit after the first reply), which the
// reason reports as Until. Tests shorten it.
var firstHeartbeatWait = maxRenewalValidity

// firstHeartbeatWaitStarted, when set (tests only), is told when the lease
// runtime starts waiting for the first answered heartbeat.
var firstHeartbeatWaitStarted func(time.Time)

// firstHeartbeatAnswered reports whether the lease runtime may renew: the
// master has answered this process's first heartbeat (with its incarnation),
// so a renewal is judged on this process's own report, never on a
// predecessor's. A host whose heartbeat loop never started (Start not called)
// has nothing to wait for.
func (h *Host) firstHeartbeatAnswered() bool {
	if !h.started.Load() {
		return true
	}
	select {
	case <-h.heartbeatAnswered:
		return true
	default:
		return false
	}
}

// WorkspaceStopPending is called when a graceful stop of volumeID has begun
// (its chunk layer is being detached): the lease guard renews at once and
// then sleeps at most stopPendingPoll between renewals, instead of its normal
// renewal delay, so it sees the revocation that follows sooner. Scheduling
// only: what the guard admits or ACKs is unchanged. It returns this detach
// attempt's token for WorkspaceStopResumed; other volume ids are ignored
// (token 0). Never blocks.
func (h *Host) WorkspaceStopPending(volumeID string) uint64 {
	if volumeID != h.cfg.VolumeID {
		return 0
	}
	h.workspaceLeaseMu.Lock()
	defer h.workspaceLeaseMu.Unlock()
	h.workspaceStopAttempt++
	h.workspaceStopPending = true
	if g := h.view.workspaceGuard.Load(); g != nil {
		g.StopPending()
	}
	return h.workspaceStopAttempt
}

// WorkspaceStopResumed is called when the detach attempt that returned
// attempt provably did not happen and the volume serves again: stop-pending
// ends and the guard returns to its normal renewal delay. A token other than
// the latest attempt's (an older attempt, 0, another volume) changes nothing,
// so an old attempt's resume never clears a newer pending detach. Never blocks.
func (h *Host) WorkspaceStopResumed(volumeID string, attempt uint64) {
	if volumeID != h.cfg.VolumeID || attempt == 0 {
		return
	}
	h.workspaceLeaseMu.Lock()
	defer h.workspaceLeaseMu.Unlock()
	if !h.workspaceStopPending || attempt != h.workspaceStopAttempt {
		return
	}
	h.workspaceStopPending = false
	if g := h.view.workspaceGuard.Load(); g != nil {
		g.ClearStopPending()
	}
}

// FenceWorkspaceLease closes admission synchronously before process shutdown.
// Physical drain remains owned by run's stop callback; this never ACKs/cuts.
func (h *Host) FenceWorkspaceLease() {
	h.workspaceLeaseMu.Lock()
	defer h.workspaceLeaseMu.Unlock()
	// INV-WS-STARTUP-RETRY-001: the guard owns the only terminal latch,
	// including shutdown before its runtime installation.
	g := h.view.workspaceGuard.Load()
	if g == nil {
		g = &WorkspaceLeaseGuard{}
	}
	g.mu.Lock()
	g.fenceLocked("host shutdown requested")
	g.mu.Unlock()
	h.view.workspaceGuard.Store(g)
}

// WorkspaceLeaseRevoking distinguishes the ACK-owning planned drain from a
// retryable fence without interpreting an error string (M2 Revoking -> Revoked).
func (h *Host) WorkspaceLeaseRevoking() bool {
	g := h.view.workspaceGuard.Load()
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.revoked
}
