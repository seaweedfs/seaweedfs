package master

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// PruneUnusedSpecPlacements removes only placement-only entries at startup.
// A volume record, authority line, binding, reservation or uncertain authority
// recovery keeps the entry. No controller or RPC may run during this step.
func (h *Host) PruneUnusedSpecPlacements(ctx context.Context, desired []string) error {
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	if h.started.Load() {
		return fmt.Errorf("spec placement cleanup requires a host that has not started")
	}
	stores := h.Lifecycle()
	if stores == nil {
		return fmt.Errorf("spec placement cleanup requires lifecycle stores")
	}
	if len(h.Publisher().LoadErrors()) != 0 {
		return nil
	}
	keep := make(map[string]bool, len(desired))
	for _, id := range desired {
		keep[id] = true
	}
	h.specDesired = keep
	for _, p := range stores.Placements.ListPlacements() {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := p.VolumeID
		if keep[id] || stores.Deletions.Reserved(id) {
			continue
		}
		if _, exists := stores.Volumes.GetVolume(id); exists {
			continue
		}
		if _, exists := h.Publisher().VolumeAuthorityLine(id); exists {
			continue
		}
		if _, bound, err := stores.WorkspaceBindings.Get(id); err != nil {
			return err
		} else if bound {
			continue
		}
		if err := stores.Placements.DeletePlacement(id); err != nil {
			return err
		}
	}
	return nil
}

// ReconcileDeletedSpecVolumes performs an explicit pass. Retirement always checks
// the lease barrier before a fresh HEAD read. A kept in-spec record reuses its
// terminal NoWork proof under the permanent tombstone; restart loses it.
func (h *Host) ReconcileDeletedSpecVolumes(ctx context.Context) error {
	return h.reconcileDeletedSpecVolumes(ctx, false, time.Now())
}

// A background pass snapshots the inventory once and visits it in cursor order.
// Nonterminal/error reads and failed local removals retry no faster than the
// configured observation freshness window. This is pacing, not a validity TTL.
func (h *Host) reconcileDeletedSpecVolumes(ctx context.Context, paced bool, now time.Time) error {
	stores := h.Lifecycle()
	readHead := h.cfg.LayoutRetirementReadHead
	if readHead == nil {
		readHead = h.cfg.LayoutReadHead
	}
	if stores == nil || readHead == nil {
		return nil
	}
	h.retirementMu.Lock()
	defer h.retirementMu.Unlock()
	started := time.Now()
	eligible, reads, timeouts, retired := 0, 0, 0, 0
	reasons := map[string]int{}
	skip := func(id, reason string, err error) {
		reasons[reason]++
		if h.log != nil && (reason == "head_read_failed" || reason == "metadata_removal_failed") {
			h.log.Printf("blockmaster: deletion retirement skipped volume=%q reason=%s error=%v", id, reason, err)
		}
	}
	records := stores.Volumes.ListVolumes()
	if h.retirementNext == nil {
		h.retirementNext = map[string]time.Time{}
	}
	current := make(map[string]bool, len(records))
	for _, rec := range records {
		current[rec.Spec.VolumeID] = true
	}
	for id := range h.retirementNext {
		if !current[id] {
			delete(h.retirementNext, id)
		}
	}
	h.noWork.Range(func(key, _ any) bool {
		if !current[key.(string)] {
			h.noWork.Delete(key)
			h.noWorkChanges.Add(1)
		}
		return true
	})
	// Count the pass's pending inventory even if cancellation stops its visits.
	for _, rec := range records {
		id := rec.Spec.VolumeID
		proof, known := h.noWork.Load(id)
		terminalKept := known && proof == layout.StateDeleted && (h.specDesired == nil || h.specDesired[id])
		if stores.Deletions.CommittedSnapshot(id) && !terminalKept {
			eligible++
		}
	}
	// An idle inventory stays silent; a pass with pending records reports.
	if h.log != nil && eligible > 0 {
		h.log.Printf("blockmaster: deletion retirement pass start=%s", started.UTC().Format(time.RFC3339Nano))
		defer func() {
			h.log.Printf("blockmaster: deletion retirement pass start=%s end=%s eligible=%d reads=%d timeouts=%d retired=%d skips=%v", started.UTC().Format(time.RFC3339Nano), time.Now().UTC().Format(time.RFC3339Nano), eligible, reads, timeouts, retired, reasons)
		}()
	}
	// Volume records are sorted; the cursor is constant-size and wraps.
	start := sort.Search(len(records), func(i int) bool { return records[i].Spec.VolumeID > h.retirementAfter })
	for i := 0; i < len(records); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec := records[(start+i)%len(records)]
		id := rec.Spec.VolumeID
		if !stores.Deletions.CommittedSnapshot(id) {
			skip(id, "not_reserved", nil)
			continue
		}
		proof, terminal := h.noWork.Load(id)
		terminal = terminal && proof == layout.StateDeleted
		// Kept records cannot retire; their terminal NoWork proof never
		// changes under a permanent tombstone, so there is no remote polling.
		if terminal && (h.specDesired == nil || h.specDesired[id]) {
			skip(id, "in_spec_terminal", nil)
			continue
		}
		if paced && now.Before(h.retirementNext[id]) {
			skip(id, "paced", nil)
			continue
		}
		if err := h.Publisher().NoLiveWorkspaceLease(ctx, id); err != nil {
			skip(id, "lease_not_proven_ended", err)
			continue
		}
		h.retirementAfter = id
		h.retirementNext[id] = now.Add(h.cfg.Freshness.EffectiveFreshnessWindow())
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		reads++
		head, readErr := readHead(readCtx, rec.Spec)
		ended := readCtx.Err()
		cancel()
		if errors.Is(ended, context.DeadlineExceeded) || errors.Is(readErr, context.DeadlineExceeded) {
			timeouts++
		}
		if ended != nil {
			skip(id, "head_read_cancelled", ended)
			continue
		}
		if readErr != nil && !errors.Is(readErr, layout.ErrHeadAbsent) {
			skip(id, "head_read_failed", readErr)
			continue
		}
		state := head.State
		if errors.Is(readErr, layout.ErrHeadAbsent) {
			state = layout.StateDeleted
		}
		var err error
		if state != layout.StateDeleting && state != layout.StateDeleted {
			skip(id, "head_not_deleting_or_deleted", fmt.Errorf("HEAD state=%q", state))
			continue
		}
		// A paced re-read of a volume still deleting finds the same proof.
		if prev, known := h.noWork.Swap(id, state); !known || prev != state {
			h.noWorkChanges.Add(1)
		}
		h.workspaceMu.Lock()
		retire := h.specDesired != nil && !h.specDesired[id] && state == layout.StateDeleted
		if retire {
			// Recheck permanent local guards under the lock used by all lifecycle
			// writers. Remote HEAD is monotone after the lease barrier/reservation.
			if !stores.Deletions.CommittedSnapshot(id) {
				h.workspaceMu.Unlock()
				skip(id, "reservation_changed", nil)
				continue
			}
			reservation, _ := stores.Deletions.Get(id)
			epoch := h.authorityEpoch(id) // the line RetireDeletedWorkspace removes
			err = h.Publisher().RetireDeletedWorkspace(ctx, id)
			if err == nil {
				err = stores.Placements.DeletePlacement(id)
			}
			if err == nil {
				err = stores.WorkspaceBindings.DeleteVolume(id)
			}
			if err == nil {
				err = h.nodes.forget(id)
			}
			if err == nil {
				err = stores.Volumes.DeleteVolume(id)
			}
			if err == nil {
				retiredAt := time.Now() // the last removal's write completed
				retired++
				h.noWork.Delete(id)
				h.noWorkChanges.Add(1)
				delete(h.retirementNext, id)
				h.log.Printf("blockmaster: retired spec-removed volume metadata volume=%q head_state=%s reservation=committed", id, state)
				h.logDeleteStep(deleteStepRetired, id, reservation.Tokens, epoch, "retired", retiredAt)
			}
		} else if state == layout.StateDeleting {
			skip(id, "delete_in_progress", nil)
		} else {
			skip(id, "kept_by_spec", nil)
		}
		h.workspaceMu.Unlock()
		if err != nil {
			skip(id, "metadata_removal_failed", err)
		}
	}
	return nil
}

// startRetirementWorker is the sole background retirement driver, even when
// the product loop is disabled. A pass has no total time limit: each HEAD call
// has its own bound. Close cancels and joins this worker before closing stores.
func (h *Host) startRetirementWorker(ctx context.Context) {
	if h.cfg.LayoutRetirementReadHead == nil && h.cfg.LayoutReadHead == nil {
		return
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		timer := time.NewTimer(0)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
			}
			if err := h.reconcileDeletedSpecVolumes(ctx, true, time.Now()); err != nil {
				return
			}
			timer.Reset(h.cfg.Freshness.EffectiveFreshnessWindow())
		}
	}()
}

// refreshHostDeletionProofs rebuilds only the requested host's missing NoWork
// proofs. The permanent reservation makes a post-lease deleting/deleted/absent
// HEAD monotone. A read failure retains work; this never retires volume data
// or metadata. Run before taking workspaceMu, then use the normal retire guard.
func (h *Host) refreshHostDeletionProofs(ctx context.Context, server string) error {
	if h.lifecycle == nil || h.cfg.LayoutReadHead == nil {
		return nil
	}
	for _, id := range h.volumesServedBy(server) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !h.lifecycle.Deletions.CommittedSnapshot(id) {
			continue
		}
		if err := h.Publisher().NoLiveWorkspaceLease(ctx, id); err != nil {
			continue
		}
		rec, ok := h.lifecycle.Volumes.GetVolumeSnapshot(id)
		if !ok {
			continue
		}
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		head, err := h.cfg.LayoutReadHead(readCtx, rec.Spec)
		ended := readCtx.Err()
		cancel()
		if ended != nil {
			continue
		}
		state := head.State
		if errors.Is(err, layout.ErrHeadAbsent) {
			state = layout.StateDeleted
		} else if err != nil {
			continue
		}
		if state == layout.StateDeleting || state == layout.StateDeleted {
			h.noWork.Store(id, state)
			h.noWorkChanges.Add(1)
		}
	}
	return ctx.Err()
}
