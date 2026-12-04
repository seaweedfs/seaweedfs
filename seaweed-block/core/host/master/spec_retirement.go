package master

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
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

// ReconcileDeletedSpecVolumes is the startup sweep. Retirement always checks
// the lease barrier before a fresh HEAD read. A kept in-spec record reuses its
// terminal NoWork proof under the permanent tombstone; restart loses it.
func (h *Host) ReconcileDeletedSpecVolumes(ctx context.Context) error {
	return h.reconcileDeletedSpecVolumes(ctx, false, time.Now())
}

// The product tick processes at most one eligible volume, rotating fairly.
// Nonterminal/error reads and failed local removals retry no faster than the
// configured observation freshness window. This is pacing, not a validity TTL.
func (h *Host) reconcileDeletedSpecVolumes(ctx context.Context, limited bool, now time.Time) error {
	stores := h.Lifecycle()
	if stores == nil || h.cfg.LayoutReadHead == nil {
		h.logRetirementSkip(limited, "", "retirement_reader_unavailable", nil)
		return nil
	}
	h.retirementMu.Lock()
	defer h.retirementMu.Unlock()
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
		}
		return true
	})
	// Volume records are sorted; the cursor is constant-size and wraps.
	start := sort.Search(len(records), func(i int) bool { return records[i].Spec.VolumeID > h.retirementAfter })
	attempted := false
	for i := 0; i < len(records); i++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		rec := records[(start+i)%len(records)]
		id := rec.Spec.VolumeID
		if !stores.Deletions.CommittedSnapshot(id) {
			h.logRetirementSkip(limited, id, "not_reserved", nil)
			continue
		}
		proof, terminal := h.noWork.Load(id)
		terminal = terminal && proof == layout.StateDeleted
		// Kept records cannot retire; their terminal NoWork proof never
		// changes under a permanent tombstone, so there is no remote polling.
		if terminal && (h.specDesired == nil || h.specDesired[id]) {
			h.logRetirementSkip(limited, id, "in_spec_terminal", nil)
			continue
		}
		if limited && (attempted || now.Before(h.retirementNext[id])) {
			continue
		}
		if err := h.Publisher().NoLiveWorkspaceLease(ctx, id); err != nil {
			h.logRetirementSkip(limited, id, "lease_not_proven_ended", err)
			if !limited {
				if at, ok := retirementLeaseBarrier(err); ok && at.After(h.retirementRetryAt) {
					h.retirementRetryAt = at
				}
			}
			continue
		}
		attempted = true
		h.retirementAfter = id
		h.retirementNext[id] = now.Add(h.cfg.Freshness.EffectiveFreshnessWindow())
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		head, readErr := h.cfg.LayoutReadHead(readCtx, rec.Spec)
		ended := readCtx.Err()
		cancel()
		if ended != nil {
			h.logRetirementSkip(limited, id, "head_read_cancelled", ended)
			continue
		}
		if readErr != nil && !errors.Is(readErr, layout.ErrHeadAbsent) {
			h.log.Printf("blockmaster: deletion HEAD read deferred volume=%q layout_id=%q reason=head_read_failed error=%v", id, rec.Spec.LayoutID, readErr)
			continue
		}
		state := head.State
		if errors.Is(readErr, layout.ErrHeadAbsent) {
			state = layout.StateDeleted
		}
		var err error
		if state != layout.StateDeleting && state != layout.StateDeleted {
			h.logRetirementSkip(limited, id, "head_not_deleting_or_deleted", fmt.Errorf("HEAD state=%q", state))
			continue
		}
		h.noWork.Store(id, state)
		h.workspaceMu.Lock()
		retire := h.specDesired != nil && !h.specDesired[id] && state == layout.StateDeleted
		if retire {
			// Recheck permanent local guards under the lock used by all lifecycle
			// writers. Remote HEAD is monotone after the lease barrier/reservation.
			if !stores.Deletions.CommittedSnapshot(id) {
				h.workspaceMu.Unlock()
				h.logRetirementSkip(limited, id, "reservation_changed", nil)
				continue
			}
			err = h.Publisher().RetireDeletedWorkspace(ctx, id)
			if err == nil {
				err = stores.Placements.DeletePlacement(id)
			}
			if err == nil {
				err = stores.WorkspaceBindings.DeleteVolume(id)
			}
			if err == nil {
				err = stores.Volumes.DeleteVolume(id)
			}
			if err == nil {
				h.noWork.Delete(id)
				delete(h.retirementNext, id)
				h.log.Printf("blockmaster: retired spec-removed volume metadata volume=%q head_state=%s reservation=committed", id, state)
			}
		} else if state == layout.StateDeleting {
			h.logRetirementSkip(limited, id, "delete_in_progress", nil)
		} else {
			h.logRetirementSkip(limited, id, "kept_by_spec", nil)
		}
		h.workspaceMu.Unlock()
		if err != nil {
			h.log.Printf("blockmaster: deletion metadata retirement deferred volume=%q reason=metadata_removal_failed error=%v", id, err)
		}
	}
	return nil
}

// The authority's dated refusal is used only to schedule a second startup
// pass, never to prove a lease ended. A missing or changed hint fails closed;
// the actual pass always calls NoLiveWorkspaceLease again before reading HEAD.
func retirementLeaseBarrier(err error) (time.Time, bool) {
	_, rest, ok := strings.Cut(err.Error(), "workspace delete: live until ")
	if !ok {
		return time.Time{}, false
	}
	stamp, _, ok := strings.Cut(rest, ": ")
	if !ok {
		return time.Time{}, false
	}
	at, parseErr := time.Parse(time.RFC3339Nano, stamp)
	return at, parseErr == nil
}

// Full startup passes report every skipped volume. The paced product scan
// retains its existing error logs without printing the whole inventory per tick.
func (h *Host) logRetirementSkip(limited bool, id, reason string, err error) {
	if !limited && h.log != nil {
		h.log.Printf("blockmaster: deletion retirement skipped volume=%q reason=%s error=%v", id, reason, err)
	}
}

// startPostFloorRetirement runs one more full pass even without the lifecycle
// product loop. Start owns this goroutine; Close cancels its timer and joins it
// before closing the stores. No retirement or lease guard is bypassed.
func (h *Host) startPostFloorRetirement(ctx context.Context) {
	h.retirementMu.Lock()
	at := h.retirementRetryAt
	h.retirementMu.Unlock()
	if at.IsZero() || h.specDesired == nil {
		return
	}
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		timer := time.NewTimer(max(0, time.Until(at)))
		defer timer.Stop()
		h.log.Printf("blockmaster: post-floor deletion retirement scheduled retry_at=%s", at.UTC().Format(time.RFC3339Nano))
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if err := h.ReconcileDeletedSpecVolumes(ctx); err != nil {
			h.log.Printf("blockmaster: post-floor deletion retirement stopped error=%v", err)
			return
		}
		h.log.Printf("blockmaster: post-floor deletion retirement pass finished")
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
		}
	}
	return ctx.Err()
}
