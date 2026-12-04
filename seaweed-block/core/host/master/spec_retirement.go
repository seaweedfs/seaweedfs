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
			continue
		}
		proof, terminal := h.noWork.Load(id)
		terminal = terminal && proof == layout.StateDeleted
		// Kept records cannot retire; their terminal NoWork proof never
		// changes under a permanent tombstone, so there is no remote polling.
		if terminal && (h.specDesired == nil || h.specDesired[id]) {
			continue
		}
		if limited && (attempted || now.Before(h.retirementNext[id])) {
			continue
		}
		if err := h.Publisher().NoLiveWorkspaceLease(ctx, id); err != nil {
			continue
		}
		attempted = true
		h.retirementAfter = id
		h.retirementNext[id] = now.Add(h.cfg.Freshness.EffectiveFreshnessWindow())
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		head, readErr := h.cfg.LayoutReadHead(readCtx, rec.Spec)
		cancel()
		if readErr != nil && !errors.Is(readErr, layout.ErrHeadAbsent) {
			h.log.Printf("blockmaster: deletion HEAD read deferred volume=%q layout_id=%q error=%v", id, rec.Spec.LayoutID, readErr)
			continue
		}
		state := head.State
		if errors.Is(readErr, layout.ErrHeadAbsent) {
			state = layout.StateDeleted
		}
		var err error
		if state != layout.StateDeleting && state != layout.StateDeleted {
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
		}
		h.workspaceMu.Unlock()
		if err != nil {
			h.log.Printf("blockmaster: deletion metadata retirement deferred volume=%q error=%v", id, err)
		}
	}
	return nil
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
