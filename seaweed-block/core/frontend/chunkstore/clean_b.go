package chunkstore

import (
	"context"
	"errors"
	"path"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

var cleanPage uint32 = 1000

const cleanSessionHold = 5 * time.Second

// CleanResult counts names examined/deleted by this bounded pass, all kinds.
type CleanResult struct {
	Shards          int
	Planned         int
	PlannedChunks   int
	PlannedRoots    int
	PlannedSegments int
	PlannedLists    int
	Removed         int
	Roots           int
	Segments        int
	Lists           int
}

// cleanPosition orders the finite sweep without retaining object identities.
type cleanPosition struct {
	phase int
	shard uint64
	after string
}

func (p cleanPosition) before(q cleanPosition) bool {
	if p.phase != q.phase {
		return p.phase < q.phase
	}
	if p.shard != q.shard {
		return p.shard < q.shard
	}
	return p.after < q.after
}

// The cursor is scheduling only: a new pass re-plans tags and validates HEAD;
// no cached safety decision survives it. The single stuck position and refusal
// count survive earlier revisits, but reset when that work position advances.
type cleanCursor struct {
	admission cleanAdmission
	refusals  uint8 // saturates at K; spans passes, including refused revisits
	stuck     cleanPosition

	mu           sync.Mutex
	phase        int // roots, segments, chunks
	shard        string
	after        string
	segmentAfter string
	poolAfter    string
	listAfter    string
}

func (c *BCatalog) cleaningCursor(v VolumeRef) *cleanCursor {
	c.cleanMu.Lock()
	defer c.cleanMu.Unlock()
	if c.cursors == nil {
		c.cursors = map[VolumeRef]*cleanCursor{}
	}
	cur := c.cursors[v]
	if cur == nil {
		cur = &cleanCursor{}
		c.cursors[v] = cur
	}
	return cur
}

// RemoveUnreachableAll resumes a paged full sweep. Roots are removed before
// segments, then chunks and unreachable list pages. This remains proportional
// to the namespace, not the number of changes; interruptions leave unnamed
// content for a later pass.
func (c *BCatalog) RemoveUnreachableAll(ctx context.Context, v VolumeRef, me layout.HolderID, session string) (res CleanResult, err error) {
	ctx = layout.WithMaintenancePhase(ctx, layout.MaintenanceSweep)
	cur := c.cleaningCursor(v)
	if !cur.mu.TryLock() {
		return res, layout.ErrBusy
	}
	defer cur.mu.Unlock()
	s, r, err := c.open(v)
	if err != nil {
		return res, err
	}
	if err := refuseNamed(ctx, s); err != nil { // a named volume is cleaned by CleanNamed
		return res, err
	}
	cleaner := layout.NewCleaner(s, r, s, me, session)
	// Clean entered with this pass's activity. Release it before enumeration;
	// each bounded candidate page below acquires its own activity and fresh view.
	closed, err := endCleanBatch(ctx, s, me, session)
	if err != nil {
		return res, err
	}
	releaseInitialCleanAdmission(ctx)
	page := func(kind string, shard uint64, names []string) (out layout.RemovalResult, err error) {
		if len(names) == 0 {
			return out, nil
		}
		if err = ctx.Err(); err != nil {
			return out, err
		}
		fresh, found, err := s.ReadHead(ctx)
		if err != nil {
			return out, err
		}
		if !found {
			return out, layout.ErrHeadAbsent
		}
		if fresh.Gen != closed.Gen {
			cleaner.ResetReachability()
		}
		position := cleanPosition{shard: shard, after: cur.after}
		switch kind {
		case layout.RootDir:
			position.phase = 0
		case layout.SegDir:
			position.phase = 1
		case layout.PoolDir:
			position.phase, position.after = 2, cur.poolAfter
		case layout.ListDir:
			position.phase, position.after = 3, cur.listAfter
		}
		// Once armed, revisits must also prepare under activity; otherwise a
		// busy root revisit could prevent reaching the stuck pool page forever.
		if cur.refusals >= 3 {
			release, err := cur.admission.batch(ctx)
			if err != nil {
				return out, err
			}
			lease := &cleanAdmissionLease{done: release, gate: &cur.admission}
			defer lease.release()
			held := context.WithValue(ctx, heldCleanAdmissionKey{}, lease)
			started := time.Now()
			opened, err := layout.RunBeginClean(held, s, me, session)
			if err != nil {
				return out, err
			}
			cleaner.ResetReachability()
			prepCtx, cancel := context.WithDeadline(held, started.Add(cleanSessionHold))
			heldCtx := layout.WithHeldCleanerBatch(prepCtx, opened, func(_ context.Context, _ layout.Head, effects func(context.Context) error) error {
				// Only read-only preparation carries the session deadline.
				// Never cancel an in-flight mutation at the hold timer.
				return effects(layout.WithCleanBatchEnd(held, started.Add(cleanSessionHold)))
			})
			out, err = cleaner.Page(heldCtx, kind, shard, names)
			cancel()
			var closeErr error
			closed, closeErr = endCleanBatch(held, s, me, session)
			if closeErr != nil {
				return layout.RemovalResult{}, errors.Join(err, closeErr)
			}
			if out.After != "" && !position.before(cur.stuck) {
				cur.refusals = 0
			}
			return out, err
		}
		refused := false
		applied := false
		settled := true
		batchCtx := layout.WithCleanerBatch(ctx, fresh, func(ctx context.Context, base layout.Head, effects func(context.Context) error) error {
			release, err := cur.admission.batch(ctx)
			if err != nil {
				return err
			}
			lease := &cleanAdmissionLease{done: release, gate: &cur.admission}
			defer lease.release()
			ctx = context.WithValue(ctx, heldCleanAdmissionKey{}, lease)
			started := time.Now()
			opened, err := layout.RunBeginClean(ctx, s, me, session)
			if err != nil {
				return err
			}
			var effectErr error
			if opened.Gen != base.Gen+1 {
				// Preparation overlapped another publication: no prepared decision
				// is allowed to run at the new generation.
				cleaner.ResetReachability()
				refused = true
				effectErr = layout.ErrPrecondition
			} else {
				applied = true
				effectErr = effects(layout.WithCleanBatchEnd(ctx, started.Add(cleanSessionHold)))
			}
			var closeErr error
			closed, closeErr = endCleanBatch(ctx, s, me, session)
			if closeErr != nil {
				settled = false
			}
			return errors.Join(effectErr, closeErr)
		})
		out, err = cleaner.Page(batchCtx, kind, shard, names)
		if !settled {
			return layout.RemovalResult{}, err
		}
		if refused {
			if cur.refusals == 0 || cur.stuck.before(position) {
				cur.stuck = position
			}
			if cur.refusals < 3 {
				cur.refusals++
			}
		} else if applied && out.After != "" && !position.before(cur.stuck) {
			cur.refusals = 0
		}
		if out.More && err == nil {
			// Give callers already retrying layout_busy a handoff opportunity.
			// This pause is outside the session and earns no pass progress.
			select {
			case <-ctx.Done():
				return out, ctx.Err()
			case <-time.After(100 * time.Millisecond):
			}
		}
		return out, err
	}
	// Every new session starts at the first root: between sessions an operator
	// may un-name one whose segments this session would otherwise remove first.
	// Preserve segment/chunk progress, but never carry a root-phase view forward.
	if cur.phase == 1 {
		cur.segmentAfter = cur.after
	}
	cur.phase, cur.after = 0, ""
	for cur.phase < 2 {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		kind := layout.RootDir
		if cur.phase == 1 {
			kind = layout.SegDir
		}
		entries, err := c.f.ListEntries(ctx, path.Join(c.base, v.Dir(), kind), "", cur.after, cleanPage)
		if err != nil {
			return res, err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cur.after {
				return res, layout.ErrCorrupt
			}
			names = append(names, e.Name)
		}
		res.Planned += len(names)
		if kind == layout.RootDir {
			res.PlannedRoots += len(names)
		} else {
			res.PlannedSegments += len(names)
		}
		out, err := page(kind, 0, names)
		res.Removed += len(out.Names)
		if kind == layout.RootDir {
			res.Roots += len(out.Names)
		} else {
			res.Segments += len(out.Names)
		}
		if out.After != "" {
			cur.after = path.Base(out.After)
		}
		if err != nil {
			return res, err
		}
		if out.More {
			continue
		}
		if uint32(len(names)) < cleanPage {
			cur.phase++
			cur.after = ""
			if cur.phase == 1 {
				cur.after = cur.segmentAfter
			} else {
				cur.segmentAfter = ""
			}
		}
	}
	shards, err := s.List(ctx, path.Join(c.base, v.Dir(), layout.PoolDir))
	if err != nil {
		return res, err
	}
	sort.Strings(shards)
	for _, name := range shards {
		shard, perr := strconv.ParseUint(name, 10, 64)
		if perr != nil || strconv.FormatUint(shard, 10) != name {
			return res, errors.Join(layout.ErrCorrupt, errors.New("chunkstore: pool shard "+strconv.Quote(name)))
		}
		if name < cur.shard {
			continue
		}
		if name != cur.shard {
			cur.shard = name
			cur.poolAfter = ""
		}
		res.Shards++
		for {
			if err := ctx.Err(); err != nil {
				return res, err
			}
			candidates, err := s.ListChunkCandidates(ctx, shard, cur.poolAfter, cleanPage)
			if err != nil {
				return res, err
			}
			names := make([]string, len(candidates))
			for i, n := range candidates {
				names[i] = n.String()
			}
			res.Planned += len(candidates)
			res.PlannedChunks += len(candidates)
			out, err := page(layout.PoolDir, shard, names)
			res.Removed += len(out.Names)
			if out.After != "" {
				cur.poolAfter = path.Base(out.After)
			}
			if err != nil {
				return res, err
			}
			if out.More {
				continue
			}
			if uint32(len(candidates)) < cleanPage {
				break
			}
		}
	}
	// Retire metadata only after the data sweep. A current continuation is
	// protected by Cleaner.Page's complete-chain reachability check; being in
	// an abandoned producer's chain is never removal authority.
	for {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		entries, err := c.f.ListEntries(ctx, path.Join(c.base, v.Dir(), layout.ListDir), "", cur.listAfter, cleanPage)
		if err != nil {
			return res, err
		}
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cur.listAfter {
				return res, layout.ErrCorrupt
			}
			names = append(names, e.Name)
		}
		res.Planned += len(names)
		res.PlannedLists += len(names)
		out, err := page(layout.ListDir, 0, names)
		res.Removed += len(out.Names)
		res.Lists += len(out.Names)
		if out.After != "" {
			cur.listAfter = path.Base(out.After)
		}
		if err != nil {
			return res, err
		}
		if out.More {
			continue
		}
		if uint32(len(names)) < cleanPage {
			break
		}
	}
	cur.phase, cur.shard, cur.after, cur.poolAfter, cur.listAfter = 0, "", "", "", ""
	return res, nil
}

// endCleanBatch settles an applied-but-unanswered close before any re-entry.
// Only this pass's activity may be retried; another session is never ended.
func endCleanBatch(ctx context.Context, st layout.HeadStore, me layout.HolderID, session string) (layout.Head, error) {
	uncertain := false
	for {
		if err := ctx.Err(); err != nil {
			return layout.Head{}, err
		}
		closed, err := layout.RunEndClean(ctx, st, me, session, layout.CauseCleanEnd)
		if err != nil {
			uncertain = true
			h, found, readErr := st.ReadHead(ctx)
			if readErr != nil || !found {
				return layout.Head{}, errors.Join(err, readErr)
			}
			if h.Epoch != me.Epoch || h.Holder != me.Holder || h.ClaimID != me.ClaimID {
				return layout.Head{}, errors.Join(err, layout.ErrNotHolder)
			}
			switch h.Activity {
			case layout.Activity{Kind: layout.ActIdle}:
				// It closed, but another writer may have acted before this read.
				// Do not attribute this observed generation to our cached view.
				h.Gen = 0
				return h, nil
			case layout.Activity{Kind: layout.ActClean, Session: session}:
				select {
				case <-ctx.Done():
					return layout.Head{}, ctx.Err()
				case <-time.After(time.Second):
				}
				continue // Still ours: retry the same close, never a new begin.
			default:
				return layout.Head{}, err
			}
		}
		if uncertain {
			// A later successful retry may only have read idle after a delayed
			// close and another publication. Its generation is not our provenance.
			closed.Gen = 0
		}
		return closed, nil
	}
}
