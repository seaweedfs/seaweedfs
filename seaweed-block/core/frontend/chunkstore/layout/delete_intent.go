package layout

import (
	"context"
	"fmt"
	"path"
	"strings"
)

// deleteIntentWindow is a metadata operation, including on a detached volume.
// No new holder is claimed. An idle/snap -> clean transition changes HEAD's
// generation, fencing every outstanding publication at the original base.
func deleteIntentWindow(h Head, base uint64) error {
	if h.State != StateLive && h.State != StateDetached {
		return ErrVolumeDeleting
	}
	if h.Activity.Kind == ActClean {
		return ErrBusy
	}
	if h.Gen != base || base == ^uint64(0) {
		return ErrPrecondition
	}
	return nil
}

// StageSnapshotDeletePage stages immutable intent metadata without a holder
// lease or a receipt dependency. A cleaner cannot act in this same HEAD
// generation: starting one fences the publishing CAS. A write that finishes
// after that fence is merely an orphan; it cannot later authorize an unlink.
// The page generation identifies the stable attempt, independently of base;
// retries after unrelated metadata CASes reuse these same durable bytes.
func StageSnapshotDeletePage(ctx context.Context, st ListChainStore, base uint64, p ListPage) (ListRef, error) {
	if p.Kind != ListSnapshotDeleteIntent {
		return ListRef{}, ErrIdentity
	}
	raw, err := p.Encode()
	if err != nil {
		return ListRef{}, err
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return ListRef{}, err
	}
	if !found {
		return ListRef{}, ErrHeadAbsent
	}
	if err := deleteIntentWindow(h, base); err != nil {
		return ListRef{}, err
	}
	if p.VolumeID != h.VolumeID {
		return ListRef{}, ErrIdentity
	}
	ref, _ := p.Ref()
	rel, _ := ref.Path()
	if err := EnsureObject(ctx, st, rel, raw, p.Producer); err != nil {
		return ListRef{}, err
	}
	return ref, nil
}

// RunDeleteSnapshotWithIntent removes a retained incarnation and publishes
// its independently resumable reclamation intent in ONE HEAD CAS. Receipt
// retirement is not an input to this transition or to the intent consumer.
// Initial-absence admission remains the catalog's responsibility; this API
// receives the already captured (name, gen), never re-resolves a replacement.
func RunDeleteSnapshotWithIntent(ctx context.Context, st ListChainStore, base uint64, c ListCursor) (Head, error) {
	if c.Kind != ListSnapshotDeleteIntent {
		return Head{}, ErrIdentity
	}
	if err := c.check(); err != nil {
		return Head{}, err
	}
	c = *c.clone()
	h, err := runTransition(ctx, st, CauseSnapshotDeleteIntent, func(h Head) (Head, bool, error) {
		next, changed, err := h.DeleteSnapshotAt(c.Target.Name, c.Target.Gen)
		if err != nil || !changed {
			return next, changed, err
		}
		if err := deleteIntentWindow(h, base); err != nil {
			return Head{}, false, err
		}
		if h.List != nil {
			return Head{}, false, ErrBusy
		}
		// The intent must retain the removed root, not just an operation id.
		// Its complete candidate plan is authenticated before publication.
		root := h.Snapshots[c.Target.Name].Root.Path()
		hasRoot := false
		if err := ReadListChain(ctx, st, h.VolumeID, c, func(_ ListRef, p ListPage) error {
			for _, rel := range p.Entries {
				hasRoot = hasRoot || rel == root
			}
			return nil
		}); err != nil {
			return Head{}, false, err
		}
		if !hasRoot {
			return Head{}, false, fmt.Errorf("%w: delete intent omits its snapshot root", ErrMalformed)
		}
		next, _, err = next.StampSnapshotGenerations()
		if err != nil {
			return Head{}, false, err
		}
		next.List = c.clone()
		return next, true, nil
	})
	if err == nil {
		return h, nil
	}
	// A lost reply can be settled even after the intent finished: the retained
	// incarnation is gone/replaced. Never resolve that name to a new target.
	observed, found, readErr := st.ReadHead(ctx)
	if readErr == nil && found {
		if _, changed, checkErr := observed.DeleteSnapshotAt(c.Target.Name, c.Target.Gen); checkErr == nil && !changed {
			return observed, nil
		}
	}
	return Head{}, err
}

// pendingDeleteIntent grants continuation from the CURRENT persisted intent,
// independent of receipt lifetime, process/host and holder epoch. It never
// authorizes a namespace delete, a second snapshot unlink, or deleting live
// data. Open activity excludes intent effects; late writes retain the existing
// tag -> HEAD -> conditional mark/delete protection against a subsequent cut.
func pendingDeleteIntent(h Head, expected *ListCursor) error {
	if h.State != StateLive && h.State != StateDetached {
		return ErrVolumeDeleting
	}
	if h.Activity.Kind != ActIdle {
		return ErrBusy
	}
	if expected == nil || expected.Kind != ListSnapshotDeleteIntent || !sameList(h.List, expected) {
		return ErrPrecondition
	}
	return expected.check()
}

// RunConsumeSnapshotDeleteIntent resumes one physical reclamation page solely
// from HEAD + immutable pages. The old receipt need not exist. Like other
// metadata operations it works offline; it does not claim a volume or take
// over guest writes. Every object still passes the normal live-root and
// conditional removal checks in Cleaner.removePlanned.
func RunConsumeSnapshotDeleteIntent(ctx context.Context, st ListChainStore, r *Reader) (Head, error) {
	var after *ListCursor
	attempted := false
	h, err := runTransition(ctx, st, CauseListAdvance, func(h Head) (Head, bool, error) {
		if h.List == nil {
			return h, false, nil
		}
		before := h.List.clone()
		if err := pendingDeleteIntent(h, before); err != nil {
			return Head{}, false, err
		}
		if h.Gen == ^uint64(0) {
			return Head{}, false, ErrPrecondition
		}
		p, err := readListPage(ctx, st, h.VolumeID, *before)
		if err != nil {
			return Head{}, false, err
		}
		if p.Next != nil {
			after = before.clone()
			after.Ref = *p.Next
		}
		cleaner := &Cleaner{st: st, os: st, r: r, session: "intent-" + before.Ref.Hash, tagParallel: 32, intent: before}
		if err := cleaner.applyIntentPage(ctx, p); err != nil {
			return Head{}, false, err
		}
		next := h.clone()
		next.List = after
		attempted = true
		return next, true, nil
	})
	if err == nil {
		return h, nil
	}
	if attempted {
		observed, found, readErr := st.ReadHead(ctx)
		if readErr == nil && found && sameList(observed.List, after) && (observed.State == StateLive || observed.State == StateDetached) {
			return observed, nil
		}
	}
	return Head{}, err
}

func (c *Cleaner) applyIntentPage(ctx context.Context, p ListPage) error {
	// One bounded page, metadata first. Candidate membership is not liveness.
	for _, kind := range []string{RootDir, SegDir, PoolDir} {
		for _, rel := range p.Entries {
			if !strings.HasPrefix(rel, kind+"/") {
				continue
			}
			name := path.Base(rel)
			var shard uint64
			if kind == PoolDir {
				n, err := ParseChunkName(name)
				if err != nil {
					return err
				}
				shard = Shard(n.Index)
			}
			if _, err := c.Page(ctx, kind, shard, []string{name}); err != nil {
				return err
			}
		}
	}
	return nil
}
