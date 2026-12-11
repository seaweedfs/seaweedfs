package layout

import (
	"context"
	"errors"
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
	ctx, cancel := context.WithTimeout(ctx, ListStageRequestTimeout)
	defer cancel()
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
	// Staging never changes an existing entry's tags: a delayed staging call
	// must not restore an older producer tag after a newer publication adopted
	// this page. Authentication and CAS-base-specific adoption happen below.
	meta, exists, err := st.Stat(ctx, rel)
	if err != nil {
		return ListRef{}, err
	}
	if exists {
		if meta.Volume != h.VolumeID {
			return ListRef{}, ErrIdentity
		}
	} else if err := st.Create(ctx, rel, raw, p.Producer); err != nil && !errors.Is(err, ErrExists) {
		return ListRef{}, err
	}
	return ref, nil
}

// adoptDeleteIntentPage invalidates outstanding removals from an earlier CAS
// base without changing page bytes or their stable attempt identity. Stat
// precedes the HEAD check, which precedes conditional Reuse: a stale adopter
// cannot read a newer tag and roll it back after that newer base is published.
func adoptDeleteIntentPage(ctx context.Context, st ListChainStore, volume VolumeID, base uint64, ref ListRef) error {
	rel, err := ref.Path()
	if err != nil {
		return err
	}
	writer := deleteIntentWriter(base, ref)
	for round := 0; round < maxEnsureRounds; round++ {
		err := func() error {
			ctx, cancel := context.WithTimeout(ctx, ListStageRequestTimeout)
			defer cancel()
			meta, found, err := st.Stat(ctx, rel)
			if err != nil {
				return err
			}
			if !found {
				return ErrListPageMissing
			}
			if meta.Volume != volume {
				return ErrIdentity
			}
			h, exists, err := st.ReadHead(ctx)
			if err != nil {
				return err
			}
			if !exists {
				return ErrHeadAbsent
			}
			if h.VolumeID != volume {
				return ErrIdentity
			}
			if err := deleteIntentWindow(h, base); err != nil {
				return err
			}
			if meta.Session == writer && meta.Mark == "" {
				return nil
			}
			return st.Reuse(ctx, rel, meta, writer)
		}()
		if errors.Is(err, ErrPrecondition) {
			continue
		}
		return err
	}

	return fmt.Errorf("%w: delete intent page kept moving during adoption", ErrPrecondition)
}

func deleteIntentWriter(base uint64, ref ListRef) string {
	// The page hash binds its producer, generation and bytes. The CAS base
	// makes the protection tag fresh when that stable page is re-adopted.
	return fmt.Sprintf("delete-intent/%d/%s", base, ref.Hash)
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
			return Head{}, false, ErrQueueFull
		}
		// The intent must retain the removed root, not just an operation id.
		// Its complete candidate plan is authenticated before publication.
		root := h.Snapshots[c.Target.Name].Root.Path()
		hasRoot := false
		if err := ReadListChain(ctx, st, h.VolumeID, c, func(ref ListRef, p ListPage) error {
			for _, rel := range p.Entries {
				hasRoot = hasRoot || rel == root
			}
			if err := adoptDeleteIntentPage(ctx, st, h.VolumeID, base, ref); err != nil {
				return err
			}
			rel, _ := ref.Path()
			meta, found, err := st.Stat(ctx, rel)
			if err != nil {
				return err
			}
			if !found || meta.Volume != h.VolumeID || meta.Session != deleteIntentWriter(base, ref) || meta.Mark != "" {
				return ErrPrecondition
			}
			// Read the page again now that this run owns its tag. A stalled
			// update from another run of the same delete can land between
			// the read above and the adoption, putting a deleted page's data
			// reference on this entry; once this run's tag is on it, no such
			// update passes. An intent published over a page whose data is
			// gone could never be consumed. The filer frees chunks from a
			// deletion queue, so this sees only data already freed.
			again := c
			again.Ref = ref
			if _, err := readListPage(ctx, st, h.VolumeID, again); err != nil {
				return fmt.Errorf("%w: delete intent page changed during adoption: %w", ErrPrecondition, err)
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
	ctx = maintenanceReads(WithMaintenancePhase(ctx, MaintenanceIntent), 1)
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
