package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// SnapshotDeleteResult identifies the retained incarnation proven absent by
// the logical step. It says nothing about physical reclamation or bytes freed.
type SnapshotDeleteResult struct {
	VolumeID string `json:"volume_id"`
	Name     string `json:"name"`
	Gen      uint64 `json:"gen"`
}

// snapshotDeleteLogicalStep delegates the only HEAD write to the shared kernel
// transition: unlink and durable reclamation intent are one CAS. An already
// absent/replaced target needs no HEAD write, and never resolves to a new one.
func (c *BCatalog) snapshotDeleteLogicalStep(ctx context.Context, v VolumeRef, st *LayoutStore, op SnapshotOperation) error {
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return snapshotOperationHeadError(err)
	}
	if !found {
		return layout.ErrHeadAbsent
	}
	target := layout.SnapshotTarget{Name: op.Name, Gen: *op.TargetGeneration}
	_, changed, err := h.DeleteSnapshotAt(target.Name, target.Gen)
	if err != nil {
		return err
	}
	if changed {
		if h.List != nil {
			return listSlotAnswer(layout.ListSlotRefusal(ctx, st, h))
		}
		cursor, err := c.stageSnapshotDeleteIntent(ctx, v, st, op, h, target)
		if err != nil {
			return err
		}
		// A stale queued/paused worker checks its captured owner before publication.
		// The kernel CAS and immutable target carry delete safety, not this read.
		current, err := st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
		if err != nil {
			return err
		}
		if current.Revision != op.Revision || current.Owner != op.Owner || current.State != "running" {
			return ErrSnapshotOperationOwner
		}
		h, err = layout.RunDeleteSnapshotWithIntent(ctx, st, h.Gen, cursor)
		if err != nil {
			return err
		}
	}
	// This also validates state and identity for the no-op/lost-answer case.
	if _, remaining, err := h.DeleteSnapshotAt(target.Name, target.Gen); err != nil {
		return err
	} else if remaining {
		return layout.ErrPrecondition
	}
	raw, err := json.Marshal(SnapshotDeleteResult{VolumeID: v.ID.String(), Name: target.Name, Gen: target.Gen})
	if err != nil {
		return err
	}
	_, err = st.AdvanceSnapshotOperation(ctx, op, "succeeded", raw, "")
	return err
}

// listSlotAnswer types an intent that lost its page (OBS T7): a definite
// answer, not retryable, naming the intent. Any other refusal is returned
// as it is.
func listSlotAnswer(err error) error {
	if !errors.Is(err, layout.ErrIntentPageGone) {
		return err
	}
	return &CatalogError{Code: CodeDeleteIntentStuck, Message: err.Error() + stuckIntentAdvice, Err: layout.ErrIntentPageGone}
}

// stuckIntentAdvice names the known issue and the only safe course.
const stuckIntentAdvice = `; this is the known issue "resuming an interrupted snapshot delete can stop the volume's snapshot deletes and cleaning": ` +
	"the volume's snapshot deletes and cleaning stay blocked until the intent is repaired; its data and other snapshots stay readable. " +
	"Do not retry, and take no destructive step: do not delete, move or edit the volume's metadata or objects by hand; see the repair-intent procedure"

// stageSnapshotDeleteIntent streams candidates in bounded pages. A page's
// identity uses the immutable operation instance/sequence, not HEAD's CAS base
// or the worker owner, so retry after unrelated metadata changes reuses bytes.
func (c *BCatalog) stageSnapshotDeleteIntent(ctx context.Context, v VolumeRef, st *LayoutStore, op SnapshotOperation, h layout.Head, target layout.SnapshotTarget) (layout.ListCursor, error) {
	reader, err := layout.NewReader(c.base, v.Dir(), st.Fetch)
	if err != nil {
		return layout.ListCursor{}, err
	}
	snapshot := h.Snapshots[target.Name]
	image, err := reader.Open(ctx, snapshot.Root)
	if err != nil {
		return layout.ListCursor{}, err
	}
	var tail *layout.ListRef
	entries := make([]string, 0, layout.MaxListPageEntries)
	flush := func() error {
		if len(entries) == 0 {
			return nil
		}
		sort.Strings(entries)
		unique := entries[:0]
		for _, rel := range entries {
			if len(unique) == 0 || rel != unique[len(unique)-1] {
				unique = append(unique, rel)
			}
		}
		pages := uint32(1)
		if tail != nil {
			pages = tail.Pages + 1
		}
		if pages > layout.MaxListPages {
			return fmt.Errorf("%w: snapshot-delete intent exceeds page limit", layout.ErrMalformed)
		}
		page := layout.ListPage{VolumeID: v.ID, Kind: layout.ListSnapshotDeleteIntent, Producer: op.Instance, Generation: op.Sequence, Pages: pages, Next: tail, Target: &target, Entries: unique}
		ref, err := layout.StageSnapshotDeletePage(ctx, st, h.Gen, page)
		if err != nil {
			return err
		}
		tail = &ref
		entries = entries[:0]
		return nil
	}
	add := func(rel string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		entries = append(entries, rel)
		if len(entries) == layout.MaxListPageEntries {
			return flush()
		}
		return nil
	}
	if err := add(snapshot.Root.Path()); err != nil {
		return layout.ListCursor{}, err
	}
	root := image.Root()
	for _, shard := range image.Shards() {
		if err := add(root.Segments[shard].Path()); err != nil {
			return layout.ListCursor{}, err
		}
		segment, found, err := image.Segment(ctx, shard)
		if err != nil {
			return layout.ListCursor{}, err
		}
		if !found {
			return layout.ListCursor{}, layout.ErrMissing
		}
		indices := make([]uint64, 0, len(segment.Chunks))
		for index := range segment.Chunks {
			indices = append(indices, index)
		}
		sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
		for _, index := range indices {
			ref := segment.Chunks[index]
			if ref.OwnerID != v.ID {
				continue
			} // Foreign pool entries are never this volume's candidates.
			if ref.Owner != v.Name {
				return layout.ListCursor{}, layout.ErrIdentity
			}
			if err := add(ref.Chunk.Path()); err != nil {
				return layout.ListCursor{}, err
			}
		}
	}
	if err := flush(); err != nil {
		return layout.ListCursor{}, err
	}
	return layout.ListCursor{Ref: *tail, Kind: layout.ListSnapshotDeleteIntent, Producer: op.Instance, Generation: op.Sequence, Target: &target}, nil
}
