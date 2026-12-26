package layout

import (
	"context"
	"fmt"
)

// Object-named volumes (Block 1.2): the text's two deletes, as transitions.

// DeleteNamedSnapshotAt is a named volume's snapshot delete: the snapshot
// name recorded at generation gen (a name alone is refused), refused while
// it has a dependent, and refused busy while a session is open (judged on
// the record the write is computed from). Nothing is deleted from the store:
// the next cleaning derives the garbage.
func (h Head) DeleteNamedSnapshotAt(name string, gen uint64) (Head, bool, error) {
	if gen == 0 {
		return Head{}, false, ErrSnapshotGenerationMissing
	}
	if h.Activity.Kind == ActSnap || h.Activity.Kind == ActClean {
		return Head{}, false, fmt.Errorf("%w: %s(%s) is open", ErrBusy, h.Activity.Kind, h.Activity.Session)
	}
	return h.DeleteSnapshotAt(name, gen)
}

// RunDeleteNamedSnapshotAt applies DeleteNamedSnapshotAt by one conditional update.
func RunDeleteNamedSnapshotAt(ctx context.Context, st HeadStore, name string, gen uint64) (Head, error) {
	return runTransition(ctx, st, CauseSnapshotDelete, func(h Head) (Head, bool, error) { return h.DeleteNamedSnapshotAt(name, gen) })
}

// RetireNamedSnapshotAt is retention's retire on a named volume: the same
// write (name at gen), under the same open-session refusal.
func (h Head) RetireNamedSnapshotAt(name string, gen uint64, nowNs int64) (Head, bool, error) {
	if h.Activity.Kind == ActSnap || h.Activity.Kind == ActClean {
		return Head{}, false, fmt.Errorf("%w: %s(%s) is open", ErrBusy, h.Activity.Kind, h.Activity.Session)
	}
	return h.RetireSnapshotAt(name, gen, nowNs)
}

// RunRetireNamedSnapshotAt applies RetireNamedSnapshotAt by one conditional update.
func RunRetireNamedSnapshotAt(ctx context.Context, st HeadStore, name string, gen uint64, nowNs int64) (Head, error) {
	return runTransition(ctx, st, CauseSnapshotRetire, func(h Head) (Head, bool, error) { return h.RetireNamedSnapshotAt(name, gen, nowNs) })
}

// MarkDeletingDetached is a named volume's write to Deleting: from Detached
// only (a record never claimed is Live: refused too). Any Live, held record is refused, its
// own holder's included (a served volume is handed over
// first, its last cut writing Detached). Refused while an activity is open
// or any snapshot has a dependent. Deleting or Deleted again is a replay.
func (h Head) MarkDeletingDetached() (Head, bool, error) {
	switch h.State {
	case StateDeleting, StateDeleted:
		return h, false, nil
	}
	if h.State != StateDetached {
		return Head{}, false, fmt.Errorf("%w: HEAD is %s (holder %q, epoch %d): a named volume is deleted from Detached only; hand it over first", ErrHolderActive, h.State, h.Holder, h.Epoch)
	}
	if h.Activity.Kind == ActSnap || h.Activity.Kind == ActClean {
		return Head{}, false, fmt.Errorf("%w: %s(%s)", ErrHolderActive, h.Activity.Kind, h.Activity.Session)
	}
	for n, s := range h.Snapshots {
		if len(s.Dependents) > 0 {
			return Head{}, false, fmt.Errorf("%w: snapshot %q has %d", ErrHasDependents, n, len(s.Dependents))
		}
	}
	next := h.clone()
	next.State = StateDeleting
	return next, true, nil
}

// RunMarkDeletingDetached applies MarkDeletingDetached by one conditional update.
func RunMarkDeletingDetached(ctx context.Context, st HeadStore) (Head, error) {
	return runTransition(ctx, st, CauseDeleteMarking, func(h Head) (Head, bool, error) { return h.MarkDeletingDetached() })
}

// MarkDeletingDetachedAt is MarkDeletingDetached bound to the version the
// delete was authorised for, as a claim is bound to its version (the same
// check, atCheck): the record must be THAT volume, Detached at exactly that
// generation. A record that moved on (claimed, written and detached again),
// or another volume, is ErrNotAtVersion: final, no write. The same volume
// already Deleting or Deleted is a replay, whatever its generation.
func (h Head) MarkDeletingDetachedAt(at At) (Head, bool, error) {
	if h.VolumeID == at.VolumeID && (h.State == StateDeleting || h.State == StateDeleted) {
		return h, false, nil
	}
	if h.State == StateDetached || h.VolumeID != at.VolumeID {
		if err := atCheck(h, at); err != nil {
			return Head{}, false, err
		}
	}
	return h.MarkDeletingDetached()
}

// RunMarkDeletingDetachedAt applies MarkDeletingDetachedAt by one conditional
// update on the record it read. wrote: THIS call's write was accepted (false
// on a replay over a record already Deleting or Deleted): said by the write
// itself, never inferred from a generation.
func RunMarkDeletingDetachedAt(ctx context.Context, st HeadStore, at At) (h Head, wrote bool, err error) {
	changedHere := false
	h, err = runTransition(ctx, st, CauseDeleteMarking, func(h Head) (Head, bool, error) {
		next, changed, err := h.MarkDeletingDetachedAt(at)
		changedHere = changed
		return next, changed, err
	})
	return h, changedHere && err == nil, err
}

// MarkDeletedAt is the write to Deleted on the Deleting record at generation
// gen: on Deleted it is the same write (no change); on any other record (a
// moved one) it is refused.
func (h Head) MarkDeletedAt(gen uint64) (Head, bool, error) {
	if h.State == StateDeleted {
		return h, false, nil
	}
	if h.State != StateDeleting || h.Gen != gen {
		return Head{}, false, fmt.Errorf("%w: the delete's Deleting record was at %d; HEAD is %s at %d", ErrPrecondition, gen, h.State, h.Gen)
	}
	return h.MarkDeleted()
}

// RunMarkDeletedAt applies MarkDeletedAt by one conditional update. wrote:
// THIS call's write was accepted (false when it found the record Deleted).
func RunMarkDeletedAt(ctx context.Context, st HeadStore, gen uint64) (h Head, wrote bool, err error) {
	changedHere := false
	h, err = runTransition(ctx, st, CauseDeleteDone, func(h Head) (Head, bool, error) {
		next, changed, err := h.MarkDeletedAt(gen)
		changedHere = changed
		return next, changed, err
	})
	return h, changedHere && err == nil, err
}
