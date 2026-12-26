package layout

import (
	"context"
	"errors"
	"fmt"
)

// ErrNothingToPublish refuses, finally, a publish of a record whose current
// image is still the birth's empty image (no cut yet): a Published record
// always names a root that is an object.
var ErrNothingToPublish = errors.New("layout: nothing to publish: no cut yet")

// Publish is the write that makes a named volume a published image: from
// Detached and idle only, bound to the record the command read (its id u
// and generation g). A Detached record remembers its last holder (the
// detach commit keeps the tuple); none is serving, and the publish clears
// the remembered tuple. A rerun (the record published at g+1) writes nothing.
// A record changed since the read (g moved: a claim and a detach landed),
// any other state or a snapshot with dependents is refused; an unnamed
// record fails the record's own check (Published needs a birth).
func (h Head) Publish(u VolumeID, g uint64) (Head, bool, error) {
	if h.VolumeID != u {
		return Head{}, false, fmt.Errorf("%w: record carries volume id %s, publish read %s", ErrIdentity, h.VolumeID, u)
	}
	if h.State == StatePublished {
		// Only this command's own write (the one at g+1) is a rerun: a record
		// published by another write after a re-detach is not proof of it.
		if g != 0 && h.Gen == g+1 {
			return h, false, nil
		}
		return Head{}, false, fmt.Errorf("%w: published at generation %d, publish read %d", ErrStalePublish, h.Gen, g)
	}
	if g == 0 || h.Gen != g {
		return Head{}, false, fmt.Errorf("%w: generation %d, publish read %d", ErrStalePublish, h.Gen, g)
	}
	if h.State != StateDetached || h.Activity.Kind != ActIdle {
		return Head{}, false, fmt.Errorf("%w: HEAD is %q with activity %s: publish is from Detached and idle only", ErrHolderActive, h.State, h.Activity.Kind)
	}
	if h.Current != nil && *h.Current == EmptyRoot {
		return Head{}, false, ErrNothingToPublish
	}
	for n, s := range h.Snapshots {
		if len(s.Dependents) > 0 {
			return Head{}, false, fmt.Errorf("%w: snapshot %q has %d", ErrHasDependents, n, len(s.Dependents))
		}
	}
	next := h.clone()
	next.State = StatePublished
	next.Epoch, next.Holder, next.ClaimID = 0, "", ""
	next.endpoint = Endpoint{}
	return next, true, nil
}

// RunPublish applies Publish by one conditional update.
func RunPublish(ctx context.Context, st HeadStore, u VolumeID, g uint64) (Head, error) {
	return runTransition(ctx, st, CausePublish, func(h Head) (Head, bool, error) { return h.Publish(u, g) })
}
