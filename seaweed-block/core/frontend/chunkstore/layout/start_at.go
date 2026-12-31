package layout

import (
	"context"
	"errors"
	"fmt"
)

// At is the exact version a target claims: the Detached record (its volume id
// and generation) the command read.
type At struct {
	VolumeID VolumeID
	Gen      uint64
}

// ErrNotAtVersion refuses an opening whose record is not Detached at the
// exact version it names (moved on, another id, Live, Deleting, Deleted or
// Published): final, before any write.
var ErrNotAtVersion = errors.New("layout: the record is not Detached at the version the opening names")

// StartAt is the opening of a named host with no master. RULE 4
// FIRST: a Live record naming this host and this copy (its claim id, the
// local copy not behind the record's position) is continued by its restart
// write and at is ignored. Otherwise at applies: a record Detached at exactly
// (u, g) is claimed by ONE conditional write at epoch HEAD.Epoch+1, with at
// checked again on the very read that write is built on; anything else is
// ErrNotAtVersion, final, before any write. A Published record is refused.
// The caller prepares the local copy (seeded at HEAD's position) before.
func StartAt(ctx context.Context, st StartStore, host string, ep Endpoint, local LocalRoot, at At) (Head, error) {
	if local.ClaimID == "" || host == "" || at.Gen == 0 || at.VolumeID.IsZero() {
		return Head{}, errors.New("layout: StartAt needs the host, the local root's claim id and the exact version")
	}
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return Head{}, err
	}
	if !found {
		return Head{}, ErrHeadAbsent
	}
	if err := checkStartVolume(ctx, st, h, local); err != nil {
		return Head{}, err
	}
	if h.State == StatePublished {
		return Head{}, fmt.Errorf("%w: a published image is opened by no holder", ErrPublished)
	}
	if h.State == StateLive && h.Holder == host && h.ClaimID == local.ClaimID {
		if err := localCovers(local, h); err != nil {
			return Head{}, err
		}
		// Rule 4 decides again on the record the restart write is built on
		// (a delayed commit of this copy may land between the two reads).
		me := HolderID{Epoch: h.Epoch, Holder: host, ClaimID: local.ClaimID, Endpoint: endpointFor(h, ep)}
		wrote := h.Gen
		return namedWrite("restart", &wrote)(RunRestart(ctx, st, me, func(n Head) error {
			wrote = n.Gen
			if n.State != StateLive || n.Holder != host || n.ClaimID != local.ClaimID || n.Epoch != h.Epoch {
				return fmt.Errorf("%w: the record no longer names this host and copy", ErrNotHolder)
			}
			return localCovers(local, n)
		}))
	}
	if err := atCheck(h, at); err != nil {
		return Head{}, err
	}
	// Only an EMPTY copy durably seeded at exactly the record's position (or
	// its never-served retry) claims; an old copy, or one not at P, would be
	// named by the record over a disk of another history.
	if local.Claimed {
		return Head{}, fmt.Errorf("%w (%w): this copy %s carries a landed claim (its store is marked) and %s: its local coverage is trusted only under that claim (this copy %s is retained; do not reuse it); start the claim with a fresh --durable-root; keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it", ErrStaleLocalRoot, ErrNotHolder, local.ClaimID, NoMoreClaims, local.ClaimID)
	}
	if !local.Fresh || local.Position != h.Position {
		return Head{}, fmt.Errorf("%w (%w): a claim needs an empty copy seeded at the record's position %d; this copy is fresh=%t at %d", ErrStaleLocalRoot, ErrNotHolder, h.Position, local.Fresh, local.Position)
	}
	if local.CanStartFrom != nil {
		if err := local.CanStartFrom(h); err != nil {
			return Head{}, fmt.Errorf("%w: HEAD position %d: %w", ErrCannotStartFrom, h.Position, err)
		}
	}
	me := HolderID{Epoch: h.Epoch + 1, Holder: host, ClaimID: local.ClaimID, Endpoint: endpointFor(h, ep)}
	wrote := h.Gen
	return namedWrite("claim", &wrote)(RunClaim(ctx, st, detachedLease{}, me, func(n Head) error {
		wrote = n.Gen
		return atCheck(n, at)
	}))
}

// localCovers: rule 4 continues only a local copy not behind the record.
func localCovers(local LocalRoot, h Head) error {
	if local.Position < h.Position {
		return fmt.Errorf("%w (%w): the local root holds position %d, HEAD published %d: an old copy of this lineage", ErrStaleLocalRoot, ErrNotHolder, local.Position, h.Position)
	}
	return nil
}

// namedWrite names, on a write the store refused or left unanswered, which
// write it was and the generation of the record it was built on (*gen, set
// by the write's own read): what an operator reads in the last exit. The
// error stays the same error (errors.Is holds).
func namedWrite(write string, gen *uint64) func(Head, error) (Head, error) {
	return func(h Head, err error) (Head, error) {
		if err != nil {
			return h, fmt.Errorf("the opening's %s write on the record read at generation %d: %w", write, *gen, err)
		}
		return h, nil
	}
}

// StateName is a record state in words (Live is stored as the empty string).
func StateName(s string) string {
	if s == StateLive {
		return "live"
	}
	return s
}

// AtMatches reports whether h is Detached at exactly at: the record a
// target's copy may be seeded from before its claim.
func AtMatches(h Head, at At) bool { return atCheck(h, at) == nil }

// atCheck: h is Detached at exactly at.
func atCheck(h Head, at At) error {
	if h.State != StateDetached || h.VolumeID != at.VolumeID || h.Gen != at.Gen {
		return fmt.Errorf("%w: the record is %q, id %s, gen %d; the opening names %s at gen %d", ErrNotAtVersion, StateName(h.State), h.VolumeID, h.Gen, at.VolumeID, at.Gen)
	}
	return nil
}

// detachedLease: a Detached record has no live holder (its last holder sealed
// it, or none ever held it), so a claim of it waits for no lease.
type detachedLease struct{}

func (detachedLease) OldLeaseEnded(context.Context, uint64) error { return nil }
