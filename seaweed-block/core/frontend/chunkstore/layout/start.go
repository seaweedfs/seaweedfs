package layout

import (
	"context"
	"errors"
	"fmt"
)

var (
	// ErrMissingLocalRoot: the holder starts at its own epoch on a fresh
	// local root; it cannot prove it holds what it acknowledged.
	ErrMissingLocalRoot = errors.New("layout: local root missing at the holder's own epoch")
	// ErrStaleLocalRoot: the local root belongs to an earlier claim of this
	// server (a same-host forced move published past it).
	ErrStaleLocalRoot = errors.New("layout: local root is from an earlier claim")
	// ErrCannotStartFrom: the step the local root takes after its claim
	// could not succeed on this HEAD; nothing is written.
	ErrCannotStartFrom = errors.New("layout: the local root cannot start from this HEAD")
)

// StaleLocalRootCure is the way back a stale-root refusal names. It never
// advises clearing the directory: the filer can roll HEAD back past the
// directory's seal, or a forced move away and back can leave it as the only
// copy, so it may hold acknowledged writes the published image lacks.
const StaleLocalRootCure = "this directory is not the volume's current copy (another root claimed it since, for example a move away and back, a forced move or a filer rollback, or this is an older copy of the same lineage); it may hold acknowledged writes the published image lacks: do not delete it; with its process stopped, move it aside under a new name, report it, and start again on a fresh root"

// MissingLocalRootCure is the way back the refusal names.
const MissingLocalRootCure = "check for a wrong or unmounted data directory; if the local data is gone, a forced move (also to the same host) records the lost range and restarts from the published image"

// LocalRoot is what a starting holder knows of its local data: the claim
// id its local root's marker carries (written before any claim, so it is
// durable before HEAD can name it), whether the root is fresh, and the
// position it holds synced. A root is fresh from its creation until the
// base of its restore from HEAD is durable, across any crash in between:
// reported non-fresh before that, its position below HEAD's would be
// refused as an old copy.
type LocalRoot struct {
	Geometry
	ClaimID string
	Fresh   bool
	// Claimed: the local root already carries a landed claim (its store was
	// marked at that claim's attach), whether or not it served. A named
	// opening never claims with it again: its local coverage is that first
	// claim's, older than any record another copy wrote since.
	Claimed  bool
	Position uint64 // the position the local root holds synced
	// CanStartFrom answers, before the claim, whether the step the local
	// root takes after it (seed at HEAD's position, attach a completed
	// base, or nothing) can succeed on this HEAD: nil, or the refusal that
	// step would give. A fresh root without it is refused: the question is
	// never skipped.
	CanStartFrom func(h Head) error
	// ReportCleanStop, when set, is told the clean stop the claim was built on
	// (nil: none).
	ReportCleanStop func(*CleanStop)
}

// Start is the HEAD side of a holder's start on the line it was granted
// (epoch, server), with the claim id of its local root. At HEAD's epoch
// and server, the local root whose claim id HEAD holds continues (its own
// restart, or a claim whose reply was lost); a fresh root with another
// claim id is ErrMissingLocalRoot, an older root with another claim id is
// ErrStaleLocalRoot (fenced); neither writes HEAD. At a higher epoch the
// holder claims with its local claim id (RunClaim, which waits for the old
// lease) only if its root is fresh (it restores from HEAD) or carries
// HEAD's claim id (the continuing lineage); any other root holds data
// older than HEAD's image and is ErrStaleLocalRoot. An older epoch,
// another server at HEAD's epoch, a deleting volume and an absent HEAD
// are refused.
type StartStore interface {
	HeadStore
	ReadVolumeRecord(context.Context) (Volume, bool, error)
}

// CleanStop is a clean stop of a root's lineage: the HEAD a start's claim
// was built on was a committed, idle detach (DetachedBy) carrying the root's
// claim id, at Position, of generation Gen.
type CleanStop struct {
	Position uint64
	ClaimID  string
	Gen      uint64
}

// errHeadMoved: HEAD changed between Start's validated read and its claim.
// It concludes nothing (it may be a write of a previous process of this very
// host and copy, never this process's own); Start reads again and decides
// afresh, so the record naming this copy leads to RunRestart's own write.
var errHeadMoved = errors.New("layout: HEAD moved since Start read it")

// ErrWriteUnknown: a record write was sent and its answer is unknown (it may
// have landed). For an OPENING write (claim, restart) the process stops: it
// sends nothing more and serves nothing; the next process opens by its own
// write (rule 2).
var ErrWriteUnknown = errors.New("layout: a record write was sent and its answer is unknown")

// ErrNotSent: this process writes the record no more, and this write was not
// sent. It says nothing of an earlier sending.
var ErrNotSent = errors.New("layout: this process writes the record no more; the write was not sent")

// ErrNotOpened: Start made no opening within its attempts (each one's record
// moved under it); nothing was written by this process and nothing is bound.
// Try later.
var ErrNotOpened = errors.New("layout: the volume was not opened: its record kept moving under the opening; try later")

// checkStartVolume: VOLUME is present, names HEAD's volume, and its geometry
// is valid and the local root's. A named record carries its geometry (its
// birth) and has no VOLUME; its store checked its identity when it read it.
func checkStartVolume(ctx context.Context, st StartStore, h Head, local LocalRoot) error {
	if g, named := h.Birth(); named {
		if local.Geometry != g {
			return fmt.Errorf("%w: local %+v differs from the record's birth %+v", ErrGeometryMismatch, local.Geometry, g)
		}
		return nil
	}
	v, present, err := st.ReadVolumeRecord(ctx)
	if err != nil {
		return err
	}
	if !present {
		return ErrMissing
	}
	if v.ID != h.VolumeID {
		return ErrIdentity
	}
	if err := v.Geometry.Check(); err != nil {
		return err
	}
	if local.Geometry != v.Geometry {
		return fmt.Errorf("%w: local %+v differs from VOLUME %+v", ErrGeometryMismatch, local.Geometry, v.Geometry)
	}
	return nil
}

// startAttempts bounds Start's fresh decisions; each retry needs another
// writer's accepted write in between.
const startAttempts = 8

// endpointFor is the endpoint an opening write publishes on h: an unnamed
// record has no endpoint field, so none there.
func endpointFor(h Head, e Endpoint) Endpoint {
	if _, named := h.Birth(); !named {
		return Endpoint{}
	}
	return e
}

// ErrNamedNeedsStartAt refuses Start on a record with a birth: a named volume
// opens only through StartAt (at its exact version), never by this path.
var ErrNamedNeedsStartAt = errors.New("layout: a named record opens only through StartAt")

func Start(ctx context.Context, st StartStore, lease LeaseWait, line HolderID, local LocalRoot) (Head, error) {
	if local.ClaimID == "" {
		return Head{}, errors.New("layout: start needs the local root's claim id")
	}
	for attempt := 1; ; attempt++ { // each attempt is one decision from a fresh read
		h, found, err := st.ReadHead(ctx)
		if err != nil {
			return Head{}, err
		}
		if !found {
			return Head{}, ErrHeadAbsent
		}
		if _, born := h.Birth(); born { // the birth decides the path
			return Head{}, ErrNamedNeedsStartAt
		}
		if err := checkStartVolume(ctx, st, h, local); err != nil {
			return Head{}, err
		}
		if err := startCheck(h, line, local); err != nil {
			return Head{}, err
		}
		sameCopy := h.Epoch < line.Epoch && h.ClaimID == local.ClaimID // the master re-numbered this copy
		if (h.Epoch == line.Epoch || sameCopy) && h.Holder == line.Holder && h.State == StateLive {
			// HEAD holds this root's claim id: it continues by ONE write of its
			// own on the generation it validated, ending in that write whatever
			// the previous process of this claim left open. Its re-read is
			// validated again (rule 4) before the write; success is only this
			// process's own accepted write, never a HEAD that merely looks idle.
			me := line
			me.Endpoint = endpointFor(h, line.Endpoint)
			me.ClaimID = local.ClaimID
			return RunRestart(ctx, st, me, func(h Head) error { return startCheck(h, line, local) })
		}
		// The claim re-checks the local root against the very HEAD it updates:
		// another lineage's claim or a higher published position after the
		// read above refuses, never writes over the newer HEAD.
		me := line
		me.Endpoint = endpointFor(h, line.Endpoint)
		me.ClaimID = local.ClaimID
		// The clean stop is judged on the very HEAD the claim's update is built
		// on, never on the read above: each attempt reports its own, so the
		// committing attempt's report is the last.
		claimed, err := RunClaim(ctx, st, lease, me, func(h Head) error {
			if local.ReportCleanStop != nil {
				local.ReportCleanStop(nil)
			}
			if h.State == StateLive && h.Holder == me.Holder && h.ClaimID == me.ClaimID && h.Epoch <= me.Epoch {
				return errHeadMoved // names this copy: a previous process's write, never ours
			} // at a newer epoch the claim refuses it as stale (ErrStaleEpoch), so the provider fences
			if err := startCheck(h, line, local); err != nil {
				return err
			}
			if local.ReportCleanStop != nil {
				local.ReportCleanStop(cleanStopOf(h, local.ClaimID))
			}
			return nil
		})
		if errors.Is(err, errHeadMoved) {
			if attempt < startAttempts {
				continue
			}
			// The bound: no opening made, nothing written, nothing bound.
			return Head{}, fmt.Errorf("%w (%d attempts): %w", ErrNotOpened, startAttempts, err)
		}
		return claimed, err
	}
}

// cleanStopOf is the clean stop h proves for the lineage claimID: h is a
// committed, idle detach (DetachedBy) carrying claimID; nil otherwise.
func cleanStopOf(h Head, claimID string) *CleanStop {
	if !DetachedBy(h, HolderID{Epoch: h.Epoch, Holder: h.Holder, ClaimID: claimID}) {
		return nil
	}
	return &CleanStop{Position: h.Position, ClaimID: h.ClaimID, Gen: h.Gen}
}

// startCheck refuses a local root that cannot start on h: an old copy of
// HEAD's lineage (same claim id, position below HEAD's), at HEAD's epoch
// and server a root without HEAD's claim id, and above HEAD's epoch a
// non-fresh root of another lineage.
func startCheck(h Head, line HolderID, local LocalRoot) error {
	if h.State == StatePublished {
		// A published image is opened by no holder: refused as final before
		// any write, like a deleting record.
		return fmt.Errorf("%w: a published image is opened by no holder", ErrPublished)
	}
	if err := func() error {
		if h.State == StateDetached && line.Epoch == h.Epoch {
			return ErrDetached
		}
		if !local.Fresh && local.ClaimID == h.ClaimID && local.Position < h.Position && line.Epoch >= h.Epoch {
			return fmt.Errorf("%w (%w): the local root holds position %d, HEAD published %d: an old copy of this lineage", ErrStaleLocalRoot, ErrNotHolder, local.Position, h.Position)
		}
		if h.Epoch == line.Epoch && h.Holder == line.Holder && h.State == StateLive {
			switch {
			case h.ClaimID == local.ClaimID:
				return nil
			case local.Fresh:
				return fmt.Errorf("%w at epoch %d: %s", ErrMissingLocalRoot, h.Epoch, MissingLocalRootCure)
			default:
				return fmt.Errorf("%w (%w): HEAD holds claim %q at epoch %d, the local root carries %q: %s", ErrStaleLocalRoot, ErrNotHolder, h.ClaimID, h.Epoch, local.ClaimID, StaleLocalRootCure)
			}
		}
		if line.Epoch > h.Epoch && !local.Fresh && local.ClaimID != h.ClaimID {
			return fmt.Errorf("%w (%w): the local root carries claim %q, HEAD's lineage is %q: %s", ErrStaleLocalRoot, ErrNotHolder, local.ClaimID, h.ClaimID, StaleLocalRootCure)
		}
		return nil
	}(); err != nil {
		return err
	}
	// One question before any claim: can the step this root takes after it
	// succeed on this HEAD? (A deleting volume is refused by the claim as
	// such.) A fresh root must ask it.
	if h.State != StateDeleting && h.State != StateDeleted {
		if local.CanStartFrom == nil && local.Fresh {
			return fmt.Errorf("%w: a fresh local root must say whether it can start from HEAD", ErrCannotStartFrom)
		}
		if local.CanStartFrom != nil {
			if err := local.CanStartFrom(h); err != nil {
				return fmt.Errorf("%w: HEAD position %d: %w", ErrCannotStartFrom, h.Position, err)
			}
		}
	}
	return nil
}
