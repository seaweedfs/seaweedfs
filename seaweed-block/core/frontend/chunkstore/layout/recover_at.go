package layout

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// What a refused start by name or a refused restore says and "sw-block host" reads in its exit record.
const (
	NoLocalCopy    = "there is no local copy of it"
	NeedsStartCall = "it needs a new start call"
	NotAtRestore   = "the record is not the Live record the restore names"
	NoMoreClaims   = "never claims again"
)

// WhereACopyMayBe: where a local copy that a start does not see can still be.
// A refusal names it before it names a restore, which gives writes up.
const WhereACopyMayBe = "its disk may not be mounted, another disk or another --durable-root may be in its place, or the copy may lie under a mount point that was empty when the volume was last started (look there only when nothing uses the mount); keep the volume's unit stopped meanwhile. Not finding it there does not prove that it is lost"

// Restore is what an operator was shown of a Live record and typed back to
// recover the volume on another copy (Block 1.2, the named restore): the
// record's id and generation, its history number, the holder's host it gives
// up, and the operator's statement that this holder is fenced.
type Restore struct {
	At        At     // the record's id and the exact generation shown
	History   uint64 // the history number shown; the restore writes History+1
	OldHolder string // the host the record named when it was shown
	Fenced    string // FencedOff or FencedLinks: the operator's statement, never checked
}

// The two forms of the fence an operator may state: the old
// holder is powered off and stays off, or its process has exited and is kept
// from restarting; or its links to the guests and to the store are both cut and
// stay cut until its process has exited and is kept from restarting. A stop
// request or a suspended process is no exit.
const (
	FencedOff   = "off"
	FencedLinks = "links"
)

var (
	// ErrRestoreUnfenced: the restore carries no statement that the old
	// holder is fenced; refused before anything is read.
	ErrRestoreUnfenced = errors.New("layout: a restore needs the operator's statement that the old holder is fenced: off (powered off and staying off, or its process has exited and is kept from restarting) or links (its links to the guests and to the store both cut and staying cut until its process has exited and is kept from restarting)")
	// ErrNotAtRestore: the record is not the Live record the restore names
	// (its id, generation, history number or holder differ, or it is not
	// Live): final, before any write.
	ErrNotAtRestore = errors.New("layout: " + NotAtRestore)
	// ErrRestoreOnRecordsCopy: the local root is the very copy the record
	// names and the record is not this restore's own result: a restore is
	// never run on that copy, whatever host it is opened on. Final, before
	// any write.
	ErrRestoreOnRecordsCopy = errors.New("layout: this root is the copy the record names; a restore is never run on it")
)

// historyStep is the one place the history number may move: a restore's
// write carries the record's history number plus one; every other write
// carries it unchanged.
func historyStep(cause HeadWriteCause) uint64 {
	if cause == CauseRecover {
		return 1
	}
	return 0
}

// Recover is the restore as a pure step on a Live record held by another
// copy: me becomes the holder with its own copy id at the next epoch, the
// history number rises by one, and whatever activity the old holder left open
// ends. The image, its position, the snapshots and the birth are unchanged.
func (h Head) Recover(me HolderID) (next Head, changed bool, err error) {
	if me.Epoch == 0 || me.Holder == "" || me.ClaimID == "" {
		return Head{}, false, errors.New("layout: Recover needs an epoch, a holder and a copy id")
	}
	if h.State == StateDetached {
		// A detached record is held by nobody: it is claimed at its version.
		return Head{}, false, fmt.Errorf("%w (%w): the record is detached", ErrNotAtRestore, ErrDetached)
	}
	if h.birth == nil {
		return Head{}, false, fmt.Errorf("%w: a restore is of a named record", ErrNotAtRestore)
	}
	if h.State != StateLive || h.Holder == "" {
		return Head{}, false, fmt.Errorf("%w: the record is %s", ErrNotAtRestore, StateName(h.State))
	}
	if h.ClaimID == me.ClaimID {
		return Head{}, false, fmt.Errorf("%w (copy id %s)", ErrRestoreOnRecordsCopy, h.ClaimID)
	}
	if me.Epoch != h.Epoch+1 {
		return Head{}, false, fmt.Errorf("%w: the restore is built on epoch %d, the record is at %d", ErrNotAtRestore, me.Epoch-1, h.Epoch)
	}
	next = h.clone()
	next.Epoch, next.Holder, next.ClaimID = me.Epoch, me.Holder, me.ClaimID
	next.Activity = Activity{Kind: ActIdle}
	next.endpoint = me.Endpoint
	next.history = h.history + 1
	return next, true, nil
}

// RunRecover reads the record, re-checks it with pre (on the very read the
// write is built on), applies Recover and commits it by one conditional
// update (CauseRecover).
func RunRecover(ctx context.Context, st HeadStore, me HolderID, pre ...func(Head) error) (Head, error) {
	return runTransition(ctx, st, CauseRecover, func(h Head) (Head, bool, error) {
		for _, check := range pre {
			if err := check(h); err != nil {
				return Head{}, false, err
			}
		}
		return h.Recover(me)
	})
}

// RecoverAt is the opening of a named host by an operator's restore: the
// third form of the opening (claim, restart, restore). The operator has
// fenced the old holder and typed back what was shown: the record's id u,
// generation g, history number h and holder.
//
// THE COPY ID DECIDES FIRST, whatever host the record names. If the record
// names this root's own copy id: it is this restore's own result (Live, id u,
// history h+1, this host) and rule 4's restart continues it, once; or it is
// refused before any write: the copy the record names is never restored on,
// on its own host, on another machine or under another name. Otherwise the
// record must be Live at exactly (u, g, h, old holder), checked again on the
// read the write is built on; the local copy must be empty and seeded at the
// record's position (the caller prepares it before); then ONE conditional
// write: holder, copy id, epoch+1, history+1, activity idle; the image
// unchanged. An unknown answer is not settled here: the process stops and
// the next start decides from the record.
func RecoverAt(ctx context.Context, st StartStore, host string, ep Endpoint, local LocalRoot, r Restore) (Head, error) {
	if err := r.Check(); err != nil {
		return Head{}, err
	}
	if local.ClaimID == "" || host == "" {
		return Head{}, errors.New("layout: RecoverAt needs the host and the local root's copy id")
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
	if h.ClaimID == local.ClaimID {
		if !restoresOwnResult(h, host, r) {
			return Head{}, recordsCopyRefusal(h)
		}
		if err := localCovers(local, h); err != nil {
			return Head{}, err
		}
		me := HolderID{Epoch: h.Epoch, Holder: host, ClaimID: local.ClaimID, Endpoint: endpointFor(h, ep)}
		wrote := h.Gen
		return namedWrite("restart", &wrote)(RunRestart(ctx, st, me, func(n Head) error {
			wrote = n.Gen
			if n.ClaimID != local.ClaimID || !restoresOwnResult(n, host, r) || n.Epoch != h.Epoch {
				return fmt.Errorf("%w: the record no longer names this host and copy as this restore left it", ErrNotHolder)
			}
			return localCovers(local, n)
		}))
	}
	if err := restoreCheck(h, r); err != nil {
		return Head{}, err
	}
	// Only an EMPTY copy seeded at exactly the record's position restores:
	// the same two refusals a claim has.
	if local.Claimed {
		return Head{}, fmt.Errorf("%w (%w): this copy %s carries a landed claim (its store is marked) and %s; start the restore with a fresh --durable-root; keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it", ErrStaleLocalRoot, ErrNotHolder, local.ClaimID, NoMoreClaims)
	}
	if !local.Fresh || local.Position != h.Position {
		return Head{}, fmt.Errorf("%w (%w): a restore needs an empty copy seeded at the record's position %d; this copy is fresh=%t at %d", ErrStaleLocalRoot, ErrNotHolder, h.Position, local.Fresh, local.Position)
	}
	if local.CanStartFrom != nil {
		if err := local.CanStartFrom(h); err != nil {
			return Head{}, fmt.Errorf("%w: HEAD position %d: %w", ErrCannotStartFrom, h.Position, err)
		}
	}
	me := HolderID{Epoch: h.Epoch + 1, Holder: host, ClaimID: local.ClaimID, Endpoint: endpointFor(h, ep)}
	wrote := h.Gen
	return namedWrite("restore", &wrote)(RunRecover(ctx, st, me, func(n Head) error {
		wrote = n.Gen
		if n.ClaimID == local.ClaimID {
			if restoresOwnResult(n, host, r) {
				// This restore's own earlier write (its answer lost) landed
				// between the two reads: not a refusal for good. The process
				// stops and the next start continues it by rule 4.
				return fmt.Errorf("%w: this restore's write has landed since the opening's first read", ErrPrecondition)
			}
			return recordsCopyRefusal(n)
		}
		return restoreCheck(n, r)
	}))
}

// restoresOwnResult: h can be what the restore r left when it landed on host:
// Live, the same volume, naming host; its history number above zero and
// exactly one above the number shown (compared without adding, so a typed
// largest number cannot wrap to zero); and its generation ABOVE the
// generation shown: a restore built on g lands at g+1 at the least, so a
// record still at the generation typed has had no such restore. (The
// caller has found the record's copy id to be the local root's.)
func restoresOwnResult(h Head, host string, r Restore) bool {
	return h.State == StateLive && h.VolumeID == r.At.VolumeID && h.Holder == host &&
		h.history > 0 && h.history-1 == r.History && h.Gen > r.At.Gen
}

// recordsCopyRefusal says what the record shows to a root that IS the copy it
// names.
func recordsCopyRefusal(h Head) error {
	return fmt.Errorf("%w (the restore's copy check): the record (%s, id %s, generation %d, history %d) names copy id %s on host %q: start the volume by name there and nothing is given up, or restore on a fresh --durable-root",
		ErrRestoreOnRecordsCopy, StateName(h.State), h.VolumeID, h.Gen, h.history, h.ClaimID, h.Holder)
}

// Check refuses a restore that cannot be run, from its arguments alone: the
// fence statement first (ErrRestoreUnfenced), then the record's id,
// generation and holder as shown. Every entry of the restore (the command,
// the provider, RecoverAt) calls it BEFORE ANY READ of the record and before
// anything is seeded.
func (r Restore) Check() error {
	if r.Fenced != FencedOff && r.Fenced != FencedLinks {
		return ErrRestoreUnfenced
	}
	if r.At.Gen == 0 || r.At.VolumeID.IsZero() || r.OldHolder == "" {
		return errors.New("layout: a restore names the record's id, generation and holder as shown")
	}
	return nil
}

// RestoreMatches reports whether h is the Live record r names: the record a
// target's copy may be seeded from before its restore.
func RestoreMatches(h Head, r Restore) bool { return restoreCheck(h, r) == nil }

// restoreCheck: h is Live at exactly what the operator was shown.
func restoreCheck(h Head, r Restore) error {
	switch {
	case h.State == StateDetached:
		return fmt.Errorf("%w: the record is detached (id %s, generation %d): claim it at its version; a restore is for a Live record whose holder is gone", ErrNotAtRestore, h.VolumeID, h.Gen)
	case h.State != StateLive || h.Holder == "":
		return fmt.Errorf("%w: the record is %s (id %s, generation %d)", ErrNotAtRestore, StateName(h.State), h.VolumeID, h.Gen)
	case h.VolumeID != r.At.VolumeID || h.Gen != r.At.Gen || h.history != r.History || h.Holder != r.OldHolder:
		return fmt.Errorf("%w (the restore's version check): the record is live at id %s, generation %d, history %d, held by %q (copy id %s); the restore names id %s, generation %d, history %d, held by %q: show the record again and restore what it shows",
			ErrNotAtRestore, h.VolumeID, h.Gen, h.history, h.Holder, h.ClaimID, r.At.VolumeID, r.At.Gen, r.History, r.OldHolder)
	}
	return nil
}

// ParseRestoreVersion parses "<id>,<generation>,<history>", the version of a
// Live record as a restore is given it: the id and the generation as ParseAt
// reads them, the history number a decimal with no sign and no leading zero
// (0 is a history number).
func ParseRestoreVersion(s string) (At, uint64, error) {
	i := strings.LastIndex(s, ",")
	if i < 0 {
		return At{}, 0, errors.New("want <id>,<generation>,<history>")
	}
	at, err := ParseAt(s[:i])
	if err != nil {
		return At{}, 0, fmt.Errorf("want <id>,<generation>,<history>: %w", err)
	}
	text := s[i+1:]
	history, err := strconv.ParseUint(text, 10, 64)
	if err != nil || strconv.FormatUint(history, 10) != text {
		return At{}, 0, fmt.Errorf("history %q is not a number", text)
	}
	return at, history, nil
}

// Args is the restore as the volume's process is given it; the show prints
// it, and the process prints it in its start line and in its last-exit
// record, the fence statement among them: who said what is on record.
func (r Restore) Args() string {
	return fmt.Sprintf("--restore %s,%d,%d --restore-from %s --restore-fenced %s", r.At.VolumeID, r.At.Gen, r.History, r.OldHolder, r.Fenced)
}
