package layout

import (
	"context"
	"errors"
	"fmt"
)

// ErrSnapshotGenerationMissing refuses admission against an unstamped legacy
// snapshot. Zero is not an incarnation and cannot be a delete target.
var ErrSnapshotGenerationMissing = errors.New("layout: snapshot needs its v1.1 publishing generation: the first HEAD write by a v1.1 holder (its first cut) stamps it")

// ErrHeadGenerationExhausted refuses publication instead of wrapping an
// incarnation to zero.
var ErrHeadGenerationExhausted = errors.New("layout: HEAD generation exhausted")

// StampSnapshotGenerations prepares the first v1.1 write of legacy snapshots.
// The caller must publish the returned HEAD conditional on h.Gen, under the
// normal transition's authority checks. This pure step grants no authority
// and writes nothing. A lost CAS must reread and recompute; a lost reply keeps
// every identity already persisted by that CAS.
func (h Head) StampSnapshotGenerations() (Head, bool, error) {
	if err := h.check(); err != nil {
		return Head{}, false, err
	}
	changed := h.Version == 0
	for _, s := range h.Snapshots {
		changed = changed || s.Gen == 0
	}
	if !changed {
		return h, false, nil
	}
	if h.Gen == ^uint64(0) {
		return Head{}, false, ErrHeadGenerationExhausted
	}
	next := h.clone()
	next.Version = HeadVersion1
	next, err := next.stampedForWrite(h.Gen)
	if err != nil {
		return Head{}, false, err
	}
	return next, true, nil
}

// stampedForWrite gives every unstamped snapshot of a version-1 HEAD the
// generation the write over base publishes (base + 1). A version-0 HEAD and
// a fully stamped one come back as they are. runTransition applies it to
// every write, so no writer leaves a version-1 HEAD with an unstamped entry.
func (h Head) stampedForWrite(base uint64) (Head, error) {
	if h.Version != HeadVersion1 || !h.hasUnstampedSnapshot() {
		return h, nil
	}
	if base == ^uint64(0) {
		return Head{}, ErrHeadGenerationExhausted
	}
	next := h.clone()
	for name, s := range next.Snapshots {
		if s.Gen == 0 {
			s.Gen = base + 1
			next.Snapshots[name] = s
		}
	}
	return next, nil
}

func (h Head) hasUnstampedSnapshot() bool {
	for _, s := range h.Snapshots {
		if s.Gen == 0 {
			return true
		}
	}
	return false
}

// checkWrite is check for a HEAD about to be written: a version-1 HEAD
// carries no unstamped snapshot. Reads stay tolerant (DecodeHead re-encodes
// through check), so a version-1 HEAD written before stamping still opens,
// and its next write stamps it.
func (h Head) checkWrite() error {
	if err := h.check(); err != nil {
		return err
	}
	if h.Version == HeadVersion1 && h.hasUnstampedSnapshot() {
		return fmt.Errorf("%w: a version-1 HEAD write leaves a snapshot without its publishing generation", ErrMalformed)
	}
	return nil
}

// DeleteSnapshotAt removes only an already admitted incarnation. Admission
// resolves initial absence separately; a retained target that has since gone
// or been replaced succeeds without removing anything. Existing dependent
// checks apply to actual removal; volume-state checks also apply to no-ops.
func (h Head) DeleteSnapshotAt(name string, gen uint64) (Head, bool, error) {
	if gen == 0 {
		return Head{}, false, ErrSnapshotGenerationMissing
	}
	if h.State != StateLive && h.State != StateDetached {
		return Head{}, false, fmt.Errorf("%w: HEAD is %s", ErrVolumeDeleting, h.State)
	}
	s, found := h.Snapshots[name]
	if !found {
		return h, false, nil
	}
	if s.Gen == 0 {
		return Head{}, false, ErrSnapshotGenerationMissing
	}
	if s.Gen != gen {
		return h, false, nil
	}
	return h.DeleteSnapshot(name)
}

// RunDeleteSnapshotAt preserves the captured target across the conditional
// update; the caller never resolves the current name to a replacement target.
func RunDeleteSnapshotAt(ctx context.Context, st HeadStore, name string, gen uint64) (Head, error) {
	return runTransition(ctx, st, CauseSnapshotDelete, func(h Head) (Head, bool, error) {
		return h.DeleteSnapshotAt(name, gen)
	})
}

// stampedForWriteOver is stampedForWrite for a write over before (the record
// it was built on). On a named (born) record only a snapshot's publication
// owns its generation: an entry that was already unstamped in before is
// carried unstamped (retention and the explicit delete refuse it), and only
// an entry new in this write is stamped. A record that is not named stamps
// every unstamped entry (the upgrade's rule).
func (h Head) stampedForWriteOver(before Head) (Head, error) {
	if h.birth == nil {
		return h.stampedForWrite(before.Gen)
	}
	if h.Version != HeadVersion1 || !h.hasUnstampedSnapshot() {
		return h, nil
	}
	if before.Gen == ^uint64(0) {
		return Head{}, ErrHeadGenerationExhausted
	}
	next := h.clone()
	for name, s := range next.Snapshots {
		if s.Gen == 0 && !carriedUnstamped(before, name) {
			s.Gen = before.Gen + 1
			next.Snapshots[name] = s
		}
	}
	return next, nil
}

// carriedUnstamped reports that before already held name unstamped.
func carriedUnstamped(before Head, name string) bool {
	s, ok := before.Snapshots[name]
	return ok && s.Gen == 0
}

// checkWriteOver is checkWrite for a write over before: on a named record an
// unstamped entry carried from before is allowed (it stays refused by
// retention and by the delete); any other unstamped entry is refused.
func (h Head) checkWriteOver(before Head) error {
	if err := h.check(); err != nil {
		return err
	}
	if h.Version != HeadVersion1 {
		return nil
	}
	for name, s := range h.Snapshots {
		if s.Gen == 0 && (h.birth == nil || !carriedUnstamped(before, name)) {
			return fmt.Errorf("%w: a version-1 HEAD write leaves snapshot %q without its publishing generation", ErrMalformed, name)
		}
	}
	return nil
}
