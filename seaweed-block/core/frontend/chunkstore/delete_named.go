package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"path"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// Typed refusals of the named deletes.
var (
	ErrSnapshotNeedsGen = errors.New("chunkstore: a snapshot delete on an object-named volume names the snapshot's generation")
	ErrSweepLicence     = errors.New("chunkstore: the sweep runs only on a Deleting record of the volume's own id: nothing deleted")
)

// namedStore is the store of a named volume: v was opened by name (the path
// is the mark; no VOLUME is read).
func (c *BCatalog) namedStore(_ context.Context, v VolumeRef) (*LayoutStore, error) {
	if !v.named {
		return nil, ErrCleanNotNamed
	}
	return c.Store(v)
}

// NamedDeleteResult is what ONE call of a named delete did. Record is the
// Deleted record the call acted on: its own accepted write, or the Deleted
// record its write step found; never a later read of the name, and never the
// call's first read (another call may have moved the record since).
// WroteMark and WroteDeleted say which of the delete's two record writes were
// THIS call's (each said by the write itself). Removed are the paths this
// call removed, relative to ids/<id>/.
type NamedDeleteResult struct {
	Record                  layout.Head
	WroteMark, WroteDeleted bool
	Removed                 []string
}

// ErrNamedDeleteUnfinished: the record is past the delete's mark (Deleting,
// or Deleted) and this call did not finish its sweep or its Deleted write.
// Something may have been removed: it is never "nothing deleted".
var ErrNamedDeleteUnfinished = errors.New("chunkstore: the named delete is past its mark and this call did not finish")

// DeleteNamedVolume is a named volume's delete as Block 1.2 says. It NAMES
// ITS TARGET AS A CLAIM DOES: the volume v (opened by name) AT the exact
// version at, its id and the generation the caller was authorised for (the
// create's or the detach's answer). ONE conditional write marks exactly that
// Detached record Deleting; ONLY AFTER that write is accepted is anything
// under ids/<id>/ swept; ONE write on the Deleting record makes it Deleted,
// kept at its name. Anything else is refused, final, with no write and no
// sweep (layout.ErrNotAtVersion for a record that moved on or another volume,
// layout.ErrHolderActive for a Live one, layout.ErrPrecondition when another
// write won between this call's read and its mark); an unknown mark
// (layout.ErrWriteUnknown) sweeps nothing either. There is no delete by name
// alone, no master reservation, no tombstone.
//
// A call with the same version over the SAME volume already Deleting
// finishes it (sweep, the Deleted write); over one already Deleted it writes
// nothing and sweeps again (a write delayed past Deleted leaves bytes under
// the id: that directory is empty after Deleted for quiescent writers only).
// There only the id is matched: the caller's generation is older than the
// mark's. The result says which of the two writes were THIS call's.
//
// The rule it keeps: a command from outside the holder is authorised by the
// caller's exact (id, generation); it never builds a write on a generation
// newer than that one; after a refusal it stops; after an unknown outcome
// the caller may repeat only the same command at the same version. THE ONE
// EXCEPTION is the finishing write: it stands on the Deleting record's
// generation, which the caller never named. That is sound only because a
// Deleting record has exactly one successor (layout's
// TestADeletingRecordHasOneSuccessor): nothing else can have moved it.
func (c *BCatalog) DeleteNamedVolume(ctx context.Context, v VolumeRef, at layout.At) (NamedDeleteResult, error) {
	var res NamedDeleteResult
	s, err := c.namedStore(ctx, v)
	if err != nil {
		return res, err
	}
	if at.VolumeID != v.ID {
		return res, fmt.Errorf("%w: the name %q holds volume %s, the delete names volume %s", layout.ErrNotAtVersion, v.Name, v.ID, at.VolumeID)
	}
	h, _, found, err := s.ReadHeadObserved(ctx)
	if err != nil {
		return res, err
	}
	if !found {
		return res, layout.ErrHeadAbsent
	}
	unfinished := func(err error) error { return fmt.Errorf("%w: %w", ErrNamedDeleteUnfinished, err) }
	switch h.State {
	case layout.StateDeleted: // nothing to write: the answer is the record found
		res.Record = h
		if res.Removed, err = c.sweepNamed(ctx, v); err != nil {
			return res, unfinished(err)
		}
		return res, nil
	case layout.StateDeleting:
	case layout.StatePublished:
		return res, fmt.Errorf("%w: %q is a published image; a published image is not deleted", ErrNotAdmitted, v.Name)
	case layout.StateLive:
		return res, fmt.Errorf("%w: %q is live (holder %q): pause it first, then delete at the generation the pause answers", layout.ErrHolderActive, v.Name, h.Holder)
	default:
		if h, res.WroteMark, err = layout.RunMarkDeletingDetachedAt(ctx, s, at); err != nil {
			return res, err // refused or unknown: nothing swept
		}
	}
	if res.Removed, err = c.sweepNamed(ctx, v); err != nil {
		return res, unfinished(err)
	}
	if res.Record, res.WroteDeleted, err = layout.RunMarkDeletedAt(ctx, s, h.Gen); err != nil {
		return res, unfinished(err)
	}
	return res, nil
}

// sweepNamed deletes everything under ids/<id>/ of a named volume whose
// record READS Deleting or Deleted, by listing that directory: the path is
// the identity, the id never returns and no record can name it again, so
// nothing of another volume is there (a dependent's objects are under the
// dependent's id, and a source with dependents is refused before Deleting).
// Each delete is unconditional, a missing entry done. Against any other
// record it deletes nothing.
func (c *BCatalog) sweepNamed(ctx context.Context, v VolumeRef) ([]string, error) {
	s, err := c.namedStore(ctx, v)
	if err != nil {
		return nil, err
	}
	h, _, found, err := s.ReadHeadObserved(ctx)
	if err != nil {
		return nil, err
	}
	if !found || h.VolumeID != v.ID || h.State != layout.StateDeleting && h.State != layout.StateDeleted {
		return nil, fmt.Errorf("%w: HEAD found %t, state %q", ErrSweepLicence, found, h.State)
	}
	var removed []string
	err = c.sweepDir(ctx, path.Join(c.base, v.Dir()), "", &removed)
	return removed, err
}

// sweepDir deletes every entry under dir, children before their directory;
// removed collects the files' paths relative to the sweep's root.
func (c *BCatalog) sweepDir(ctx context.Context, dir, rel string, removed *[]string) error {
	names, dirs, err := c.listChildren(ctx, dir)
	if err != nil {
		return err
	}
	for _, n := range names {
		if dirs[n] {
			if err := c.sweepDir(ctx, path.Join(dir, n), path.Join(rel, n), removed); err != nil {
				return err
			}
		}
		if err := c.f.DeleteEntry(ctx, dir, n, nil); err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if !dirs[n] {
			*removed = append(*removed, path.Join(rel, n))
		}
	}
	return nil
}

// listChildren lists dir's entries by name and says which are directories.
func (c *BCatalog) listChildren(ctx context.Context, dir string) ([]string, map[string]bool, error) {
	var names []string
	dirs := map[string]bool{}
	after := ""
	for {
		es, err := c.f.ListEntries(ctx, dir, "", after, 1000)
		if err != nil {
			return nil, nil, err
		}
		for _, e := range es {
			names = append(names, e.Name)
			dirs[e.Name] = e.IsDirectory
		}
		if len(es) < 1000 {
			return names, dirs, nil
		}
		if after, err = nextPageAfter(dir, after, es); err != nil {
			return nil, nil, err
		}
	}
}
