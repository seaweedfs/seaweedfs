package main

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// errNamedCopyUnknown: the local copy's directory could not be examined (a
// local error other than "it does not exist"). It says nothing about the
// record and nothing about the copy.
var errNamedCopyUnknown = errors.New("blockvolume: the named volume's local copy could not be examined")

// errNamedRecordAbsentAtRestart: the record reads absent while this host
// holds the local copy of the volume --at names (a restart): not final; the
// unit's starts bound it and a later start reads again.
var errNamedRecordAbsentAtRestart = errors.New("blockvolume: the named record is absent at this read; this host holds the volume's local copy")

// statNamedCopy examines the local copy's directory (os.Stat; tests replace it).
var statNamedCopy = os.Stat

// namedOpen is what a named volume's process learns from the store, BY NAME,
// before anything local exists (Block 1.2).
type namedOpen struct {
	ref       chunkstore.VolumeRef // from OpenNamed: the only way to a named reference
	at        layout.At            // the version the opening names
	geometry  layout.Geometry      // the record's birth
	blocks    uint32
	blockSize int
	root      string // <durable-root>/<the record's full id>
}

// openNamedVolume reads the named volume's record BY NAME and decides, before
// any local directory is created and before any write, whether this process
// may go on to the opening (durable.OpenAt). The reference comes from
// OpenNamed and from nowhere else: the id is never taken from a flag. The
// geometry is the record's birth; a geometry flag that was given must equal
// it. The local directory is <durable-root>/<the record's FULL id>.
//
// It goes on only for a record Detached at exactly --at, or a Live record
// when a local copy already exists here (a restart: rule 4 is the opening's
// to judge, on the copy's own identity). Everything else is refused here,
// final (layout.ErrNotAtVersion, layout.ErrHeadAbsent,
// layout.ErrGeometryMismatch; from the read itself layout.ErrMalformed: a
// record with no birth, born before 1.2, is not a named volume), with the
// durable root untouched.
func openNamedVolume(ctx context.Context, cat *chunkstore.BCatalog, f flags) (namedOpen, error) {
	ref, h, err := cat.OpenNamed(ctx, f.namedVolume)
	if errors.Is(err, layout.ErrHeadAbsent) && !f.namedOpen.VolumeID.IsZero() {
		// Absent at a restart (the copy of --at's volume is here) is an
		// unknown, not a refusal; at a first opening it stays final.
		switch _, serr := statNamedCopy(filepath.Join(f.durableRoot, f.namedOpen.VolumeID.String())); {
		case serr == nil:
			return namedOpen{}, fmt.Errorf("%w: named volume %q: %v", errNamedRecordAbsentAtRestart, f.namedVolume, err)
		case !errors.Is(serr, fs.ErrNotExist):
			return namedOpen{}, fmt.Errorf("%w: %v: nothing was written and nothing was seeded; start it again on this disk", errNamedCopyUnknown, serr)
		}
	}
	if err != nil {
		return namedOpen{}, fmt.Errorf("blockvolume: named volume %q: %w", f.namedVolume, err)
	}
	at := f.namedOpen
	if f.wishFile != "" && ref.ID != f.wishID {
		return namedOpen{}, fmt.Errorf("%w: %s: its arguments name %q, whose id is %s", errWishNotUnderstood, f.wishFile, f.namedVolume, ref.ID)
	}
	g, _ := h.Birth() // OpenNamed refuses a record with no birth (layout.DecodeNamedHead)
	if g.BlockSize == 0 || g.SizeBytes%uint64(g.BlockSize) != 0 || g.SizeBytes/uint64(g.BlockSize) > uint64(^uint32(0)) {
		return namedOpen{}, fmt.Errorf("%w: the birth of %q is %+v", layout.ErrGeometryMismatch, f.namedVolume, g)
	}
	if f.expectSize != 0 && f.expectSize != g.SizeBytes {
		return namedOpen{}, fmt.Errorf("%w: the birth of %q has %d bytes; this start expects %d, which is what this server has counted for it", layout.ErrGeometryMismatch, f.namedVolume, g.SizeBytes, f.expectSize)
	}
	blocks := uint32(g.SizeBytes / uint64(g.BlockSize))
	// A stated limit: this process runs chunks of durable.DefaultChunkBlocks
	// blocks and no other. Refused here, before the local store is created
	// (the attach check would find it only after).
	if g.ChunkBytes != uint64(durable.DefaultChunkBlocks)*uint64(g.BlockSize) {
		return namedOpen{}, fmt.Errorf("%w: the birth of %q has chunks of %d bytes; this process runs chunks of %d blocks of %d bytes and no other", layout.ErrGeometryMismatch, f.namedVolume, g.ChunkBytes, durable.DefaultChunkBlocks, g.BlockSize)
	}
	if f.durableGeometryGiven && (uint64(f.durableBlocks) != uint64(blocks) || uint64(f.durableBlockSize) != uint64(g.BlockSize)) {
		return namedOpen{}, fmt.Errorf("%w: --durable-blocks %d of --durable-blocksize %d differ from the volume's birth (%d blocks of %d): a named volume's geometry is its record's; drop the flags or give the birth's",
			layout.ErrGeometryMismatch, f.durableBlocks, f.durableBlockSize, blocks, g.BlockSize)
	}
	root := filepath.Join(f.durableRoot, ref.ID.String())
	if f.restartOnly() {
		if h.State != layout.StateLive || h.Holder != chunkHolder(f) {
			return namedOpen{}, fmt.Errorf("%w: the record of %q is %s, held by %q; this start names no version, so it only restarts a volume that is live and held by %q: %s", layout.ErrNotAtVersion, f.namedVolume, layout.StateName(h.State), h.Holder, chunkHolder(f), layout.NeedsStartCall)
		}
		// The generation just read: no Detached record has it, so the
		// opening can restart this copy and cannot claim.
		at.Gen = h.Gen
	}
	// The kernel's own check says whether the record is Detached at exactly
	// --at (the claim's precondition); the claim's write checks it again.
	switch r := f.namedRestore; {
	case r != nil && layout.RestoreMatches(h, *r):
		// A restore goes on for a Live record that is exactly what
		// it names: id, generation, history, holder. The opening checks it
		// again, and the copy's own id first.
	case r != nil && h.State == layout.StateLive && h.VolumeID == at.VolumeID:
		// Not what the restore names. With a copy already here this is a rerun
		// (the restore's own result, or a root that must be refused): the
		// opening's to judge, on the copy's own id. With none, it is final.
		switch _, serr := statNamedCopy(root); {
		case serr == nil:
		case errors.Is(serr, fs.ErrNotExist):
			return namedOpen{}, namedRestoreRefusal(f.namedVolume, h, *r)
		default:
			return namedOpen{}, fmt.Errorf("%w: %v: nothing was written and nothing was seeded; start it again on this disk", errNamedCopyUnknown, serr)
		}
	case r != nil:
		return namedOpen{}, namedRestoreRefusal(f.namedVolume, h, *r)
	case layout.AtMatches(h, at):
	case h.State == layout.StateLive && h.VolumeID == at.VolumeID:
		// A restart is the opening's to judge (rule 4, on the copy's own
		// identity), so it goes on only when a copy IS here. "It does not
		// exist" and "it could not be examined" are two answers: the second
		// says nothing about the copy (it may be intact and hold acknowledged
		// writes past the record's position), so it is never final and never
		// advises recovery.
		copyHere := root
		if f.restartOnly() {
			copyHere = filepath.Join(root, f.volumeID+".bin") // a directory without a store would get a new one
		}
		switch _, serr := statNamedCopy(copyHere); {
		case serr == nil:
		case errors.Is(serr, fs.ErrNotExist):
			return namedOpen{}, fmt.Errorf("%w: the record of %q is live (holder %q, generation %d) and %s under %s. If that holder is this host, LOOK FOR THE COPY FIRST: %s. Found there: start it by name on it, nothing is given up. If another host holds the volume, pause it there. A restore gives up every write after the last checkpoint: only when the loss or a fault of the copy is confirmed in another way and that holder is fenced", layout.ErrNotAtVersion, f.namedVolume, h.Holder, h.Gen, layout.NoLocalCopy, f.durableRoot, layout.WhereACopyMayBe)
		default:
			return namedOpen{}, fmt.Errorf("%w: %v: nothing was written and nothing was seeded; start it again on this disk", errNamedCopyUnknown, serr)
		}
	default:
		return namedOpen{}, fmt.Errorf("%w: the record of %q is %s, volume %s at generation %d; --at names volume %s at generation %d", layout.ErrNotAtVersion, f.namedVolume, layout.StateName(h.State), h.VolumeID, h.Gen, at.VolumeID, at.Gen)
	}
	return namedOpen{ref: ref, at: at, geometry: g, blocks: blocks, blockSize: int(g.BlockSize), root: root}, nil
}

// namedRestoreRefusal: the record is not what the restore names. Final, with
// nothing created: it shows the record and says which command applies.
func namedRestoreRefusal(name string, h layout.Head, r layout.Restore) error {
	instead := "show the record again (sw-block ops chunk named-restore-show --name " + name + ") and restore what it shows"
	switch h.State {
	case layout.StateDetached:
		instead = fmt.Sprintf("a paused volume is not restored: start it by name with --at %s,%d", h.VolumeID, h.Gen)
	case layout.StatePublished, layout.StateDeleting, layout.StateDeleted:
		instead = "it cannot be opened (a published image starts a new volume; a deleted volume is gone)"
	}
	return fmt.Errorf("%w: %s: the record of %q is %s, volume %s at generation %d, history %d, held by %q; --restore names volume %s at generation %d, history %d, held by %q: %s",
		layout.ErrNotAtVersion, layout.NotAtRestore, name, layout.StateName(h.State), h.VolumeID, h.Gen, h.History(), h.Holder, r.At.VolumeID, r.At.Gen, r.History, r.OldHolder, instead)
}
