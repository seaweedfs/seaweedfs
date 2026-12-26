package main

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// namedRestoreColdBoot is the sentence every restore's answer prints: the
// volume is the image at the protected position, so the guest's memory is
// of a disk that no longer exists.
const namedRestoreColdBoot = "after a restore the guest must COLD BOOT: no memory image of it is valid"

// namedRestoreStartLine is what a named volume's process prints in its start
// line once it is bound under the operator's restore arguments:
// the arguments, the fence statement among them; what the record shows NOW
// (its position is the CURRENT one); the stamp of the current root with
// whose clock it is; what the restore gave up; and the cold-boot sentence.
//
// A unit keeps its restore arguments, so this line is also printed by a
// later restart on the same root, after the restored holder has cut again.
// WHAT WAS GIVEN UP IS THEREFORE NEVER TIED TO THE POSITION READ HERE: it is
// everything the old holder acknowledged after the position the record held
// when the restore landed, and the record keeps no trace of that position
// (the show printed it before the restore). The line says so and does not
// guess whether this start made the restore or continues one. When the
// record cannot be read for the line it still prints the arguments, what
// was given up and the sentence.
func namedRestoreStartLine(name string, r layout.Restore, show chunkstore.NamedRestoreShow, showErr error) string {
	line := fmt.Sprintf("named volume %s opened under the operator's restore (%s): this start made the restore or continues one already made", name, r.Args())
	gaveUp := fmt.Sprintf("the restore gave up ALL acknowledged writes of %s after the position the record held when the restore landed; this read cannot show that position (the record keeps only the current one: the show printed it before the restore)", r.OldHolder)
	if showErr != nil {
		return line + fmt.Sprintf("; the record could not be read for this line (%v); %s; %s", showErr, gaveUp, namedRestoreColdBoot)
	}
	h := show.Head
	return line + fmt.Sprintf("; the record is now id %s, generation %d, history %d, held by %s; its position is now %d; its current root: %s; %s; %s",
		h.VolumeID, h.Gen, h.History(), h.Holder, h.Position, show.RootStamp(), gaveUp, namedRestoreColdBoot)
}

// namedRestoreExitDetail adds the restore's arguments to an exit's detail for
// a process started under the operator's restore, for EVERY exit: a start
// that read nothing, a refused or stopped restore, and every later exit of
// a process that restored and ran. The fence statement is among them and is
// stored nowhere else: the last-exit record and the final line are where
// who stated what is found. It is called once, where both are built.
func namedRestoreExitDetail(f flags, detail string) string {
	if f.namedRestore == nil {
		return detail
	}
	note := "started under the operator's restore: " + f.namedRestore.Args()
	if detail == "" {
		return note
	}
	return detail + "; " + note
}

// namedRestoreStartLineRead reads the record once, within the bound of a
// record read by name, and builds the start line from it.
func namedRestoreStartLineRead(cat *chunkstore.BCatalog, name string, r layout.Restore) string {
	ctx, cancel := context.WithTimeout(context.Background(), namedRecordReadTimeout)
	defer cancel()
	show, err := cat.ShowNamedRestore(ctx, name)
	return namedRestoreStartLine(name, r, show, err)
}
