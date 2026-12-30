package main

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// A NAMED volume's process (Block 1.2) has no master. It runs the
// same run function as every volume process, with these differences only:
// the store is dialled and the record read BY NAME before anything else
// (startNamedVolume); the host is built without its master half; the local
// store is opened at the record's exact version (openNamedDurable) instead
// of waiting for an assignment; and the host's view is the provider's record
// binding.

// namedStart is what the rest of the run keeps from a named volume's start.
type namedStart struct {
	chunk chunkWiring
	open  namedOpen
}

// startNamedVolume dials the store and reads the named volume's record by
// name, BEFORE the host is built and before any local directory exists. On
// success f carries what the record said: the durable root is the record's
// own directory and the create geometry is the record's birth. On failure
// the wiring is closed and the exit is returned; nothing local was created.
//
// Its exits are registered reasons (holderExitReasons), written as literals
// where they are chosen. A refusal is final: the shipped units do not restart
// exit 78. A store that cannot be reached, a local copy that cannot be
// examined, or an opening write refused or unanswered, is the restartable 75.
func startNamedVolume(ctx context.Context, f *flags, dial func(chunkFlags) (chunkWiring, error)) (namedStart, *workspaceExit) {
	if refused := f.startedByHand(); refused != nil {
		return namedStart{}, refused
	}
	// The volume's lock, held from here to the end; the disk; the reading of the
	// wish that decides; the hold; the record; the guard; only then its directory.
	if err := f.hold.Take(f.volumeLockDirTestOnly, f.volumeID); err != nil {
		return namedStart{}, &workspaceExit{code: 1, reason: "named_open_failed", detail: fmt.Sprintf("named volume %q did not open: %v", f.namedVolume, err)}
	}
	if f.disk != nil {
		if err := f.disk.open(); err != nil {
			return namedStart{}, diskExit(err)
		}
		f.durableRoot = fdPath(f.disk.baseFD)
	}
	if err := f.checkWish(); err != nil {
		return namedStart{}, wishExit(err)
	}
	if refused := f.checkHold(); refused != nil {
		return namedStart{}, refused
	}
	chunk, err := dial(f.chunk)
	if err != nil {
		return namedStart{}, &workspaceExit{code: exitWorkspaceRetry, reason: "named_store_unavailable",
			detail: fmt.Sprintf("the store of named volume %q cannot be reached: %v", f.namedVolume, err)}
	}
	readCtx, cancel := context.WithTimeout(ctx, namedRecordReadTimeout)
	o, err := openNamedVolume(readCtx, chunk.bCatalog, *f)
	cancel()
	if err != nil {
		_ = chunk.close()
		if refused := wishExit(err); refused != nil {
			return namedStart{}, refused
		}
		if errors.Is(err, errNamedRecordAbsentAtRestart) {
			return namedStart{}, &workspaceExit{code: exitWorkspaceRetry, reason: "named_record_absent",
				detail: err.Error() + "; nothing was created, seeded or claimed; the unit starts it again and the next start reads again"}
		}
		if namedRefusalIsFinal(err) {
			return namedStart{}, &workspaceExit{code: exitWorkspaceSuperseded, reason: "named_open_refused",
				detail: err.Error() + "; nothing was written and no local store was created"}
		}
		if errors.Is(err, errNamedCopyUnknown) { // a local error: restarted, no advice
			return namedStart{}, &workspaceExit{code: exitWorkspaceRetry, reason: "named_local_copy_unknown", detail: err.Error()}
		}
		return namedStart{}, &workspaceExit{code: exitWorkspaceRetry, reason: "named_store_unavailable",
			detail: fmt.Sprintf("the record of named volume %q cannot be read: %v", f.namedVolume, err)}
	}
	if err := f.hold.Guard(filepath.Join(guardDir, o.ref.ID.String()), f.wishFile != ""); err != nil {
		_ = chunk.close()
		return namedStart{}, wishExit(err)
	}
	f.durableRoot, f.namedOpen = o.root, o.at
	if f.disk != nil {
		if f.durableRoot, err = f.disk.holdVolume(o.ref.ID.String()); err != nil {
			_ = chunk.close()
			return namedStart{}, diskExit(err)
		}
	}
	if err := f.note.take(f.volumeLockDirTestOnly, o.ref.ID.String()); err != nil {
		_ = chunk.close()
		return namedStart{}, &workspaceExit{code: exitWorkspaceRetry, reason: "restart_note_stuck", detail: err.Error() + "; the volume was not opened"}
	}
	f.durableBlocks, f.durableBlockSize = uint(o.blocks), uint(o.blockSize)
	return namedStart{chunk: chunk, open: o}, nil
}

// namedRecordReadTimeout bounds the one read of the record by name.
const namedRecordReadTimeout = 10 * time.Second

// namedRefusalIsFinal: the record says no, and will say no again to the same
// flags; anything else (the store away, a read that failed) may pass later.
func namedRefusalIsFinal(err error) bool {
	for _, final := range []error{layout.ErrNotAtVersion, layout.ErrHeadAbsent, layout.ErrGeometryMismatch, layout.ErrIdentity, layout.ErrMalformed} {
		if errors.Is(err, final) {
			return true
		}
	}
	return false
}

// namedOpener is the part of the durable provider a named volume's opening uses.
type namedOpener interface {
	EnsureStorage(volumeID string) (storage.LogicalStorage, error)
	OpenAt(ctx context.Context, volumeID string, at layout.At) error
	RecoverAt(ctx context.Context, volumeID string, r layout.Restore) error
}

// openNamedDurable opens the named volume's local store and then the volume
// at its exact version (rule 4 first: this copy's restart). It returns nil
// when the process is bound and admits I/O, else the exit: a final refusal
// (78), an opening stopped by a refused or unanswered write (75), or a local
// failure (1).
func openNamedDurable(ctx context.Context, dp namedOpener, f flags) *workspaceExit {
	if _, err := dp.EnsureStorage(f.volumeID); err != nil {
		if refused := diskExit(err); refused != nil {
			return refused
		}
		return &workspaceExit{code: 1, reason: "named_open_failed", detail: fmt.Sprintf("the local store of named volume %q did not open: %v", f.namedVolume, err)}
	}
	if r := f.namedRestore; r != nil {
		return openNamedRestore(ctx, dp, f, *r)
	}
	err := dp.OpenAt(ctx, f.volumeID, f.namedOpen)
	if refused := diskExit(err); refused != nil {
		return refused
	}
	if refused := storeSyncExit(f.namedVolume, err); refused != nil {
		return refused
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, durable.ErrNamedOpeningRefused) || errors.Is(err, layout.ErrNotAtVersion):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "opening_refused",
			detail: fmt.Sprintf("the opening of named volume %q at (%s, %d) is refused for good: %v", f.namedVolume, f.namedOpen.VolumeID, f.namedOpen.Gen, err)}
	case errors.Is(err, durable.ErrOpeningStopped):
		return &workspaceExit{code: exitWorkspaceRetry, reason: "opening_stopped",
			detail: fmt.Sprintf("the opening write of named volume %q was refused or its answer is unknown; the next start opens by its own write: %v", f.namedVolume, err)}
	}
	return &workspaceExit{code: 1, reason: "named_open_failed", detail: fmt.Sprintf("named volume %q did not open: %v", f.namedVolume, err)}
}

// storeSyncExit is the exit of an opening whose claim or restore was not sent
// because the store does not sync the record (78: the rule must be set) or did
// not say so (75: the next start asks again); nil for any other error.
func storeSyncExit(name string, err error) *workspaceExit {
	switch code := chunkstore.CodeOf(err); code {
	case chunkstore.CodeStoreNotSynced:
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: code, detail: fmt.Sprintf("named volume %q did not open: %v", name, err)}
	case chunkstore.CodeStoreSyncUnknown:
		return &workspaceExit{code: exitWorkspaceRetry, reason: code, detail: fmt.Sprintf("named volume %q did not open: %v", name, err)}
	}
	return nil
}

// openNamedRestore is the opening of the operator's restore: the
// provider's RecoverAt with the restore as typed, never the claim. Its exits
// are the opening's; the restore's arguments, the fence statement among
// them, are added to every exit's detail where the exit record is built
// (namedRestoreExitDetail). A stopped restore is continued only ON THE SAME ROOT (its copy id is the
// one the write carried).
func openNamedRestore(ctx context.Context, dp namedOpener, f flags, r layout.Restore) *workspaceExit {
	err := dp.RecoverAt(ctx, f.volumeID, r)
	if refused := diskExit(err); refused != nil {
		return refused
	}
	if refused := storeSyncExit(f.namedVolume, err); refused != nil {
		return refused
	}
	switch {
	case err == nil:
		return nil
	case errors.Is(err, durable.ErrNamedOpeningRefused) || errors.Is(err, layout.ErrNotAtVersion):
		return &workspaceExit{code: exitWorkspaceSuperseded, reason: "opening_refused",
			detail: fmt.Sprintf("the restore of named volume %q is refused for good: %v", f.namedVolume, err)}
	case errors.Is(err, durable.ErrOpeningStopped):
		return &workspaceExit{code: exitWorkspaceRetry, reason: "opening_stopped",
			detail: fmt.Sprintf("the restore write of named volume %q was refused or its answer is unknown; start it again with the same arguments ON THE SAME --durable-root: that start decides from the record: %v", f.namedVolume, err)}
	}
	return &workspaceExit{code: 1, reason: "named_open_failed", detail: fmt.Sprintf("the restore of named volume %q did not open: %v", f.namedVolume, err)}
}

// namedAttachCheck is a named volume's attach check: the local geometry is
// the record's birth (a named volume has no VOLUME object to compare with).
// The birth is the one read at the named open: it never changes, and every
// later read of the record is checked against it, so the check reads nothing.
func namedAttachCheck(o namedOpen) func(context.Context, string, durable.ChunkGeometry) error {
	return func(_ context.Context, name string, g durable.ChunkGeometry) error {
		if name != o.ref.Name || !o.ref.IsNamed() {
			return layout.ErrIdentity
		}
		local := layout.Geometry{SizeBytes: g.NumBlocks * uint64(g.BlockSize), BlockSize: g.BlockSize, ChunkBytes: uint64(g.ChunkBlocks) * uint64(g.BlockSize)}
		if local != o.geometry {
			return fmt.Errorf("%w: local %+v differs from the record's birth %+v", layout.ErrGeometryMismatch, local, o.geometry)
		}
		return nil
	}
}
