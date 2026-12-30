package durable

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// RecoverAt opens a named volume on this host by an operator's restore of a
// Live record whose holder is gone: the third form of the opening.
//
// The fence statement is checked first, before any read. The volume's
// storage must be open (EnsureStorage), on a fresh root. It
// seeds the empty copy at the position of the record the restore names,
// opens by layout.RecoverAt (the copy id decides first; then the one
// conditional restore write), binds on an accepted reply and only then admits
// I/O. A refused or unanswered opening stops (ErrOpeningStopped): the next
// start with the same arguments ON THE SAME ROOT decides from the record.
func (p *DurableProvider) RecoverAt(ctx context.Context, volumeID string, r layout.Restore) error {
	// The fence statement and the arguments, before any read of the record
	// and before anything is seeded.
	if err := r.Check(); err != nil {
		return fmt.Errorf("%w: %w", ErrNamedOpeningRefused, err)
	}
	p.mu.Lock()
	h := p.volumes[volumeID]
	if h != nil {
		rCopy := r
		h.restore, h.openAt = &rCopy, &rCopy.At
	}
	p.mu.Unlock()
	if h == nil {
		return errors.New("durable: RecoverAt: the volume's storage is not open")
	}
	if _, err := p.RecoverVolume(ctx, volumeID); err != nil {
		return err
	}
	if err := h.backend.AdmitsIO(); err != nil {
		return fmt.Errorf("durable: RecoverAt: the volume did not open: %w", err)
	}
	return nil
}

// startLayoutRestore is RecoverAt's opening: a fresh, unmarked copy that is
// not the copy the record names is seeded at the position P of the Live
// record the restore names, read at that g, BEFORE the write (a failed seed
// sends nothing; a copy that already holds P is never reseeded, so a rerun on
// the same root sends the same write); then layout.RecoverAt. An opening sent
// and refused or unanswered stops the process (ErrOpeningStopped).
func startLayoutRestore(ctx context.Context, ws *storage.WALStore, st layout.StartStore, h *volHandle, holder string, endpoint layout.Endpoint, r layout.Restore) (layout.Head, error) {
	id, fresh, ok := ws.LayoutIdentity()
	if !ok {
		return layout.Head{}, errors.New("durable: legacy root has no layout identity; recreate it")
	}
	position, _, _ := ws.Boundaries()
	if err := r.Check(); err != nil { // again where the read and the seed are
		return layout.Head{}, fmt.Errorf("%w: %w", ErrNamedOpeningRefused, err)
	}
	rec, found, err := st.ReadHead(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if marked, _ := ws.ChunkStateMarker(); fresh && !marked && found && rec.ClaimID != id && layout.RestoreMatches(rec, r) && position < rec.Position {
		if err := h.backend.seedAndRebase(func() error { return seedTargetCopy(ws, rec.Position) }); err != nil {
			return layout.Head{}, fmt.Errorf("durable: seed the target's copy at %d before its restore: %w", rec.Position, err)
		}
		position, _, _ = ws.Boundaries()
	}
	geo := layout.Geometry{SizeBytes: uint64(ws.NumBlocks()) * uint64(ws.BlockSize()), BlockSize: uint32(ws.BlockSize()), ChunkBytes: uint64(ws.ChunkBlocks()) * uint64(ws.BlockSize())}
	claimed, _ := ws.ChunkStateMarker() // marked at a landed opening's attach
	if err := h.making.end(); err != nil {
		return layout.Head{}, err
	}
	hd, err := layout.RecoverAt(ctx, st, holder, endpoint, layout.LocalRoot{Geometry: geo, ClaimID: id, Fresh: fresh, Claimed: claimed, Position: position}, r)
	if err != nil && (errors.Is(err, layout.ErrWriteUnknown) || errors.Is(err, layout.ErrPrecondition)) {
		return layout.Head{}, fmt.Errorf("%w: %w", ErrOpeningStopped, err)
	}
	if err != nil && finalLayoutStartRefusal(err) {
		return layout.Head{}, namedRefusal(ctx, st, holder, id, &r.At, err)
	}
	return hd, err
}
