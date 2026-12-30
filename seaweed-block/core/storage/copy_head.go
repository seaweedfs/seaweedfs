package storage

import (
	"errors"
	"fmt"
	"io"
)

// CopyHead is what the head of a local store says of the copy itself.
type CopyHead struct {
	ID    string // the claim id by which the volume's record names this copy
	Used  bool   // a claim or a restore of it has landed: it never makes another one
	Epoch uint64 // of its local work; 0 if it is not used
}

// ReadCopyHead reads the two slots of a local store's head and nothing else: no log
// and no map, so a copy whose head is whole can be told also when it cannot be
// opened. Nothing is recovered and nothing written.
func ReadCopyHead(r io.ReaderAt) (CopyHead, error) {
	a, b := make([]byte, slotSizeV3), make([]byte, slotSizeV3)
	if _, err := r.ReadAt(a, slotAOffsetV3); err != nil {
		return CopyHead{}, fmt.Errorf("storage: read a copy's head: %w", err)
	}
	if _, err := r.ReadAt(b, slotBOffsetV3); err != nil {
		return CopyHead{}, fmt.Errorf("storage: read a copy's head: %w", err)
	}
	d, _, err := selectSlotV3(a, b, ossSlotImplAcceptor)
	if err != nil {
		return CopyHead{}, err
	}
	if !d.LayoutSet {
		return CopyHead{}, errors.New("storage: the copy has no id")
	}
	return CopyHead{ID: d.LayoutClaimID, Used: d.ChunkStateFormat == 1, Epoch: d.LocalWorkEpoch}, nil
}
