package chunkstore

import (
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ErrNotHolder: this process holds no binding to the volume's record now.
var ErrNotHolder = errors.New("chunkstore: this process is not bound to the volume's record")

// HolderStore is the store of a volume THIS PROCESS HOLDS, for a command that
// arrives from outside the data path (the holder's control entry; Block 1.2
// rule 1: only the holder writes a held record, on its binding).
//
// The binding is looked up ONCE, here: none is ErrNotHolder (before the
// opening; after the binding is forgotten). Every read and write of the
// record through the returned store then goes through THAT binding and never
// through a later lookup, so a command still in flight when the binding is
// released is refused by the stopped binding: it is never sent unbound.
func (c *BCatalog) HolderStore(v VolumeRef) (*LayoutStore, error) {
	b, ok := c.bindings.Load(v.Dir())
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotHolder, v.Name)
	}
	s, err := c.Store(v)
	if err != nil {
		return nil, err
	}
	bound := b.(*layout.Binding)
	s.bind = func() *layout.Binding { return bound }
	return s, nil
}

// HeldRecord is the holder's ONE read of its record for work outside the
// data path (its maintenance pass), and the ONE decision that goes with it:
// does this process still hold the record? It needs this process's binding
// (none: ErrNotHolder). It reads the record raw, once, and refuses
//
//   - a record OLDER than the binding's (ErrCleanStaleRecord), and
//   - a record NEWER than the binding's whose holder, claim or epoch is not
//     the binding's: another holder claimed it (layout.ErrNotHolder).
//
// Both are not-holder answers: the caller stops BEFORE retention, before any
// listing and before any delete, and the answer latches the same fence a
// refused cut would (LayoutErr). The record returned is the one to work on:
// the pass hands it to its steps and reads nothing again.
func (c *BCatalog) HeldRecord(ctx context.Context, v VolumeRef) (layout.Head, error) {
	s, err := c.Store(v)
	if err != nil {
		return layout.Head{}, err
	}
	b := s.binding()
	if b == nil {
		return layout.Head{}, fmt.Errorf("%w: %s", ErrNotHolder, v.Name)
	}
	prior, err := b.Head() // sampled BEFORE the read; a lost binding answers with its loss
	if err != nil {
		return layout.Head{}, err
	}
	r, _, found, err := s.ReadHeadObserved(ctx)
	if err != nil {
		return layout.Head{}, err
	}
	if !found {
		return layout.Head{}, layout.ErrHeadAbsent
	}
	return r, heldBy(prior, r)
}

// heldBy is the decision: r, read from the store, against prior, the record
// this process's last accepted write produced.
func heldBy(prior, r layout.Head) error {
	if r.Gen < prior.Gen {
		return fmt.Errorf("%w: read generation %d, the holder's %d", ErrCleanStaleRecord, r.Gen, prior.Gen)
	}
	// Not older: the same record, or a later one. A holder, claim or epoch
	// that is not the binding's says another holder claimed it (the
	// identity decides; no second generation comparison).
	if r.Holder != prior.Holder || r.ClaimID != prior.ClaimID || r.Epoch != prior.Epoch {
		return fmt.Errorf("%w: the record at generation %d names holder %q (epoch %d); this process is bound at generation %d as %q (epoch %d): another holder claimed the volume",
			layout.ErrNotHolder, r.Gen, r.Holder, r.Epoch, prior.Gen, prior.Holder, prior.Epoch)
	}
	return nil
}
