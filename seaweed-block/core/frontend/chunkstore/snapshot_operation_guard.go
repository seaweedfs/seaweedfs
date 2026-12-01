package chunkstore

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// SettleSnapshotOperationFromHead preserves the original publication facts.
// It may run for a removal or a re-admission: the binding names the immutable
// operation instance, while the receipt's current owner owns the CAS.
func (s *LayoutStore) SettleSnapshotOperationFromHead(ctx context.Context, h layout.Head, name string, owner ...string) (SnapshotOperation, error) {
	sn, ok := h.Snapshots[name]
	if !ok || sn.Meta.Operation == nil {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	b := sn.Meta.Operation
	op, found, err := s.ReadSnapshotOperation(ctx, b.ID, "create")
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found || op.Instance != b.Instance || op.Name != name {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if len(owner) > 0 && op.Owner != owner[0] {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if op.State == "succeeded" {
		return op, nil
	}
	if op.State == "refused" {
		return SnapshotOperation{}, ErrSnapshotOperationTerminal
	}
	vol, found, err := s.ReadVolumeRecord(ctx)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found {
		return SnapshotOperation{}, layout.ErrMissing
	}
	outcome := SnapshotInfoFromHead(vol.Name, name, h)
	raw, err := json.Marshal(outcome)
	if err != nil {
		return SnapshotOperation{}, err
	}
	return s.AdvanceSnapshotOperation(ctx, op, "succeeded", raw, "")
}

// GuardSnapshotOperations is shared by every kernel transition, including
// direct catalog delete and retention. The HEAD read precedes the receipt
// read and the subsequent HEAD CAS uses that observed generation.
// A nonterminal receipt owner change need not revoke an already-checked CAS:
// its single binding is settled by the successor before any second publish.
// Terminal refusals must remain HEAD facts that also exclude that publication.
func (s *LayoutStore) GuardSnapshotOperations(ctx context.Context, old, next layout.Head) error {
	for name, sn := range old.Snapshots {
		if sn.Meta.Operation == nil {
			continue
		}
		after, exists := next.Snapshots[name]
		if exists && after.Meta.Operation != nil && *after.Meta.Operation == *sn.Meta.Operation {
			continue
		}
		if _, err := s.SettleSnapshotOperationFromHead(ctx, old, name); err != nil {
			return err
		}
	}
	for name, sn := range next.Snapshots {
		b := sn.Meta.Operation
		if b == nil {
			continue
		}
		if prior, exists := old.Snapshots[name]; exists && prior.Meta.Operation != nil && *prior.Meta.Operation == *b {
			continue
		}
		// A binding already in HEAD is reconciled, never published a second time.
		for existing, prior := range old.Snapshots {
			if prior.Meta.Operation != nil && prior.Meta.Operation.Instance == b.Instance {
				if _, err := s.SettleSnapshotOperationFromHead(ctx, old, existing); err != nil {
					return err
				}
				return ErrSnapshotOperationTerminal
			}
		}
		op, found, err := s.ReadSnapshotOperation(ctx, b.ID, "create")
		if err != nil {
			return err
		}
		if !found || op.Owner != b.Owner || op.Instance != b.Instance || op.Name != name {
			return ErrSnapshotOperationOwner
		}
		if op.State == "succeeded" || op.State == "refused" {
			return ErrSnapshotOperationTerminal
		}
		if op.State != "running" {
			return errors.New("chunkstore: snapshot publisher is not running")
		}
		if b.Generation != old.Gen+1 || b.Epoch != old.Epoch {
			return layout.ErrCorrupt
		}
	}
	return nil
}
