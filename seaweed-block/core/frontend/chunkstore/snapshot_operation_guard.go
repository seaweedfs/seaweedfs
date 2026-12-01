package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"path"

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
	if h.VolumeID != s.id {
		return SnapshotOperation{}, layout.ErrIdentity
	}
	slot, err := s.issuedOperationSlot(ctx, b.ID, "create", b.Instance, b.Sequence)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if operationIntent(name, b.Fingerprint) != slot.intent {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	op, found, err := s.readOperationReceipt(ctx, slot)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if found && (op.Instance != b.Instance || op.Name != name || op.Fingerprint != b.Fingerprint) {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if found && len(owner) > 0 && op.Owner != owner[0] {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if op.State == "succeeded" {
		return op, s.flagTerminalOperation(ctx, op)
	}
	if op.State == "refused" {
		return SnapshotOperation{}, ErrSnapshotOperationTerminal
	}
	vol, volumeFound, err := s.ReadVolumeRecord(ctx)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !volumeFound {
		return SnapshotOperation{}, layout.ErrMissing
	}
	outcome := SnapshotInfoFromHead(vol.Name, name, h)
	raw, err := json.Marshal(outcome)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if !found {
		// The HEAD binding is the publication proof. Never recreate pending
		// work or trust an orphan file; restore only this issued instance's
		// original success, then publish its terminal flag.
		if len(owner) > 0 && owner[0] != b.Owner {
			return SnapshotOperation{}, ErrSnapshotOperationOwner
		}
		op = s.newOperationReceipt(slot, b.ID, "create", name, b.Fingerprint)
		op.Owner, op.State, op.Result = b.Owner, "succeeded", raw
		entry, err := s.operationEntry(op)
		if err != nil {
			return SnapshotOperation{}, err
		}
		err = s.f.CreateEntry(ctx, path.Join(s.root, "operations"), entry, true)
		if errors.Is(err, ErrExists) {
			return s.SettleSnapshotOperationFromHead(ctx, h, name, owner...)
		}
		if err != nil {
			return SnapshotOperation{}, remoteErr(err, "snapshot operation settlement")
		}
		return op, s.flagTerminalOperation(ctx, op)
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
		if _, err := s.SettleSnapshotOperationFromHead(ctx, old, name); err != nil && !errors.Is(err, ErrSnapshotOperationRetired) {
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
		if !found || op.Owner != b.Owner || op.Instance != b.Instance || op.Sequence != b.Sequence || op.Fingerprint != b.Fingerprint || op.Name != name {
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
