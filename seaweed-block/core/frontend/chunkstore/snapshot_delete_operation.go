package chunkstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

func snapshotDeleteFingerprint(name string, generation uint64) string {
	raw, _ := json.Marshal(struct {
		Kind       string `json:"kind"`
		Name       string `json:"name"`
		Generation uint64 `json:"generation"`
	}{"snapshot-delete-target-v1", name, generation})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

// AdmitSnapshotDeleteOperation fixes the target at admission. The resolver
// returns the entry's persisted publishing generation, after any legacy stamp;
// zero denotes an initially absent name. Execution must not resolve it again.
func (s *LayoutStore) AdmitSnapshotDeleteOperation(ctx context.Context, id, name string, resolve func(context.Context) (uint64, error)) (SnapshotOperation, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotOperation{}, err
	}
	// Before the intent is written: the delete does not read a named volume.
	if err := refuseNamed(ctx, s); err != nil {
		return SnapshotOperation{}, err
	}
	if err := layout.CheckSnapshot(name, layout.SnapshotMeta{}); err != nil {
		return SnapshotOperation{}, err
	}
	op, found, err := s.ReadSnapshotOperation(ctx, id, "delete")
	if err != nil && !errors.Is(err, ErrSnapshotOperationIncomplete) {
		return SnapshotOperation{}, err
	}
	if found {
		if op.Name != name {
			return SnapshotOperation{}, ErrSnapshotOperationIntent
		}
		if op.State != "succeeded" && op.State != "refused" {
			if err := s.checkSnapshotOperationAdmission(ctx); err != nil {
				return SnapshotOperation{}, err
			}
		}
		return s.refuseInitiallyAbsentDelete(ctx, op)
	}
	if resolve == nil {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	generation, err := resolve(ctx)
	if err != nil {
		return SnapshotOperation{}, err
	}
	op, _, err = s.createSnapshotOperation(ctx, id, "delete", name, snapshotDeleteFingerprint(name, generation), generation)
	if err != nil {
		return SnapshotOperation{}, err
	}
	return s.refuseInitiallyAbsentDelete(ctx, op)
}

// Zero records the admission's absence fact, never an executable incarnation.
// A crash before this terminal write resumes that same refusal, not resolution.
func (s *LayoutStore) refuseInitiallyAbsentDelete(ctx context.Context, op SnapshotOperation) (SnapshotOperation, error) {
	if op.TargetGeneration == nil {
		return SnapshotOperation{}, layout.ErrCorrupt
	}
	if *op.TargetGeneration != 0 || op.State == "refused" {
		return op, nil
	}
	next, err := s.AdvanceSnapshotOperation(ctx, op, "refused", nil, "not_found", SnapshotOperationFailure{Status: http.StatusNotFound, Message: "snapshot was absent at delete admission"})
	if errors.Is(err, ErrSnapshotOperationOwner) || errors.Is(err, ErrSnapshotOperationTerminal) {
		current, readErr := s.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
		if readErr != nil {
			return SnapshotOperation{}, readErr
		}
		if current.State == "refused" {
			return current, nil
		}
	}
	return next, err
}
