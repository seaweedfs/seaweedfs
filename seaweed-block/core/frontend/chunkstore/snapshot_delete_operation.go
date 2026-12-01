package chunkstore

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"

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
		return op, nil
	}
	if resolve == nil {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	generation, err := resolve(ctx)
	if err != nil {
		return SnapshotOperation{}, err
	}
	op, _, err = s.createSnapshotOperation(ctx, id, "delete", name, snapshotDeleteFingerprint(name, generation), generation)
	return op, err
}
