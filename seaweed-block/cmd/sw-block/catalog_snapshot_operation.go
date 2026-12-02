package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// chunkRunCatalogSnapshotDelete is the CLI-owned execution/observation seam.
// Admission supplies the retained identity. A nil work override uses the
// catalog's shared atomic unlink/intent adapter. No background server or
// process-local progress is added.
func chunkRunCatalogSnapshotDelete(ctx context.Context, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, op chunkstore.SnapshotOperation, work chunkstore.SnapshotDeleteWork, noWait bool, stdout, stderr io.Writer) int {
	answer, err := chunkCatalogSnapshotDeleteAnswer(ctx, cat, volume, op, work, noWait, stderr)
	if err != nil {
		return chunkResult("snapshot-delete", nil, err, stdout, stderr)
	}
	if raw, ok := answer.(json.RawMessage); ok {
		if err := writeAll(stdout, raw); err != nil {
			return chunkExitFailed
		}
		return 0
	}
	return chunkResult("snapshot-delete", answer, nil, stdout, stderr)
}

func chunkCatalogSnapshotDeleteAnswer(ctx context.Context, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, op chunkstore.SnapshotOperation, work chunkstore.SnapshotDeleteWork, noWait bool, stderr io.Writer) (any, error) {
	fmt.Fprintf(stderr, "snapshot-delete request id %s instance %s sequence %d; repeat with the same --request-id to resume\n", op.ID, op.Instance, op.Sequence)
	if op.State == "refused" {
		return nil, &chunkstore.CatalogError{Code: op.ErrorCode, Message: op.ErrorMessage}
	}
	if noWait {
		return map[string]any{"operation_id": op.ID, "volume_id": op.VolumeID.String(), "instance": op.Instance, "sequence": op.Sequence, "state": op.State}, nil
	}
	answer, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, work)
	if err != nil {
		return nil, &chunkstore.CatalogError{Code: "no_progress", Message: err.Error() + "; resume with --request-id " + op.ID, Retryable: true, Err: err}
	}
	if answer.State == "refused" {
		return nil, &chunkstore.CatalogError{Code: answer.ErrorCode, Message: answer.ErrorMessage}
	}
	if answer.State != "succeeded" || len(answer.Result) == 0 || !json.Valid(answer.Result) {
		return nil, &chunkstore.CatalogError{Code: codeInternalCLI, Message: "operation has no terminal result"}
	}
	return answer.Result, nil
}

func chunkAdmitCatalogSnapshotDelete(ctx context.Context, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, id, name string, noWait bool, stderr io.Writer) (any, error) {
	st, err := cat.Store(volume)
	if err != nil {
		return nil, err
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, id, name, func(ctx context.Context) (uint64, error) {
		h, found, err := st.ReadHead(ctx)
		if err != nil {
			return 0, err
		}
		if !found {
			return 0, layout.ErrHeadAbsent
		}
		if h.Version != layout.HeadVersion1 {
			return 0, &chunkstore.CatalogError{Code: "snapshot_generation_unavailable", Message: "make the first v1.1 HEAD write with a v1.1 holder to stamp snapshot generations before operation-based deletion", Retryable: true}
		}
		target, found := h.Snapshots[name]
		if !found {
			return 0, nil
		}
		if target.Gen == 0 {
			return 0, &chunkstore.CatalogError{Code: "snapshot_generation_unavailable", Message: "snapshot has no publishing generation; make the first v1.1 HEAD write with a v1.1 holder first", Retryable: true}
		}
		return target.Gen, nil
	})
	if err != nil {
		if errors.Is(err, chunkstore.ErrSnapshotOperationIntent) {
			return nil, &chunkstore.CatalogError{Code: "operation_intent_conflict", Message: err.Error(), Err: err}
		}
		if errors.Is(err, chunkstore.ErrSnapshotOperationRetired) {
			return nil, &chunkstore.CatalogError{Code: "operation_retired", Message: err.Error(), Err: err}
		}
		return nil, err
	}
	return chunkCatalogSnapshotDeleteAnswer(ctx, cat, volume, op, nil, noWait, stderr)
}
