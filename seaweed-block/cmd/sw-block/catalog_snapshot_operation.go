package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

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
	fmt.Fprintf(stderr, "snapshot-delete %s request id %s instance %s sequence %d; keep the same --request-id if resuming\n", snapshotIncarnation(op), op.ID, op.Instance, op.Sequence)
	if op.State == "refused" {
		return nil, catalogSnapshotDeleteRefusal(op)
	}
	if noWait {
		return map[string]any{"operation_id": op.ID, "volume_id": op.VolumeID.String(), "incarnation": snapshotIncarnation(op), "instance": op.Instance, "sequence": op.Sequence, "state": op.State}, nil
	}
	answer, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, work)
	_, bounded := ctx.Deadline()
	for bounded && errors.Is(err, layout.ErrBusy) {
		// Resume the captured incarnation, never re-admit the snapshot name.
		// The enclosing command's window bounds both pauses and attempts.
		select {
		case <-ctx.Done():
			return nil, err
		case <-time.After(100 * time.Millisecond):
		}
		if ctx.Err() != nil {
			return nil, err
		}
		st, readErr := cat.Store(volume)
		if readErr != nil {
			return nil, readErr
		}
		op, readErr = st.ReadSnapshotOperationHandle(ctx, op.ID, op.Verb, op.Instance, op.Sequence)
		if readErr != nil {
			return nil, readErr
		}
		answer, err = cat.RunSnapshotDeleteOperation(ctx, volume, op, work)
	}
	if errors.Is(err, layout.ErrBusy) {
		return nil, err // A caller without a window must not start endless retries.
	}
	if stuck := (*chunkstore.CatalogError)(nil); errors.As(err, &stuck) && stuck.Code == chunkstore.CodeDeleteIntentStuck {
		return nil, stuck
	}
	if errors.Is(err, layout.ErrHasDependents) {
		return nil, &chunkstore.CatalogError{Code: "snapshot_has_dependents", Message: "remove dependent volumes or release their dependency before resuming the same --request-id", Err: err}
	}
	if knownChunkFailure(err) || errors.Is(err, context.DeadlineExceeded) {
		return nil, err
	}
	if err != nil {
		return nil, &chunkstore.CatalogError{Code: "no_progress", Message: err.Error() + "; resume with --request-id " + op.ID, Retryable: true, Err: err}
	}
	if answer.State == "refused" {
		return nil, catalogSnapshotDeleteRefusal(answer)
	}
	if answer.State != "succeeded" || len(answer.Result) == 0 || !json.Valid(answer.Result) {
		return nil, &chunkstore.CatalogError{Code: codeInternalCLI, Message: "operation has no terminal result"}
	}
	return answer.Result, nil
}

// snapshotIncarnation names the incarnation a delete operation captured,
// name@gen (the name alone while none is captured).
func snapshotIncarnation(op chunkstore.SnapshotOperation) string {
	if op.TargetGeneration == nil || *op.TargetGeneration == 0 {
		return op.Name
	}
	return fmt.Sprintf("%s@%d", op.Name, *op.TargetGeneration)
}

// chunkAdmitCatalogSnapshotDelete admits a delete operation for name; a
// nonzero pin admits it only for that incarnation (name@pin).
func chunkAdmitCatalogSnapshotDelete(ctx context.Context, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, id, name string, pin uint64, noWait bool, stderr io.Writer) (any, error) {
	st, err := cat.Store(volume)
	if err != nil {
		return nil, err
	}
	op, err := st.AdmitSnapshotDeleteOperation(ctx, id, name, chunkstore.SnapshotDeleteTarget(st, name, pin))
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

// The retained absence fact keeps its v1.1 receipt encoding. Only its CLI
// presentation uses the public snapshot error vocabulary, including replay.
func catalogSnapshotDeleteRefusal(op chunkstore.SnapshotOperation) error {
	code := op.ErrorCode
	if op.Verb == "delete" && op.State == "refused" && op.TargetGeneration != nil && *op.TargetGeneration == 0 && op.ErrorCode == "not_found" && op.ErrorStatus == 404 {
		code = chunkstore.CodeSnapshotNotFound
	}
	return &chunkstore.CatalogError{Code: code, Message: op.ErrorMessage}
}
