package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// chunkRunCatalogSnapshotDelete is the CLI-owned execution/observation seam.
// Admission supplies the retained identity. A nil work override uses the
// catalog's shared atomic unlink/intent adapter. No background server or
// process-local progress is added.
func chunkRunCatalogSnapshotDelete(ctx context.Context, cat *chunkstore.BCatalog, volume chunkstore.VolumeRef, op chunkstore.SnapshotOperation, work chunkstore.SnapshotDeleteWork, noWait bool, stdout, stderr io.Writer) int {
	fmt.Fprintf(stderr, "snapshot-delete request id %s instance %s sequence %d; repeat with the same --request-id to resume\n", op.ID, op.Instance, op.Sequence)
	if noWait {
		return chunkResult("snapshot-delete", struct {
			ID       string `json:"operation_id"`
			Volume   string `json:"volume_id"`
			Instance string `json:"instance"`
			Sequence uint64 `json:"sequence"`
			State    string `json:"state"`
		}{op.ID, op.VolumeID.String(), op.Instance, op.Sequence, op.State}, nil, stdout, stderr)
	}
	answer, err := cat.RunSnapshotDeleteOperation(ctx, volume, op, work)
	if err != nil {
		return chunkFail("snapshot-delete", stdout, stderr, chunkExitFailed, "no_progress", err.Error()+"; resume with --request-id "+op.ID, true)
	}
	if answer.State == "refused" {
		return chunkFail("snapshot-delete", stdout, stderr, chunkExitFailed, answer.ErrorCode, answer.ErrorMessage, false)
	}
	if answer.State != "succeeded" || len(answer.Result) == 0 || !json.Valid(answer.Result) {
		return chunkFail("snapshot-delete", stdout, stderr, chunkExitFailed, codeInternalCLI, "operation has no terminal result", false)
	}
	if err := writeAll(stdout, answer.Result); err != nil {
		return chunkExitFailed
	}
	return 0
}
