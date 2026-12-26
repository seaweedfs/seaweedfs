package chunkstore

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// SnapshotDeleteWork runs the persisted delete work for this issued request.
// It must check the current receipt owner at its publication boundary, retain
// the admitted target, and settle after the logical HEAD commit that removes
// the row and durably records V8's deleting identity and intent together.
// Physical reclamation resumes independently from that intent; it must not
// depend on retaining the terminal receipt or delay this receipt's success.
// A nil work error is NOT proof of completion and never creates a success here.
type SnapshotDeleteWork func(context.Context, *LayoutStore, SnapshotOperation) error

// RunSnapshotDeleteOperation executes one admitted incarnation in the caller's
// process. The CLI is an executor, not a daemon: every resumable fact is in the
// filer. This method neither admits a new request nor resolves a snapshot name.
func (c *BCatalog) RunSnapshotDeleteOperation(ctx context.Context, v VolumeRef, expected SnapshotOperation, work SnapshotDeleteWork) (SnapshotOperation, error) {
	if expected.VolumeID != v.ID || expected.Verb != "delete" {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	st, err := c.Store(v)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if err := refuseNamed(ctx, st); err != nil {
		return SnapshotOperation{}, err
	}
	st = c.publishingStore(v, st)
	op, err := st.ReadSnapshotOperationHandle(ctx, expected.ID, expected.Verb, expected.Instance, expected.Sequence)
	if err != nil {
		return SnapshotOperation{}, err
	}
	if op.Name != expected.Name || op.Fingerprint != expected.Fingerprint {
		return SnapshotOperation{}, ErrSnapshotOperationIntent
	}
	if op.State == "succeeded" || op.State == "refused" {
		return op, nil
	}
	if work == nil {
		work = func(ctx context.Context, st *LayoutStore, running SnapshotOperation) error {
			return c.snapshotDeleteLogicalStep(ctx, v, st, running)
		}
	}
	if op.Revision != expected.Revision || op.Owner != expected.Owner {
		return SnapshotOperation{}, ErrSnapshotOperationOwner
	}
	if op.TargetGeneration == nil || *op.TargetGeneration == 0 {
		return SnapshotOperation{}, layout.ErrCorrupt
	}
	running, err := st.AdvanceSnapshotOperation(ctx, op, "running", nil, "")
	if err != nil {
		return SnapshotOperation{}, err
	}
	workErr := work(ctx, st, running)
	// An executor interrupted during I/O may not know what landed. Keep it
	// resumable, never convert a provider error into an immutable refusal.
	settleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	var advanceErr error
	if workErr != nil {
		_, advanceErr = st.AdvanceSnapshotOperation(settleCtx, running, "stalled", nil, "")
	}
	// Another executor may have settled while this one was in I/O. Its answer
	// is authoritative only for this captured incarnation, never an ID alias.
	current, readErr := st.ReadSnapshotOperationHandle(settleCtx, running.ID, running.Verb, running.Instance, running.Sequence)
	if readErr == nil && (current.State == "succeeded" || current.State == "refused") {
		return current, nil
	}
	if workErr == nil && advanceErr == nil && readErr == nil {
		return current, &CatalogError{Code: "no_progress", Message: "snapshot delete work has not settled; resume the issued operation", Retryable: true}
	}
	return current, errors.Join(workErr, advanceErr, readErr)
}
