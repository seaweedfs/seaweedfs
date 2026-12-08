package layout

import (
	"context"
	"errors"
	"fmt"
)

var ErrRepairOutcomeUnknown = errors.New("layout: delete intent repair outcome unknown")
var ErrRepairPagePresent = errors.New("layout: delete intent page is readable; let cleaning consume it")

// RepairIntentExpectation pins the entire HEAD list cursor, including the
// snapshot incarnation. It is safe to replay only this exact expectation.
type RepairIntentExpectation struct {
	Volume VolumeID   `json:"volume_id"`
	Gen    uint64     `json:"head_generation"`
	Cursor ListCursor `json:"cursor"`
}

// InspectDeleteIntent returns an expectation only on positive missing-page
// evidence while HEAD still names the same cursor.
func InspectDeleteIntent(ctx context.Context, st ListChainStore, blobNotFound func(error) bool) (RepairIntentExpectation, error) {
	h, found, err := st.ReadHead(ctx)
	if err != nil {
		return RepairIntentExpectation{}, err
	}
	if !found {
		return RepairIntentExpectation{}, ErrHeadAbsent
	}
	c := h.List
	if c == nil || c.Kind != ListSnapshotDeleteIntent {
		return RepairIntentExpectation{}, nil
	}
	if _, err := readListPage(ctx, st, h.VolumeID, *c); err == nil {
		return RepairIntentExpectation{}, ErrRepairPagePresent
	} else if !errors.Is(err, ErrListPageMissing) && !blobNotFound(err) {
		return RepairIntentExpectation{}, err
	}
	now, found, err := st.ReadHead(ctx)
	if err != nil {
		return RepairIntentExpectation{}, err
	}
	if !found || now.VolumeID != h.VolumeID || now.Gen != h.Gen || !sameList(now.List, c) {
		return RepairIntentExpectation{}, ErrPrecondition
	}
	return RepairIntentExpectation{Volume: h.VolumeID, Gen: h.Gen, Cursor: *c.clone()}, nil
}

// RunRepairDeleteIntent clears only the proven missing cursor via one HEAD
// CAS. It neither consumes a page nor authorizes any physical collection.
func RunRepairDeleteIntent(ctx context.Context, st ListChainStore, want RepairIntentExpectation, blobNotFound func(error) bool) (Head, error) {
	seen, err := InspectDeleteIntent(ctx, st, blobNotFound)
	if err != nil {
		return Head{}, err
	}
	if seen.Gen == 0 || seen.Volume != want.Volume || seen.Gen != want.Gen || !sameList(&seen.Cursor, &want.Cursor) {
		return Head{}, ErrPrecondition
	}
	return runTransition(ctx, st, CauseRepairDeleteIntent, func(h Head) (Head, bool, error) {
		if h.VolumeID != want.Volume || h.Gen != want.Gen {
			return Head{}, false, ErrPrecondition
		}
		if err := pendingDeleteIntent(h, &want.Cursor); err != nil {
			return Head{}, false, err
		}
		if h.Version == HeadVersion1 && h.hasUnstampedSnapshot() {
			return Head{}, false, ErrSnapshotGenerationMissing
		}
		next := h.clone()
		next.List = nil
		return next, true, nil
	})
}

func repairDeleteIntentWriteError(err error) error {
	if errors.Is(err, ErrPrecondition) {
		return err
	}
	// The write was attempted. A later HEAD cannot attribute a clear to
	// this invocation, so retain uncertainty if its reply was lost.
	return fmt.Errorf("%w: %w", ErrRepairOutcomeUnknown, err)
}
