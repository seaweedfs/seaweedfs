package chunkstore

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// deleteSnapshotOperations collects this permanently dead incarnation after
// ordered volume deletion. A late remote write can leave more garbage here;
// another pass collects it. Safety comes from the identity and read fence, not
// from a claim that no byte can arrive after this pass returns. Receipts go
// first, so interrupted GC retains INDEX until those receipts are removed.
func (s *LayoutStore) deleteSnapshotOperations(ctx context.Context) error {
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return err
	}
	if !found || h.State != layout.StateDeleted {
		return layout.ErrPrecondition
	}
	dir := s.operationDirectory()
	cursor := ""
	for {
		entries, err := s.f.ListEntries(ctx, dir, "op-", cursor, 128)
		if err != nil {
			return remoteErr(err, "snapshot operation deletion listing")
		}
		for _, e := range entries {
			if e == nil || e.IsDirectory || e.Name <= cursor {
				return layout.ErrCorrupt
			}
			sequence, err := strconv.ParseUint(strings.TrimPrefix(e.Name, "op-"), 16, 64)
			if err != nil || sequence == 0 || operationReceiptName(sequence) != e.Name {
				return layout.ErrCorrupt
			}
			cursor = e.Name
			if err := s.deleteOperationReceipt(ctx, sequence); err != nil {
				return err
			}
		}
		if len(entries) < 128 {
			break
		}
	}
	err = s.f.DeleteEntry(ctx, dir, operationIndexName, map[string][]byte{layoutVolume: []byte(s.id.String()), layoutKind: []byte("snapshot-operation-index")})
	if errors.Is(err, ErrNotFound) {
		return nil
	}
	if errors.Is(err, ErrPrecondition) {
		if _, lookupErr := s.f.LookupEntry(ctx, dir, operationIndexName); errors.Is(lookupErr, ErrNotFound) {
			return nil
		}
	}
	if err != nil {
		return remoteErr(err, "snapshot operation index deletion")
	}
	return nil
}
