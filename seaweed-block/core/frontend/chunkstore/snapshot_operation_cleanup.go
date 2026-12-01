package chunkstore

import (
	"context"
	"errors"
	"path"
	"strconv"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// deleteSnapshotOperations ends the namespace only after the volume's ordered
// deletion. Receipts go first; retaining INDEX across an interruption prevents
// an incomplete cleanup from resetting the issued sequence authority.
func (s *LayoutStore) deleteSnapshotOperations(ctx context.Context) error {
	h, found, err := s.ReadHead(ctx)
	if err != nil {
		return err
	}
	if !found || h.State != layout.StateDeleted {
		return layout.ErrPrecondition
	}
	dir := path.Join(s.root, "operations")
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
