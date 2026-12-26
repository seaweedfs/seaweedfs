package chunkstore

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// CleanSnapshotDeletePage resumes one persisted snapshot-delete page. pending
// reports whether HEAD still names work, only when err is nil. The driver does
// not claim a holder, infer a target from a receipt, or enumerate the namespace.
func (c *BCatalog) CleanSnapshotDeletePage(ctx context.Context, v VolumeRef) (pending bool, err error) {
	done, err := c.acquirePublishers(ctx, v)
	if err != nil {
		return false, err
	}
	defer done()
	s, r, err := c.open(v)
	if err != nil {
		return false, err
	}
	if err := refuseNamed(ctx, s); err != nil { // the intent lists are an unnamed volume's
		return false, err
	}
	h, err := layout.RunConsumeSnapshotDeleteIntent(ctx, s, r)
	if err != nil {
		return false, err
	}
	return h.List != nil, nil
}
