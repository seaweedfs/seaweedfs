package volume

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// snapshotNow runs one snapshot attempt to its end, the work a snapshot
// operation's worker does. The tests drive snapshot semantics with it; the
// HTTP route answers only with an operation handle.
func snapshotNow(ctl ChunkControl, ctx context.Context, volume string, req ChunkSnapshotRequest) (chunkstore.SnapshotInfo, error) {
	c, ok := ctl.(*chunkControl)
	if !ok {
		return chunkstore.SnapshotInfo{}, fmt.Errorf("snapshotNow: %T runs no snapshot attempts", ctl)
	}
	return c.snapshotOperationAttempt(ctx, volume, req, nil)
}
