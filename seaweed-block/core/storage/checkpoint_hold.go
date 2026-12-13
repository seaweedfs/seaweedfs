package storage

import (
	"context"
	"errors"
)

// CheckpointHolder is a store whose checkpoint can be held below LSNs, so
// the WAL keeps the entries from them up. Holds are a set: the checkpoint
// stays below the smallest outstanding one (HoldCheckpointBelow), and a
// release through an LSN removes the holds at or below it
// (ReleaseCheckpointHold, after an acknowledgement through it), so a late
// release of an older hold never clears a newer one; a hold that was only
// provisional is withdrawn alone (CancelCheckpointHold). A store without a
// checkpoint does not implement it.
type CheckpointHolder interface {
	HoldCheckpointBelow(lsn uint64) (checkpoint uint64)
	ReleaseCheckpointHold(lsn uint64) bool
	CancelCheckpointHold(lsn uint64) bool
}

// BlockRewriter is a store that can append a block's current bytes as a new
// entry atomically against every write (RewriteBlock), returning the entry's
// LSN and the bytes it holds. A non-zero expect is the LSN the entry must
// take: refused, with nothing appended, when the next LSN is another.
type BlockRewriter interface {
	RewriteBlock(ctx context.Context, lba uint32, expect uint64) (uint64, []byte, error)
}

// ErrRewriteLSN refuses a RewriteBlock whose expected LSN is not the next.
var ErrRewriteLSN = errors.New("storage: the next lsn is not the expected one")

var (
	_ CheckpointHolder = (*WALStore)(nil)
	_ BlockRewriter    = (*WALStore)(nil)
	_ BlockRewriter    = (*BlockStore)(nil)
)
