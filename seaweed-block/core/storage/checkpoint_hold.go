package storage

// CheckpointHolder is a store whose checkpoint can be held below an LSN, so
// the WAL keeps the entries from that LSN up (HoldCheckpointBelow), and
// released only by the holder of that value (ReleaseCheckpointHold), so a
// late release of an older hold never clears a newer one. A store without a
// checkpoint does not implement it.
type CheckpointHolder interface {
	HoldCheckpointBelow(lsn uint64) (checkpoint uint64)
	ReleaseCheckpointHold(lsn uint64) bool
}

var _ CheckpointHolder = (*WALStore)(nil)
