package storage

// CheckpointHolder is a store whose checkpoint can be held below an LSN, so
// the WAL keeps the entries from that LSN up (HoldCheckpointBelow; 0
// releases). A store without a checkpoint does not implement it.
type CheckpointHolder interface {
	HoldCheckpointBelow(lsn uint64)
}

var _ CheckpointHolder = (*WALStore)(nil)
