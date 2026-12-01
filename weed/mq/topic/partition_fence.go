package topic

import (
	"sync/atomic"
)

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence this broker stored; every write requires its token unchanged.
type PartitionFence struct {
	Path  string
	Epoch int64
	Token string
	lost  atomic.Bool
}

func PartitionFencePath(t Topic, p Partition) string {
	return PartitionDir(t, p) + "/" + PartitionFenceName
}

// MarkLost records that another broker has taken the fence.
func (f *PartitionFence) MarkLost() {
	f.lost.Store(true)
}

func (f *PartitionFence) IsLost() bool {
	return f.lost.Load()
}
