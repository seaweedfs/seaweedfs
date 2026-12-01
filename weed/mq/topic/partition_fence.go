package topic

import (
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence entry exactly as this broker stored it; every write presents it unchanged.
type PartitionFence struct {
	Path  string
	Entry *filer_pb.Entry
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
