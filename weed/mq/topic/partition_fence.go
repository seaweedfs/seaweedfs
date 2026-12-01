package topic

import "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"

// PartitionFenceName is the partition directory entry naming the one broker allowed to write it.
const PartitionFenceName = ".fence"

// PartitionFence is the fence entry exactly as this broker stored it; every write presents it unchanged.
type PartitionFence struct {
	Path  string
	Entry *filer_pb.Entry
}

func PartitionFencePath(t Topic, p Partition) string {
	return PartitionDir(t, p) + "/" + PartitionFenceName
}
