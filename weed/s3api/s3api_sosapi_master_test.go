package s3api

import (
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// TestGetCapacityInfoAsksTheLeaderAfterTheMastersMoved: the bucket usage in a
// SOSAPI capacity answer comes from the leader too, even when it is a master
// the S3 server was not started with.
func TestGetCapacityInfoAsksTheLeaderAfterTheMastersMoved(t *testing.T) {
	s3a := newS3ApiServerAfterTheMastersMoved(t)

	_, _, used, err := s3a.getCapacityInfo(context.Background(), "bucket")
	if err != nil {
		t.Fatalf("get capacity info: %v", err)
	}
	if used != 300 {
		t.Errorf("used %d, want the 300 bytes the leader reports", used)
	}
}

func TestCollectBucketUsageFromTopology(t *testing.T) {
	disk := &master_pb.DiskInfo{
		EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{
			Id: 1, Collection: "bucket", EcIndexBits: 0x3fff,
			ShardSizes: []int64{100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100, 100},
		}},
	}
	rack := &master_pb.RackInfo{DataNodeInfos: []*master_pb.DataNodeInfo{
		{DiskInfos: map[string]*master_pb.DiskInfo{"": disk}},
	}}
	topology := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{
		{RackInfos: []*master_pb.RackInfo{rack}},
	}}
	check := func(want int64) {
		t.Helper()
		if got := collectBucketUsageFromTopology(topology, "bucket"); got != want {
			t.Errorf("used %d, want %d", got, want)
		}
	}
	check(1000)

	disk.VolumeInfos = []*master_pb.VolumeInformationMessage{
		{Id: 2, Collection: "bucket", Size: 300},
		{Id: 3, Collection: "other", Size: 800},
	}
	check(1300)

	// Shard 2 is replicated, shard 10 is parity, and volume 2 is being encoded.
	disk.EcShardInfos[0].EcIndexBits = 1<<0 | 1<<2
	disk.EcShardInfos[0].ShardSizes = []int64{100, 100}
	peer := &master_pb.DiskInfo{
		VolumeInfos: disk.VolumeInfos,
		EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
			{Id: 1, Collection: "bucket", EcIndexBits: 1<<2 | 1<<9 | 1<<10, ShardSizes: []int64{100, 90, 100}},
			{Id: 2, Collection: "bucket", EcIndexBits: 1, ShardSizes: []int64{100}},
			{Id: 4, Collection: "other", EcIndexBits: 1, ShardSizes: []int64{800}},
		},
	}
	rack.DataNodeInfos = append(rack.DataNodeInfos, &master_pb.DataNodeInfo{DiskInfos: map[string]*master_pb.DiskInfo{"": peer}})
	check(590)

	// A replica without size information must not erase the known size of shard 2.
	peer.EcShardInfos[0].ShardSizes[0] = 0
	check(590)
}
