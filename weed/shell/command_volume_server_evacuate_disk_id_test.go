package shell

import (
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/ec"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding/ecbalancer"
)

// The EC phase plans on the model the normal-volume phase left behind, where
// the one-disk target holds volumes moved off disks 1 and 3 of the source.
func TestVolumeServerEvacuateEcAfterNormalMovesTargetsExistingDisks(t *testing.T) {
	si := erasure_coding.NewShardsInfo()
	for _, id := range []erasure_coding.ShardId{0, 1, 2} {
		si.Set(erasure_coding.NewShardInfo(id, 0))
	}
	moved := &master_pb.VolumeInformationMessage{Id: 6, Size: 1024, DiskId: 3}
	source := &master_pb.DataNodeInfo{Id: "src:8080", DiskInfos: map[string]*master_pb.DiskInfo{
		"": {
			MaxVolumeCount: 40,
			VolumeCount:    2,
			VolumeInfos:    []*master_pb.VolumeInformationMessage{{Id: 5, Size: 1024, DiskId: 1}, moved},
			EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{
				{Id: 4, Collection: "c", EcIndexBits: si.Bitmap(), ShardSizes: si.SizesInt64(), DiskId: 2},
			},
		},
	}}
	target := &master_pb.DataNodeInfo{Id: "dst:8080", DiskInfos: map[string]*master_pb.DiskInfo{
		"": {MaxVolumeCount: 10},
	}}

	c := newEvacuateCommandForTest(0)
	c.topologyInfo = &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{
		Id: "dc1",
		RackInfos: []*master_pb.RackInfo{
			{Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{source}},
			{Id: "r2", DataNodeInfos: []*master_pb.DataNodeInfo{target}},
		},
	}}}
	if err := c.evacuateNormalVolumes(nil, "src:8080", false, false, io.Discard); err != nil {
		t.Fatalf("evacuate normal volumes: %v", err)
	}
	if moved.DiskId != 3 {
		t.Fatalf("the source's volume record was changed: DiskId %d", moved.DiskId)
	}

	var ran []ecbalancer.Move
	c.moveEcShards = func(moves []ecbalancer.Move, stopOnError bool) (ec.EcShardMovesResult, error) {
		ran = append(ran, moves...)
		return ec.EcShardMovesResult{Moved: len(moves)}, nil
	}
	if err := c.evacuateEcVolumes(nil, "src:8080", false, true, io.Discard); err != nil {
		t.Fatalf("evacuate ec volumes: %v", err)
	}
	if len(ran) != 3 {
		t.Fatalf("expected 3 ec shard moves, got %d", len(ran))
	}
	for _, m := range ran {
		if m.TargetNode != "dst:8080" || m.TargetDisk != 0 {
			t.Errorf("ec shard %d.%d sent to %s disk %d, which the target does not have", m.VolumeID, m.ShardID, m.TargetNode, m.TargetDisk)
		}
	}
}
