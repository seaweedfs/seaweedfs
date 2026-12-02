package shell

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// volumeServer.evacuate moves the normal volumes first and then plans the EC
// shards on the same in-memory topology. A volume moved off disk 3 of a
// four-disk server used to keep DiskId 3 on its one-disk target, so the EC
// planning saw a disk 3 there and sent shards to it, which the target refused
// with "invalid disk_id 3: only have 1 disks".
func TestAdjustAfterMoveDropsSourceDiskId(t *testing.T) {
	moved := &master_pb.VolumeInformationMessage{Id: 6, Size: 1024, DiskId: 3}
	source := &Node{
		info: &master_pb.DataNodeInfo{Id: "src:8080", DiskInfos: map[string]*master_pb.DiskInfo{
			"": {MaxVolumeCount: 24, VolumeCount: 1, VolumeInfos: []*master_pb.VolumeInformationMessage{moved}},
		}},
		dc: "dc1", rack: "r1",
	}
	target := &Node{
		info: &master_pb.DataNodeInfo{Id: "dst:8080", DiskInfos: map[string]*master_pb.DiskInfo{
			"": {MaxVolumeCount: 30, VolumeCount: 1, VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 3, Size: 1024}}},
		}},
		dc: "dc1", rack: "r2",
	}
	loc := newLocation("dc1", "r1", source.info)
	replicas := map[uint32][]*VolumeReplica{moved.Id: {{location: &loc, info: moved}}}

	adjustAfterMove(moved, replicas, source, target)

	if moved.DiskId != 3 {
		t.Fatalf("the source's volume record was changed: DiskId %d", moved.DiskId)
	}
	var onTarget *master_pb.VolumeInformationMessage
	for _, v := range target.info.DiskInfos[""].VolumeInfos {
		if v.Id == moved.Id {
			onTarget = v
		}
	}
	if onTarget == nil {
		t.Fatalf("volume %d is not on the target after the move", moved.Id)
	}
	if onTarget.DiskId != 0 {
		t.Fatalf("moved volume keeps the source's DiskId %d on the target", onTarget.DiskId)
	}

	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{
		{Id: "r2", DataNodeInfos: []*master_pb.DataNodeInfo{target.info}},
	}}}}
	ecNodes, _ := collectEcVolumeServersByDc(topo, "", types.HardDriveType)
	if len(ecNodes) != 1 {
		t.Fatalf("expected one EC node, got %d", len(ecNodes))
	}
	for diskId := range ecNodes[0].Disks {
		if diskId != 0 {
			t.Fatalf("EC model of the one-disk target lists disk %d", diskId)
		}
	}
	if d := pickBestDiskOnNode(ecNodes[0], 6, types.HardDriveType, false, 1, 0); d != 0 {
		t.Fatalf("EC planning picked disk %d on a one-disk target", d)
	}
}
