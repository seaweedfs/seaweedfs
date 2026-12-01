package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestMaintenanceNodeHasNoCapacity(t *testing.T) {
	t.Parallel()

	topo := singleDiskTopologyInfoForCapacityTest()
	rack := topo.DataCenterInfos[0].RackInfos[0]
	rack.DataNodeInfos = append(rack.DataNodeInfos, &master_pb.DataNodeInfo{
		Id:          "node-b",
		Maintenance: true,
		DiskInfos: map[string]*master_pb.DiskInfo{
			"hdd": {DiskId: 0, Type: "hdd", MaxVolumeCount: 1000},
		},
	})

	at := NewActiveTopology(0)
	if err := at.UpdateTopology(topo); err != nil {
		t.Fatalf("UpdateTopology: %v", err)
	}

	if got := at.GetEffectiveAvailableCapacity("node-b", 0); got != 0 {
		t.Errorf("GetEffectiveAvailableCapacity(node-b) = %d, want 0", got)
	}
	if got := at.GetEffectiveAvailableEcShardSlots("node-b", 0, 0); got != 0 {
		t.Errorf("GetEffectiveAvailableEcShardSlots(node-b) = %d, want 0", got)
	}
	if got := at.GetEffectiveAvailableCapacity("node-a", 0); got != 1000 {
		t.Errorf("GetEffectiveAvailableCapacity(node-a) = %d, want 1000", got)
	}
	for _, d := range at.GetDisksWithEffectiveCapacity(TaskTypeErasureCoding, "", 1) {
		if d.NodeID == "node-b" {
			t.Errorf("GetDisksWithEffectiveCapacity returned maintenance node-b")
		}
	}
	for _, d := range at.GetAvailableDisks(TaskTypeBalance, "") {
		if d.NodeID == "node-b" {
			t.Errorf("GetAvailableDisks returned maintenance node-b")
		}
	}
	sources := 0
	for _, d := range at.GetDisksWithEffectiveCapacity(TaskTypeErasureCoding, "", 0) {
		if d.NodeID == "node-b" {
			sources++
		}
	}
	if sources != 1 {
		t.Errorf("maintenance node-b should stay listed with zero capacity, got %d entries", sources)
	}
}
