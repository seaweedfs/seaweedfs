package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// An empty server without slots, next to one that has some, has failing or full
// disks. The EC job must not plan shards onto it.
func TestNoProvisionalSlotForAServerWithoutSlots(t *testing.T) {
	node := func(id string, slots int64) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, DiskInfos: map[string]*master_pb.DiskInfo{"hdd": {Type: "hdd", MaxVolumeCount: slots}}}
	}
	at := NewActiveTopology(0)
	for _, tc := range []struct {
		name         string
		workingSlots int64
		want         int
	}{
		{"no server has reported its slots", 0, ShardsPerVolumeSlot},
		{"the other server has slots", 10, 0},
	} {
		if err := at.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{
			Id: "rack1", DataNodeInfos: []*master_pb.DataNodeInfo{node("failing", 0), node("working", tc.workingSlots)},
		}}}}}); err != nil {
			t.Fatal(err)
		}
		if got := at.GetEffectiveAvailableEcShardSlots("failing", 0, 0); got != tc.want {
			t.Errorf("%s: %d free shard slots on the server without volume slots, want %d", tc.name, got, tc.want)
		}
		offered := false
		for _, disk := range at.GetDisksWithEffectiveCapacity(TaskTypeErasureCoding, "", 1) {
			offered = offered || disk.NodeID == "failing"
		}
		if offered != (tc.want > 0) {
			t.Errorf("%s: the server without volume slots is offered: %t", tc.name, offered)
		}
	}
}
