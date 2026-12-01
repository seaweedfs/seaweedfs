package ec

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding/ecbalancer"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// A volume server in maintenance mode refuses every shard copy, so the shell
// planner must not target it even when its slot count says it has room (a
// shard it gives up frees a slot during planning).
func TestEcBalanceSkipsMaintenanceTarget(t *testing.T) {
	maintenance := newEcNode("dc1", "rack2", "dn2", 100)
	maintenance.Info.Maintenance = true
	ecNodes := []*EcNode{
		newEcNode("dc1", "rack1", "dn1", 100).addEcVolumeAndShardsForTest(1, "c1", []erasure_coding.ShardId{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}),
		maintenance,
		newEcNode("dc1", "rack3", "dn3", 100),
		newEcNode("dc1", "rack4", "dn4", 100),
	}
	topo, _, _ := toBalancerTopology(ecNodes, []string{"c1"}, types.HardDriveType, nil, nil, nil, nil)
	moves := ecbalancer.Plan(topo, ecbalancer.Options{})
	if len(moves) == 0 {
		t.Fatal("expected moves off dn1")
	}
	for _, m := range moves {
		if m.TargetNode == "dn2" {
			t.Fatalf("shard %d.%d planned onto dn2, which is in maintenance mode", m.VolumeID, m.ShardID)
		}
	}
}
