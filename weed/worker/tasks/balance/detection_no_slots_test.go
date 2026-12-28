package balance

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/worker/types"
)

// A server whose disks fail reports no slots and no volumes. It is no
// destination, and the others are still compared by their utilization.
func TestDetection_LeavesOutAServerWithoutSlots(t *testing.T) {
	servers := []serverSpec{
		{id: "failing", diskType: "hdd", dc: "dc1", rack: "rack1"},
		{id: "server-1", diskType: "hdd", dc: "dc1", rack: "rack1", maxVolumes: 100},
		{id: "server-2", diskType: "hdd", dc: "dc1", rack: "rack1", maxVolumes: 100},
		{id: "server-3", diskType: "hdd", dc: "dc1", rack: "rack1", maxVolumes: 400},
	}
	var metrics []*types.VolumeHealthMetrics
	metrics = append(metrics, makeVolumes("server-1", "hdd", "dc1", "rack1", "", 1, 50)...)
	metrics = append(metrics, makeVolumes("server-2", "hdd", "dc1", "rack1", "", 100, 95)...)
	metrics = append(metrics, makeVolumes("server-3", "hdd", "dc1", "rack1", "", 200, 200)...)
	at := buildTopology(servers, metrics)
	topo := at.GetTopologyInfo()
	for _, node := range topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos {
		if node.Id == "failing" {
			node.DiskInfos["hdd"].MaxVolumeCount = 0
		}
	}
	if err := at.UpdateTopology(topo); err != nil {
		t.Fatal(err)
	}

	tasks, _, err := Detection(metrics, &types.ClusterInfo{ActiveTopology: at}, defaultConf(), 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) == 0 {
		t.Fatal("no tasks")
	}
	if tasks[0].Server != "server-2" {
		t.Errorf("the first volume leaves %s, want server-2, which has the fewest slots left", tasks[0].Server)
	}
	for _, task := range tasks {
		if target := task.TypedParams.Targets[0].Node; strings.HasPrefix(target, "failing") {
			t.Errorf("volume %d goes from %s to the server without slots", task.VolumeID, task.Server)
		}
	}
}
