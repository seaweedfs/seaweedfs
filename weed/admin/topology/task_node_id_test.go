package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/stretchr/testify/require"
)

// The volume servers run with -id. A task restored when the admin starts names
// them by address, as the workers dial them, and is assigned once the topology
// is known.
func TestAssignTaskRestoredWithTheAddressesOfNamedNodes(t *testing.T) {
	at := NewActiveTopology(10)
	require.NoError(t, at.RestoreMaintenanceTask("task", 7, TaskTypeBalance, TaskStatusPending,
		[]TaskSource{{SourceServer: "10.0.0.1:8080", StorageChange: StorageSlotChange{VolumeSlots: -1}}},
		[]TaskDestination{{TargetServer: "10.0.0.2:8080", StorageChange: StorageSlotChange{VolumeSlots: 1}}}, 0))
	node := func(id, address string) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, Address: address, GrpcPort: 19000, DiskInfos: map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 10, FreeVolumeCount: 10}}}
	}
	require.NoError(t, at.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{
		Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{node("node1", "10.0.0.1:8080"), node("node2", "10.0.0.2:8080")},
	}}}}}))
	before := at.GetEffectiveAvailableCapacity("node2", 0)

	require.NoError(t, at.AssignTask("task"))
	require.Equal(t, before-1, at.GetEffectiveAvailableCapacity("node2", 0), "the task holds its slot on the target")
}

// A planned node id stays as it is, even when another server's address is the
// same string.
func TestAssignTaskKeepsANodeIdThatIsAnotherServersAddress(t *testing.T) {
	at := NewActiveTopology(10)
	node := func(id, address string) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{Id: id, Address: address, GrpcPort: 19000, DiskInfos: map[string]*master_pb.DiskInfo{"": {MaxVolumeCount: 10, FreeVolumeCount: 10}}}
	}
	require.NoError(t, at.UpdateTopology(&master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{Id: "dc1", RackInfos: []*master_pb.RackInfo{{
		Id: "r1", DataNodeInfos: []*master_pb.DataNodeInfo{node("src", "10.0.0.3:8080"), node("10.0.0.2:8080", "10.0.0.1:8080"), node("node2", "10.0.0.2:8080")},
	}}}}}))
	before := at.GetEffectiveAvailableCapacity("10.0.0.2:8080", 0)
	require.NoError(t, at.AddPendingTask(TaskSpec{TaskID: "task", TaskType: TaskTypeBalance, VolumeID: 7,
		Sources:      []TaskSourceSpec{{ServerID: "src", DiskID: 0}},
		Destinations: []TaskDestinationSpec{{ServerID: "10.0.0.2:8080", DiskID: 0}}}))

	require.NoError(t, at.AssignTask("task"))
	require.Equal(t, before-1, at.GetEffectiveAvailableCapacity("10.0.0.2:8080", 0), "the slot stays on the planned node")
}
