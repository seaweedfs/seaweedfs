package shell

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// evacuateTestTopology has a server with three volumes and an empty server per
// target, with the given number of slots.
func evacuateTestTopology(t *testing.T, targets map[*balanceTestVolumeServer]int64) (source *balanceTestVolumeServer, sourceId string, topology *master_pb.TopologyInfo) {
	source = &balanceTestVolumeServer{volumes: map[uint32]bool{1: true, 2: true, 3: true}}
	node := func(server *balanceTestVolumeServer, slots int64, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		dataNode := startConfigureReplicationTestVolumeServer(t, server)
		dataNode.DiskInfos[""] = &master_pb.DiskInfo{MaxVolumeCount: slots, VolumeCount: int64(len(volumes)), VolumeInfos: volumes}
		return dataNode
	}
	dataNodes := []*master_pb.DataNodeInfo{node(source, 10, mkByteVolumes(1, 3, 1)...)}
	sourceId = dataNodes[0].Id
	for server, slots := range targets {
		server.volumes = map[uint32]bool{}
		dataNodes = append(dataNodes, node(server, slots))
	}
	_, topology = configureReplicationTestEnv(dataNodes...)
	return source, sourceId, topology
}

func evacuateTestRun(sourceId string, topology *master_pb.TopologyInfo) error {
	commandEnv, _ := configureReplicationTestEnv()
	commandEnv.noLock = true
	none := ""
	c := &commandVolumeServerEvacuate{topologyInfo: topology, volumeRack: &none, targetServer: &none}
	thisNodes, otherNodes := c.nodesOtherThan(collectVolumeServersByDcRackNode(topology, "", "", ""), sourceId)
	volumeReplicas, _ := collectVolumeReplicaLocations(topology)
	for _, vol := range mkByteVolumes(1, 3, 1) {
		if moved, err := moveAwayOneNormalVolume(commandEnv, volumeReplicas, vol, thisNodes[0], otherNodes, true); err != nil || !moved {
			return err
		}
	}
	return nil
}

// The server with the most free slots has no disk space left. The volumes go to
// the next one.
func TestEvacuateGoesOnWithTheNextServerWhenOneIsFull(t *testing.T) {
	full, roomy := &balanceTestVolumeServer{copyFailure: "no space left for disk type hdd"}, &balanceTestVolumeServer{}
	source, sourceId, topology := evacuateTestTopology(t, map[*balanceTestVolumeServer]int64{full: 100, roomy: 4})
	if err := evacuateTestRun(sourceId, topology); err != nil {
		t.Fatalf("evacuate: %v", err)
	}
	for vid := uint32(1); vid <= 3; vid++ {
		if source.find(vid) == nil || roomy.find(vid) != nil {
			t.Errorf("volume %d is not moved to the server with space", vid)
		}
	}
}

func TestEvacuateReportsThatEveryServerIsFull(t *testing.T) {
	full := &balanceTestVolumeServer{copyFailure: "no space left for disk type hdd"}
	source, sourceId, topology := evacuateTestTopology(t, map[*balanceTestVolumeServer]int64{full: 100})
	if err := evacuateTestRun(sourceId, topology); err == nil || !strings.Contains(err.Error(), "no space left") {
		t.Errorf("evacuate: %v, want no space left", err)
	}
	if err := source.find(1); err != nil {
		t.Errorf("source: %v", err)
	}
}
