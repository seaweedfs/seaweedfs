package ec

import (
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// startInterruptedDecode has volume 5 decoded on the first server. The second and
// third have half of its shards each, and the master lists those with a bit set.
func startInterruptedDecode(t *testing.T, listed [2]uint32) (*Env, *master_pb.TopologyInfo, []*decodingVolumeServer) {
	servers := []*decodingVolumeServer{
		{readonly: true},
		{journal: []types.NeedleId{1}, mounted: listed[0] != 0},
		{journal: []types.NeedleId{2}, mounted: listed[1] != 0},
		{noShards: true},
	}
	var env *Env
	topology := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{{RackInfos: []*master_pb.RackInfo{{}}}}}
	rack := topology.DataCenterInfos[0].RackInfos[0]
	for i, server := range servers {
		var one *master_pb.TopologyInfo
		env, one = startDecodingVolumeServer(t, server)
		node := one.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0]
		disk := node.DiskInfos[""]
		if i == 0 {
			disk.VolumeInfos = []*master_pb.VolumeInformationMessage{{Id: 5}}
		}
		if i == 1 || i == 2 {
			disk.EcShardInfos[0].EcIndexBits = listed[i-1]
		}
		if !server.mounted {
			disk.EcShardInfos = nil
		}
		rack.DataNodeInfos = append(rack.DataNodeInfos, node)
	}
	return env, topology, servers
}

// A decode killed after it began to unmount the shards may not have repeated the
// deletes of their journals yet.
func TestEcDecodeRepeatedKeepsTheDeletesOfUnmountedShards(t *testing.T) {
	for name, listed := range map[string][2]uint32{
		"all unmounted":  {},
		"some unmounted": {0, 1<<14 - 1<<7},
		"none unmounted": {1<<7 - 2, 1<<14 - 1<<7},
	} {
		env, topology, servers := startInterruptedDecode(t, listed)
		servers[2].failJournal = true
		if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err == nil {
			t.Errorf("%s: no error without one of the journals", name)
		}
		if servers[0].volumeDeleted || servers[1].purged || servers[2].purged {
			t.Errorf("%s: after the error: volume deleted %v, shards deleted %v, %v", name, servers[0].volumeDeleted, servers[1].purged, servers[2].purged)
		}

		servers[2].failJournal = false
		if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, fileId := range []string{"5,0100000000", "5,0200000000"} {
			if !slices.Contains(servers[0].deleted, fileId) {
				t.Errorf("%s: %s is not in the deletes of the decoded volume: %v", name, fileId, servers[0].deleted)
			}
		}
		if !servers[1].purged || !servers[2].purged || servers[3].purged {
			t.Errorf("%s: shards deleted %v, %v, and %v where none are", name, servers[1].purged, servers[2].purged, servers[3].purged)
		}
	}
}

// A volume that takes writes may have a file again that a journal has as deleted.
func TestEcDecodeRepeatedDeletesNothingInAWritableVolume(t *testing.T) {
	env, topology, servers := startInterruptedDecode(t, [2]uint32{0, 1<<14 - 1<<7})
	servers[0].readonly = false
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err != nil {
		t.Fatal(err)
	}
	if len(servers[0].unsynced) > 0 || !servers[1].purged || !servers[2].purged {
		t.Errorf("deleted %v, shards deleted %v, %v", servers[0].unsynced, servers[1].purged, servers[2].purged)
	}

	env, topology, servers = startInterruptedDecode(t, [2]uint32{})
	servers[0].readonly = false
	if err := DoEcDecode(env, topology, "", 5, types.HardDriveType, false, nil); err == nil || !strings.Contains(err.Error(), "no EC shards found") {
		t.Errorf("a normal volume: %v", err)
	}
	if servers[1].purged || servers[2].purged {
		t.Error("deleted files beside a normal volume")
	}
}

// The server of shard 0 is unmounted first, as the next run tells by a missing
// data shard that the deletes may not be repeated.
func TestEcDecodeUnmountsADataShardFirst(t *testing.T) {
	for range 10 { // the servers are in a map
		env, topology, servers := startInterruptedDecode(t, [2]uint32{1 << 13, 1<<13 - 1})
		servers[2].failUnmounts = 1
		holders, _ := collectEcNodeShardsInfo(topology, 5)
		if unmounted, err := repeatJournaledDeletes(env.GrpcDialOption, "", holders, "", 5); err == nil || len(unmounted) > 0 {
			t.Fatalf("unmounted %v before the server of shard 0: %v", unmounted, err)
		}
	}
}
