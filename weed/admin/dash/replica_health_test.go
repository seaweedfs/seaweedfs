package dash

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestCountReplicaIssues(t *testing.T) {
	node := func(id string, volumes ...*master_pb.VolumeInformationMessage) *master_pb.DataNodeInfo {
		return &master_pb.DataNodeInfo{
			Id:        id,
			Address:   id,
			DiskInfos: map[string]*master_pb.DiskInfo{"": {VolumeInfos: volumes}},
		}
	}
	volume := func(id uint32, placement uint32) *master_pb.VolumeInformationMessage {
		return &master_pb.VolumeInformationMessage{Id: id, ReplicaPlacement: placement}
	}
	dc := func(id string, nodes ...*master_pb.DataNodeInfo) *master_pb.DataCenterInfo {
		return &master_pb.DataCenterInfo{Id: id, RackInfos: []*master_pb.RackInfo{{Id: "rack1", DataNodeInfos: nodes}}}
	}
	// placements are stored as their decimal digits: 200, 100, 001 as 1.
	topo := &master_pb.TopologyInfo{DataCenterInfos: []*master_pb.DataCenterInfo{
		dc("dc1",
			node("10.0.0.11:8080", volume(1, 200), volume(2, 200), volume(3, 100), volume(4, 1), volume(5, 0)),
			node("10.0.0.12:8080", volume(4, 1))),
		dc("dc2", node("10.0.0.21:8080", volume(1, 200), volume(2, 200), volume(3, 100))),
		dc("dc3", node("10.0.0.31:8080", volume(1, 200))),
	}}
	// volume 1 has its 3 copies; volume 2, grown degraded, misses its dc3 copy.
	under, misplaced := countReplicaIssues(topo)
	if under != 1 || misplaced != 0 {
		t.Fatalf("got %d under-replicated and %d misplaced, want 1 and 0", under, misplaced)
	}

	// volume 6 (010) has its two racks, but in two data centers.
	dc1 := topo.DataCenterInfos[0].RackInfos[0].DataNodeInfos[0].DiskInfos[""]
	dc2 := topo.DataCenterInfos[1].RackInfos[0].DataNodeInfos[0].DiskInfos[""]
	dc1.VolumeInfos = append(dc1.VolumeInfos, volume(6, 10))
	dc2.VolumeInfos = append(dc2.VolumeInfos, volume(6, 10))
	under, misplaced = countReplicaIssues(topo)
	if under != 1 || misplaced != 1 {
		t.Fatalf("got %d under-replicated and %d misplaced, want 1 and 1", under, misplaced)
	}

	// volume 2 also has EC shards beside read-only replicas. Once its
	// collection holds the full set they belong to the encoder and it is no
	// longer counted. A partial set, like a failed encode's leftovers, shards
	// of the same id in another collection, or a writable replica leave it
	// counted.
	dc1.VolumeInfos[1].ReadOnly = true
	dc2.VolumeInfos[1].ReadOnly = true
	dc1.EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{Id: 2, EcIndexBits: 0x3ff}}
	if under, _ = countReplicaIssues(topo); under != 1 {
		t.Fatalf("partial EC shard set: got %d under-replicated, want 1", under)
	}
	dc1.EcShardInfos[0] = &master_pb.VolumeEcShardInformationMessage{Id: 2, Collection: "other", EcIndexBits: 0x3fff}
	if under, _ = countReplicaIssues(topo); under != 1 {
		t.Fatalf("EC shards in another collection: got %d under-replicated, want 1", under)
	}
	dc1.EcShardInfos[0].Collection = ""
	if under, _ = countReplicaIssues(topo); under != 0 {
		t.Fatalf("full EC shard set beside read-only replicas: got %d under-replicated, want 0", under)
	}
	dc2.VolumeInfos[1].ReadOnly = false
	if under, _ = countReplicaIssues(topo); under != 1 {
		t.Fatalf("full EC shard set beside a writable replica: got %d under-replicated, want 1", under)
	}
}
