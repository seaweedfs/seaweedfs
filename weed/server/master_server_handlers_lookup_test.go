package weed_server

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// The nodes answering for an EC volume hold shards, not a volume record, so
// asking them for one fails. Dropping them would empty the lookup and turn
// every EC read through the master into a 404.
func TestEcVolumeLocationsSurviveTheLookup(t *testing.T) {
	topo, dn := changedTestCluster(t)
	topo.SyncDataNodeEcShards([]*master_pb.VolumeEcShardInformationMessage{
		{Id: 7, Collection: "c", EcIndexBits: 0x3fff},
	}, dn)

	machines := topo.Lookup("c", needle.VolumeId(7))
	if len(machines) == 0 {
		t.Fatalf("topology lost the EC volume")
	}
	for _, node := range machines {
		loc := topologyLocation(node, needle.VolumeId(7))
		if loc.Url == "" {
			t.Errorf("EC location came back empty: %+v", loc)
		}
		if loc.DataInRemote {
			t.Errorf("an EC shard holder was reported as remote-tier: %+v", loc)
		}
	}
}

// A collection can have normal volumes beside its EC volumes, and a lookup that
// names it has to find both.
func TestLookupInACollectionFindsItsEcVolumes(t *testing.T) {
	ms := newLeaderMaster()
	node := ms.Topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").
		GetOrCreateDataNode("127.0.0.1", 8080, 18080, "127.0.0.1", "node1", map[string]uint32{"": 10})
	ms.Topo.SyncDataNodeEcShards([]*master_pb.VolumeEcShardInformationMessage{
		{Id: 7, Collection: "c", EcIndexBits: 0x3fff},
	}, node)
	ms.Topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{changedTestVolume(1, 1024)}, node)

	for _, collection := range []string{"", "c"} {
		for _, vid := range []string{"1", "7"} {
			if got := ms.findVolumeLocation(collection, vid); got.Error != "" || len(got.Locations) == 0 {
				t.Errorf("lookup of volume %s in collection %q = %d locations, error %q", vid, collection, len(got.Locations), got.Error)
			}
		}
		if got := ms.findVolumeLocation(collection, "8"); !got.NotFound {
			t.Errorf("lookup of an unknown volume in collection %q = %+v", collection, got)
		}
	}
}

// A volume the node really does hold keeps its tier classification.
func TestVolumeLocationCarriesTheRemoteTier(t *testing.T) {
	topo, dn := changedTestCluster(t)
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{
		changedTestVolume(1, 1024),
		changedTierVolume(2, 1024, "s3-bucket"),
	}, dn)

	if loc := topologyLocation(dn, needle.VolumeId(1)); loc.DataInRemote {
		t.Errorf("a local volume was reported as remote-tier: %+v", loc)
	}
	if loc := topologyLocation(dn, needle.VolumeId(2)); !loc.DataInRemote {
		t.Errorf("a tiered volume was reported as local: %+v", loc)
	}
}

func TestVolumeLocationCarriesReadOnly(t *testing.T) {
	topo, dn := changedTestCluster(t)
	v := changedTestVolume(1, 1024)
	v.ReadOnly = true
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{v}, dn)

	if !topologyLocation(dn, needle.VolumeId(1)).ReadOnly {
		t.Fatal("a read-only volume was reported as writable")
	}
}
