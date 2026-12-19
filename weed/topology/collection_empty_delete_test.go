package topology

import (
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// A volume can register between a collection being found empty and its deletion.
func TestDeleteEmptyCollectionKeepsARacingRegistration(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	dn := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1").GetOrCreateDataNode("127.0.0.1", 8080, 0, "127.0.0.1", "", nil)
	c := topo.getOrCreateCollection("c")
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{digestTestVolume(1)}, dn)

	topo.deleteEmptyCollection(c)
	if got := topo.Lookup("c", needle.VolumeId(1)); len(got) != 1 || got[0] != dn {
		t.Fatalf("expected the volume to stay reachable, got %v", got)
	}
	if !dn.HasConsistentVolumeIndex() {
		t.Error("the node's lookup index must stay consistent")
	}
}

// A registration can resolve a collection right before it is unpublished.
func TestDeletedCollectionRefusesRegistrations(t *testing.T) {
	topo := NewTopology("topo", nil, 128, 3, false)
	rp, _ := super_block.NewReplicaPlacementFromString("000")
	c := topo.getOrCreateCollection("c")

	topo.deleteEmptyCollection(c)
	if _, found := topo.FindCollection("c"); found {
		t.Fatal("expected the empty collection to be deleted")
	}
	if vl := c.GetOrCreateVolumeLayout(rp, needle.EMPTY_TTL, types.HardDriveType); !vl.dropped {
		t.Error("a layout created in a deleted collection must refuse registrations")
	}
}

// One server drops the collection's last volume while another registers one.
func TestRegisterWhileTheLastVolumeLeaves(t *testing.T) {
	for round := 0; round < 2000; round++ {
		topo := NewTopology("topo", nil, 128, 3, false)
		rack := topo.GetOrCreateDataCenter("dc1").GetOrCreateRack("rack1")
		leaving := rack.GetOrCreateDataNode("127.0.0.1", 8080, 0, "127.0.0.1", "", nil)
		joining := rack.GetOrCreateDataNode("127.0.0.1", 8081, 0, "127.0.0.1", "", nil)
		topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{digestTestVolume(1)}, leaving)
		last, err := storage.NewVolumeInfo(digestTestVolume(1))
		if err != nil {
			t.Fatal(err)
		}

		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			topo.UnRegisterVolumeLayout(last, leaving)
		}()
		go func() {
			defer wg.Done()
			<-start
			topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{digestTestVolume(2)}, joining)
		}()
		close(start)
		wg.Wait()

		if got := topo.Lookup("c", needle.VolumeId(2)); len(got) != 1 || got[0] != joining {
			t.Fatalf("round %d: expected the volume to be reachable, got %v", round, got)
		}
		if !joining.HasConsistentVolumeIndex() {
			t.Fatalf("round %d: the node's lookup index must be consistent", round)
		}
	}
}
