package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// drainingNode puts a data node into maintenance right before its free slots
// are read for the replica draw, after it was picked as a secondary rack or
// data center.
type drainingNode struct {
	Node
	topo *Topology
	dn   *DataNode
}

func (d *drainingNode) AvailableSpaceForReservation(option *VolumeGrowOption) int64 {
	d.topo.SetDataNodeMaintenanceMode(d.dn, true)
	return d.Node.AvailableSpaceForReservation(option)
}

func TestFindEmptySlotsWhenSecondaryCapacityDrains(t *testing.T) {
	for _, placement := range []string{"010", "100"} {
		t.Run(placement, func(t *testing.T) {
			topo := NewTopology("growth-capacity", sequence.NewMemorySequencer(), 32*1024, 5, false)
			dc1, rack1 := NewDataCenter("dc1"), NewRack("rack1")
			topo.LinkChildNode(dc1)
			dc1.LinkChildNode(rack1)
			primary := addMaintenanceTestNode(rack1, "primary", 10)
			rack2 := NewRack("rack2")
			draining := &drainingNode{topo: topo}
			if placement == "010" {
				draining.Node = rack2
				dc1.LinkChildNode(draining)
			} else {
				dc2 := NewDataCenter("dc2")
				draining.Node = dc2
				topo.LinkChildNode(draining)
				dc2.LinkChildNode(rack2)
			}
			draining.dn = addMaintenanceTestNode(rack2, "secondary", 10)

			rp, err := super_block.NewReplicaPlacementFromString(placement)
			if err != nil {
				t.Fatal(err)
			}
			option := &VolumeGrowOption{ReplicaPlacement: rp, DiskType: types.HardDriveType,
				DataCenter: "dc1", Rack: "rack1", DataNode: string(primary.Id())}
			_, _, err = NewDefaultVolumeGrowth().findEmptySlotsForOneVolume(topo, option, true)
			if err == nil {
				t.Fatal("placement succeeded after the secondary lost its capacity")
			}
			if reserved := primary.capacityReservations.getReservedCount(types.HardDriveType); reserved != 0 {
				t.Fatalf("primary still holds %d reserved slots", reserved)
			}
		})
	}
}
