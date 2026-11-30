package topology

import (
	"runtime"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// Exercise production node selection with the same growth lock and capacity
// updater used by GrowByCountAndType and heartbeats. No synthetic weight or
// random implementation is substituted. Reservations are released each time.
func TestVolumeGrowthPreservesReplicaCount(t *testing.T) {
	for _, mode := range []string{"changing", "always_available_control", "always_maintenance_control"} {
		t.Run(mode, func(t *testing.T) {
			topo := NewTopology("replica-count", sequence.NewMemorySequencer(), 32*1024, 5, false)
			dc, rack := NewDataCenter("dc1"), NewRack("rack1")
			topo.LinkChildNode(dc)
			dc.LinkChildNode(rack)
			primary := addMaintenanceTestNode(rack, "primary", 10)
			secondary := addMaintenanceTestNode(rack, "secondary", 10)
			rp, err := super_block.NewReplicaPlacementFromString("001")
			if err != nil {
				t.Fatal(err)
			}
			option := &VolumeGrowOption{ReplicaPlacement: rp, DiskType: types.HardDriveType,
				DataCenter: "dc1", Rack: "rack1", DataNode: string(primary.Id())}
			vg := NewDefaultVolumeGrowth()
			stop, done := make(chan struct{}), make(chan struct{})
			if mode == "changing" {
				go func() {
					defer close(done)
					for {
						select {
						case <-stop:
							return
						default:
						}
						topo.SetDataNodeMaintenanceMode(secondary, true)
						runtime.Gosched()
						topo.SetDataNodeMaintenanceMode(secondary, false)
						runtime.Gosched()
					}
				}()
			} else {
				topo.SetDataNodeMaintenanceMode(secondary, mode == "always_maintenance_control")
				close(done)
			}
			defer func() { close(stop); <-done }()
			limit, success := 100000, 0
			if mode != "changing" {
				limit = 20
			}
			deadline := time.Now().Add(8 * time.Second)
			for attempt := 0; attempt < limit && time.Now().Before(deadline); attempt++ {
				vg.accessLock.Lock()
				servers, reservation, selectionErr := vg.findEmptySlotsForOneVolume(topo, option, true)
				if reservation != nil {
					reservation.releaseAllReservations()
				}
				vg.accessLock.Unlock()
				if selectionErr == nil {
					success++
					if len(servers) != rp.GetCopyCount() {
						t.Fatalf("attempt=%d successful selection returned %d servers, policy=%s needs%d; prior successes=%d", attempt, len(servers), rp, rp.GetCopyCount(), success-1)
					}
					if mode == "always_maintenance_control" {
						t.Fatal("permanent maintenance control incorrectly selected replicas")
					}
				} else if mode == "always_available_control" {
					t.Fatalf("healthy control failed: %v", selectionErr)
				}
			}
			t.Logf("successful_full_selections=%d", success)
		})
	}
}
