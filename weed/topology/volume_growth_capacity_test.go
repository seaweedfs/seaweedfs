package topology

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// The public growth method holds its real accessLock. Concurrent maintenance
// uses the same topology method called by the heartbeat handler. ID allocation
// is disabled after selection to keep this experiment local and side-effect free.
func TestVolumeGrowthDuringMaintenance(t *testing.T) {
	for _, placement := range []string{"010", "100"} {
		for _, mode := range []string{"changing", "always_available_control", "always_maintenance_control"} {
			t.Run(placement+"/"+mode, func(t *testing.T) {
				topo := NewTopology("growth-capacity", sequence.NewMemorySequencer(), 32*1024, 5, false)
				topo.SetMetaReadOnly(true)
				dc1, rack1 := NewDataCenter("dc1"), NewRack("rack1")
				topo.LinkChildNode(dc1)
				dc1.LinkChildNode(rack1)
				primary := addMaintenanceTestNode(rack1, "primary", 10)
				rack2 := NewRack("rack2")
				if placement == "010" {
					dc1.LinkChildNode(rack2)
				} else {
					dc2 := NewDataCenter("dc2")
					topo.LinkChildNode(dc2)
					dc2.LinkChildNode(rack2)
				}
				secondary := addMaintenanceTestNode(rack2, "secondary", 10)
				rp, err := super_block.NewReplicaPlacementFromString(placement)
				if err != nil {
					t.Fatal(err)
				}
				option := &VolumeGrowOption{ReplicaPlacement: rp, DiskType: types.HardDriveType, DataCenter: "dc1", Rack: "rack1", DataNode: string(primary.Id())}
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
				limit := 20
				if mode == "changing" {
					limit = 10000
				}
				deadline := time.Now().Add(5 * time.Second)
				for attempt := 0; attempt < limit && time.Now().Before(deadline); attempt++ {
					var caught any
					var stack []byte
					func() {
						defer func() {
							if caught = recover(); caught != nil {
								stack = debug.Stack()
							}
						}()
						_, err = vg.GrowByCountAndType(nil, 1, option, topo)
					}()
					if caught != nil {
						t.Logf("attempt=%d panic=%v\n%s", attempt, caught, stack)
						if !strings.Contains(fmt.Sprint(caught), "invalid argument to Int64N") {
							t.Fatalf("unexpected panic, not the candidate: %v", caught)
						}
						t.Fatalf("public growth panicked when concurrent maintenance removed capacity: %v", caught)
					}
					if err == nil {
						t.Fatal("read-only allocation fixture unexpectedly succeeded")
					}
					if mode == "always_available_control" && !strings.Contains(err.Error(), "volume growth disabled") {
						t.Fatalf("healthy control did not complete selection: %v", err)
					}
					if mode == "always_maintenance_control" && strings.Contains(err.Error(), "volume growth disabled") {
						t.Fatal("maintenance control incorrectly completed selection")
					}
				}
			})
		}
	}
}
