package topology

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// A disconnect can unlink a server while a scan still holds it from a layout
// lookup, so the scan can meet a server that has no rack or data center.
func TestLayoutSkipsDetachedServer(t *testing.T) {
	topo, vl := setupPickTest(t, `
{
  "dc1":{
    "rack1":{
      "server1":{
        "ip":"10.0.0.1",
        "volumes":[ {"id":1, "size":2000, "replication":"000"} ],
        "limit":10
      }
    }
  }
}
`, 10000)
	writables := vl.CloneWritableVolumes()
	if len(writables) != 1 {
		t.Fatalf("expected 1 writable volume, got %d", len(writables))
	}
	dn := vl.Lookup(needle.VolumeId(1))[0]
	dn.Parent().UnlinkChildNode(dn.Id())
	if len(vl.Lookup(needle.VolumeId(1))) != 1 {
		t.Fatal("the layout should still list the detached server")
	}

	noPanic := func(name string, check func(t *testing.T)) {
		t.Run(name, func(t *testing.T) {
			defer func() {
				if r := recover(); r != nil {
					t.Fatalf("panic: %v", r)
				}
			}()
			check(t)
		})
	}
	noPanic("growth by rack", func(t *testing.T) {
		if !vl.ShouldGrowVolumesByDcAndRack(&writables, "dc1", "rack1") {
			t.Error("a detached server should not count as a writable location")
		}
	})
	noPanic("growth plan", func(t *testing.T) {
		vl.PlanRackAwareGrowth(topo.ListDCAndRacks(), 0, 1)
	})
	for name, option := range map[string]*VolumeGrowOption{
		"data center": {DataCenter: "dc1"},
		"rack":        {Rack: "rack1"},
		"data node":   {DataNode: "server1"},
	} {
		noPanic("growth within "+name, func(t *testing.T) {
			if !vl.ShouldGrowVolumesWithinLocation(option) {
				t.Error("a detached server should not count as a writable location")
			}
		})
		noPanic("pick within "+name, func(t *testing.T) {
			if vid, _, _, _, err := vl.PickForWrite(1, option); err == nil {
				t.Errorf("picked volume %d on a detached server", vid)
			}
		})
	}
}
