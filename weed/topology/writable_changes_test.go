package topology

import (
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func takeWritableChanges(t *testing.T, topo *Topology) (unwritable, writable map[string][]uint32) {
	t.Helper()
	select {
	case <-topo.WritableChanged():
	default:
		t.Fatal("a writable list change was not signalled")
	}
	unwritable, writable = make(map[string][]uint32), make(map[string][]uint32)
	for _, location := range topo.TakeWritableChanges() {
		if location.Url == "" {
			t.Errorf("a change was told without its server: %+v", location)
		}
		if len(location.UnwritableVids) > 0 {
			unwritable[location.Url] = location.UnwritableVids
		}
		if len(location.WritableVids) > 0 {
			writable[location.Url] = location.WritableVids
		}
	}
	return unwritable, writable
}

func registerWritableChangeVolume(t *testing.T) (*Topology, *DataNode, *VolumeLayout) {
	t.Helper()
	topo, dn, vl := sizeTrackingLayout(t)
	topo.SyncDataNodeRegistration([]*master_pb.VolumeInformationMessage{sizeTrackingVolume(1, 1000, false)}, dn)
	if !slices.Contains(vl.CloneWritableVolumes(), 1) {
		t.Fatal("the volume did not become writable")
	}
	if _, writable := takeWritableChanges(t, topo); !slices.Equal(writable[dn.Url()], []uint32{1}) {
		t.Fatalf("a volume joining the writable list was not told as writable: %v", writable)
	}
	return topo, dn, vl
}

func TestWritableChangesOnMaintenanceMode(t *testing.T) {
	topo, dn, _ := registerWritableChangeVolume(t)

	topo.SetDataNodeMaintenanceMode(dn, true)
	unwritable, writable := takeWritableChanges(t, topo)
	if !slices.Equal(unwritable[dn.Url()], []uint32{1}) || len(writable) != 0 {
		t.Fatalf("maintenance mode: unwritable %v writable %v, want only volume 1 unwritable", unwritable, writable)
	}

	topo.SetDataNodeMaintenanceMode(dn, false)
	unwritable, writable = takeWritableChanges(t, topo)
	if len(unwritable) != 0 || !slices.Equal(writable[dn.Url()], []uint32{1}) {
		t.Fatalf("maintenance over: unwritable %v writable %v, want only volume 1 writable", unwritable, writable)
	}
}

func TestWritableChangesOnVacuumDrain(t *testing.T) {
	topo, dn, vl := registerWritableChangeVolume(t)

	vl.DrainAndRemoveFromWritable(1)
	if unwritable, _ := takeWritableChanges(t, topo); !slices.Equal(unwritable[dn.Url()], []uint32{1}) {
		t.Fatalf("a vacuum drain was not told as unwritable: %v", unwritable)
	}
}

func TestWritableChangesOnEagerFullRemoval(t *testing.T) {
	topo, dn, vl := registerWritableChangeVolume(t)

	if !vl.RecordAssign(needle.VolumeId(1), int64(32*1024)) {
		t.Fatal("the assignment did not fill the volume")
	}
	if unwritable, _ := takeWritableChanges(t, topo); !slices.Equal(unwritable[dn.Url()], []uint32{1}) {
		t.Fatalf("a volume filled by an assignment was not told as unwritable: %v", unwritable)
	}
}

// A volume that left and rejoined before the clients were told is told as
// both, so what they drew on it before it left is still dropped.
func TestWritableChangesKeepLeaveBeforeRejoin(t *testing.T) {
	topo, dn, _ := registerWritableChangeVolume(t)

	topo.SetDataNodeMaintenanceMode(dn, true)
	topo.SetDataNodeMaintenanceMode(dn, false)
	unwritable, writable := takeWritableChanges(t, topo)
	if !slices.Equal(unwritable[dn.Url()], []uint32{1}) || !slices.Equal(writable[dn.Url()], []uint32{1}) {
		t.Fatalf("unwritable %v writable %v, want volume 1 in both", unwritable, writable)
	}

	topo.SetDataNodeMaintenanceMode(dn, true)
	topo.SetDataNodeMaintenanceMode(dn, false)
	topo.SetDataNodeMaintenanceMode(dn, true)
	unwritable, writable = takeWritableChanges(t, topo)
	if !slices.Equal(unwritable[dn.Url()], []uint32{1}) || len(writable) != 0 {
		t.Fatalf("unwritable %v writable %v, want volume 1 unwritable only", unwritable, writable)
	}
}

// A server re-registering under the same id changes its address while the
// changes and the client snapshot read it.
func TestWritableChangesReadAddressUnderRackLock(t *testing.T) {
	topo, dn, _ := registerWritableChangeVolume(t)
	rack := dn.GetRack()
	ip, port, grpcPort := dn.Ip, dn.Port, dn.GrpcPort

	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			rack.GetOrCreateDataNode(ip, port, grpcPort+i%2, "public"+string(rune('a'+i%2)), "", map[string]uint32{"": 100})
		}
	}()
	for i := 0; i < 200; i++ {
		topo.SetDataNodeMaintenanceMode(dn, i%2 == 0)
		topo.TakeWritableChanges()
		topo.ToVolumeLocations()
	}
	<-done
}
