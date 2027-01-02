package topology

import (
	"testing"
	"time"
)

func TestVacuumIsLeftToThePluginForALease(t *testing.T) {
	topo := &Topology{}
	topo.DisableVacuumByPlugin()
	if !topo.IsVacuumDisabled() {
		t.Fatal("the plugin has the vacuum")
	}
	// the admin server is gone, or lost its worker to another one
	topo.vacuumLeftToPluginUntil.Store(time.Now().Add(-time.Second).UnixNano())
	if topo.IsVacuumDisabled() {
		t.Fatal("the lease has ended")
	}
	topo.DisableVacuumByPlugin()
	topo.EnableVacuumByPlugin()
	if topo.IsVacuumDisabled() {
		t.Fatal("the plugin gave the vacuum back")
	}
}
