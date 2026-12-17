package nvme

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// Durable-fault obligation 3: after an operator clear
// the device identity changes with the target name, so no host merges the
// new namespace into a survivor's device (NGUID, EUI-64 and serial).
// Generation 0 keeps today's identity.
func TestObligation3NVMeIdentityCarriesTheGeneration(t *testing.T) {
	const prefix, vol = "nqn.2026-05.io.seaweedfs", "v1"
	g0, g1 := lifecycle.TargetNameAt(prefix, vol, 0), lifecycle.TargetNameAt(prefix, vol, 1)
	if nguidFromIdentity(g0, vol) == nguidFromIdentity(g1, vol) {
		t.Fatal("the NGUID is the same across generations")
	}
	if serialFromIdentityNVMe(g0, vol) != serialFromVolumeIDNVMe(vol) {
		t.Fatal("generation 0 changed the NVMe serial")
	}
	if serialFromIdentityNVMe(g0, vol) == serialFromIdentityNVMe(g1, vol) {
		t.Fatal("the NVMe serial is the same across generations")
	}
}
