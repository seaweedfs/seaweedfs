package iscsi

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// Durable-fault obligation 3: after an operator clear
// the device identity (VPD 0x83 NAA, so the host's WWID, and the VPD 0x80
// serial) changes with the target name; today both derive from the volume id
// alone, so a renamed target still looks like the old device. Generation 0
// keeps today's identity.
func TestObligation3ISCSIIdentityCarriesTheGeneration(t *testing.T) {
	const prefix, vol = "iqn.2026-05.io.seaweedfs", "v1"
	g0, g1 := lifecycle.TargetNameAt(prefix, vol, 0), lifecycle.TargetNameAt(prefix, vol, 1)
	if naaFromIdentity(g0, vol) != naaFromVolumeID(vol) || serialFromIdentity(g0, vol) != serialFromVolumeID(vol) {
		t.Fatal("generation 0 changed the iSCSI identity")
	}
	if naaFromIdentity(g0, vol) == naaFromIdentity(g1, vol) {
		t.Fatal("the VPD 0x83 NAA (the host's WWID) is the same across generations")
	}
	if serialFromIdentity(g0, vol) == serialFromIdentity(g1, vol) {
		t.Fatal("the VPD 0x80 serial is the same across generations")
	}
}
