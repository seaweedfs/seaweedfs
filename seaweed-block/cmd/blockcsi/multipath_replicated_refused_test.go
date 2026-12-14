package main

import (
	"strings"
	"testing"
)

// The chart refuses to render the multipath and mounted NVMe reconnect
// switches together with a replicated storage class.
func TestChartRefusesMultipathSwitchesForAReplicatedStorageClass(t *testing.T) {
	helpers := g15dReadFile(t, "charts", "seaweed-block", "templates", "_helpers.tpl")
	for _, want := range []string{
		`define "seaweed-block.refuseMultipathForReplicatedVolumes"`,
		"gt (int .Values.storageClass.replicationFactor) 1",
		".Values.stage2Multipath.enabled",
		".Values.csiNode.nvmeReconnect.enabled",
		"fail ",
	} {
		if !strings.Contains(helpers, want) {
			t.Fatalf("_helpers.tpl missing %q", want)
		}
	}
	for _, name := range []string{"csi-controller.yaml", "csi-node.yaml"} {
		tpl := g15dReadFile(t, "charts", "seaweed-block", "templates", name)
		if !strings.Contains(tpl, `include "seaweed-block.refuseMultipathForReplicatedVolumes" .`) {
			t.Fatalf("%s does not apply the replicated-volume multipath refusal", name)
		}
	}
}
