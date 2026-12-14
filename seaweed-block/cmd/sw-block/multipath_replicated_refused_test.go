package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
)

func TestOpsGenerateHelmValuesRefusesMultipathForAReplicatedStorageClass(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", filepath.Join(t.TempDir(), "values.yaml"),
		"--replication-factor", "2",
		"--stage2-multipath",
		"--image", "ghcr.io/seaweedfs/seaweed-block:sha-test",
		"--csi-image", "ghcr.io/seaweedfs/seaweed-block-csi:sha-test",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d, want %d (refused); stderr=%s", code, ops.VolumeStatusExitInvalid, stderr.String())
	}
	if !strings.Contains(stderr.String(), "--stage2-multipath") {
		t.Fatalf("refusal must name the flag; stderr=%s", stderr.String())
	}
}

func TestChartRefusesMultipathSwitchesForAReplicatedStorageClass(t *testing.T) {
	set := func(rf int, multipath, reconnect bool) func(map[string]any) {
		return func(v map[string]any) {
			v["storageClass"].(map[string]any)["replicationFactor"] = rf
			v["stage2Multipath"].(map[string]any)["enabled"] = multipath
			v["csiNode"].(map[string]any)["nvmeReconnect"].(map[string]any)["enabled"] = reconnect
		}
	}
	for _, name := range []string{"csi-controller.yaml", "csi-node.yaml"} {
		for _, tc := range []struct{ multipath, reconnect bool }{{true, false}, {false, true}} {
			if _, refused := renderChartText(t, name, set(3, tc.multipath, tc.reconnect), nil); !strings.Contains(refused, "replicationFactor > 1") {
				t.Fatalf("%s with replicationFactor 3, stage2Multipath=%v, nvmeReconnect=%v rendered (refusal %q)", name, tc.multipath, tc.reconnect, refused)
			}
		}
		if _, refused := renderChartText(t, name, set(1, true, true), nil); refused != "" {
			t.Fatalf("%s with replicationFactor 1 refused: %s", name, refused)
		}
		if _, refused := renderChartText(t, name, set(3, false, false), nil); refused != "" {
			t.Fatalf("%s with replicationFactor 3 and both switches off refused: %s", name, refused)
		}
	}
}
