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
