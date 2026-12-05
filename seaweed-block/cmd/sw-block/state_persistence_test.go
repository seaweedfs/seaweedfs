package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/ops"
)

// Generated blockvolume state persists on the node by default; ephemeral is
// an explicit opt-in, and every surface of it (the chart's values comment,
// its install notes, generate-helm-values' output and cluster status) says
// the same one sentence. Generated values pin blockmaster with its state
// path, and ephemeral values set the path empty instead of inheriting the
// chart's default.
func TestEphemeralStateIsAnOptInThatSaysItLosesData(t *testing.T) {
	sentence := master.EphemeralStateMessage
	values, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"stateHostPath: /var/lib/sw-block/k8s/master", "mode: hostpath", "acknowledgeEphemeralDataLoss: false", sentence} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("chart values lack %q", want)
		}
	}
	notes, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "templates", "NOTES.txt"))
	if err != nil || !strings.Contains(string(notes), sentence) {
		t.Fatalf("install notes lack the ephemeral sentence: %v", err)
	}
	tmpl, err := os.ReadFile(filepath.Join("..", "..", "charts", "seaweed-block", "templates", "blockmaster.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`index (.Values.blockmaster.nodeSelector | default dict) "kubernetes.io/hostname"`, "acknowledgeEphemeralDataLoss", `lookup "apps/v1" "Deployment"`} {
		if !strings.Contains(string(tmpl), want) {
			t.Fatalf("blockmaster template lacks %q", want)
		}
	}

	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()
	gen := func(extra ...string) (string, string) {
		t.Helper()
		var stdout, stderr bytes.Buffer
		path := filepath.Join(t.TempDir(), "values.yaml")
		args := append([]string{"ops", "generate-helm-values", "--out", path, "--target-node", "node-b", "--node-limit", "1",
			"--image", "ghcr.io/seaweedfs/seaweed-block:sha-test", "--csi-image", "ghcr.io/seaweedfs/seaweed-block-csi:sha-test"}, extra...)
		if code := run(args, &stdout, &stderr); code != ops.VolumeStatusExitOK {
			t.Fatalf("generate %v: %d %s", extra, code, stderr.String())
		}
		v, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return stdout.String(), string(v)
	}
	out, vals := gen()
	if !strings.Contains(out, "restart_persistence_mode=hostpath") || !strings.Contains(out, "master_state_hostpath=/var/lib/sw-block/k8s/master") || !strings.Contains(out, "volume_state_hostpath=/var/lib/sw-block/k8s/volumes") || strings.Contains(out, sentence) {
		t.Fatalf("default generate output:\n%s", out)
	}
	if !strings.Contains(vals, "stateHostPath: /var/lib/sw-block/k8s/master") || !strings.Contains(vals, "stateHostPath: /var/lib/sw-block/k8s/volumes") || !strings.Contains(vals, "kubernetes.io/hostname: node-b") {
		t.Fatalf("default values do not pin blockmaster with its state path:\n%s", vals)
	}
	out, vals = gen("--restart-persistence", "ephemeral")
	if !strings.Contains(out, "restart_persistence_mode=ephemeral") || !strings.Contains(out, "warning="+sentence) {
		t.Fatalf("ephemeral generate output lacks the sentence:\n%s", out)
	}
	if !strings.Contains(vals, `stateHostPath: ""`) {
		t.Fatalf("ephemeral values must set the state path empty, never inherit the chart's hostpath default:\n%s", vals)
	}
}
