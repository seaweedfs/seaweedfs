package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/ops"
)

// The chart's layout: the PVC in an application namespace, its holder in the
// Helm release namespace.
func stubHolderNamespace(t *testing.T, holderNamespace string) {
	t.Helper()
	old := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                                          cmdSinglePVCListJSON,
		"kubectl get pv -o json":                                                      cmdSinglePVListJSON,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":                 `{"items":[]}`,
		"kubectl -n " + holderNamespace + " get deploy -l app=sw-blockvolume -o json": cmdSingleDeploymentListJSON,
	})
	t.Cleanup(func() { opsInventoryRunCommand = old })
}

func TestOpsInventoryFindsHoldersInTheReleaseNamespace(t *testing.T) {
	for _, tc := range []struct {
		name, env, holderNamespace string
		args                       []string
	}{
		{"the chart's default", "", "kube-system", nil},
		{"SW_BLOCK_HELM_NAMESPACE", "sw-system", "sw-system", nil},
		{"the flag wins over the environment", "sw-system", "blocks", []string{"--holder-namespace", "blocks"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SW_BLOCK_HELM_NAMESPACE", tc.env)
			stubHolderNamespace(t, tc.holderNamespace)
			var stdout, stderr bytes.Buffer
			code := runOpsInventory(append([]string{"--namespace", "default", "--out", t.TempDir()}, tc.args...), &stdout, &stderr)
			if code != ops.VolumeStatusExitOK || strings.Contains(stdout.String(), "generated_deployment_missing") || !strings.Contains(stdout.String(), "observed=1") {
				t.Fatalf("exit=%d, want %d with one observed replica\nstdout: %s\nstderr: %s", code, ops.VolumeStatusExitOK, stdout.String(), stderr.String())
			}
		})
	}
}

// Every command that collects a live inventory takes the same flag.
func TestLiveObservationCommandsFindHoldersInTheReleaseNamespace(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	stubHolderNamespace(t, "blocks")
	flags := []string{"--namespace", "default", "--holder-namespace", "blocks"}
	missing := func(t *testing.T, cluster ops.ClusterEvidence) {
		t.Helper()
		raw, err := ops.MarshalObservationJSON(cluster)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(raw), "pvc-live") || strings.Contains(string(raw), "generated_deployment_missing") {
			t.Fatalf("want pvc-live with its holder found: %s", raw)
		}
	}
	t.Run("cluster", func(t *testing.T) {
		var stderr bytes.Buffer
		cluster, _, code := loadObservationCluster("sw-block ops cluster", flags, &stderr)
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("exit=%d stderr=%s", code, stderr.String())
		}
		missing(t, cluster)
	})
	t.Run("volume", func(t *testing.T) {
		var stderr bytes.Buffer
		cluster, _, code := loadObservationVolume("sw-block ops explain", append(append([]string{"volume"}, flags...), "pvc-live"), &stderr)
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("exit=%d stderr=%s", code, stderr.String())
		}
		missing(t, cluster)
	})
	t.Run("report", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		if code := runOpsReport(append([]string{"--out", t.TempDir()}, flags...), &stdout, &stderr); code == ops.VolumeStatusExitInvalid || strings.Contains(stdout.String()+stderr.String(), "generated_deployment_missing") {
			t.Fatalf("exit=%d\nstdout: %s\nstderr: %s", code, stdout.String(), stderr.String())
		}
	})
}

// Without permission to list the holder namespace the holders are unknown: no
// command may answer as if it had looked.
func TestLiveObservationCommandsFailWhenTheHolderNamespaceCannotBeListed(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "")
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	old := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{ // kube-system is not stubbed: the list fails
		"kubectl -n default get pvc -o json":                          cmdSinglePVCListJSON,
		"kubectl get pv -o json":                                      cmdSinglePVListJSON,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	t.Cleanup(func() { opsInventoryRunCommand = old })
	for _, tc := range []struct {
		name string
		run  func(stdout, stderr *bytes.Buffer) int
	}{
		{"inventory", func(stdout, stderr *bytes.Buffer) int {
			return runOpsInventory([]string{"--out", t.TempDir()}, stdout, stderr)
		}},
		{"cluster", func(stdout, stderr *bytes.Buffer) int { return runOpsCluster(nil, stdout, stderr) }},
		{"volumes", func(stdout, stderr *bytes.Buffer) int { return runOpsVolumes(nil, stdout, stderr) }},
		{"explain volume", func(stdout, stderr *bytes.Buffer) int {
			return runOpsExplain([]string{"volume", "pvc-live"}, stdout, stderr)
		}},
		{"report", func(stdout, stderr *bytes.Buffer) int {
			return runOpsReport([]string{"--out", t.TempDir()}, stdout, stderr)
		}},
		{"dashboard", func(stdout, stderr *bytes.Buffer) int {
			return runOpsDashboard([]string{"--listen", "never-reached", "--serve-duration", "1ms"}, stdout, stderr)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			if code := tc.run(&stdout, &stderr); code != ops.VolumeStatusExitInvalid || !strings.Contains(stderr.String(), "namespace=kube-system") {
				t.Fatalf("exit=%d, want %d and an error that names namespace=kube-system\nstdout: %s\nstderr: %s", code, ops.VolumeStatusExitInvalid, stdout.String(), stderr.String())
			}
		})
	}
}
