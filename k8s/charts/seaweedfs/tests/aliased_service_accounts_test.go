package tests

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"go.yaml.in/yaml/v3"
)

func TestAliasedServiceAccounts(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	chartPath, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	chartYAML, err := os.ReadFile(filepath.Join(chartPath, "Chart.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var chart struct {
		Version string
	}
	if err := yaml.Unmarshal(chartYAML, &chart); err != nil {
		t.Fatal(err)
	}

	dir := t.TempDir()
	parent := fmt.Sprintf(`apiVersion: v2
name: pair
version: 0.1.0
dependencies:
- name: seaweedfs
  alias: east
  version: %s
  repository: file://%s
- name: seaweedfs
  alias: west
  version: %s
  repository: file://%s
`, chart.Version, chartPath, chart.Version, chartPath)
	if err := os.WriteFile(filepath.Join(dir, "Chart.yaml"), []byte(parent), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("helm", "dependency", "build", dir)
	cmd.Env = append(os.Environ(), "HELM_CONFIG_HOME="+filepath.Join(dir, "config"), "HELM_CACHE_HOME="+filepath.Join(dir, "cache"))
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("helm dependency build: %v\n%s", err, output)
	}

	for _, monitoring := range []bool{false, true} {
		t.Run(fmt.Sprintf("monitoring=%t", monitoring), func(t *testing.T) {
			_, documents := renderManifests(t, "template", "testpair", dir, "-n", "lab",
				"--set", "east.global.seaweedfs.serviceAccountName=sw-east,west.global.seaweedfs.serviceAccountName=sw-west",
				"--set", fmt.Sprintf("global.seaweedfs.monitoring.enabled=%t", monitoring))
			seen := make(map[[3]interface{}]bool)
			for _, document := range documents {
				metadata := document["metadata"].(map[string]interface{})
				key := [3]interface{}{document["kind"], metadata["namespace"], metadata["name"]}
				if seen[key] {
					t.Errorf("duplicate resource %v", key)
				}
				seen[key] = true
			}
			for _, alias := range []string{"east", "west"} {
				account := "sw-" + alias
				if !seen[[3]interface{}{"ServiceAccount", "lab", account}] {
					t.Errorf("missing ServiceAccount lab/%s", account)
				}
				for _, component := range []string{"master", "filer", "volume"} {
					name := "testpair-" + alias + "-" + component
					workload := findDocument(documents, "StatefulSet", name)
					if workload == nil {
						t.Fatalf("missing StatefulSet %s", name)
					}
					pod := workload["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
					if pod["serviceAccountName"] != account {
						t.Errorf("%s serviceAccountName = %v, want %s", name, pod["serviceAccountName"], account)
					}
				}
				name := "testpair-" + alias + "-rw-crb"
				binding := findDocument(documents, "ClusterRoleBinding", name)
				if binding == nil {
					t.Fatalf("missing ClusterRoleBinding %s", name)
				}
				subject := binding["subjects"].([]interface{})[0].(map[string]interface{})
				if subject["kind"] != "ServiceAccount" || subject["namespace"] != "lab" || subject["name"] != account {
					t.Errorf("%s subject = %v, want ServiceAccount lab/%s", name, subject, account)
				}
			}
		})
	}
}
