package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// clusterSpecNodes renders the cluster-spec ConfigMap and returns its nodes,
// or the template's refusal.
func clusterSpecNodes(t *testing.T, edit func(node map[string]any)) ([]map[string]any, string) {
	t.Helper()
	docs, refused := renderChart(t, "cluster-spec-configmap.yaml", func(v map[string]any) {
		nodes := v["blockNodes"].([]any)
		edit(nodes[0].(map[string]any))
	}, nil)
	if refused != "" {
		return nil, refused
	}
	data := docs[0]["data"].(map[string]any)["cluster-spec.yaml"].(string)
	var spec struct {
		Nodes []map[string]any `yaml:"nodes"`
	}
	if err := yaml.Unmarshal([]byte(data), &spec); err != nil {
		t.Fatalf("cluster-spec.yaml: %v\n%s", err, data)
	}
	return spec.Nodes, ""
}

// A node's control port is blockNodes[].controlPort, the key the template,
// the cluster spec generator (sw-block's controlPort) and the docs use. It
// renders into ctrl_addr.
func TestChartClusterSpecRendersControlPort(t *testing.T) {
	nodes, refused := clusterSpecNodes(t, func(n map[string]any) {
		delete(n, "ctrlPort")
		n["controlPort"] = 19202
	})
	if refused != "" {
		t.Fatalf("refused: %s", refused)
	}
	if got := nodes[0]["ctrl_addr"]; got != "127.0.0.1:19202" {
		t.Fatalf("ctrl_addr %v, want 127.0.0.1:19202", got)
	}
}

// blockNodes[].ctrlPort is not a key: a value set under it is refused by
// name, never silently dropped. The old chart read only controlPort, so the
// refusal says to remove ctrlPort and names the port the node actually used:
// its controlPort when set, otherwise the default 19102.
func TestChartClusterSpecRefusesCtrlPort(t *testing.T) {
	for _, tc := range []struct {
		name        string
		ctrlPort    int
		controlPort int // 0 = not set
		usedPort    string
	}{
		{"legacy key only", 19202, 0, "19102"},
		{"legacy key only, the default copied", 19102, 0, "19102"},
		{"both keys, unequal", 19202, 19300, "19300"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			nodes, refused := clusterSpecNodes(t, func(n map[string]any) {
				delete(n, "controlPort")
				if tc.controlPort != 0 {
					n["controlPort"] = tc.controlPort
				}
				n["ctrlPort"] = tc.ctrlPort
			})
			if refused == "" {
				t.Fatalf("blockNodes[].ctrlPort rendered without a refusal: ctrl_addr %v", nodes[0]["ctrl_addr"])
			}
			if !strings.Contains(refused, "ctrlPort") || !strings.Contains(refused, "remove it") {
				t.Fatalf("refusal %q does not say to remove ctrlPort", refused)
			}
			if !strings.Contains(refused, "control port is "+tc.usedPort) {
				t.Fatalf("refusal %q does not name the port the node used, %s", refused, tc.usedPort)
			}
			if tc.controlPort != 0 && strings.Contains(refused, "19102 used") {
				t.Fatalf("refusal %q claims 19102 was used although controlPort %d was set", refused, tc.controlPort)
			}
		})
	}
}

// After the migration (ctrlPort removed), the node keeps the port it had: its
// controlPort when set, otherwise the default 19102.
func TestChartClusterSpecKeepsThePortAfterCtrlPortIsRemoved(t *testing.T) {
	for _, tc := range []struct {
		controlPort int
		want        string
	}{{19300, "127.0.0.1:19300"}, {0, "127.0.0.1:19102"}} {
		nodes, refused := clusterSpecNodes(t, func(n map[string]any) {
			delete(n, "controlPort")
			delete(n, "ctrlPort")
			if tc.controlPort != 0 {
				n["controlPort"] = tc.controlPort
			}
		})
		if refused != "" {
			t.Fatalf("controlPort %d: refused: %s", tc.controlPort, refused)
		}
		if got := nodes[0]["ctrl_addr"]; got != tc.want {
			t.Fatalf("controlPort %d: ctrl_addr %v, want %s", tc.controlPort, got, tc.want)
		}
	}
}

// The chart's own values and schema name the control port controlPort only.
func TestChartValuesAndSchemaNameControlPortOnly(t *testing.T) {
	chart := filepath.Join("..", "..", "charts", "seaweed-block")
	raw, err := os.ReadFile(filepath.Join(chart, "values.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	var values struct {
		BlockNodes []map[string]any `yaml:"blockNodes"`
	}
	if err := yaml.Unmarshal(raw, &values); err != nil {
		t.Fatal(err)
	}
	for i, n := range values.BlockNodes {
		if _, ok := n["ctrlPort"]; ok {
			t.Errorf("values.yaml blockNodes[%d] sets ctrlPort, which the template does not read", i)
		}
	}
	raw, err = os.ReadFile(filepath.Join(chart, "values.schema.json"))
	if err != nil {
		t.Fatal(err)
	}
	var schema struct {
		Properties struct {
			BlockNodes struct {
				Items struct {
					Properties map[string]any `json:"properties"`
				} `json:"items"`
			} `json:"blockNodes"`
		} `json:"properties"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatal(err)
	}
	props := schema.Properties.BlockNodes.Items.Properties
	if _, ok := props["controlPort"]; !ok {
		t.Error("values.schema.json blockNodes items lack controlPort")
	}
	if _, ok := props["ctrlPort"]; ok {
		t.Error("values.schema.json accepts blockNodes[].ctrlPort, which the template does not read")
	}
}
