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
// name, never silently dropped for the default 19102.
func TestChartClusterSpecRefusesCtrlPort(t *testing.T) {
	nodes, refused := clusterSpecNodes(t, func(n map[string]any) {
		delete(n, "controlPort")
		n["ctrlPort"] = 19202
	})
	if refused == "" {
		t.Fatalf("blockNodes[].ctrlPort 19202 rendered without a refusal: ctrl_addr %v", nodes[0]["ctrl_addr"])
	}
	if !strings.Contains(refused, "controlPort") || !strings.Contains(refused, "ctrlPort") {
		t.Fatalf("refusal %q does not name ctrlPort and controlPort", refused)
	}
	// An operator upgrading learns what was running before the refusal.
	if !strings.Contains(refused, "ignored and 19102 used") {
		t.Fatalf("refusal %q does not say the default 19102 was used", refused)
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
