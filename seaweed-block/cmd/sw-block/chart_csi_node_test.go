package main

import (
	"fmt"
	"testing"
)

// The node plugin mounts the volumes of a node's pods, and unmounts them when
// the pods end: it runs on every Linux node, whatever its taints, and is the
// last to be evicted. The values can say otherwise.
func TestChartKeepsTheCSINodePluginOnEveryNode(t *testing.T) {
	placement := func(edit func(csiNode map[string]any)) string {
		t.Helper()
		docs := renderChartTemplate(t, "csi-node.yaml", func(v map[string]any) { edit(v["csiNode"].(map[string]any)) })
		pod := docs[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		return fmt.Sprintf("tolerations %v, class %#v", pod["tolerations"], pod["priorityClassName"])
	}
	if got, want := placement(func(map[string]any) {}), `tolerations [map[operator:Exists]], class "system-node-critical"`; got != want {
		t.Errorf("the chart's values: %s, want %s", got, want)
	}
	got := placement(func(csiNode map[string]any) {
		csiNode["tolerations"], csiNode["priorityClassName"] = []any{map[string]any{"key": "gpu", "operator": "Exists"}}, "100"
	})
	if want := `tolerations [map[key:gpu operator:Exists]], class "100"`; got != want {
		t.Errorf("other values: %s, want %s", got, want)
	}
	got = placement(func(csiNode map[string]any) { csiNode["tolerations"], csiNode["priorityClassName"] = []any{}, "" })
	if want := "tolerations <nil>, class <nil>"; got != want {
		t.Errorf("empty values: %s, want %s", got, want)
	}
}

// It tolerates the taint that keeps Linux pods off a Windows node, so its
// selector has to.
func TestChartKeepsTheCSINodePluginOffWindowsNodes(t *testing.T) {
	docs := renderChartTemplate(t, "csi-node.yaml", func(map[string]any) {})
	pod := docs[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
	if got, want := fmt.Sprint(pod["nodeSelector"]), "map[kubernetes.io/os:linux]"; got != want {
		t.Errorf("nodeSelector %s, want %s", got, want)
	}
}
