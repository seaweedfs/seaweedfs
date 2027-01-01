package main

import (
	"fmt"
	"testing"
)

// The CSI controller attaches the volume of a pod that comes to another node.
// With the chart's values a second one is there when the server of the first
// fails, on another server when there is one. Kubernetes before 1.27 does not
// know matchLabelKeys.
func TestChartRunsASecondCSIControllerOnAnotherServer(t *testing.T) {
	for minor, keys := range map[string]string{"26": "", "27": " matchLabelKeys:[pod-template-hash]", "31+": " matchLabelKeys:[pod-template-hash]"} {
		t.Run(minor, func(t *testing.T) { chartRunsASecondCSIController(t, minor, keys) })
	}
}

func chartRunsASecondCSIController(t *testing.T, minor, keys string) {
	docs := renderChartTemplate(t, "csi-controller.yaml", func(v map[string]any) { v["test kubeMinor"] = minor })
	spec := docs[0]["spec"].(map[string]any)
	if got := fmt.Sprint(spec["replicas"]); got != "2" {
		t.Errorf("replicas %s, want 2", got)
	}
	template := spec["template"].(map[string]any)
	pod := template["spec"].(map[string]any)
	app := template["metadata"].(map[string]any)["labels"].(map[string]any)["app"]
	want := fmt.Sprintf("[map[labelSelector:map[matchLabels:map[app:%v]]%s maxSkew:1 topologyKey:kubernetes.io/hostname whenUnsatisfiable:ScheduleAnyway]]", app, keys)
	if got := fmt.Sprint(pod["topologySpreadConstraints"]); got != want {
		t.Errorf("spread %s, want %s", got, want)
	}
	// Each of these works in one of the two pods only.
	for _, c := range pod["containers"].([]any) {
		c := c.(map[string]any)
		if name := c["name"]; name != "block-csi" && !containsArg(c["args"], "--leader-election=true") {
			t.Errorf("%v runs without an election", name)
		}
	}
}

func containsArg(args any, want string) bool {
	for _, a := range args.([]any) {
		if a == want {
			return true
		}
	}
	return false
}
