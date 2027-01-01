package main

import "testing"

// kubelet tells the node plugin where to mount a volume with a path of the
// node. The plugin's container must have kubelet's directory at that very path:
// a mount anywhere else stays in the container, and the pod gets an empty
// directory of the node's disk in place of its volume.
func TestChartMountsTheKubeletDirectoryWhereItIsOnTheNode(t *testing.T) {
	for _, dir := range []string{"/var/lib/kubelet", "/data/kubelet"} {
		docs := renderChartTemplate(t, "csi-node.yaml", func(v map[string]any) { v["csiNode"].(map[string]any)["kubeletPath"] = dir })
		pod := docs[0]["spec"].(map[string]any)["template"].(map[string]any)["spec"].(map[string]any)
		var onNode, inContainer, propagation any
		for _, v := range pod["volumes"].([]any) {
			if v := v.(map[string]any); v["name"] == "kubelet-dir" {
				onNode = v["hostPath"].(map[string]any)["path"]
			}
		}
		for _, m := range pod["containers"].([]any)[0].(map[string]any)["volumeMounts"].([]any) {
			if m := m.(map[string]any); m["name"] == "kubelet-dir" {
				inContainer, propagation = m["mountPath"], m["mountPropagation"]
			}
		}
		if onNode != dir || inContainer != dir || propagation != "Bidirectional" {
			t.Errorf("kubeletPath %s: the node's %v is at %v in the container (%v)", dir, onNode, inContainer, propagation)
		}
	}
}
