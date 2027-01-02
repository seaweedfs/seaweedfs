package tests

import (
	"slices"
	"testing"
)

// A release with the filers and gateways of one group joins the masters of another release.
func TestFilerGroupRelease(t *testing.T) {
	_, documents := render(t, "global.seaweedfs.masterServer=cluster-master.storage:9333", "master.enabled=false", "volume.enabled=false",
		"filer.filerGroup=east", "filer.replicas=3", "s3.enabled=true")
	flags := commandFlags(t, documents, "StatefulSet", "vector-test-seaweedfs-filer")
	for _, want := range []string{"-filerGroup=east", "-master=cluster-master.storage:9333"} {
		if !slices.Contains(flags, want) {
			t.Errorf("filer has no %s in %q", want, flags)
		}
	}
	for _, item := range firstContainer(findDocument(documents, "StatefulSet", "vector-test-seaweedfs-filer"))["env"].([]interface{}) {
		// weed shell in the pod reads this one.
		if env := item.(map[string]interface{}); env["name"] == "WEED_CLUSTER_SW_MASTER" && env["value"] != "cluster-master.storage:9333" {
			t.Errorf("WEED_CLUSTER_SW_MASTER is %v", env["value"])
		}
	}
	for _, component := range []string{"master", "volume", "admin"} {
		if findDocument(documents, "StatefulSet", "vector-test-seaweedfs-"+component) != nil {
			t.Errorf("the release has a %s", component)
		}
	}
}
