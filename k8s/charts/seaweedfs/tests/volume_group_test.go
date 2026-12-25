package tests

import (
	"slices"
	"strings"
	"testing"
)

// groupPod returns the init container names and the server image of a volume group.
func groupPod(t *testing.T, group string, settings ...string) ([]string, string) {
	t.Helper()
	_, documents := render(t, settings...)
	workload := findDocument(documents, "StatefulSet", "vector-test-seaweedfs-volume-"+group)
	if workload == nil {
		t.Fatalf("no StatefulSet for volume group %s", group)
	}
	spec := workload["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
	var names []string
	if initContainers, ok := spec["initContainers"].([]interface{}); ok {
		for _, c := range initContainers {
			names = append(names, c.(map[string]interface{})["name"].(string))
		}
	}
	return names, firstContainer(workload)["image"].(string)
}

func TestVolumeGroupSettings(t *testing.T) {
	names, image := groupPod(t, "a", "volumes.a.idx.type=hostPath", "volumes.a.idx.hostPathPrefix=/idx",
		"volumes.a.initContainers=- name: mine", "volumes.a.imageOverride=example/volume:test")
	if want := []string{"seaweedfs-vol-move-idx", "mine"}; !slices.Equal(names, want) {
		t.Errorf("init containers %q, want %q", names, want)
	}
	if image != "example/volume:test" {
		t.Errorf("image %s", image)
	}

	// The chart has no volume for a custom data dir, so the idx move leaves it out.
	_, documents := render(t, "volumes.a.idx.type=hostPath", "volumes.a.idx.hostPathPrefix=/idx",
		"volumes.a.dataDirs[0].name=data1", "volumes.a.dataDirs[0].type=custom",
		"volumes.a.dataDirs[1].name=data2", "volumes.a.dataDirs[1].type=hostPath", "volumes.a.dataDirs[1].hostPathPrefix=/ssd")
	spec := findDocument(documents, "StatefulSet", "vector-test-seaweedfs-volume-a")["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
	move := spec["initContainers"].([]interface{})[0].(map[string]interface{})
	var mounts []string
	for _, mount := range move["volumeMounts"].([]interface{}) {
		mounts = append(mounts, mount.(map[string]interface{})["name"].(string))
	}
	if want := []string{"idx", "data2"}; !slices.Equal(mounts, want) || !strings.Contains(move["args"].([]interface{})[0].(string), "for dir in /data2; do") {
		t.Errorf("idx move: mounts %q, want %q, args %v", mounts, want, move["args"])
	}

	// what the group does not set still comes from volume
	names, image = groupPod(t, "a", "volume.initContainers=- name: base", "volume.imageOverride=example/volume:base", "volumes.a.replicas=1")
	if want := []string{"base"}; !slices.Equal(names, want) || image != "example/volume:base" {
		t.Errorf("inherited: init containers %q, image %s", names, image)
	}
}
