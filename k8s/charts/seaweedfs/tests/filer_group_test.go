package tests

import (
	"slices"
	"strings"
	"testing"
)

func filerGroupFlags(flags []string) []string {
	return slices.DeleteFunc(slices.Clone(flags), func(flag string) bool {
		return !strings.HasPrefix(flag, "-filerGroup")
	})
}

func TestAdminServesEveryFilerGroup(t *testing.T) {
	settings := []string{"admin.enabled=true", "admin.secret.adminPassword=x", "filer.filerGroup=east"}
	for _, c := range []struct {
		name     string
		settings []string
		want     []string
	}{
		{"default", nil, nil},
		{"kept to one group", []string{"admin.extraArgs={-filerGroup=east}"}, []string{"-filerGroup=east"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, append(settings, c.settings...)...)
			if got := filerGroupFlags(commandFlags(t, documents, "StatefulSet", "vector-test-seaweedfs-admin")); !slices.Equal(got, c.want) {
				t.Errorf("admin has %q, want %q", got, c.want)
			}
			if got := filerGroupFlags(commandFlags(t, documents, "StatefulSet", "vector-test-seaweedfs-filer")); !slices.Equal(got, []string{"-filerGroup=east"}) {
				t.Errorf("filer has %q", got)
			}
		})
	}
}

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
