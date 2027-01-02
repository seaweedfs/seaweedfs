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
	// weed shell in the pod reads this one.
	if got := envValue(documents, "StatefulSet", "vector-test-seaweedfs-filer", "WEED_CLUSTER_SW_MASTER"); got != "cluster-master.storage:9333" {
		t.Errorf("WEED_CLUSTER_SW_MASTER is %q", got)
	}
	for _, component := range []string{"master", "volume", "admin"} {
		if findDocument(documents, "StatefulSet", "vector-test-seaweedfs-"+component) != nil {
			t.Errorf("the release has a %s", component)
		}
	}
}

func envValue(documents []map[string]interface{}, kind, name, key string) string {
	for _, item := range firstContainer(findDocument(documents, kind, name))["env"].([]interface{}) {
		if env := item.(map[string]interface{}); env["name"] == key {
			value, _ := env["value"].(string)
			return value
		}
	}
	return ""
}

func TestCreateBucketsInFilerGroup(t *testing.T) {
	bucket := "s3.createBuckets[0].name=data"
	for _, c := range []struct {
		name       string
		settings   []string
		flags      string
		master     string
		waitMaster bool
	}{
		{"own master", []string{"s3.enabled=true", bucket}, "", "vector-test-seaweedfs-master.default:9333", true},
		{"own master and a group", []string{"s3.enabled=true", bucket, "filer.filerGroup=east"}, " -filerGroup=east", "vector-test-seaweedfs-master.default:9333", true},
		{"masters of another release", []string{"s3.enabled=true", bucket, "filer.filerGroup=east", "master.enabled=false", "global.seaweedfs.masterServer=m0:9333\\,m1:9333"}, " -filerGroup=east", "m0:9333,m1:9333", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, c.settings...)
			hook := findDocument(documents, "Job", "vector-test-bucket-hook")
			if hook == nil {
				t.Fatal("no bucket hook")
			}
			script := firstContainer(hook)["command"].([]interface{})[2].(string)
			calls := strings.Split(script, "/usr/bin/weed shell")[1:]
			if len(calls) != 2 || !strings.Contains(script, "s3.bucket.create --name data'") {
				t.Errorf("want one list and one create:\n%s", script)
			}
			for _, call := range calls {
				if got := call[:strings.IndexAny(call, ")\n")]; got != c.flags {
					t.Errorf("weed shell has %q, want %q", got, c.flags)
				}
			}
			if got := strings.Contains(script, `wait_for_service "http://$WEED_CLUSTER_SW_MASTER`); got != c.waitMaster {
				t.Errorf("waits for the master: %v", got)
			}
			if got := envValue(documents, "Job", "vector-test-bucket-hook", "WEED_CLUSTER_SW_MASTER"); got != c.master {
				t.Errorf("WEED_CLUSTER_SW_MASTER is %q, want %q", got, c.master)
			}
			if got, want := envValue(documents, "Job", "vector-test-bucket-hook", "WEED_CLUSTER_SW_FILER"), "vector-test-seaweedfs-filer-client.default:8888"; got != want {
				t.Errorf("WEED_CLUSTER_SW_FILER is %q, want %q", got, want)
			}
		})
	}
}

// The gateways with the Lance tables are in the releases of the groups.
func TestLanceWorkerOfAClusterWithoutItsOwnFilers(t *testing.T) {
	for _, c := range []struct {
		filer string
		want  bool
	}{{"true", false}, {"false", true}} {
		output, _ := render(t, "admin.enabled=true", "admin.secret.adminPassword=x", "worker.enabled=true", "filer.enabled="+c.filer)
		if got := strings.Contains(output, "- name: worker-lance\n"); got != c.want {
			t.Errorf("filer.enabled=%s: Lance worker %v", c.filer, got)
		}
	}
}
