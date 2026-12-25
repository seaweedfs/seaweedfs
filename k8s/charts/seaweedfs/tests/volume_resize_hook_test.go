package tests

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// fakeCluster answers what lookup asks during helm template --dry-run=server,
// and returns a kubeconfig for it. Objects not listed are NotFound.
func fakeCluster(t *testing.T, objects map[string]string) string {
	t.Helper()
	answers := map[string]string{
		"/version": `{"major":"1","minor":"31","gitVersion":"v1.31.0"}`,
		"/api":     `{"kind":"APIVersions","versions":["v1"]}`,
		"/apis":    `{"kind":"APIGroupList","apiVersion":"v1","groups":[{"name":"apps","versions":[{"groupVersion":"apps/v1","version":"v1"}],"preferredVersion":{"groupVersion":"apps/v1","version":"v1"}}]}`,
		"/api/v1": `{"kind":"APIResourceList","groupVersion":"v1","resources":[
			{"name":"persistentvolumeclaims","namespaced":true,"kind":"PersistentVolumeClaim","verbs":["get"]},
			{"name":"secrets","namespaced":true,"kind":"Secret","verbs":["get"]},
			{"name":"configmaps","namespaced":true,"kind":"ConfigMap","verbs":["get"]}]}`,
		"/apis/apps/v1": `{"kind":"APIResourceList","apiVersion":"v1","groupVersion":"apps/v1","resources":[{"name":"statefulsets","namespaced":true,"kind":"StatefulSet","verbs":["get"]}]}`,
	}
	for path, object := range objects {
		answers[path] = object
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if answer, found := answers[r.URL.Path]; found {
			w.Write([]byte(answer))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
	}))
	t.Cleanup(server.Close)
	config, err := json.Marshal(map[string]interface{}{
		"apiVersion": "v1", "kind": "Config", "current-context": "fake",
		"clusters": []interface{}{map[string]interface{}{"name": "fake", "cluster": map[string]interface{}{"server": server.URL}}},
		"users":    []interface{}{map[string]interface{}{"name": "fake", "user": map[string]interface{}{}}},
		"contexts": []interface{}{map[string]interface{}{"name": "fake", "context": map[string]interface{}{"cluster": "fake", "user": "fake"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, config, 0o600); err != nil {
		t.Fatal(err)
	}
	return kubeconfig
}

func TestVolumeResizeHookDeletesStatefulSetOnce(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	claim := `{"apiVersion":"v1","kind":"PersistentVolumeClaim","spec":{"resources":{"requests":{"storage":"1Gi"}}}}`
	kubeconfig := fakeCluster(t, map[string]string{
		"/apis/apps/v1/namespaces/default/statefulsets/resize-seaweedfs-volume": `{"apiVersion":"apps/v1","kind":"StatefulSet","spec":{"volumeClaimTemplates":[
			{"metadata":{"name":"data1"},"spec":{"resources":{"requests":{"storage":"1Gi"}}}},
			{"metadata":{"name":"data2"},"spec":{"resources":{"requests":{"storage":"1Gi"}}}}]}}`,
		"/api/v1/namespaces/default/persistentvolumeclaims/data1-resize-seaweedfs-volume-0": claim,
		"/api/v1/namespaces/default/persistentvolumeclaims/data2-resize-seaweedfs-volume-0": claim,
	})
	command := exec.Command("helm", "template", "resize", "..", "--namespace", "default",
		"--kubeconfig", kubeconfig, "--dry-run=server", "--show-only", "templates/volume/volume-resize-hook.yaml",
		"--set", "volume.dataDirs[0].name=data1,volume.dataDirs[0].type=persistentVolumeClaim,volume.dataDirs[0].size=2Gi",
		"--set", "volume.dataDirs[1].name=data2,volume.dataDirs[1].type=persistentVolumeClaim,volume.dataDirs[1].size=2Gi")
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("helm: %v\n%s", err, output)
	}
	if n := strings.Count(string(output), "kubectl delete statefulset resize-seaweedfs-volume "); n != 1 {
		t.Errorf("%d deletes of the StatefulSet, want 1\n%s", n, output)
	}
	if n := strings.Count(string(output), "kubectl patch pvc "); n != 2 {
		t.Errorf("%d claim patches, want 2\n%s", n, output)
	}
}
