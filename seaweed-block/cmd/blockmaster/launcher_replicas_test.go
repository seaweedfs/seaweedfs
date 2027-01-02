package main

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// launcherLeavesUnknownVolumes runs launcher passes for a master on an older
// copy of its store: it has pvc-a, which wants replica r1, and not pvc-b, which
// was created later. Kubernetes has another replica of pvc-a, those of pvc-b, and
// one of a volume whose deletion is in the store. pvc-b may be in use, and its
// replicas may have the port that r1 would get. So until somebody deletes pvc-b,
// r1 does not start, and only the replica of the deleted volume goes.
func launcherLeavesUnknownVolumes(t *testing.T, h *master.Host, f flags) {
	t.Helper()
	const prefix = "sw-blockvolume-"
	running := map[string]string{"pvc-a-r9": "pvc-a", "pvc-b-r1": "pvc-b", "pvc-b-r2": "pvc-b", "pvc-deleted-r1": "pvc-deleted"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		name := strings.TrimPrefix(path.Base(req.URL.Path), prefix)
		switch req.Method {
		case http.MethodGet:
			items := []map[string]any{}
			for name, volume := range running {
				items = append(items, map[string]any{"metadata": map[string]any{"name": prefix + name, "namespace": f.launcherNamespace, "labels": map[string]string{
					launcher.LabelApp: launcher.AppBlockVolume, launcher.LabelVolume: volume, launcher.LabelReplica: strings.TrimPrefix(name, volume+"-")}}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		case http.MethodDelete:
			delete(running, name)
		case http.MethodPatch:
			running[name] = "pvc-a"
		}
	}))
	defer server.Close()
	newDeploymentClient = func() (*launcher.KubernetesDeploymentClient, error) {
		return launcher.NewKubernetesDeploymentClient(launcher.KubernetesDeploymentClientConfig{BaseURL: server.URL}), nil
	}
	defer func() { newDeploymentClient = launcher.NewInClusterDeploymentClient }()
	f.launcherManifestDir, f.launcherKubernetesApply = "", true
	pass := func(want ...string) {
		t.Helper()
		if err := runLifecycleLauncherTick(h, f); err != nil {
			t.Fatal(err)
		}
		if got := slices.Sorted(maps.Keys(running)); !slices.Equal(got, want) {
			t.Fatalf("replicas after the pass: %v, want %v", got, want)
		}
	}

	stores := h.Lifecycle()
	if _, err := stores.Deletions.Admit("pvc-deleted", "d1"); err != nil {
		t.Fatal(err)
	}
	// A volume that was deleted and made again is not a deleted one.
	again, _ := stores.Volumes.GetVolume("pvc-a")
	again.Spec.LayoutID = ""
	if err := stores.Volumes.DeleteVolume("pvc-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := stores.Volumes.CreateVolume(again.Spec); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		pass("pvc-a-r9", "pvc-b-r1", "pvc-b-r2")
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
	defer cancel()
	_, _, lifecycle := importedVolumeClients(t, &clusterImportProcess{addr: h.Addr()})
	if _, err := lifecycle.DeleteVolume(ctx, &control.DeleteVolumeRequest{VolumeId: "pvc-b"}); err != nil {
		t.Fatal(err)
	}
	pass("pvc-a-r1")
}
