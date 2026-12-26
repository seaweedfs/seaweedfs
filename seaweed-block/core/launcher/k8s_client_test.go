package launcher

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKubernetesDeploymentClient_ListApplyDelete(t *testing.T) {
	var seenPatch bool
	var seenDelete bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer token-123" {
			t.Fatalf("authorization=%q", got)
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/apis/apps/v1/namespaces/default/deployments":
			if got := r.URL.Query().Get("labelSelector"); got != "app=sw-blockvolume" {
				t.Fatalf("labelSelector=%q", got)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{{
					"metadata": map[string]any{
						"name":      "sw-blockvolume-pvc-a-r1",
						"namespace": "default",
						"labels": map[string]string{
							LabelApp:     AppBlockVolume,
							LabelVolume:  "pvc-a",
							LabelReplica: "r1",
						},
					},
					"spec": map[string]any{"replicas": 0},
				}},
			})
		case r.Method == http.MethodPatch && r.URL.Path == "/apis/apps/v1/namespaces/default/deployments/sw-blockvolume-pvc-a-r1":
			seenPatch = true
			if got := r.Header.Get("Content-Type"); !strings.HasPrefix(got, "application/apply-patch+yaml") {
				t.Fatalf("content-type=%q", got)
			}
			if got := r.URL.Query().Get("fieldManager"); got != "sw-block-launcher" {
				t.Fatalf("fieldManager=%q", got)
			}
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodDelete && r.URL.Path == "/apis/apps/v1/namespaces/default/deployments/sw-blockvolume-pvc-old-r1":
			seenDelete = true
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected request: %s %s", r.Method, r.URL.String())
		}
	}))
	defer server.Close()

	client := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{
		BaseURL: server.URL,
		Token:   "token-123",
	})
	existing, err := client.ListBlockVolumeDeployments(context.Background(), "default")
	if err != nil {
		t.Fatalf("ListBlockVolumeDeployments: %v", err)
	}
	if len(existing) != 1 || existing[0].Name != "sw-blockvolume-pvc-a-r1" {
		t.Fatalf("existing=%+v", existing)
	}
	if existing[0].SpecReplicas == nil || *existing[0].SpecReplicas != 0 {
		t.Fatalf("existing replicas=%v want 0", existing[0].SpecReplicas)
	}
	manifest := RenderedManifest{
		Name: "sw-blockvolume-pvc-a-r1",
		YAML: []byte(`---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sw-blockvolume-pvc-a-r1
  namespace: default
  labels:
    app: sw-blockvolume
    sw-block.seaweedfs.com/volume: pvc-a
    sw-block.seaweedfs.com/replica: r1
`),
	}
	if err := client.ApplyDeployment(context.Background(), manifest); err != nil {
		t.Fatalf("ApplyDeployment: %v", err)
	}
	if err := client.DeleteDeployment(context.Background(), DeploymentIdentity{
		Namespace: "default",
		Name:      "sw-blockvolume-pvc-old-r1",
	}); err != nil {
		t.Fatalf("DeleteDeployment: %v", err)
	}
	if !seenPatch || !seenDelete {
		t.Fatalf("seenPatch=%t seenDelete=%t", seenPatch, seenDelete)
	}
}

func TestKubernetesDeploymentClient_DeleteIgnoresNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	client := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL})
	if err := client.DeleteDeployment(context.Background(), DeploymentIdentity{Namespace: "default", Name: "missing"}); err != nil {
		t.Fatalf("DeleteDeployment: %v", err)
	}
}

// noPanic runs f and reports a panic as a test failure with its value, so a
// nil URL shows as a failed assertion and not as a crashed test binary.
func noPanic(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("%s panicked: %v", what, r)
		}
	}()
	f()
}

// A cluster with IPv6 service addresses puts a bare IPv6 address in
// KUBERNETES_SERVICE_HOST. The base URL made from it must carry the address
// in brackets, and the request URL made from that must name that host and
// port.
func TestInClusterDeploymentClient_IPv6ServiceHostIsBracketed(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "token"), []byte("tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := defaultServiceAccountRoot
	defaultServiceAccountRoot = root
	t.Cleanup(func() { defaultServiceAccountRoot = old })
	t.Setenv("KUBERNETES_SERVICE_HOST", "fd00::1")
	t.Setenv("KUBERNETES_SERVICE_PORT", "443")

	client, err := NewInClusterDeploymentClient()
	if err != nil {
		t.Fatalf("NewInClusterDeploymentClient: %v", err)
	}
	if want := "https://[fd00::1]:443"; client.baseURL != want {
		t.Errorf("base URL = %q, want %q", client.baseURL, want)
	}
	noPanic(t, "apiPath", func() {
		u := client.apiPath("default", "deployments")
		if u == nil {
			t.Fatal("apiPath returned no URL")
		}
		if u.Hostname() != "fd00::1" || u.Port() != "443" {
			t.Fatalf("request URL %q: host %q port %q, want fd00::1 and 443", u.String(), u.Hostname(), u.Port())
		}
	})
}

type failingRoundTripper struct{ t *testing.T }

func (f failingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	f.t.Errorf("a request was sent to %s for a client whose base URL does not parse", r.URL)
	return nil, errors.New("not sent")
}

// A base URL that does not parse is a configuration error: every call
// returns it, nothing is sent, and nothing panics.
func TestKubernetesDeploymentClient_BadBaseURLIsAnErrorNotAPanic(t *testing.T) {
	client := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{
		BaseURL:    "https://[fd00::1", // no closing bracket: no Go version parses it
		HTTPClient: &http.Client{Transport: failingRoundTripper{t}},
	})
	ctx := context.Background()
	calls := map[string]func() error{
		"ListBlockVolumeDeployments": func() error {
			_, err := client.ListBlockVolumeDeployments(ctx, "default")
			return err
		},
		"DeleteDeployment": func() error {
			return client.DeleteDeployment(ctx, DeploymentIdentity{Namespace: "default", Name: "v1"})
		},
	}
	for name, call := range calls {
		noPanic(t, name, func() {
			err := call()
			if err == nil {
				t.Fatalf("%s: no error for a base URL that does not parse", name)
			}
			if !strings.Contains(err.Error(), "base URL") {
				t.Fatalf("%s: error %q does not name the base URL", name, err)
			}
		})
	}
}
