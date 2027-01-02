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

func TestKubernetesDeploymentClient_ListCreateDelete(t *testing.T) {
	var seenCreate bool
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
						"name":            "sw-blockvolume-pvc-a-r1",
						"namespace":       "default",
						"uid":             "uid-a",
						"resourceVersion": "7",
						"labels": map[string]string{
							LabelApp:     AppBlockVolume,
							LabelVolume:  "pvc-a",
							LabelReplica: "r1",
						},
					},
					"spec": map[string]any{"replicas": 0},
				}},
			})
		case r.Method == http.MethodPost && r.URL.Path == "/apis/apps/v1/namespaces/default/deployments":
			seenCreate = true
			if got := r.Header.Get("Content-Type"); got != "application/yaml" {
				t.Fatalf("content-type=%q", got)
			}
			if got := r.URL.Query().Get("fieldManager"); got != "sw-block-launcher" {
				t.Fatalf("fieldManager=%q", got)
			}
			if got := r.URL.Query().Get("fieldValidation"); got != "Strict" {
				t.Fatalf("fieldValidation=%q", got)
			}
			w.WriteHeader(http.StatusCreated)
		case r.Method == http.MethodDelete && r.URL.Path == "/apis/apps/v1/namespaces/default/deployments/sw-blockvolume-pvc-old-r1":
			seenDelete = true
			var options struct {
				Kind          string
				Preconditions struct{ UID, ResourceVersion string }
			}
			if err := json.NewDecoder(r.Body).Decode(&options); err != nil || options.Kind != "DeleteOptions" || options.Preconditions.UID != "uid-old" || options.Preconditions.ResourceVersion != "5" {
				t.Errorf("delete options=%+v err=%v, want the UID uid-old and the version 5 as preconditions", options, err)
			}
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
	if existing[0].UID != "uid-a" || existing[0].ResourceVersion != "7" {
		t.Fatalf("existing UID=%q version=%q want uid-a and 7", existing[0].UID, existing[0].ResourceVersion)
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
	if err := client.CreateDeployment(context.Background(), manifest); err != nil {
		t.Fatalf("CreateDeployment: %v", err)
	}
	if err := client.DeleteDeployment(context.Background(), DeploymentIdentity{
		Namespace:       "default",
		Name:            "sw-blockvolume-pvc-old-r1",
		UID:             "uid-old",
		ResourceVersion: "5",
	}); err != nil {
		t.Fatalf("DeleteDeployment: %v", err)
	}
	if !seenCreate || !seenDelete {
		t.Fatalf("seenCreate=%t seenDelete=%t", seenCreate, seenDelete)
	}
}

// Only the answer that the name is taken says that the Deployment is there. The
// API has other answers with the same number, and those are errors as they came.
func TestKubernetesDeploymentClient_CreateSaysIfTheNameIsTaken(t *testing.T) {
	manifest := RenderedManifest{Name: "v1", YAML: []byte("kind: Deployment\nmetadata:\n  name: v1\n  namespace: default\n")}
	for body, exists := range map[string]bool{
		`{"kind":"Status","reason":"AlreadyExists","code":409}`:                      true,
		`{"kind":"Status","reason":"Conflict","message":"quota changed","code":409}`: false,
		`no status, quota changed`:                                                   false,
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, body, http.StatusConflict) }))
		err := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL}).CreateDeployment(context.Background(), manifest)
		server.Close()
		if err == nil || errors.Is(err, ErrDeploymentExists) != exists || !exists && !strings.Contains(err.Error(), "quota changed") {
			t.Errorf("%s: err=%v, want ErrDeploymentExists: %t, else the answer", body, err, exists)
		}
	}
}

func TestKubernetesDeploymentClient_DeleteIgnoresNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()
	client := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL})
	if err := client.DeleteDeployment(context.Background(), DeploymentIdentity{Namespace: "default", Name: "missing", UID: "u", ResourceVersion: "1"}); err != nil {
		t.Fatalf("DeleteDeployment: %v", err)
	}
}

// A delete without the UID or without the version is not sent.
func TestKubernetesDeploymentClient_DeletesOnlyWithUIDAndVersion(t *testing.T) {
	sent := 0
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent++ }))
	defer server.Close()
	client := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL})
	for _, d := range []DeploymentIdentity{{}, {UID: "u"}, {ResourceVersion: "1"}} {
		d.Namespace, d.Name = "default", "v1"
		if err := client.DeleteDeployment(context.Background(), d); !errors.Is(err, ErrNotTheListed) || sent != 0 {
			t.Fatalf("UID=%q version=%q: err=%v, %d requests sent, want ErrNotTheListed and none", d.UID, d.ResourceVersion, err, sent)
		}
	}
}

// Name and layout id count only if both are in the args of the one container
// that runs the volume, each once. If that is not clear, both are empty.
func TestTheListSaysWhatADeploymentRuns(t *testing.T) {
	const id, other, program = "0123456789abcdef0123456789abcdef", "1234567890abcdef1234567890abcdef", "/usr/local/bin/blockvolume"
	type container = map[string]any
	own := func(args ...string) container {
		return container{"name": "blockvolume", "command": []string{program}, "args": args}
	}
	with := func(c container, field string, value any) container { c[field] = value; return c }
	sidecar := func(args ...string) container {
		return container{"name": "proxy", "command": []string{"/proxy"}, "args": args}
	}
	for what, c := range map[string]struct {
		containers []container
		volume, id string
	}{
		"as rendered":                    {[]container{own("--volume-id=a", "--layout-id="+id)}, "a", id},
		"no layout id":                   {[]container{own("--volume-id=a")}, "a", ""},
		"no args":                        {[]container{own()}, "", ""},
		"no volume":                      {[]container{own("--layout-id=" + id)}, "", ""},
		"two volumes":                    {[]container{own("--volume-id=a", "--volume-id=b", "--layout-id="+id)}, "", ""},
		"an empty layout id":             {[]container{own("--volume-id=a", "--layout-id=")}, "", ""},
		"in upper case":                  {[]container{own("--volume-id=a", "--layout-id="+strings.ToUpper(id))}, "", ""},
		"in two args":                    {[]container{own("--volume-id=a", "--layout-id", id)}, "", ""},
		"twice, once with one dash":      {[]container{own("--volume-id=a", "--layout-id="+id, "-layout-id="+other)}, "", ""},
		"beside a sidecar":               {[]container{sidecar("--volume-id=b", "--layout-id="+other), own("--volume-id=a", "--layout-id="+id)}, "a", id},
		"the layout id is the sidecar's": {[]container{own("--volume-id=a"), sidecar("--layout-id=" + id)}, "a", ""},
		"only a sidecar":                 {[]container{sidecar("--volume-id=a", "--layout-id="+id)}, "", ""},
		"another name":                   {[]container{with(own("--volume-id=a", "--layout-id="+id), "name", "volume")}, "", ""},
		"another program":                {[]container{with(own("--volume-id=a", "--layout-id="+id), "command", []string{"/bin/other"})}, "", ""},
		"no command":                     {[]container{with(own("--volume-id=a", "--layout-id="+id), "command", nil)}, "", ""},
		"two of them":                    {[]container{own("--volume-id=a"), own("--layout-id=" + id)}, "", ""},
		"its program runs twice":         {[]container{own("--volume-id=a", "--layout-id="+id), with(own(), "name", "second")}, "", ""},
	} {
		t.Run(what, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{map[string]any{"spec": map[string]any{"template": map[string]any{"spec": map[string]any{"containers": c.containers}}}}}})
			}))
			defer server.Close()
			live, err := NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{BaseURL: server.URL}).ListBlockVolumeDeployments(context.Background(), "default")
			if err != nil || len(live) != 1 || live[0].ArgsVolume != c.volume || live[0].LayoutID != c.id {
				t.Fatalf("live %+v, err %v, want volume %q and layout id %q", live, err, c.volume, c.id)
			}
		})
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
			return client.DeleteDeployment(ctx, DeploymentIdentity{Namespace: "default", Name: "v1", UID: "u", ResourceVersion: "1"})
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
