package launcher

import (
	"context"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// apiServer is an API server as a pod sees it: TLS and HTTP/2, with the
// address, the token and the CA file where NewInClusterDeploymentClient looks
// for them. It returns the number of connections that were made to it, and
// of those that were closed.
func apiServer(t *testing.T, answer http.HandlerFunc) (made, closed *atomic.Int64) {
	t.Helper()
	made, closed = new(atomic.Int64), new(atomic.Int64)
	server := httptest.NewUnstartedServer(answer)
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		switch state {
		case http.StateNew:
			made.Add(1)
		case http.StateClosed:
			closed.Add(1)
		}
	}
	server.StartTLS()
	t.Cleanup(server.Close)

	root := t.TempDir()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	for name, data := range map[string][]byte{"token": []byte("tok\n"), "ca.crt": ca} {
		if err := os.WriteFile(filepath.Join(root, name), data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old := defaultServiceAccountRoot
	defaultServiceAccountRoot = root
	t.Cleanup(func() { defaultServiceAccountRoot = old })
	inClusterHTTP.Store(nil)
	t.Cleanup(func() { inClusterHTTP.Store(nil) })
	u, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("KUBERNETES_SERVICE_HOST", u.Hostname())
	t.Setenv("KUBERNETES_SERVICE_PORT", u.Port())
	return made, closed
}

// pass is what the launcher does on every pass: a client, and the list of
// the Deployments.
func pass(ctx context.Context) error {
	client, err := NewInClusterDeploymentClient()
	if err != nil {
		return err
	}
	_, err = client.ListBlockVolumeDeployments(ctx, "default")
	return err
}

// The launcher runs ten passes a second. They go over one connection.
func TestThePassesOfTheLauncherShareAConnection(t *testing.T) {
	connections, _ := apiServer(t, func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"items":[]}`))
	})
	for i := range 20 {
		if err := pass(context.Background()); err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
	}
	if n := connections.Load(); n != 1 {
		t.Fatalf("20 passes made %d connections, want 1", n)
	}
}

// An API server that is gone without a word leaves a connection that still
// looks open. A pass that got no full answer on it is not followed by another
// one on it.
func TestAPassThatFailsIsFollowedByANewConnection(t *testing.T) {
	for name, fail := range map[string]func(w http.ResponseWriter, r *http.Request, giveUp func()){
		"no answer": func(_ http.ResponseWriter, r *http.Request, giveUp func()) {
			giveUp()
			<-r.Context().Done()
		},
		"an answer that stops": func(w http.ResponseWriter, _ *http.Request, _ func()) {
			_, _ = w.Write([]byte(`{"items":[`))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		},
		"a refusal that stops": func(w http.ResponseWriter, _ *http.Request, _ func()) {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"kind":`))
			w.(http.Flusher).Flush()
			panic(http.ErrAbortHandler)
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, giveUp := context.WithCancel(context.Background())
			defer giveUp()
			var failing atomic.Bool
			connections, closed := apiServer(t, func(w http.ResponseWriter, r *http.Request) {
				if failing.Load() {
					fail(w, r, giveUp)
					return
				}
				_, _ = w.Write([]byte(`{"items":[]}`))
			})
			if err := pass(ctx); err != nil {
				t.Fatal(err)
			}
			failing.Store(true)
			if err := pass(ctx); err == nil {
				t.Fatal("a pass that got no full answer did not fail")
			}
			failing.Store(false)
			if err := pass(context.Background()); err != nil {
				t.Fatal(err)
			}
			if n := connections.Load(); n != 2 {
				t.Fatalf("%d connections, want 2: one before the failed pass, one after", n)
			}
			if name == "no answer" {
				return // Go ends a cancelled HTTP/2 stream in the background: the close may miss it
			}
			wait, cancel := waits.Deadline(t, context.Background(), 10*time.Second)
			defer cancel()
			if err := waits.Poll(wait, "the first connection is closed", 5*time.Millisecond, func(context.Context) (bool, error) {
				return closed.Load() == 1, nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// An accepted request has succeeded, even when its answer stops half-way. The
// next request still goes over a new connection.
func TestAnAcceptedAnswerThatStopsIsFollowedByANewConnection(t *testing.T) {
	identity := DeploymentIdentity{Namespace: "default", Name: "vol", UID: "u", ResourceVersion: "1"}
	manifest := RenderedManifest{Name: "vol", YAML: []byte("kind: Deployment\nmetadata:\n  name: vol\n  namespace: default\n")}
	codes := map[string]int{"create": http.StatusCreated, "create one that exists": http.StatusConflict}
	for name, request := range map[string]func(*KubernetesDeploymentClient) error{
		"list": func(c *KubernetesDeploymentClient) error {
			_, err := c.ListBlockVolumeDeployments(context.Background(), "default")
			return err
		},
		"delete": func(c *KubernetesDeploymentClient) error {
			return c.DeleteDeployment(context.Background(), identity)
		},
		"create": func(c *KubernetesDeploymentClient) error {
			return c.CreateDeployment(context.Background(), manifest)
		},
		"create one that exists": func(c *KubernetesDeploymentClient) error {
			if err := c.CreateDeployment(context.Background(), manifest); !errors.Is(err, ErrDeploymentExists) {
				return fmt.Errorf("err=%v, want ErrDeploymentExists", err)
			}
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			var failing atomic.Bool
			connections, _ := apiServer(t, func(w http.ResponseWriter, _ *http.Request) {
				if code := codes[name]; code != 0 && failing.Load() {
					w.WriteHeader(code)
				}
				_, _ = w.Write([]byte(`{"items":[],"reason":"AlreadyExists"}`))
				if failing.Load() {
					w.(http.Flusher).Flush()
					panic(http.ErrAbortHandler)
				}
			})
			if err := pass(context.Background()); err != nil {
				t.Fatal(err)
			}
			failing.Store(true)
			client, err := NewInClusterDeploymentClient()
			if err != nil {
				t.Fatal(err)
			}
			if err := request(client); err != nil {
				t.Fatalf("an accepted request failed: %v", err)
			}
			failing.Store(false)
			if err := pass(context.Background()); err != nil {
				t.Fatal(err)
			}
			if n := connections.Load(); n != 2 {
				t.Fatalf("%d connections, want 2: one before the answer that stopped, one after", n)
			}
		})
	}
}
