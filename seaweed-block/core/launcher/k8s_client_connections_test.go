package launcher

import (
	"context"
	"encoding/pem"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

// apiServer is an API server as a pod sees it: TLS and HTTP/2, with the
// address, the token and the CA file where NewInClusterDeploymentClient looks
// for them. It returns the number of connections that were made to it.
func apiServer(t *testing.T, answer http.HandlerFunc) *atomic.Int64 {
	t.Helper()
	var connections atomic.Int64
	server := httptest.NewUnstartedServer(answer)
	server.EnableHTTP2 = true
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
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
	return &connections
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
	connections := apiServer(t, func(w http.ResponseWriter, r *http.Request) {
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
	} {
		t.Run(name, func(t *testing.T) {
			ctx, giveUp := context.WithCancel(context.Background())
			defer giveUp()
			var failing atomic.Bool
			connections := apiServer(t, func(w http.ResponseWriter, r *http.Request) {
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
		})
	}
}
