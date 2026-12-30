package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// countingVolumeServer answers needle uploads and deletes like a volume
// server, with a small JSON body, and counts the TCP connections it accepts.
func countingVolumeServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var opened atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodPost:
			_, _ = io.WriteString(w, `{"name":"","size":4096,"eTag":"abc"}`)
		case http.MethodDelete:
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"size":4096}`)
		case http.MethodGet: // a needle not there yet: an ordinary answer during hydration
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"error":"not found"}`)
		}
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			opened.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, &opened
}

func testSWFS(t *testing.T) *SWFS {
	t.Helper()
	c, err := DialSWFS(SWFSConfig{FilerGRPC: "127.0.0.1:1"}) // the gRPC dial is lazy; only the blob HTTP path runs
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// wavedVolumeServer answers needle uploads only once a whole wave of them
// is in its handler at once, so a wave's requests overlap for certain; it
// counts the TCP connections it accepts.
type wavedVolumeServer struct {
	srv     *httptest.Server
	opened  atomic.Int64
	arrived chan struct{}
	mu      sync.Mutex
	release chan struct{}
}

func newWavedVolumeServer(t *testing.T) *wavedVolumeServer {
	t.Helper()
	v := &wavedVolumeServer{arrived: make(chan struct{}, 64)}
	v.srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		v.mu.Lock()
		rel := v.release
		v.mu.Unlock()
		v.arrived <- struct{}{}
		<-rel
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"name":"","size":4096,"eTag":"abc"}`)
	}))
	v.srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			v.opened.Add(1)
		}
	}
	v.srv.Start()
	t.Cleanup(v.srv.Close)
	return v
}

// uploadWaves runs waves of n uploads at once from c: each wave is in the
// server's handler all together before any is answered, and finishes
// before the next starts. It returns the connections the server accepted.
func (v *wavedVolumeServer) uploadWaves(t *testing.T, c *SWFS, waves, n int) int64 {
	t.Helper()
	host := strings.TrimPrefix(v.srv.URL, "http://")
	start := v.opened.Load()
	for wave := 0; wave < waves; wave++ {
		rel := make(chan struct{})
		v.mu.Lock()
		v.release = rel
		v.mu.Unlock()
		var wg sync.WaitGroup
		errs := make(chan error, n)
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				if err := c.upload(context.Background(), host, fmt.Sprintf("3,%02x%04x", wave, i), "", false, []byte("data")); err != nil {
					errs <- err
				}
			}(i)
		}
		for i := 0; i < n; i++ {
			select {
			case <-v.arrived:
			case <-time.After(10 * time.Second):
				close(rel)
				wg.Wait()
				t.Fatalf("wave %d: %d of %d uploads reached the server together", wave, i, n)
			}
		}
		close(rel)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
	}
	return v.opened.Load() - start
}

// Waves of eight overlapping needle uploads to one volume server reuse
// their connections: the blob client keeps up to its retention budget idle
// per host, so after the first wave the next ones find eight idle
// connections. Control: Go's shared default (two idle per host) opens six
// new connections every wave after the first.
func TestOverlappingBlobUploadsReuseTheirConnections(t *testing.T) {
	const waves, n = 5, 8
	v := newWavedVolumeServer(t)
	c := testSWFS(t)
	// The transport may dial a spare when a request starts just as another's
	// connection is returned, so allow twice the wave size.
	if got := v.uploadWaves(t, c, waves, n); got > 2*n {
		t.Fatalf("%d waves of %d overlapping uploads opened %d TCP connections; want at most %d (reused)", waves, n, got, 2*n)
	}
	old := testSWFS(t)
	old.http = &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()} // two idle per host
	t.Cleanup(old.http.CloseIdleConnections)
	if got := v.uploadWaves(t, old, waves, n); got <= 2*n {
		t.Fatalf("control: the default pool opened only %d connections for %d waves of %d; the test does not tell the pools apart", got, waves, n)
	}
}

// A needle delete drains its response body, so its connection is reused.
func TestSequentialBlobDeletesReuseOneConnection(t *testing.T) {
	srv, opened := countingVolumeServer(t)
	c := testSWFS(t)
	c.vidCache["3"] = []string{strings.TrimPrefix(srv.URL, "http://")}
	for i := 0; i < 50; i++ {
		if err := c.DeleteBlob(context.Background(), fmt.Sprintf("3,%06x", i)); err != nil {
			t.Fatal(err)
		}
	}
	if n := opened.Load(); n > 1 {
		t.Fatalf("50 sequential deletes opened %d TCP connections; want 1, reused", n)
	}
}

// A fetch answered 404 (a chunk not uploaded yet, an ordinary answer while
// a restore target hydrates) drains its response body too, so its
// connection is reused rather than closed.
func TestSequentialBlobFetchesAnswered404ReuseOneConnection(t *testing.T) {
	srv, opened := countingVolumeServer(t)
	c := testSWFS(t)
	host := strings.TrimPrefix(srv.URL, "http://")
	for i := 0; i < 50; i++ {
		_, err := c.getFrom(context.Background(), host, fmt.Sprintf("3,%06x", i), time.NewTimer(0))
		var se *blobStatusError
		if !errors.As(err, &se) || se.code != http.StatusNotFound {
			t.Fatalf("fetch %d: %v; want the 404 answer", i, err)
		}
	}
	if n := opened.Load(); n > 1 {
		t.Fatalf("50 sequential fetches answered 404 opened %d TCP connections; want 1, reused", n)
	}
}

// Close releases the blob client's idle connections, not only gRPC: the
// server (still up) sees each of them closed.
func TestCloseReleasesIdleBlobConnections(t *testing.T) {
	var opened, closed atomic.Int64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, `{"size":4096}`)
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		switch s {
		case http.StateNew:
			opened.Add(1)
		case http.StateClosed, http.StateHijacked:
			closed.Add(1)
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)
	c, err := DialSWFS(SWFSConfig{FilerGRPC: "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	c.vidCache["3"] = []string{strings.TrimPrefix(srv.URL, "http://")}
	if err := c.DeleteBlob(context.Background(), "3,000001"); err != nil {
		t.Fatal(err)
	}
	if opened.Load() != 1 || closed.Load() != 0 {
		t.Fatalf("before Close: opened %d closed %d; want one idle connection", opened.Load(), closed.Load())
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for closed.Load() < opened.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if closed.Load() != opened.Load() {
		t.Fatalf("after Close: %d of %d idle connections closed; want all", closed.Load(), opened.Load())
	}
}
