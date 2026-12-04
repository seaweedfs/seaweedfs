//go:build swblock_lab_bigvol

package volume

import (
	"compress/gzip"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestLabHeapProfileGET(t *testing.T) {
	s := NewStatusServer(NewAdapterProjectionView(stubProjector{}, "v1", "r1", nil))
	addr, err := s.Start("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Close(ctx)
	})
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get("http://" + addr + "/debug/pprof/heap?gc=1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("heap GET status %d", resp.StatusCode)
	}
	zr, err := gzip.NewReader(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	data, err := io.ReadAll(zr)
	if err != nil || len(data) == 0 {
		t.Fatalf("profile: bytes=%d err=%v", len(data), err)
	}
}

func TestLabHeapProfileRejectsRemoteAndPOST(t *testing.T) {
	mux := http.NewServeMux()
	registerLabHeapProfile(mux)
	remote := httptest.NewRequest(http.MethodGet, "/debug/pprof/heap?gc=1", nil)
	remote.RemoteAddr = "192.0.2.1:1234"
	denied := httptest.NewRecorder()
	mux.ServeHTTP(denied, remote)
	if denied.Code != http.StatusForbidden {
		t.Fatalf("remote heap status %d", denied.Code)
	}
	post := httptest.NewRequest(http.MethodPost, "/debug/pprof/heap", nil)
	post.RemoteAddr = "127.0.0.1:1234"
	rr := httptest.NewRecorder()
	mux.ServeHTTP(rr, post)
	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("POST heap status %d", rr.Code)
	}
}
