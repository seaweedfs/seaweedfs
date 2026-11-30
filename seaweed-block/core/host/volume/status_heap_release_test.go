//go:build !swblock_lab_bigvol

package volume

import (
	"context"
	"net/http"
	"testing"
	"time"
)

func TestHeapProfileRouteAbsentFromRelease(t *testing.T) {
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
	client := &http.Client{Timeout: 5 * time.Second}
	for _, path := range []string{"/debug/pprof/heap", "/debug/pprof/", "/debug/pprof/profile"} {
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("release route %s returned %d, want 404", path, resp.StatusCode)
		}
	}
}
