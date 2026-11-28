package volume

import (
	"context"
	"encoding/json"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestStatusReportsComparableBuildRevision(t *testing.T) {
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
	client := &http.Client{Timeout: time.Second}
	resp, err := client.Get("http://" + addr + "/status?volume=v1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d", resp.StatusCode)
	}
	var body struct {
		VolumeID string
		Version  string
	}
	if err = json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	want := strings.TrimPrefix(strings.Fields(buildinfo.Version("blockvolume"))[1], "revision=")
	if body.Version == "" || body.Version != want || body.VolumeID != "v1" {
		t.Fatalf("holder /status=%+v; --version revision=%q", body, want)
	}
}
