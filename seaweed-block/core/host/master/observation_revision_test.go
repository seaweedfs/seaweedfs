package master

import (
	"context"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
	"strings"
	"testing"
)

// The existing --version contract supplies the process's build revision.
// It must be present even before any lifecycle volume has been registered.
func TestGetClusterStatusReportsBuildRevision(t *testing.T) {
	resp, err := newServices(&Host{}).GetClusterStatus(context.Background(), &control.GetClusterStatusRequest{})
	if err != nil {
		t.Fatal(err)
	}
	want := strings.TrimPrefix(strings.Fields(buildinfo.Version("blockmaster"))[1], "revision=")
	if resp.GetProductRevision() == "" || resp.GetProductRevision() != want {
		t.Fatalf("master product_revision=%q; --version revision=%q", resp.GetProductRevision(), want)
	}
}
