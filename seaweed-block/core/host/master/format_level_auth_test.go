package master

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// FormatLevel is a viewer's read: a viewer, an operator and an admin read
// the level; a node's certificate is refused; a viewer cannot finalize.
func TestFormatLevelIsAViewersRead(t *testing.T) {
	m := startAuthMaster(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, who := range []string{"vic", "alice", "root"} {
		resp, err := control.NewLifecycleServiceClient(m.dial(who)).FormatLevel(ctx, &control.FormatLevelRequest{})
		if err != nil || resp.GetFormatLevel() != 1 {
			t.Fatalf("%s reads the format level: %v %v, want 1", who, resp, err)
		}
	}
	if _, err := control.NewLifecycleServiceClient(m.dial("node-a")).FormatLevel(ctx, &control.FormatLevelRequest{}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("a node's certificate reads the format level: %v, want PermissionDenied", err)
	}
	if _, err := control.NewLifecycleServiceClient(m.dial("vic")).FinalizeFormat(ctx, &control.FinalizeFormatRequest{Level: 1}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("a viewer finalizes: %v, want PermissionDenied", err)
	}
}

// A new cluster's level-1 write that fails (the attestation directory's
// fsync) fails the master's start and releases the authority store's lock,
// so a retried start runs; the retry, with the fsync working, is at level 1.
func TestANewClustersFailedLevelWriteReleasesTheStore(t *testing.T) {
	authDir, lcDir := t.TempDir(), t.TempDir()
	cfg := Config{Listen: "127.0.0.1:0", AuthorityStoreDir: authDir, LifecycleStoreDir: lcDir, WorkspaceRPC: true, LayoutCreateVolume: testLayoutCreateVolume,
		WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }}
	failed := errors.New("injected directory fsync failure")
	saved := syncAttestationDir
	syncAttestationDir = func(string) error { return failed }
	_, err := New(cfg)
	syncAttestationDir = saved
	if !errors.Is(err, failed) {
		t.Fatalf("a new cluster's start with a failing level write: %v, want the fsync failure", err)
	}
	h, err := New(cfg)
	if err != nil {
		t.Fatalf("the retried start (the store lock must have been released): %v", err)
	}
	h.Start() // closeTestMaster stops what Start runs
	defer closeTestMaster(t, h)
	if h.formatLevel() != 1 {
		t.Fatalf("the retried start: level %d, want 1", h.formatLevel())
	}
}
