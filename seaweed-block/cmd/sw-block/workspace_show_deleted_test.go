package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
)

func TestWorkspaceShowDeletedVolumeNamesRegistryCode(t *testing.T) {
	h, stop := startDeleteMaster(t, master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(), LifecycleStoreDir: t.TempDir(), WorkspaceRPC: true, WorkspaceHeadReader: func(context.Context, string) (authority.WorkspaceHead, error) { return authority.WorkspaceHead{}, nil }})
	defer stop()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	client := lifecycleClient(t, h.Addr())
	if _, err := client.CreateVolume(ctx, &control.CreateVolumeRequest{VolumeId: "show-deleted", SizeBytes: 1 << 20, ReplicationFactor: 1}); err != nil {
		t.Fatal(err)
	}
	args := []string{"ops", "workspace", "show", "--master", h.Addr(), "--volume", "show-deleted", "--timeout", "2s"}
	if code, out, diag := runCLI(args); code != 0 || !strings.Contains(out, "volume: show-deleted") {
		t.Fatalf("live read: exit=%d out=%q stderr=%q", code, out, diag)
	}
	reserved, err := client.ReserveVolumeDeletion(ctx, &control.MarkVolumeDeletingRequest{VolumeId: "show-deleted", Token: "delete-show"})
	if err != nil || !reserved.GetKnown() || !h.Lifecycle().Deletions.Reserved("show-deleted") {
		t.Fatalf("reserve: reply=%v err=%v", reserved, err)
	}
	code, out, diag := runCLI(args)
	if code != 1 || out != "" || !strings.Contains(diag, "not_admitted") || !strings.Contains(diag, "being deleted") {
		t.Fatalf("deleted read: exit=%d out=%q stderr=%q", code, out, diag)
	}
}
