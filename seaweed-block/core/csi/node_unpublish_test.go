package csi

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	csipb "github.com/container-storage-interface/spec/lib/go/csi"
)

// A pod whose volume was never mounted on the node wrote to the node's disk:
// what is there is the only copy.
func TestNodeUnpublishKeepsFilesOfATargetThatIsNotMounted(t *testing.T) {
	ns := newTestNode(newMockISCSIUtil(), newMockMountUtil())
	target := filepath.Join(t.TempDir(), "mount")
	file := filepath.Join(target, "data")
	if err := os.Mkdir(target, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte("only copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	req := &csipb.NodeUnpublishVolumeRequest{VolumeId: "v1", TargetPath: target}
	if _, err := ns.NodeUnpublishVolume(context.Background(), req); err == nil {
		t.Error("unpublish of a target that holds files succeeded")
	}
	if got, err := os.ReadFile(file); err != nil || string(got) != "only copy" {
		t.Fatalf("the pod's file after unpublish: %q, %v", got, err)
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	for _, state := range []string{"empty", "gone"} {
		if _, err := ns.NodeUnpublishVolume(context.Background(), req); err != nil {
			t.Errorf("unpublish of a target that is %s: %v", state, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Errorf("the target is still there: %v", err)
		}
	}
}
