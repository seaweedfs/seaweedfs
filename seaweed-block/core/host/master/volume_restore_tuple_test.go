package master

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
)

// GetVolume answers a restore target's recorded restore tuple, read-only,
// so a caller can tell which restore request a target belongs to before
// acting on it; a plain volume answers it empty.
func TestGetVolumeAnswersTheRecordedRestoreTuple(t *testing.T) {
	dir := t.TempDir()
	const id = "1234567890abcdef1234567890abcdef"
	recs := map[string]lifecycle.VolumeSpec{
		"plain":  {VolumeID: "plain", SizeBytes: 1 << 20, ReplicationFactor: 1, LayoutID: id},
		"target": {VolumeID: "target", SizeBytes: 1 << 20, ReplicationFactor: 1, LayoutID: id, SourceVolume: "src", SourceLayoutID: "fedcba0987654321fedcba0987654321", SourceSnapshot: "s1", CreateRequestID: "restore-0123"},
	}
	for name, spec := range recs {
		raw, _ := json.Marshal(lifecycle.VolumeRecord{Spec: spec})
		if err := os.WriteFile(filepath.Join(dir, name+".json"), raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	store, err := lifecycle.OpenFileStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	svc := newServices(&Host{lifecycle: &LifecycleStores{Volumes: store}})
	got, err := svc.GetVolume(context.Background(), &control.GetLifecycleVolumeRequest{VolumeId: "target"})
	if err != nil || got.GetSourceVolume() != "src" || got.GetSourceSnapshot() != "s1" || got.GetCreateRequestId() != "restore-0123" {
		t.Fatalf("restore target: %+v %v", got, err)
	}
	got, err = svc.GetVolume(context.Background(), &control.GetLifecycleVolumeRequest{VolumeId: "plain"})
	if err != nil || got.GetSourceVolume() != "" || got.GetSourceSnapshot() != "" || got.GetCreateRequestId() != "" {
		t.Fatalf("plain volume: %+v %v", got, err)
	}
}
