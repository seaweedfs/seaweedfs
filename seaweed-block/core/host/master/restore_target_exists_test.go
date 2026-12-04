package master

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A restore into a name that already holds a plain volume (a cluster-spec
// entry with size_bytes creates one, empty) is refused naming that cause and
// the cure, not "another restore request". Control: a target bound to
// another restore request is still refused as such.
func TestARestoreOverAPlainVolumeNamesTheRealCause(t *testing.T) {
	dir := t.TempDir()
	const id = "1234567890abcdef1234567890abcdef"
	recs := map[string]lifecycle.VolumeSpec{
		"plain":  {VolumeID: "plain", SizeBytes: 1 << 20, ReplicationFactor: 1, LayoutID: id},
		"target": {VolumeID: "target", SizeBytes: 1 << 20, ReplicationFactor: 1, LayoutID: id, SourceVolume: "source", SourceLayoutID: "fedcba0987654321fedcba0987654321", SourceSnapshot: "s1", CreateRequestID: "restore-1"},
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
	svc := newServices(&Host{lifecycle: &LifecycleStores{Volumes: store, Deletions: &lifecycle.DeletionReservationStore{}}})

	_, err = svc.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "plain", SourceVolume: "source", SourceSnapshot: "s1", CreateRequestId: "restore-1"})
	if status.Code(err) != codes.AlreadyExists || !strings.Contains(err.Error(), "plain already exists as a volume") || !strings.Contains(err.Error(), "without size_bytes") ||
		strings.Contains(err.Error(), "another restore request") {
		t.Fatalf("restore over a plain volume: %v; want AlreadyExists naming the existing volume", err)
	}
	_, err = svc.CreateVolume(context.Background(), &control.CreateVolumeRequest{VolumeId: "target", SourceVolume: "source", SourceSnapshot: "s1", CreateRequestId: "restore-2"})
	if status.Code(err) != codes.AlreadyExists || !strings.Contains(err.Error(), "bound to another restore request") {
		t.Fatalf("restore over another restore's target: %v; want bound to another restore request", err)
	}
}
