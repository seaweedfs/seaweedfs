package storage

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func TestTryProtoDoesNotWaitForAWrite(t *testing.T) {
	state, err := NewState(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}
	if !state.TryProto().GetMaintenance() {
		t.Fatal("want the state in maintenance")
	}

	state.mu.Lock() // as Update holds it while it writes
	defer state.mu.Unlock()
	if got := state.TryProto(); got != nil {
		t.Fatalf("got %v while the state is being written", got)
	}
}
