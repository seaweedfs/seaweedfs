package storage

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

func TestProtoDoesNotWaitForAWrite(t *testing.T) {
	state, err := NewState(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}

	state.mu.Lock() // as Update holds it while it writes
	defer state.mu.Unlock()
	read := make(chan *volume_server_pb.VolumeServerState, 1)
	go func() { read <- state.Proto() }()
	select {
	case got := <-read:
		if !got.GetMaintenance() {
			t.Fatalf("got %v, want the last state saved", got)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read waits for the write")
	}
}

func TestFailedSaveLeavesTheState(t *testing.T) {
	state, err := NewState(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	state.filePath = t.TempDir() // a directory cannot be written as a file
	if err := state.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err == nil {
		t.Fatal("want the save to fail")
	}
	if got := state.Proto(); got.GetMaintenance() || got.GetVersion() != 0 {
		t.Fatalf("got %v after a failed save", got)
	}
}
