package storage

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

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

// A save replaces the file and does not write over it: what cuts a save short,
// a full disk or a crash, leaves the state that was saved before.
func TestSaveReplacesTheStateFile(t *testing.T) {
	dir := t.TempDir()
	state, err := NewState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := state.Update(&volume_server_pb.VolumeServerState{Maintenance: true}); err != nil {
		t.Fatal(err)
	}
	before := filepath.Join(dir, "before")
	if err := os.Link(state.filePath, before); err != nil {
		t.Skipf("no second name for the file: %v", err)
	}
	if err := state.Update(&volume_server_pb.VolumeServerState{Version: 1}); err != nil {
		t.Fatal(err)
	}

	data, err := os.ReadFile(before)
	if err != nil {
		t.Fatal(err)
	}
	old := &volume_server_pb.VolumeServerState{}
	if err := proto.Unmarshal(data, old); err != nil || !old.GetMaintenance() || old.GetVersion() != 1 {
		t.Errorf("the file before the save now has %v: %v", old, err)
	}
	again, err := NewState(dir)
	if err != nil {
		t.Fatal(err)
	}
	if got := again.Proto(); got.GetMaintenance() || got.GetVersion() != 2 {
		t.Errorf("read back %v", got)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
		t.Errorf("left behind in the directory: %v %v", files, err)
	}
}
