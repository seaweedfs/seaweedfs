package storage

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

const (
	StateFileName = "state.pb"
	StateFileMode = 0644
)

type State struct {
	filePath string
	pb       atomic.Pointer[volume_server_pb.VolumeServerState]

	mu sync.Mutex // serializes changes, and is held while one is written
}

func NewState(dir string) (*State, error) {
	state := &State{
		filePath: filepath.Join(dir, StateFileName),
	}

	err := state.Load()
	return state, err
}

// Proto returns the last state saved, without waiting for one being written,
// which can take long on a slow disk.
func (st *State) Proto() *volume_server_pb.VolumeServerState {
	return st.pb.Load()
}

func (st *State) Load() error {
	st.mu.Lock()
	defer st.mu.Unlock()

	state := &volume_server_pb.VolumeServerState{}

	if !util.FileExists(st.filePath) {
		st.pb.Store(state)
		glog.V(1).Infof("No preexisting store state at %s", st.filePath)
		return nil
	}

	binPb, err := os.ReadFile(st.filePath)
	if err != nil {
		st.pb.Store(nil)
		return fmt.Errorf("failed to read store state from %s : %v", st.filePath, err)
	}
	if err := proto.Unmarshal(binPb, state); err != nil {
		st.pb.Store(nil)
		return fmt.Errorf("failed to parse store state from %s : %v", st.filePath, err)
	}

	st.pb.Store(state)
	glog.V(1).Infof("Got store state from %s: %v", st.filePath, state)
	return nil
}

// save writes state, which takes effect once it is on disk.
func (st *State) save(state *volume_server_pb.VolumeServerState) error {
	binPb, err := proto.Marshal(state)
	if err != nil {
		return fmt.Errorf("failed to serialize store state %v: %s", state, err)
	}
	// Written beside it first: a write over the file in place that a full disk or
	// a crash cuts short loses the state, and the next start stops at what is left.
	tmpPath := st.filePath + ".tmp"
	if err = util.WriteFile(tmpPath, binPb, StateFileMode); err == nil {
		err = os.Rename(tmpPath, st.filePath)
	}
	if err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("failed to write store state to %s : %v", st.filePath, err)
	}
	if err = util.FsyncDir(filepath.Dir(st.filePath)); err != nil {
		glog.Warningf("store state in %s: %v", st.filePath, err)
	}

	st.pb.Store(state)
	glog.V(1).Infof("Saved store state %v to %s", state, st.filePath)
	return nil
}

func (st *State) Save() error {
	st.mu.Lock()
	defer st.mu.Unlock()

	state := st.pb.Load()
	if state == nil {
		state = &volume_server_pb.VolumeServerState{}
	}
	return st.save(state)
}

func (st *State) Update(state *volume_server_pb.VolumeServerState) error {
	st.mu.Lock()
	defer st.mu.Unlock()

	if state == nil {
		return nil
	}
	if got, want := st.Proto().GetVersion(), state.GetVersion(); got != want {
		return fmt.Errorf("version mismatch for VolumeServerState (got %d, want %d)", got, want)
	}

	next := &volume_server_pb.VolumeServerState{}
	proto.Merge(next, state)
	next.Version = next.GetVersion() + 1

	return st.save(next)
}
