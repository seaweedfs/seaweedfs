package weed_server

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	hashicorpRaft "github.com/hashicorp/raft"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestEnsureStartedAtRecordsOnce(t *testing.T) {
	topo := topology.NewTopology("topo", nil, 0, 5, false)
	fsm := &StateMachine{topo: topo}
	persists := 0
	persist := func(command *topology.MaxVolumeIdCommand) error {
		persists++
		if persists == 1 {
			return errors.New("not applied")
		}
		b, err := json.Marshal(command)
		if err != nil {
			return err
		}
		if res := fsm.Apply(&hashicorpRaft.Log{Data: b}); res != nil {
			return res.(error)
		}
		return nil
	}
	isLeader := func() bool { return true }

	EnsureStartedAt(topo, isLeader, persist)
	first := topo.GetStartedAt()
	if first == 0 || persists != 2 {
		t.Fatalf("StartedAt = %d after %d persists, want it recorded on the retry", first, persists)
	}
	EnsureStartedAt(topo, isLeader, persist)
	if persists != 2 || topo.GetStartedAt() != first {
		t.Fatalf("second run persisted again or moved StartedAt: persists=%d StartedAt=%d", persists, topo.GetStartedAt())
	}
}

func TestEnsureStartedAtSkipsFollower(t *testing.T) {
	topo := topology.NewTopology("topo", nil, 0, 5, false)
	EnsureStartedAt(topo, func() bool { return false }, func(*topology.MaxVolumeIdCommand) error {
		t.Fatal("follower must not record StartedAt")
		return nil
	})
}

func TestStartedAtSurvivesSnapshot(t *testing.T) {
	topo := topology.NewTopology("topo", nil, 0, 5, false)
	topo.SetTopologyId("cluster-a")
	startedAt := time.Now().Unix()
	topo.SetStartedAt(startedAt)
	state, err := StateMachine{topo: topo}.Save()
	if err != nil {
		t.Fatalf("save: %v", err)
	}

	restored := topology.NewTopology("topo", nil, 0, 5, false)
	if err := (StateMachine{topo: restored}).Recovery(state); err != nil {
		t.Fatalf("recovery: %v", err)
	}
	if got := restored.GetStartedAt(); got != startedAt {
		t.Fatalf("recovered StartedAt = %d, want %d", got, startedAt)
	}

	fromState := topology.NewTopology("topo", nil, 0, 5, false)
	fromState.SetTopologyId("cluster-a")
	recoverTopologyIdFromState(state, fromState)
	if got := fromState.GetStartedAt(); got != startedAt {
		t.Fatalf("StartedAt from snapshot state = %d, want %d", got, startedAt)
	}
}
