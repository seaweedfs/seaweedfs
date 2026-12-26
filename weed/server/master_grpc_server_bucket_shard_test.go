package weed_server

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	hashicorpRaft "github.com/hashicorp/raft"

	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestRaftStateKeepsBucketShards(t *testing.T) {
	newTopology := func() *topology.Topology {
		return topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	}
	change := func(owner string, version uint64) *hashicorpRaft.Log {
		entry, _ := json.Marshal(&topology.MaxVolumeIdCommand{BucketShard: &topology.BucketShard{Bucket: "b", Owner: owner, Version: version}})
		return &hashicorpRaft.Log{Data: entry}
	}

	recorded := newTopology()
	(&StateMachine{topo: recorded}).Apply(change("f1", 0))
	snapshot, err := StateMachine{topo: recorded}.Save()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTopology()
	if err := (StateMachine{topo: restored}).Recovery(snapshot); err != nil {
		t.Fatal(err)
	}
	for _, topo := range []*topology.Topology{recorded, restored} {
		(&StateMachine{topo: topo}).Apply(change("f2", 1))
	}
	if got, want := restored.BucketShards.Table(), recorded.BucketShards.Table(); want == nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("restored %+v, want %+v", got, want)
	}
}

func TestBucketLeases(t *testing.T) {
	leases := &bucketLeases{}
	leases.lead(1)
	leases.since = time.Now().Add(-bucketLeaseDuration)
	if left := leases.left("", "f1"); left > 0 {
		t.Fatalf("unheard filer has %v left", left)
	}
	// a leader that last heard from the others 4s ago
	if left := leases.renew("", "f1", time.Now().Add(-4*time.Second)); left > bucketLeaseDuration-4*time.Second {
		t.Fatalf("lease of %v", left)
	}
	if left := leases.left("", "f1"); left <= 0 {
		t.Fatal("renewed lease has run out")
	}
	if left := leases.left("group", "f1"); left > 0 {
		t.Fatalf("filer of another group has %v left", left)
	}
	leases.lead(2)
	if left := leases.left("", "f2"); left < bucketLeaseDuration-time.Second {
		t.Fatalf("a new leader waits only %v", left)
	}
}
