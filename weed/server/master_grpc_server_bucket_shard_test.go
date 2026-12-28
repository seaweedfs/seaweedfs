package weed_server

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	hashicorpRaft "github.com/hashicorp/raft"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/sequence"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

func TestRaftStateKeepsBucketShards(t *testing.T) {
	newTopology := func() *topology.Topology {
		return topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	}
	change := func(owner string, version, tableVersion uint64) *hashicorpRaft.Log {
		entry, _ := json.Marshal(&topology.MaxVolumeIdCommand{BucketShard: &topology.BucketShard{Bucket: "b", Owner: owner, Version: version}, BucketShardsVersion: tableVersion})
		return &hashicorpRaft.Log{Data: entry}
	}

	recorded := newTopology()
	(&StateMachine{topo: recorded}).Apply(change("f1", 0, 0))
	snapshot, err := StateMachine{topo: recorded}.Save()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTopology()
	if err := (StateMachine{topo: restored}).Recovery(snapshot); err != nil {
		t.Fatal(err)
	}
	for _, topo := range []*topology.Topology{recorded, restored} {
		(&StateMachine{topo: topo}).Apply(change("f2", 1, 1))
	}
	if got, want := restored.BucketShards.Table(), recorded.BucketShards.Table(); want == nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("restored %+v, want %+v", got, want)
	}
}

// A snapshot can have more of the log than the index it is stored with says.
func TestRepeatedBucketShardChanges(t *testing.T) {
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	for round := range 3 {
		if round == 2 {
			snapshot, err := StateMachine{topo: topo}.Save()
			if err != nil {
				t.Fatal(err)
			}
			topo = topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
			if err := (StateMachine{topo: topo}).Recovery(snapshot); err != nil {
				t.Fatal(err)
			}
		}
		for tableVersion, shard := range []topology.BucketShard{{Bucket: "b", Owner: "f1"}, {Bucket: "b", Version: 1}} {
			entry, _ := json.Marshal(&topology.MaxVolumeIdCommand{BucketShard: &shard, BucketShardsVersion: uint64(tableVersion)})
			(&StateMachine{topo: topo}).Apply(&hashicorpRaft.Log{Data: entry})
		}
		if table := topo.BucketShards.Table(); table.Version != 2 || len(table.Shards) != 0 {
			t.Fatalf("%+v", table)
		}
	}
}

func TestNoBucketShardsOnAReadOnlyMaster(t *testing.T) {
	ms := &MasterServer{Topo: topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)}
	ms.Topo.SetMetaReadOnly(true)
	if _, err := ms.leadBucketShards(); status.Code(err) != codes.FailedPrecondition {
		t.Fatal(err)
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
	leases.ends["/gone"] = time.Now().Add(-time.Second)
	leases.renew("", "f1", time.Now())
	if len(leases.ends) != 1 {
		t.Fatalf("keeps leases that ran out: %v", leases.ends)
	}
	leases.renew("", "f3:1.2", time.Now())
	if left := leases.left("", "f3:1"); left <= bucketLeaseDuration-time.Second {
		t.Fatalf("lease of a filer named without its gRPC port: %v", left)
	}
	if left := leases.left("group", "f1"); left > 0 {
		t.Fatalf("filer of another group has %v left", left)
	}
	leases.forget()
	if leases.leads(1) {
		t.Fatal("still leads after a change of unknown outcome")
	}
	leases.lead(2)
	if left := leases.left("", "f2"); left < bucketLeaseDuration-time.Second {
		t.Fatalf("a new leader waits only %v", left)
	}
}

func TestRefusedFilerLearnsWhetherThereAreBucketShards(t *testing.T) {
	r, _ := newInmemRaftLeader(t, "m1")
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	topo.HashicorpRaft = r
	ms := &MasterServer{Topo: topo, guard: security.NewGuard([]string{"10.0.0.1"}, "", 0, "", 0, "", "")}
	ctx, req := ctxFromHost("10.13.37.66"), &master_pb.LeaseBucketShardsRequest{Filer: "f1"}
	resp, err := ms.LeaseBucketShards(ctx, req)
	if err != nil || resp.LeaseMs != 0 || resp.TableVersion != 0 {
		t.Fatalf("without shards: %v, %v", resp, err)
	}
	topo.BucketShards.Apply(&topology.MaxVolumeIdCommand{BucketShard: &topology.BucketShard{Bucket: "b", Owner: "f2"}})
	if _, err = ms.LeaseBucketShards(ctx, req); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("with a shard: %v", err)
	}
	other := &master_pb.LeaseBucketShardsRequest{FilerGroup: "other", Filer: "f3"}
	if resp, err = ms.LeaseBucketShards(ctx, other); err != nil || resp.LeaseMs != 0 || resp.TableVersion != 0 {
		t.Fatalf("with a shard of another group: %v, %v", resp, err)
	}
	topo.BucketShards.Apply(&topology.MaxVolumeIdCommand{BucketShard: &topology.BucketShard{Bucket: "b", Version: 1}, BucketShardsVersion: 1})
	if resp, err = ms.LeaseBucketShards(ctx, req); err != nil || resp.LeaseMs != 0 {
		t.Fatalf("after the last shard is gone: %v, %v", resp, err)
	}
}
