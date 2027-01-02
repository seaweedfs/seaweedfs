package weed_server

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	hashicorpRaft "github.com/hashicorp/raft"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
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
	for version, set := range []topology.BucketAssignment{{Assignment: topology.AssignAuto}, {Bucket: "b", Assignment: topology.AssignNever}, {Bucket: "c", Assignment: topology.AssignNever}, {Bucket: "c"}} {
		entry, _ := json.Marshal(&topology.MaxVolumeIdCommand{BucketAssignment: &set, BucketShardsVersion: uint64(version + 1)})
		(&StateMachine{topo: recorded}).Apply(&hashicorpRaft.Log{Data: entry})
	}
	snapshot, err := StateMachine{topo: recorded}.Save()
	if err != nil {
		t.Fatal(err)
	}
	restored := newTopology()
	if err := (StateMachine{topo: restored}).Recovery(snapshot); err != nil {
		t.Fatal(err)
	}
	for _, topo := range []*topology.Topology{recorded, restored} {
		(&StateMachine{topo: topo}).Apply(change("f2", 1, 5))
		shard, _ := topo.BucketShards.Get("", "b")
		require.Equal(t, "f2", shard.Owner)
		require.Equal(t, map[string]string{"": "auto", "b": "never"}, topo.BucketShards.Assignments(""))
		require.Equal(t, "never", topo.BucketShards.Assignment("", "b"))
		require.Equal(t, "auto", topo.BucketShards.Assignment("", "c"))
		require.Equal(t, "never", topo.BucketShards.Assignment("another group", "c"))
		require.Equal(t, []string{""}, topo.BucketShards.AutoGroups())
	}
	if got, want := restored.BucketShards.Table(), recorded.BucketShards.Table(); want == nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("restored %+v, want %+v", got, want)
	}
}

func TestRaftStateKeepsBucketNames(t *testing.T) {
	topo := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
	entry, _ := json.Marshal(&topology.MaxVolumeIdCommand{BucketNamesChange: &topology.BucketNamesChange{Claims: []topology.BucketName{{Bucket: "photos", FilerGroup: "east"}}}})
	(&StateMachine{topo: topo}).Apply(&hashicorpRaft.Log{Data: entry})
	require.Equal(t, []topology.BucketName{{Bucket: "photos", FilerGroup: "east", Version: 1}}, topo.BucketNames.Get())

	saved, err := StateMachine{topo: topo}.Save()
	require.NoError(t, err)
	snapshot, err := (&StateMachine{topo: topo}).Snapshot()
	require.NoError(t, err)
	hashicorpSaved, err := json.Marshal(snapshot)
	require.NoError(t, err)
	for _, data := range [][]byte{saved, hashicorpSaved} {
		restored := topology.NewTopology("test", sequence.NewMemorySequencer(), 32*1024, 5, false)
		require.NoError(t, StateMachine{topo: restored}.Recovery(data))
		require.Equal(t, topo.BucketNames.Table(), restored.BucketNames.Table())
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

func TestChooseBucketCopies(t *testing.T) {
	const owner = "a1:8888"
	for _, test := range []struct {
		name   string
		filers map[string]string // data center and rack
		noLogs string
		busy   string
		want   []string
	}{
		{"nothing named", map[string]string{"a1:8889": "/", "a2:8888": "/", "a3:8888": "/", "a4:8888": "/"}, "", "", []string{"a2:8888", "a3:8888"}},
		{"fewest buckets", map[string]string{"a2:8888": "/", "a3:8888": "/", "a4:8888": "/"}, "", "a2:8888", []string{"a3:8888", "a4:8888"}},
		{"same machine as a last resort", map[string]string{"a1:8889": "/", "a2:8888": "/"}, "", "", []string{"a2:8888", "a1:8889"}},
		{"other racks", map[string]string{"a2:8888": "/r1", "a3:8888": "/r2", "a4:8888": "/r2", "a5:8888": "/r3"}, "", "", []string{"a3:8888", "a5:8888"}},
		{"a second data center", map[string]string{"a2:8888": "/r1", "a3:8888": "/r2", "b1:8888": "b/r1", "c1:8888": "c/r1"}, "", "", []string{"a3:8888", "b1:8888"}},
		{"no other one in the data center", map[string]string{"b1:8888": "b/r1", "b2:8888": "b/r2", "c1:8888": "c/r1"}, "", "", []string{"b1:8888", "c1:8888"}},
		{"another store", map[string]string{"a2:8888": "/", "a3:8888": "/"}, "a2:8888", "", []string{"a3:8888"}},
		{"the owner on another store", map[string]string{"a2:8888": "/", "a3:8888": "/"}, owner, "", nil},
		{"alone", nil, "", "", nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			ms := &MasterServer{Cluster: cluster.NewCluster(), Topo: topology.NewTopology("topo", sequence.NewMemorySequencer(), 1024, 5, false)}
			add := func(filer, place string) {
				dataCenter, rack, _ := strings.Cut(place, "/")
				ms.Cluster.AddClusterNode("", cluster.FilerType, cluster.DataCenter(dataCenter), cluster.Rack(rack), pb.ServerAddress(filer), "")
			}
			ms.bucketLeases.lead(1)
			add(owner, "/r1")
			ms.bucketLeases.heard(&master_pb.LeaseBucketShardsRequest{Filer: owner, HasBucketLogs: owner != test.noLogs})
			for filer, place := range test.filers {
				add(filer, place)
				ms.bucketLeases.heard(&master_pb.LeaseBucketShardsRequest{Filer: filer, HasBucketLogs: filer != test.noLogs})
			}
			if test.busy != "" {
				ms.Topo.BucketShards.Apply(&topology.MaxVolumeIdCommand{BucketShard: &topology.BucketShard{Bucket: "other", Owner: test.busy}})
			}
			require.Equal(t, test.want, ms.chooseBucketCopies("", owner, nil, nil))
		})
	}
}
