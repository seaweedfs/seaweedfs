package weed_server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestOwnerIsGoneOnceItsBucketsAreTakenOver(t *testing.T) {
	var table bucketShardTable
	version := uint64(0)
	update := func(shards ...*master_pb.BucketShard) map[string]map[string]bool {
		version++
		table.update(&master_pb.LeaseBucketShardsResponse{TableVersion: version, Shards: shards}, time.Now())
		return table.takenOver()
	}
	of := func(bucket string, term uint64, owner, takenFrom string, upToDate ...string) *master_pb.BucketShard {
		return &master_pb.BucketShard{Bucket: bucket, Term: term, Owner: owner, TakenFrom: takenFrom, UpToDate: upToDate}
	}
	require.Empty(t, update(of("old", 1, "f2:1", "f1:1"), of("x", 2, "f1:1", "", "f2:1"), of("y", 3, "f1:1", "", "f2:1"), of("alone", 4, "f1:1", "")), "it was taken over before this filer began")
	require.Empty(t, update(of("x", 5, "f2:1", "f1:1"), of("y", 3, "f1:1", "", "f2:1"), of("alone", 4, "f1:1", "")), "y is next")
	want := map[string]map[string]bool{"f1:1": {"x": true, "y": true}}
	require.Equal(t, want, update(of("x", 5, "f2:1", "f1:1"), of("y", 6, "f3:1", "f1:1"), of("alone", 4, "f1:1", "")), "no copy can take over the last one")
	table.forgetTaken("f1:1")
	require.Empty(t, table.takenOver())
	require.Empty(t, update(of("x", 7, "f1:1", "", "f2:1"), of("y", 6, "f3:1", "f1:1")), "x was handed back")
}
