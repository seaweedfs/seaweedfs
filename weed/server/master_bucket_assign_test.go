package weed_server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

func TestBucketLoadsDecideWhatGetsAnOwner(t *testing.T) {
	var l bucketLoads
	now := time.Now()
	report := func(filer string, at time.Duration, loads map[string]*master_pb.BucketLoad) {
		l.report(&master_pb.LeaseBucketShardsRequest{FilerGroup: "g", Filer: filer, LoadsMs: 10_000, Loads: loads}, now.Add(at))
	}
	assignable := func(at time.Duration) []string {
		buckets, _ := l.assignable("g", now.Add(at))
		return buckets
	}
	requests := func(perSecond uint64) *master_pb.BucketLoad {
		return &master_pb.BucketLoad{Requests: perSecond * 10}
	}
	for _, at := range []time.Duration{0, bucketAssignSeen - 2*time.Second} {
		report("f1", at, map[string]*master_pb.BucketLoad{"small": requests(5), "shared": requests(1500), "huge": {Requests: 1, Bytes: 2 * bucketAssignMaxBytes}})
		report("f2", at+time.Second, map[string]*master_pb.BucketLoad{"shared": requests(1500)})
	}
	require.Empty(t, assignable(bucketAssignSeen-time.Second), "too early to tell")
	require.Equal(t, []string{"small"}, assignable(bucketAssignSeen), "one filer can not serve what two do, nor copy a huge one")
	other, _ := l.assignable("", now.Add(bucketAssignSeen))
	require.Empty(t, other)
	_, loads := l.assignable("g", now)
	require.Equal(t, map[string]float64{"f1": 1505.1, "f2": 1500}, loads)

	calm := bucketAssignSeen + bucketAssignQuiet
	report("f1", calm, map[string]*master_pb.BucketLoad{"shared": requests(10)})
	require.Equal(t, []string{"shared"}, assignable(calm+time.Second), "it calmed down, and the other one may be deleted")
	report("f1", calm, map[string]*master_pb.BucketLoad{"shared": requests(10), "small": requests(5)})
	require.Equal(t, []string{"shared", "small"}, assignable(calm+time.Second))
	l.holdBack("g", "small", now.Add(2*bucketAssignQuiet))
	require.Equal(t, []string{"shared"}, assignable(calm+time.Second))
	report("f1", calm+bucketLoadForget+time.Second, nil)
	require.Empty(t, l.buckets)

	l.report(&master_pb.LeaseBucketShardsRequest{FilerGroup: "g", Filer: "f1"}, now)
	require.Len(t, l.filers, 1, "a renewal without a report changes nothing")
}

func TestLeastLoaded(t *testing.T) {
	filers := []string{"f1:8888.18888", "f2:8888", "f3:8888"}
	require.Equal(t, "f3:8888", leastLoaded(filers, map[string]float64{"f1:8888": 900, "f2:8888": 500, "f3:8888": 120}, map[string]int{"f3:8888": 50}))
	require.Equal(t, "f2:8888", leastLoaded(filers, map[string]float64{"f1:8888": 1, "f2:8888": 30, "f3:8888": 0}, map[string]int{"f1:8888": 2, "f2:8888": 1, "f3:8888": 2}), "about the same load: the fewest buckets")
	require.Equal(t, "f1:8888.18888", leastLoaded(filers, nil, nil))
}
