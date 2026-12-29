package weed_server

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

const (
	bucketAssignInterval = 5 * time.Second
	bucketAssignFilers   = 3
	// One filer took 24000 creates a second on a laptop, for all its buckets.
	bucketAssignMaxRate  = 2000.0
	bucketAssignMaxBytes = 1 << 30 // a new copy fetches all of it
	bucketAssignSeen     = time.Minute
	bucketAssignQuiet    = 10 * time.Minute // since it was too busy, or did not start
	bucketAssignStarting = 10               // at a time, requests for them wait
	bucketLoadStale      = 3 * bucketLoadInterval
	bucketLoadForget     = time.Hour
	// filerLoadStep makes filers equally busy that differ by less.
	filerLoadStep = 100.0
)

// bucketLoads is what the filers report, known to the leader only.
type bucketLoads struct {
	mu      sync.Mutex
	filers  map[string]*filerLoad  // by group and filer
	buckets map[string]*bucketLoad // by group and bucket
}

type filerLoad struct {
	at      time.Time
	total   float64            // requests a second
	busy    time.Time          // since when, zero if it is not
	buckets map[string]float64 // by group and bucket
}

type bucketLoad struct {
	filerGroup, bucket string

	since time.Time
	last  time.Time
	hold  time.Time // no owner before this
	bytes uint64
}

func (l *bucketLoads) report(req *master_pb.LeaseBucketShardsRequest, now time.Time) {
	if req.LoadsMs <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.filers == nil {
		l.filers, l.buckets = make(map[string]*filerLoad), make(map[string]*bucketLoad)
	}
	maps.DeleteFunc(l.buckets, func(_ string, b *bucketLoad) bool { return now.Sub(b.last) > bucketLoadForget })
	maps.DeleteFunc(l.filers, func(_ string, f *filerLoad) bool { return now.Sub(f.at) > bucketLoadStale })
	from, filer := &filerLoad{at: now, buckets: make(map[string]float64, len(req.Loads))}, req.FilerGroup+"/"+topology.FilerKey(req.Filer)
	before := l.filers[filer]
	l.filers[filer] = from
	for bucket, load := range req.Loads {
		key, rate := req.FilerGroup+"/"+bucket, float64(load.Requests)*1000/float64(req.LoadsMs)
		from.buckets[key], from.total = rate, from.total+rate
		b, found := l.buckets[key]
		if !found {
			b = &bucketLoad{filerGroup: req.FilerGroup, bucket: bucket, since: now}
			l.buckets[key] = b
		}
		b.last = now
		all := 0.0
		for _, f := range l.filers {
			all += f.buckets[key]
		}
		if load.Bytes > 0 { // else its db was just closed
			b.bytes = load.Bytes
		}
		if all > bucketAssignMaxRate {
			b.hold = now.Add(bucketAssignQuiet)
		}
	}
	if from.total > filerBusyRate {
		from.busy = now
		if before != nil && !before.busy.IsZero() {
			from.busy = before.busy
		}
	}
}

// busiest returns the filer with the most load of those busy for a while, and
// what each filer serves.
func (l *bucketLoads) busiest(filerGroup string, now time.Time) (busy string, loads map[string]float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	loads = make(map[string]float64)
	for key, f := range l.filers {
		filer, found := strings.CutPrefix(key, filerGroup+"/")
		if !found || now.Sub(f.at) > bucketLoadStale {
			continue
		}
		loads[filer] = f.total
		if !f.busy.IsZero() && now.Sub(f.busy) >= bucketAssignSeen && (busy == "" || f.total > loads[busy]) {
			busy = filer
		}
	}
	return busy, loads
}

func (l *bucketLoads) of(filerGroup, bucket string) (rate float64, bytes uint64) {
	rate = l.rate(filerGroup, bucket)
	l.mu.Lock()
	defer l.mu.Unlock()
	if b := l.buckets[filerGroup+"/"+bucket]; b != nil {
		bytes = b.bytes
	}
	return rate, bytes
}

// assignable returns the buckets of a group that may get an owner, and what each
// filer serves. A bucket not in use now may be gone.
func (l *bucketLoads) assignable(filerGroup string, now time.Time) (buckets []string, loads map[string]float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, b := range l.buckets {
		if b.filerGroup == filerGroup && now.Sub(b.since) >= bucketAssignSeen && now.Sub(b.last) <= bucketLoadStale && now.After(b.hold) && b.bytes <= bucketAssignMaxBytes {
			buckets = append(buckets, b.bucket)
		}
	}
	slices.Sort(buckets)
	loads = make(map[string]float64)
	for key, f := range l.filers {
		if filer, found := strings.CutPrefix(key, filerGroup+"/"); found {
			loads[filer] = f.total
		}
	}
	return buckets, loads
}

// holdBack is for a bucket that gets an owner now, in case it does not start.
func (l *bucketLoads) holdBack(filerGroup, bucket string, until time.Time) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if b := l.buckets[filerGroup+"/"+bucket]; b != nil {
		b.hold = until
	}
}

func (l *bucketLoads) rate(filerGroup, bucket string) (rate float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, f := range l.filers {
		rate += f.buckets[filerGroup+"/"+bucket]
	}
	return rate
}

func (ms *MasterServer) SetBucketAssignment(ctx context.Context, req *master_pb.SetBucketAssignmentRequest) (*master_pb.SetBucketAssignmentResponse, error) {
	if err := ms.checkGrpcAdminAuth(ctx); err != nil {
		return nil, err
	}
	if !slices.Contains([]string{"", topology.AssignAuto, topology.AssignNever}, req.Assignment) || strings.Contains(req.Bucket, "/") {
		return nil, status.Errorf(codes.InvalidArgument, "bad assignment %q of bucket %q", req.Assignment, req.Bucket)
	}
	ms.bucketLeases.change.Lock()
	defer ms.bucketLeases.change.Unlock()
	term, err := ms.changeBucketShards(ctx)
	if err != nil {
		return nil, err
	}
	command := topology.NewMaxVolumeIdCommand(ms.Topo.GetMaxVolumeId(), "")
	command.BucketShardsVersion, command.BucketShardsTerm = ms.Topo.BucketShards.Version(), term
	command.BucketAssignment = &topology.BucketAssignment{FilerGroup: req.FilerGroup, Bucket: req.Bucket, Assignment: req.Assignment}
	if err := ms.syncRaftCommand(command); err != nil {
		ms.bucketLeases.forget() // the change may still be stored later
		return nil, status.Errorf(codes.Unavailable, "raft: %v", err)
	}
	if stored := ms.Topo.BucketShards.Assignments(req.FilerGroup)[req.Bucket]; stored != req.Assignment {
		return nil, status.Error(codes.Aborted, "another change came first")
	}
	return &master_pb.SetBucketAssignmentResponse{}, nil
}

// assignBuckets gives owners to buckets that one filer can serve, and copies to
// those that lack some.
func (ms *MasterServer) assignBuckets(ctx context.Context) {
	ticker := time.NewTicker(bucketAssignInterval)
	defer ticker.Stop()
	balance := newBucketBalance()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, filerGroup := range ms.Topo.BucketShards.Groups() {
			if _, err := ms.leadBucketShards(); err != nil {
				balance = newBucketBalance()
				break
			}
			ms.keepCopiesOf(ctx, balance, filerGroup, time.Now())
		}
		for _, filerGroup := range ms.Topo.BucketShards.AutoGroups() {
			if _, err := ms.leadBucketShards(); err != nil {
				break
			}
			ms.assignBucketsOf(ctx, filerGroup, time.Now())
			ms.balanceBuckets(ctx, balance, filerGroup, time.Now())
		}
	}
}

// filersWithBucketLogs returns the filers of a group, none if one can not own
// buckets.
func (ms *MasterServer) filersWithBucketLogs(filerGroup string) (filers []string) {
	for _, node := range ms.Cluster.ListClusterNode(cluster.FilerGroupName(filerGroup), cluster.FilerType) {
		if known := ms.bucketLeases.known(filerGroup, string(node.Address)); known == nil || !known.HasBucketLogs {
			return nil
		}
		filers = append(filers, string(node.Address))
	}
	return filers
}

func (ms *MasterServer) assignBucketsOf(ctx context.Context, filerGroup string, now time.Time) {
	filers := ms.filersWithBucketLogs(filerGroup)
	if len(filers) < bucketAssignFilers {
		return
	}
	buckets, loads := ms.bucketLoads.assignable(filerGroup, now)
	owned, starting, hasShard := make(map[string]int), 0, make(map[string]bool)
	for _, s := range ms.Topo.BucketShards.Group(filerGroup) {
		hasShard[s.Bucket] = true
		owned[topology.FilerKey(s.Owner)]++
		if s.Starting {
			starting++
		}
	}
	for _, bucket := range buckets {
		if starting >= bucketAssignStarting {
			return
		}
		if hasShard[bucket] || ms.Topo.BucketShards.Assignment(filerGroup, bucket) != topology.AssignAuto {
			continue
		}
		owner := leastLoaded(filers, loads, owned)
		ms.bucketLoads.holdBack(filerGroup, bucket, now.Add(bucketAssignQuiet))
		resp, err := ms.updateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: filerGroup, Shard: &master_pb.BucketShard{Bucket: bucket, Owner: owner}})
		if err != nil {
			glog.Warningf("assign bucket %s to %s: %v", bucket, owner, err)
			return
		}
		if resp.Conflict {
			continue
		}
		glog.V(0).Infof("assigned bucket %s to %s", bucket, owner)
		starting++
		owned[topology.FilerKey(owner)]++
		loads[topology.FilerKey(owner)] += ms.bucketLoads.rate(filerGroup, bucket)
	}
}

func leastLoaded(filers []string, loads map[string]float64, owned map[string]int) string {
	return slices.MinFunc(filers, func(a, b string) int {
		x, y := topology.FilerKey(a), topology.FilerKey(b)
		return cmp.Or(cmp.Compare(int(loads[x]/filerLoadStep), int(loads[y]/filerLoadStep)), owned[x]-owned[y], strings.Compare(x, y))
	})
}
