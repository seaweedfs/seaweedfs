package weed_server

import (
	"context"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// bucketCopyGone is longer than a filer takes to restart or to be upgraded.
const bucketCopyGone = 15 * time.Minute

// bucketBalance is used by assignBuckets only.
type bucketBalance struct {
	gone map[string]time.Time // since when, by group and filer
}

func newBucketBalance() *bucketBalance {
	return &bucketBalance{gone: make(map[string]time.Time)}
}

// connectedFilers also notes which filers of buckets are gone.
func (b *bucketBalance) connectedFilers(filerGroup string, nodes []*cluster.ClusterNode, shards []topology.BucketShard, now time.Time) map[string]bool {
	connected := make(map[string]bool)
	for _, node := range nodes {
		filer := topology.FilerKey(string(node.Address))
		connected[filer] = true
		delete(b.gone, filerGroup+"/"+filer)
	}
	for _, s := range shards {
		for _, filer := range s.Copies {
			key := filerGroup + "/" + topology.FilerKey(filer)
			if _, found := b.gone[key]; !found && !connected[topology.FilerKey(filer)] {
				b.gone[key] = now
			}
		}
	}
	return connected
}

func (b *bucketBalance) isGone(filerGroup, filer string, now time.Time) bool {
	since, found := b.gone[filerGroup+"/"+topology.FilerKey(filer)]
	return found && now.Sub(since) >= bucketCopyGone
}

// keepCopiesOf replaces the copies of filers that are gone for long.
func (ms *MasterServer) keepCopiesOf(ctx context.Context, b *bucketBalance, filerGroup string, now time.Time) {
	shards := ms.Topo.BucketShards.Group(filerGroup)
	connected := b.connectedFilers(filerGroup, ms.Cluster.ListClusterNode(cluster.FilerGroupName(filerGroup), cluster.FilerType), shards, now)
	copying := 0
	for _, s := range shards {
		if slices.ContainsFunc(s.Copies, func(f string) bool { return connected[topology.FilerKey(f)] && !slices.Contains(s.UpToDate, f) }) {
			copying++
		}
	}
	for _, s := range shards {
		copies := ms.nextCopies(b, s, connected, now)
		if len(copies) == len(s.Copies) || len(copies) > len(s.Copies) && copying >= bucketAssignStarting {
			continue
		}
		if len(copies) > len(s.Copies) {
			copying++
		}
		if !ms.changeCopies(ctx, s, copies, s.Home) {
			return
		}
	}
}

// nextCopies adds a copy first, and drops one only when enough others have all
// changes.
func (ms *MasterServer) nextCopies(b *bucketBalance, s topology.BucketShard, connected map[string]bool, now time.Time) []string {
	if s.Starting || !connected[topology.FilerKey(s.Owner)] || s.Home != "" && connected[topology.FilerKey(s.Home)] {
		return s.Copies
	}
	staying := slices.DeleteFunc(slices.Clone(s.Copies), func(f string) bool { return b.isGone(s.FilerGroup, f, now) })
	if len(staying) < bucketCopyCount {
		if chosen := ms.chooseBucketCopies(s.FilerGroup, s.Owner, staying, nil); len(chosen) > len(staying) {
			return append(slices.Clone(s.Copies), chosen[len(staying):]...)
		}
	}
	ready := slices.DeleteFunc(slices.Clone(s.UpToDate), func(f string) bool { return !connected[topology.FilerKey(f)] })
	if len(s.Copies) <= bucketCopyCount || len(ready) < bucketCopyCount {
		return s.Copies
	}
	kept := ms.chooseBucketCopies(s.FilerGroup, s.Owner, nil, ready)
	if len(kept) < bucketCopyCount {
		return s.Copies
	}
	return slices.DeleteFunc(slices.Clone(s.Copies), func(f string) bool {
		isHome := f == s.Home && ms.Topo.BucketShards.Assignment(s.FilerGroup, s.Bucket) != topology.AssignAuto
		return !isHome && !slices.ContainsFunc(kept, func(k string) bool { return topology.FilerKey(k) == topology.FilerKey(f) })
	})
}

func (ms *MasterServer) changeCopies(ctx context.Context, s topology.BucketShard, copies []string, home string) bool {
	if !slices.Contains(copies, home) {
		home = ""
	}
	next := toBucketShardPb(s)
	next.Copies, next.Home = copies, home
	next.UpToDate = slices.DeleteFunc(slices.Clone(s.UpToDate), func(f string) bool { return !slices.Contains(copies, f) })
	resp, err := ms.updateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: s.FilerGroup, Shard: next})
	if err != nil {
		glog.Warningf("copies of bucket %s: %v", s.Bucket, err)
		return false
	}
	if !resp.Conflict {
		glog.V(0).Infof("bucket %s of %s: copies %v, were %v, moves to %q", s.Bucket, s.Owner, copies, s.Copies, home)
	}
	return !resp.Conflict
}
