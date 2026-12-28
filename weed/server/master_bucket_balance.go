package weed_server

import (
	"context"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

const (
	// bucketCopyGone is longer than a filer takes to restart or to be upgraded.
	bucketCopyGone  = 15 * time.Minute
	bucketMovePause = time.Minute
	bucketMoveLimit = 30 * time.Minute
	// filerBusyRate is a quarter of what one filer did on a laptop.
	filerBusyRate = 6000.0
)

// bucketBalance is used by assignBuckets only.
type bucketBalance struct {
	gone    map[string]time.Time            // since when, by group and filer
	pending map[string]map[string]time.Time // moves since when, by group and bucket
	settled map[string]time.Time            // by group, when a move was pending last
	moved   map[string]time.Time            // by group and bucket
	told    map[string]time.Time            // by group and filer
}

func newBucketBalance() *bucketBalance {
	return &bucketBalance{gone: make(map[string]time.Time), pending: make(map[string]map[string]time.Time), settled: make(map[string]time.Time),
		moved: make(map[string]time.Time), told: make(map[string]time.Time)}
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
	free := len(connected) - 1
	for _, f := range staying {
		if connected[topology.FilerKey(f)] {
			free--
		}
	}
	if len(staying) < bucketCopyCount && free > 0 {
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

// isMoving also gives up moves that take too long. A new leader has them start
// again.
func (ms *MasterServer) isMoving(ctx context.Context, b *bucketBalance, filerGroup string, shards []topology.BucketShard, connected []string, now time.Time) (isMoving bool) {
	pending := make(map[string]time.Time)
	for _, s := range shards {
		if !s.Starting && !slices.ContainsFunc(connected, func(f string) bool { return topology.FilerKey(f) == topology.FilerKey(s.Home) }) {
			continue
		}
		isMoving = true
		since, found := b.pending[filerGroup][s.Bucket]
		if !found {
			since = now
		}
		pending[s.Bucket] = since
		if !s.Starting && now.Sub(since) >= bucketMoveLimit && ms.Topo.BucketShards.Assignment(filerGroup, s.Bucket) == topology.AssignAuto {
			glog.Warningf("bucket %s does not get to %s, and stays at %s", s.Bucket, s.Home, s.Owner)
			ms.changeCopies(ctx, s, s.Copies, "")
			b.moved[filerGroup+"/"+s.Bucket] = now
		}
	}
	b.pending[filerGroup] = pending
	return isMoving
}

// balanceBuckets moves one bucket at a time away from a filer that is busy.
func (ms *MasterServer) balanceBuckets(ctx context.Context, b *bucketBalance, filerGroup string, now time.Time) {
	filers, shards := ms.filersWithBucketLogs(filerGroup), ms.Topo.BucketShards.Group(filerGroup)
	if len(filers) < bucketAssignFilers {
		return
	}
	if ms.isMoving(ctx, b, filerGroup, shards, filers, now) {
		b.settled[filerGroup] = now
		return
	}
	if now.Sub(b.settled[filerGroup]) < bucketMovePause { // the loads are of before
		return
	}
	busy, loads := ms.bucketLoads.busiest(filerGroup, now)
	if busy == "" {
		return
	}
	owned := make(map[string]int)
	for _, s := range shards {
		owned[topology.FilerKey(s.Owner)]++
	}
	maps.DeleteFunc(b.moved, func(_ string, at time.Time) bool { return now.Sub(at) >= bucketAssignQuiet })
	to := leastLoaded(filers, loads, owned)
	s := bucketToMove(shards, busy, to, loads[busy], loads[topology.FilerKey(to)], func(s topology.BucketShard) (rate float64, mayMove, mayCopy bool) {
		_, isBack := b.moved[filerGroup+"/"+s.Bucket]
		rate, bytes := ms.bucketLoads.of(filerGroup, s.Bucket)
		return rate, !isBack && ms.Topo.BucketShards.Assignment(filerGroup, s.Bucket) == topology.AssignAuto, bytes <= bucketAssignMaxBytes
	})
	if s == nil {
		if key := filerGroup + "/" + busy; now.Sub(b.told[key]) >= bucketAssignQuiet {
			b.told[key] = now
			glog.V(0).Infof("filer %s serves %.0f requests a second, and has no bucket to move to %s", busy, loads[busy], to)
		}
		return
	}
	copies := s.Copies
	if i := slices.IndexFunc(copies, func(f string) bool { return topology.FilerKey(f) == topology.FilerKey(to) }); i >= 0 {
		to = copies[i]
	} else {
		copies = append(slices.Clone(copies), to)
	}
	if ms.changeCopies(ctx, *s, copies, to) {
		b.settled[filerGroup], b.moved[filerGroup+"/"+s.Bucket] = now, now
	}
}

// bucketToMove chooses the bucket that makes both filers about equally busy,
// first of those the other filer has all changes of.
func bucketToMove(shards []topology.BucketShard, from, to string, fromLoad, toLoad float64, ask func(s topology.BucketShard) (rate float64, mayMove, mayCopy bool)) (found *topology.BucketShard) {
	gap := fromLoad - toLoad
	if gap < fromLoad/4 {
		return nil
	}
	isCopy, off := false, 0.0
	for _, s := range shards {
		if topology.FilerKey(s.Owner) != from {
			continue
		}
		rate, mayMove, mayCopy := ask(s)
		hasAll := slices.ContainsFunc(s.UpToDate, func(f string) bool { return topology.FilerKey(f) == topology.FilerKey(to) })
		if !mayMove || !hasAll && !mayCopy || rate < filerLoadStep || rate > gap*3/4 {
			continue
		}
		thisOff := math.Abs(gap/2 - rate)
		if found == nil || hasAll && !isCopy || hasAll == isCopy && thisOff < off {
			found, isCopy, off = &s, hasAll, thisOff
		}
	}
	return found
}
