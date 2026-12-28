package weed_server

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	bucketLoadInterval    = 10 * time.Second
	deletedBucketInterval = time.Minute
)

func (t *bucketShardTable) countRequests(isWanted bool) {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	if isWanted == (t.requests != nil) {
		return
	}
	t.requests, t.loads, t.loadsMs = nil, nil, 0
	if isWanted {
		t.requests, t.countedSince = make(map[string]uint64), time.Now()
	}
}

func (t *bucketShardTable) takeLoads() (loads map[string]*master_pb.BucketLoad, ms int64) {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	loads, ms = t.loads, t.loadsMs
	t.loads, t.loadsMs = nil, 0
	return loads, ms
}

// keepBucketLoads tells the master how busy and how large the buckets are, and
// removes the shards of those that are gone.
func (fs *FilerServer) keepBucketLoads(ctx context.Context) {
	store := fs.bucketLogStore()
	if store == nil {
		return
	}
	ticker := time.NewTicker(bucketLoadInterval)
	defer ticker.Stop()
	for cleanedAt := time.Now(); ; {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		fs.measureLoads(ctx, store)
		if time.Since(cleanedAt) >= deletedBucketInterval {
			cleanedAt = time.Now()
			for _, shard := range fs.bucketShards.ownedBy(fs.option.Host) {
				fs.removeShardOfDeleted(ctx, shard)
			}
		}
	}
}

func (fs *FilerServer) measureLoads(ctx context.Context, store bucketLogStore) {
	t := &fs.bucketShards
	t.usesMu.Lock()
	requests, since := t.requests, t.countedSince
	if requests == nil {
		t.usesMu.Unlock()
		return
	}
	t.requests, t.countedSince = make(map[string]uint64), time.Now()
	ms := t.countedSince.Sub(since).Milliseconds()
	t.usesMu.Unlock()

	loads := make(map[string]*master_pb.BucketLoad, len(requests))
	for bucket, count := range requests {
		size, isBucket := store.BucketSize(bucket)
		if !isBucket {
			continue
		}
		// anyone can ask for a bucket that does not exist
		if _, err := fs.filer.FindEntry(ctx, fs.bucketPath(bucket)); err == nil {
			loads[bucket] = &master_pb.BucketLoad{Requests: count, Bytes: uint64(size)}
		}
	}
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	t.loads, t.loadsMs = loads, max(ms, 1)
}

func (fs *FilerServer) bucketPath(bucket string) util.FullPath {
	return util.FullPath(fs.filer.DirBucketsPath).Child(bucket)
}

func (fs *FilerServer) removeShardOfDeleted(ctx context.Context, shard *master_pb.BucketShard) {
	isGone := func() bool {
		_, err := fs.filer.FindEntry(ctx, fs.bucketPath(shard.Bucket))
		return errors.Is(err, filer_pb.ErrNotFound)
	}
	if fs.isLeaving.Load() || !isGone() || !fs.bucketShards.pause(shard.Bucket) {
		return
	}
	defer fs.bucketShards.resume(shard.Bucket)
	// it may just be made again
	if !waitFor(ctx, handoverRunningWait, func() bool { return fs.bucketShards.isIdle(shard.Bucket) }) || !isGone() {
		return
	}
	fs.changeStarting(ctx, shard, false)
	if err := fs.renewBucketLease(ctx); err != nil {
		glog.V(1).Infof("renew bucket lease: %v", err)
	}
	if now, _, _ := fs.bucketShards.get(shard.Bucket); now == nil {
		glog.V(0).Infof("bucket %s is gone, and has no owner any more", shard.Bucket)
	}
}
