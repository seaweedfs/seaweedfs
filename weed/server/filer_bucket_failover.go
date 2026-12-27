package weed_server

import (
	"context"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

const (
	// failoverCopyWait is for a copy that does not answer. It may have changes
	// that no other one has.
	failoverCopyWait = 10 * time.Second
	failoverAskLimit = 10 * time.Second
	failoverBatch    = 100 // buckets
)

// LookupBucketLogs is asked by the other copies of a bucket without an owner.
// A copy without a lease can not take over, so it does not hold them back.
func (fs *FilerServer) LookupBucketLogs(ctx context.Context, req *filer_pb.LookupBucketLogsRequest) (*filer_pb.LookupBucketLogsResponse, error) {
	store := fs.bucketLogStore()
	if store == nil {
		return nil, status.Error(codes.Unimplemented, "the filer store has no bucket logs")
	}
	if fs.isLeaving.Load() {
		return nil, status.Error(codes.Unavailable, "filer is stopping")
	}
	if !fs.bucketShards.hasLease() {
		return nil, status.Error(codes.Unavailable, "filer has no lease of the master")
	}
	resp := &filer_pb.LookupBucketLogsResponse{Last: make(map[string]*filer_pb.BucketLogRecord)}
	var mu sync.Mutex
	var asking sync.WaitGroup
	slots := make(chan struct{}, concurrentHandovers)
	for _, bucket := range req.Buckets {
		slots <- struct{}{}
		asking.Add(1)
		go func() {
			defer func() { <-slots; asking.Done() }()
			db, err := store.BucketLog(bucket)
			if err != nil {
				return
			}
			last, err := db.LastLog()
			if err != nil {
				glog.Warningf("log of bucket %s: %v", bucket, err)
				return
			}
			if last.Term != 0 {
				mu.Lock()
				defer mu.Unlock()
				resp.Last[bucket] = toBucketLogRecord(last)
			}
		}()
	}
	asking.Wait()
	return resp, nil
}

// lapsedCopies returns the buckets that filer may take over, by their owner.
func (t *bucketShardTable) lapsedCopies(filer pb.ServerAddress) map[string][]*master_pb.BucketShard {
	t.mu.RLock()
	defer t.mu.RUnlock()
	lapsed := make(map[string][]*master_pb.BucketShard)
	if len(t.lapsed) == 0 {
		return lapsed
	}
	for _, shard := range t.shards {
		if hasFiler(t.lapsed, pb.ServerAddress(shard.Owner)) && hasFiler(shard.UpToDate, filer) {
			lapsed[shard.Owner] = append(lapsed[shard.Owner], shard)
		}
	}
	return lapsed
}

// takeOverBuckets makes this filer the owner of the buckets whose owner is gone,
// if no other copy has more of them.
func (fs *FilerServer) takeOverBuckets(ctx context.Context) {
	if fs.bucketLogStore() == nil {
		return
	}
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	since := make(map[string]time.Time)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		lapsed := fs.bucketShards.lapsedCopies(fs.option.Host)
		for owner := range since {
			if lapsed[owner] == nil {
				delete(since, owner)
			}
		}
		silent := make(map[string]bool)
		for owner, shards := range lapsed {
			if fs.isLeaving.Load() {
				return
			}
			if since[owner].IsZero() {
				since[owner] = time.Now()
			}
			isPatient := time.Since(since[owner]) < failoverCopyWait
			for batch := range slices.Chunk(shards, failoverBatch) {
				fs.takeOver(ctx, batch, isPatient, silent)
			}
			if err := fs.renewBucketLease(ctx); err != nil {
				glog.V(1).Infof("renew bucket lease: %v", err)
			}
		}
	}
}

// takeOver leaves alone what another copy should take, and while it isPatient
// also what a copy that does not answer may have more of. The copies in silent
// are not asked, and those that do not answer are added.
func (fs *FilerServer) takeOver(ctx context.Context, shards []*master_pb.BucketShard, isPatient bool, silent map[string]bool) {
	asks := make(map[string][]string)
	for _, shard := range shards {
		for _, copied := range shard.UpToDate {
			if !silent[copied] {
				asks[copied] = append(asks[copied], shard.Bucket)
			}
		}
	}
	var mu sync.Mutex
	var asking sync.WaitGroup
	answers := make(map[string]map[string]*filer_pb.BucketLogRecord)
	for copied, buckets := range asks {
		asking.Add(1)
		go func() {
			defer asking.Done()
			ctx, cancel := context.WithTimeout(fs.peerContext(ctx), failoverAskLimit)
			defer cancel()
			request := &filer_pb.LookupBucketLogsRequest{Buckets: buckets}
			var resp *filer_pb.LookupBucketLogsResponse
			var err error
			if fs.option.Host.Equals(pb.ServerAddress(copied)) {
				resp, err = fs.LookupBucketLogs(ctx, request)
			} else {
				err = pb.WithFilerClient(false, 0, pb.ServerAddress(copied), fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) (err error) {
					resp, err = client.LookupBucketLogs(ctx, request)
					return err
				})
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				glog.V(0).Infof("ask %s for its copies of %d buckets: %v", copied, len(buckets), err)
				silent[copied] = true
				return
			}
			answers[copied] = resp.Last
			if resp.Last == nil {
				answers[copied] = map[string]*filer_pb.BucketLogRecord{}
			}
		}()
	}
	asking.Wait()

	for _, shard := range shards {
		best, upToDate, isSilent := "", []string(nil), false
		for _, copied := range shard.UpToDate {
			answer, answered := answers[copied]
			last := answer[shard.Bucket]
			isSilent = isSilent || !answered
			if last == nil {
				continue
			}
			upToDate = append(upToDate, copied)
			if best == "" || isAhead(last, answers[best][shard.Bucket]) {
				best = copied
			}
		}
		if best == "" || !fs.option.Host.Equals(pb.ServerAddress(best)) || isSilent && isPatient {
			continue
		}
		next := &master_pb.BucketShard{Bucket: shard.Bucket, Version: shard.Version, Owner: best, Home: shard.Home,
			UpToDate: slices.DeleteFunc(upToDate, func(f string) bool { return f == best })}
		for _, copied := range append([]string{shard.Owner}, shard.Copies...) {
			if copied != best {
				next.Copies = append(next.Copies, copied)
			}
		}
		if next.Home == "" {
			next.Home = shard.Owner
		} else if next.Home == best {
			next.Home = ""
		}
		updateCtx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
		err := fs.filer.MasterClient.WithClient(updateCtx, false, func(client master_pb.SeaweedClient) error {
			resp, err := client.UpdateBucketShard(updateCtx, &master_pb.UpdateBucketShardRequest{FilerGroup: fs.option.FilerGroup, Shard: next, Filer: string(fs.option.Host)})
			if err == nil && !resp.Conflict {
				glog.V(0).Infof("took over bucket %s from %s at %d", shard.Bucket, shard.Owner, answers[best][shard.Bucket].Position)
			}
			return err
		})
		cancel()
		if err != nil {
			glog.V(0).Infof("take over bucket %s from %s: %v", shard.Bucket, shard.Owner, err)
		}
	}
}

func isAhead(a, b *filer_pb.BucketLogRecord) bool {
	return a.Term > b.Term || a.Term == b.Term && a.Position > b.Position
}
