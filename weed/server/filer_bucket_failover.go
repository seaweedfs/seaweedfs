package weed_server

import (
	"context"
	"fmt"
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
	if req.HeardSinceNs != 0 {
		return &filer_pb.LookupBucketLogsResponse{Heard: fs.heardPaths(req.Buckets, req.HeardSinceNs)}, nil
	}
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
	answers := fs.askCopies(ctx, shards, silent)
	for _, shard := range shards {
		best, upToDate, isSilent := bestCopy(shard, answers)
		if best == "" || !fs.option.Host.Equals(pb.ServerAddress(best)) || isSilent && isPatient {
			continue
		}
		if err := fs.changeOwner(ctx, shard, best, upToDate); err != nil {
			glog.V(0).Infof("take over bucket %s from %s: %v", shard.Bucket, shard.Owner, err)
		}
	}
}

// askCopies returns the last records that the up-to-date copies have, by the
// copy and the bucket.
func (fs *FilerServer) askCopies(ctx context.Context, shards []*master_pb.BucketShard, silent map[string]bool) map[string]map[string]*filer_pb.BucketLogRecord {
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
	return answers
}

func bestCopy(shard *master_pb.BucketShard, answers map[string]map[string]*filer_pb.BucketLogRecord) (best string, upToDate []string, isSilent bool) {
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
	return best, upToDate, isSilent
}

// changeOwner has the owner before get the bucket back once it is up to date.
func (fs *FilerServer) changeOwner(ctx context.Context, shard *master_pb.BucketShard, owner string, upToDate []string) error {
	next := &master_pb.BucketShard{Bucket: shard.Bucket, Version: shard.Version, Owner: owner, Home: shard.Home,
		UpToDate: slices.DeleteFunc(upToDate, func(f string) bool { return f == owner })}
	for _, copied := range append([]string{shard.Owner}, shard.Copies...) {
		if copied != owner {
			next.Copies = append(next.Copies, copied)
		}
	}
	if next.Home == "" {
		next.Home = shard.Owner
	} else if next.Home == owner {
		next.Home = ""
	}
	ctx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
	defer cancel()
	return fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: fs.option.FilerGroup, Shard: next, Filer: string(fs.option.Host)})
		if err == nil && !resp.Conflict {
			glog.V(0).Infof("%s took over bucket %s from %s", owner, shard.Bucket, shard.Owner)
		}
		return err
	})
}

// compareOwn holds back the buckets that filer owns and that have up-to-date
// copies. A power cut may have taken changes from it that they have.
func (t *bucketShardTable) compareOwn(filer pb.ServerAddress) (found bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.compares = make(map[string]bool)
	for bucket, shard := range t.shards {
		if filer.Equals(pb.ServerAddress(shard.Owner)) && len(shard.UpToDate) > 0 {
			t.compares[bucket] = true
		}
	}
	return len(t.compares) > 0
}

// toCompare returns what is left of them, without those that filer has lost.
func (t *bucketShardTable) toCompare(filer pb.ServerAddress) (shards []*master_pb.BucketShard) {
	t.mu.Lock()
	defer t.mu.Unlock()
	for bucket := range t.compares {
		if shard := t.shards[bucket]; shard != nil && filer.Equals(pb.ServerAddress(shard.Owner)) {
			shards = append(shards, shard)
		} else {
			delete(t.compares, bucket)
		}
	}
	return shards
}

func (t *bucketShardTable) isCompared(bucket string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.compares, bucket)
}

// compareBuckets begins to serve the buckets this filer owned when it started,
// or gives them to a copy that has more.
func (fs *FilerServer) compareBuckets(ctx context.Context) {
	store := fs.bucketLogStore()
	for began := time.Now(); ctx.Err() == nil; {
		shards := fs.bucketShards.toCompare(fs.option.Host)
		if len(shards) == 0 {
			return
		}
		silent, isPatient := make(map[string]bool), time.Since(began) < failoverCopyWait
		for batch := range slices.Chunk(shards, failoverBatch) {
			answers := fs.askCopies(ctx, batch, silent)
			var comparing sync.WaitGroup
			slots := make(chan struct{}, concurrentHandovers)
			for _, shard := range batch {
				slots <- struct{}{}
				comparing.Add(1)
				go func() {
					defer func() { <-slots; comparing.Done() }()
					if err := fs.compareBucket(ctx, store, shard, answers, isPatient); err != nil {
						glog.Warningf("bucket %s is not served yet: %v", shard.Bucket, err)
					}
				}()
			}
			comparing.Wait()
		}
		if err := fs.renewBucketLease(ctx); err != nil {
			glog.V(1).Infof("renew bucket lease: %v", err)
		}
		if len(fs.bucketShards.toCompare(fs.option.Host)) == 0 {
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(bucketCopiesInterval):
		}
	}
}

func (fs *FilerServer) compareBucket(ctx context.Context, store bucketLogStore, shard *master_pb.BucketShard, answers map[string]map[string]*filer_pb.BucketLogRecord, isPatient bool) error {
	best, upToDate, isSilent := bestCopy(shard, answers)
	if isSilent && isPatient {
		return nil
	}
	if store == nil {
		fs.bucketShards.isCompared(shard.Bucket)
		return nil
	}
	db, err := store.BucketLog(shard.Bucket)
	if err != nil {
		return err
	}
	if best == "" {
		// its copies were made from a log
		if last, err := db.LastLog(); isSilent && (err != nil || last.Term == 0) {
			return fmt.Errorf("its log is lost, and no copy of %v answers: %v", shard.UpToDate, err)
		}
		fs.bucketShards.isCompared(shard.Bucket)
		return nil
	}
	lacks, err := db.Lacks(toLogRecord(answers[best][shard.Bucket]))
	if err != nil {
		return err
	}
	if !lacks {
		fs.bucketShards.isCompared(shard.Bucket)
		return nil
	}
	return fs.changeOwner(ctx, shard, best, upToDate)
}

func isAhead(a, b *filer_pb.BucketLogRecord) bool {
	return a.Term > b.Term || a.Term == b.Term && a.Position > b.Position
}
