package weed_server

import (
	"context"
	"errors"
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
	// handoverRunningWait is what requests that run get to end. A change that
	// comes later is refused by the store.
	handoverRunningWait = 3 * time.Second
	handoverCopyWait    = 3 * time.Second
	handoverPollWait    = 5 * time.Millisecond
	handoverBudget      = 10 * time.Second
	concurrentHandovers = 8
)

// bucketUse counts the requests this filer serves for a bucket. They wait while
// the bucket is paused.
type bucketUse struct {
	running  int
	isPaused bool
}

// use has usesMu held.
func (t *bucketShardTable) use(bucket string) *bucketUse {
	use, found := t.uses[bucket]
	if !found {
		if t.uses == nil {
			t.uses = make(map[string]*bucketUse)
		}
		use = &bucketUse{}
		t.uses[bucket] = use
	}
	return use
}

func (t *bucketShardTable) enter(bucket string) bool {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	use := t.use(bucket)
	if use.isPaused {
		return false
	}
	use.running++
	if t.requests != nil {
		t.requests[bucket]++
	}
	return true
}

func (t *bucketShardTable) leave(bucket string) {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	use := t.uses[bucket]
	if use.running--; use.running == 0 && !use.isPaused {
		delete(t.uses, bucket)
	}
}

// pause returns false if the bucket is paused already.
func (t *bucketShardTable) pause(bucket string) bool {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	use := t.use(bucket)
	if use.isPaused {
		return false
	}
	use.isPaused = true
	return true
}

func (t *bucketShardTable) resume(bucket string) {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	use := t.uses[bucket]
	if use.isPaused = false; use.running == 0 {
		delete(t.uses, bucket)
	}
}

func (t *bucketShardTable) isIdle(bucket string) bool {
	t.usesMu.Lock()
	defer t.usesMu.Unlock()
	use := t.uses[bucket]
	return use == nil || use.running == 0
}

// serve runs here unless the bucket is paused, starts, or is another filer's.
func (fs *FilerServer) serve(bucket string, here func() error) (served bool, err error) {
	if !fs.bucketShards.enter(bucket) {
		return false, nil
	}
	defer fs.bucketShards.leave(bucket)
	shard, leased, _ := fs.bucketShards.get(bucket)
	if fs.bucketShards.isStarting(bucket) || shard != nil && (!leased || !fs.option.Host.Equals(pb.ServerAddress(shard.Owner))) {
		return false, nil
	}
	return true, here()
}

func waitFor(ctx context.Context, limit time.Duration, isDone func() bool) bool {
	for deadline := time.Now().Add(limit); !isDone(); {
		if ctx.Err() != nil || time.Now().After(deadline) {
			return false
		}
		time.Sleep(handoverPollWait)
	}
	return true
}

// handOver makes an up-to-date copy the owner of a bucket, with all that was
// written. home is the filer that gets the bucket back later.
func (fs *FilerServer) handOver(ctx context.Context, bucket string, to pb.ServerAddress, home string) error {
	store := fs.bucketLogStore()
	if store == nil || !fs.bucketShards.pause(bucket) {
		return fmt.Errorf("bucket %s can not be handed over now", bucket)
	}
	defer fs.bucketShards.resume(bucket)
	shard := fs.ownedShardFor(bucket, to)
	if shard == nil {
		return fmt.Errorf("%s has no copy of bucket %s, or this filer does not own it", to, bucket)
	}
	db, err := store.BucketLog(bucket)
	if err != nil {
		return err
	}
	if !waitFor(ctx, handoverRunningWait, func() bool { return fs.bucketShards.isIdle(bucket) }) {
		glog.V(0).Infof("bucket %s goes to %s while requests still run", bucket, to)
	}
	waitFor(ctx, time.Second, func() bool { return fs.bucketCopies.deletions.isStored(bucket) })
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err = db.HandOverLog(); err != nil { // no change after this one
		return err
	}
	isOver := false
	defer func() {
		if !isOver {
			db.StartLog(shard.Term)
		}
	}()
	last, err := db.LastLog()
	if err != nil {
		return err
	}
	if !waitFor(ctx, handoverCopyWait, func() bool { return fs.bucketCopies.has(bucket, to, last.Position) }) {
		return fmt.Errorf("%s does not have the last changes of bucket %s", to, bucket)
	}

	for {
		next := &master_pb.BucketShard{Bucket: bucket, Version: shard.Version, Owner: string(to), Home: home}
		for _, copied := range append(slices.Clone(shard.Copies), shard.Owner) {
			if to.Equals(pb.ServerAddress(copied)) {
				continue
			}
			next.Copies = append(next.Copies, copied)
			isSelf := fs.option.Host.Equals(pb.ServerAddress(copied))
			if isSelf && !fs.isLeaving.Load() || !isSelf && fs.bucketCopies.has(bucket, pb.ServerAddress(copied), last.Position) {
				next.UpToDate = append(next.UpToDate, copied)
			}
		}
		var resp *master_pb.UpdateBucketShardResponse
		callCtx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
		err := fs.filer.MasterClient.WithClient(callCtx, false, func(client master_pb.SeaweedClient) (err error) {
			resp, err = client.UpdateBucketShard(callCtx, &master_pb.UpdateBucketShardRequest{FilerGroup: fs.option.FilerGroup, Shard: next, Filer: string(fs.option.Host)})
			return err
		})
		cancel()
		switch code := status.Code(err); {
		case code == codes.FailedPrecondition || code == codes.InvalidArgument || code == codes.PermissionDenied:
			return err
		case err != nil:
			// The change may still be stored. This filer must not go on before
			// it knows, or before its lease has run out.
			select {
			case <-ctx.Done():
				isOver = true
				return errors.Join(err, ctx.Err())
			case <-time.After(notWriteOwnerRetryWait):
			}
			continue
		}
		if resp.Conflict {
			if shard = resp.Shard; shard == nil {
				return fmt.Errorf("bucket %s has no owner any more", bucket)
			}
			if fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) {
				continue
			}
		}
		isOver = true
		waitFor(ctx, bucketLeaseRenewTimeout, func() bool {
			if err := fs.renewBucketLease(ctx); err != nil {
				glog.V(1).Infof("renew bucket lease: %v", err)
			}
			now, _, _ := fs.bucketShards.get(bucket)
			return !fs.option.Host.Equals(pb.ServerAddress(now.GetOwner()))
		})
		fs.bucketCopies.refuseCopies(bucket)
		glog.V(0).Infof("bucket %s has gone to %s", bucket, to)
		return nil
	}
}

// refuseCopies has the copies look for the new owner at once. What it changes
// before they follow is lost if it dies.
func (c *bucketCopies) refuseCopies(bucket string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for s := range c.streams {
		if _, follows := s.sent[bucket]; follows {
			s.pending[bucket] = true
			s.notify()
		}
	}
}

// has reports whether the copy has the bucket up to position.
func (c *bucketCopies) has(bucket string, copy pb.ServerAddress, position uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	copied := c.bucket(bucket).of(copy)
	return copied.reached != 0 && copied.reached >= position
}

func (c *bucketCopies) isFollowedBy(filer pb.ServerAddress) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for s := range c.streams {
		if s.filer.Equals(filer) {
			return true
		}
	}
	return false
}

// followedCopy returns the first of copies, from start on, that follows this
// filer now.
func (c *bucketCopies) followedCopy(copies []string, start int) (pb.ServerAddress, bool) {
	for k := range copies {
		if filer := pb.ServerAddress(copies[(start+k)%len(copies)]); c.isFollowedBy(filer) {
			return filer, true
		}
	}
	return "", false
}

func (t *bucketShardTable) ownedBy(filer pb.ServerAddress) (owned []*master_pb.BucketShard) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, shard := range t.shards {
		if filer.Equals(pb.ServerAddress(shard.Owner)) {
			owned = append(owned, shard)
		}
	}
	return owned
}

// HandOverBuckets gives the buckets of a filer that stops to their copies. It
// serves until every filer knows, and gets them back after it has started.
func (fs *FilerServer) HandOverBuckets() {
	fs.isLeaving.Store(true)
	if fs.bucketLogStore() == nil {
		return
	}
	ctx, cancel := context.WithTimeout(fs.masterCtx, handoverBudget)
	defer cancel()
	// again for a bucket that another filer was just giving back
	for fs.handOverAll(ctx) && ctx.Err() == nil {
		time.Sleep(bucketLeaseRenewInterval) // the others go on asking this filer until they renew
	}
}

// handOverAll reports whether there was a bucket that a copy can take.
func (fs *FilerServer) handOverAll(ctx context.Context) (found bool) {
	var running sync.WaitGroup
	slots := make(chan struct{}, concurrentHandovers)
	for i, shard := range fs.bucketShards.ownedBy(fs.option.Host) {
		to, isFollowed := fs.bucketCopies.followedCopy(shard.UpToDate, i)
		if !isFollowed {
			continue
		}
		found = true
		slots <- struct{}{}
		running.Add(1)
		go func() {
			defer func() { <-slots; running.Done() }()
			home := shard.Home
			if home == "" {
				home = shard.Owner
			}
			if to.Equals(pb.ServerAddress(home)) {
				home = ""
			}
			if err := fs.handOver(ctx, shard.Bucket, to, home); err != nil {
				glog.Warningf("hand over bucket %s: %v", shard.Bucket, err)
			}
		}()
	}
	running.Wait()
	return found
}

// returnBuckets gives buckets back to the filers that handed them over.
func (fs *FilerServer) returnBuckets(ctx context.Context) {
	if fs.bucketLogStore() == nil {
		return
	}
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		serves := make(map[pb.ServerAddress]bool)
		for _, shard := range fs.bucketShards.ownedBy(fs.option.Host) {
			home := pb.ServerAddress(shard.Home)
			if fs.isLeaving.Load() || home == "" || !hasFiler(shard.UpToDate, home) {
				continue
			}
			if _, asked := serves[home]; !asked {
				serves[home] = fs.bucketCopies.isFollowedBy(home) && fs.isServing(ctx, home)
			}
			if !serves[home] {
				continue
			}
			if err := fs.handOver(ctx, shard.Bucket, home, ""); err != nil {
				glog.V(0).Infof("give bucket %s back: %v", shard.Bucket, err)
			}
		}
	}
}

// isServing asks a filer that may still be starting.
func (fs *FilerServer) isServing(ctx context.Context, other pb.ServerAddress) bool {
	ctx, cancel := context.WithTimeout(fs.peerContext(ctx), time.Second)
	defer cancel()
	return pb.WithFilerClient(false, 0, other, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.Ping(ctx, &filer_pb.PingRequest{})
		return err
	}) == nil
}
