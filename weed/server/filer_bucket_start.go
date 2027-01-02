package weed_server

import (
	"cmp"
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

const (
	bucketStartInterval = 200 * time.Millisecond
	// bucketStartLimit is how long requests may wait for the first owner of
	// their bucket. It is below notWriteOwnerRetryLimit.
	bucketStartLimit = 10 * time.Second
)

// busyStarting returns the buckets that start, while this filer still runs
// requests that came when they had no owner.
func (t *bucketShardTable) busyStarting() (busy []string) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for bucket := range t.starting {
		if !t.isIdle(bucket) {
			busy = append(busy, bucket)
		}
	}
	return busy
}

// startingShards returns those this filer owns, and those whose owner is gone.
func (t *bucketShardTable) startingShards(filer pb.ServerAddress) (own, lapsed []*master_pb.BucketShard, ready map[string]bool, found bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	ready = make(map[string]bool)
	for _, bucket := range t.ready {
		ready[bucket] = true
	}
	for _, shard := range t.starting {
		if owner := pb.ServerAddress(shard.Owner); owner.Equals(filer) {
			own = append(own, shard)
		} else if hasFiler(t.lapsed, owner) {
			lapsed = append(lapsed, shard)
		}
	}
	return own, lapsed, ready, len(t.starting) > 0
}

// startBuckets begins to serve buckets that had no owner so far, once no other
// filer serves them and all that others changed has arrived here.
func (fs *FilerServer) startBuckets(ctx context.Context) {
	ticker := time.NewTicker(bucketStartInterval)
	defer ticker.Stop()
	since := make(map[uint64]time.Time) // by the term
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		own, lapsed, ready, found := fs.bucketShards.startingShards(fs.option.Host)
		if !found {
			clear(since)
			continue
		}
		for _, shard := range lapsed {
			fs.changeStarting(ctx, shard, false)
		}
		var arrived error
		if len(ready) > 0 {
			arrived = fs.awaitPeerEvents(ctx)
		}
		for _, shard := range own {
			if since[shard.Term].IsZero() {
				since[shard.Term] = time.Now()
			}
			switch {
			case ready[shard.Bucket] && arrived == nil && !fs.isLeaving.Load():
				fs.changeStarting(ctx, shard, true)
			case fs.isLeaving.Load() || time.Since(since[shard.Term]) > bucketStartLimit:
				glog.Warningf("bucket %s stays without an owner: other filers still serve it, or do not answer: %v", shard.Bucket, arrived)
				fs.changeStarting(ctx, shard, false)
			}
		}
		if err := fs.renewBucketLease(ctx); err != nil {
			glog.V(1).Infof("renew bucket lease: %v", err)
		}
	}
}

// changeStarting has the owner serve the bucket, or leaves it without one.
func (fs *FilerServer) changeStarting(ctx context.Context, shard *master_pb.BucketShard, serves bool) {
	ctx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
	defer cancel()
	next := &master_pb.BucketShard{Bucket: shard.Bucket, Version: shard.Version}
	if serves {
		next.Owner, next.Copies, next.Home = shard.Owner, shard.Copies, shard.Home
	}
	err := fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
		_, err := client.UpdateBucketShard(ctx, &master_pb.UpdateBucketShardRequest{FilerGroup: fs.option.FilerGroup, Shard: next, Filer: string(fs.option.Host)})
		return err
	})
	if err != nil {
		glog.V(0).Infof("start bucket %s: %v", shard.Bucket, err)
	}
}

// awaitPeerEvents returns once this filer has the events of all that the other
// filers of the group have changed until now, by the positions of their logs.
func (fs *FilerServer) awaitPeerEvents(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, bucketLeaseRenewTimeout)
	defer cancel()
	nodes, err := fs.filer.ListExistingPeerUpdates(ctx)
	if err != nil {
		return err
	}
	peers := make([]pb.ServerAddress, 0, len(nodes))
	for _, node := range nodes {
		peers = append(peers, pb.ServerAddress(node.Address))
	}
	return fs.awaitEventsOf(ctx, peers)
}

// awaitEventsOf is awaitPeerEvents for these filers; this one may be among them.
func (fs *FilerServer) awaitEventsOf(ctx context.Context, peers []pb.ServerAddress) error {
	errs := make(chan error, len(peers))
	var asking sync.WaitGroup
	for _, peer := range peers {
		if peer.Equals(fs.option.Host) {
			continue
		}
		asking.Add(1)
		go func() {
			defer asking.Done()
			var tsNs int64
			err := pb.WithFilerClient(false, 0, peer, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				resp, err := client.Ping(fs.peerContext(ctx), &filer_pb.PingRequest{WithLogTsNs: true})
				tsNs = cmp.Or(resp.GetLogTsNs(), resp.GetStartTimeNs()) // an older filer tells only its host's time
				return err
			})
			if err == nil && (fs.filer.MetaAggregator == nil || !waitFor(ctx, bucketLeaseRenewTimeout, func() bool { return fs.filer.MetaAggregator.PeerDeliveredThrough(peer, tsNs) })) {
				err = fmt.Errorf("%s has changes that did not arrive", peer)
			}
			if err != nil {
				errs <- err
			}
		}()
	}
	asking.Wait()
	select {
	case err := <-errs:
		return err
	default:
		return nil
	}
}
