package weed_server

import (
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// takenBuckets are those that other filers took over from one that died.
type takenBuckets struct {
	at      time.Time
	buckets map[string]bool
}

// noteTaken has t.mu held.
func (t *bucketShardTable) noteTaken(shard *master_pb.BucketShard) {
	if t.taken == nil {
		t.taken = make(map[string]*takenBuckets)
	}
	taken := t.taken[shard.TakenFrom]
	if taken == nil {
		taken = &takenBuckets{buckets: make(map[string]bool)}
		t.taken[shard.TakenFrom] = taken
	}
	taken.at, taken.buckets[shard.Bucket] = time.Now(), true
}

// takenOver returns the filers that died and have no bucket left that a copy
// can take over.
func (t *bucketShardTable) takenOver() map[string]map[string]bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.taken) == 0 {
		return nil
	}
	over := make(map[string]map[string]bool)
	for owner, taken := range t.taken {
		if time.Since(taken.at) > metadataGapSettledHorizon {
			delete(t.taken, owner) // nothing waits for it any more
			continue
		}
		over[owner] = taken.buckets
	}
	for _, shard := range t.shards {
		if len(shard.UpToDate) > 0 {
			delete(over, shard.Owner)
		}
	}
	return over
}

func (t *bucketShardTable) forgetTaken(owner string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.taken, owner)
}

// dropDeadOwners lets the subscribers of this filer go on without the events of
// an owner that died, once its buckets have new ones.
func (fs *FilerServer) dropDeadOwners() {
	if fs.filer.MetaAggregator == nil {
		return
	}
	for owner, buckets := range fs.bucketShards.takenOver() {
		if fs.filer.MetaAggregator.DropDeadPeer(pb.ServerAddress(owner), buckets) {
			glog.V(0).Infof("no events wait for %s any more, %d of its buckets have new owners", owner, len(buckets))
			fs.bucketShards.forgetTaken(owner)
		}
	}
}
