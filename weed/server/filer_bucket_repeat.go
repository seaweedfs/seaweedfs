package weed_server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// bucketEventsRepeated is how long before the death of an owner its events may
// not have reached every filer.
const bucketEventsRepeated = 10 * time.Second

// repeatBucketEvents sends the present state of the entries that an owner
// changed right before it died, as its events may be lost, or be of changes
// that no copy has.
func (fs *FilerServer) repeatBucketEvents(ctx context.Context) {
	store, c := fs.bucketLogStore(), &fs.bucketCopies
	if store == nil {
		return
	}
	ticker := time.NewTicker(bucketCopiesInterval)
	defer ticker.Stop()
	for {
		changed := make(map[string]map[util.FullPath]bool)
		since := uint64(fs.filer.Now().UnixNano())
		for _, bucket := range c.toRepeat() {
			if !fs.servesBucket(bucket) {
				if shard, _, _ := fs.bucketShards.get(bucket); shard == nil || !fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) {
					c.isRepeated(bucket)
				}
				continue
			}
			paths, from, err := store.FormerChanges(bucket, bucketEventsRepeated)
			if err != nil {
				glog.Warningf("last changes of the former owner of bucket %s: %v", bucket, err)
			}
			if len(paths) == 0 {
				c.isRepeated(bucket)
				continue
			}
			changed[bucket], since = paths, min(since, from)
		}
		if len(changed) > 0 {
			fs.addHeardPaths(ctx, changed, int64(since))
		}
		for bucket, paths := range changed {
			if fs.repeatEvents(ctx, bucket, slices.Sorted(maps.Keys(paths))) {
				glog.V(0).Infof("sent the events of %d entries of bucket %s again", len(paths), bucket)
				c.isRepeated(bucket)
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (c *bucketCopies) toRepeat() (buckets []string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for bucket := range c.repeats {
		buckets = append(buckets, bucket)
	}
	return buckets
}

func (c *bucketCopies) isRepeated(bucket string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.repeats, bucket)
}

func (fs *FilerServer) servesBucket(bucket string) bool {
	shard, leased, _ := fs.bucketShards.get(bucket)
	return shard != nil && leased && fs.option.Host.Equals(pb.ServerAddress(shard.Owner)) && !fs.bucketShards.isStarting(bucket)
}

// addHeardPaths adds the entries of the buckets in changed that any filer got
// events for. A change that died with the owner may be known to one of them only.
func (fs *FilerServer) addHeardPaths(ctx context.Context, changed map[string]map[util.FullPath]bool, sinceNs int64) {
	request := &filer_pb.LookupBucketLogsRequest{Buckets: slices.Collect(maps.Keys(changed)), HeardSinceNs: max(sinceNs, 1)}
	add := func(heard []string) {
		for _, path := range heard {
			if paths := changed[fs.filer.DetectBucket(util.FullPath(path))]; paths != nil {
				paths[util.FullPath(path)] = true
			}
		}
	}
	add(fs.heardPaths(request.Buckets, request.HeardSinceNs))
	nodes, err := fs.filer.ListExistingPeerUpdates(ctx)
	if err != nil {
		glog.Warningf("ask the other filers for the events of a former owner: %v", err)
	}
	ctx, cancel := context.WithTimeout(fs.peerContext(ctx), failoverAskLimit)
	defer cancel()
	var mu sync.Mutex
	var asking sync.WaitGroup
	for _, node := range nodes {
		peer := pb.ServerAddress(node.Address)
		if peer.Equals(fs.option.Host) {
			continue
		}
		asking.Add(1)
		go func() {
			defer asking.Done()
			err := pb.WithFilerClient(false, 0, peer, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				resp, err := client.LookupBucketLogs(ctx, request)
				mu.Lock()
				defer mu.Unlock()
				add(resp.GetHeard())
				return err
			})
			if err != nil {
				glog.V(0).Infof("ask %s for the events of a former owner: %v", peer, err)
			}
		}()
	}
	asking.Wait()
}

// heardPaths returns the entries of the buckets that this filer got events for.
func (fs *FilerServer) heardPaths(buckets []string, sinceNs int64) (heard []string) {
	if fs.filer.MetaAggregator == nil {
		return nil
	}
	wanted := make(map[string]bool, len(buckets))
	for _, bucket := range buckets {
		wanted[bucket] = true
	}
	add := func(dir, name string) {
		path := util.NewFullPath(dir, name)
		if dir != fs.filer.DirBucketsPath && wanted[fs.filer.DetectBucket(path)] {
			heard = append(heard, string(path))
		}
	}
	err := fs.filer.MetaAggregator.EventsSince(sinceNs, func(event *filer_pb.SubscribeMetadataResponse) {
		note := event.GetEventNotification()
		if note.GetOldEntry() != nil {
			add(event.Directory, note.OldEntry.Name)
		}
		if note.GetNewEntry() != nil {
			add(filer_pb.MetadataEventTargetDirectory(event), note.NewEntry.Name)
		}
	})
	if err != nil {
		glog.Warningf("read the events of a former owner: %v", err)
	}
	slices.Sort(heard)
	return slices.Compact(heard)
}

// repeatEvents returns false if this filer does not serve the bucket any more.
func (fs *FilerServer) repeatEvents(ctx context.Context, bucket string, paths []util.FullPath) bool {
	for _, path := range paths {
		if ctx.Err() != nil || !fs.servesBucket(bucket) {
			return false
		}
		if err := fs.repeatEvent(ctx, path); err != nil {
			glog.Warningf("send the event of %s again: %v", path, err)
		}
	}
	return true
}

func (fs *FilerServer) repeatEvent(ctx context.Context, path util.FullPath) error {
	unlock, _, err := fs.lockEntryWrite("repeatEvent", path)
	if err != nil {
		return err
	}
	defer unlock()
	entry, err := fs.filer.Store.FindEntry(ctx, path)
	if errors.Is(err, filer_pb.ErrNotFound) {
		fs.filer.NotifyUpdateEvent(ctx, &filer.Entry{FullPath: path}, nil, false, false, nil)
		return nil
	}
	if err != nil {
		return err
	}
	fs.filer.NotifyUpdateEvent(ctx, nil, entry, false, false, nil)
	return nil
}
