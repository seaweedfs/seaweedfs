package filer

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// SharedCollectionsDir has an empty file for each collection that holds, or may
// hold, data from outside the bucket that maps to it. Deleting the bucket keeps
// such a collection. As entries, the marks reach filers with their own store.
const SharedCollectionsDir = DirectoryEtcSeaweedFS + "/shared_collections"

const collectionListTimeout = 5 * time.Second

func sharedCollectionMark(collection string) util.FullPath {
	return util.NewFullPath(SharedCollectionsDir, url.PathEscape(collection))
}

// collectionOfBucket is where the objects of a bucket go: a grouped gateway names
// the collection, otherwise the storage rules decide, then the bucket name.
func (f *Filer) collectionOfBucket(rules StorageRules, bucket string) string {
	if f.MasterClient != nil {
		if group := f.MasterClient.FilerGroup; group != "" {
			return group + "_" + bucket
		}
	}
	return util.Nvl(rules.MatchStorageRule(f.DirBucketsPath+"/"+bucket+"/").Collection, bucket)
}

// NoteNamedCollection is called before a write to p goes into a collection that
// the client named, and marks it unless it is that of the bucket p is in.
func (f *Filer) NoteNamedCollection(ctx context.Context, p util.FullPath, collection string) error {
	if _, known := f.sharedCollections.Load(collection); known || collection == "" {
		return nil
	}
	if bucket := f.DetectBucket(p); bucket != "" && f.collectionOfBucket(f.FilerConf.Snapshot(), bucket) == collection {
		return nil
	}
	if err := f.markSharedCollection(ctx, collection); err != nil {
		return fmt.Errorf("mark collection %s as used by %s: %w", collection, p, err)
	}
	f.sharedCollections.Store(collection, true)
	return nil
}

func (f *Filer) markSharedCollection(ctx context.Context, collection string) error {
	defer f.lockDirectoryCreate(ctx, sharedCollectionMark(collection))()
	marked, err := f.isMarkedShared(ctx, collection)
	if err != nil || marked {
		return err
	}
	now := time.Now()
	return f.CreateEntry(ctx, &Entry{
		FullPath: sharedCollectionMark(collection),
		Attr:     Attr{Mtime: now, Crtime: now, Mode: 0644},
	}, nil, false, false, nil, false, 0)
}

// dropBucketCollection drops the collection of a deleted bucket, unless it was
// marked since the delete began. A write that would mark it waits meanwhile, and
// then goes to new volumes.
func (f *Filer) dropBucketCollection(ctx context.Context, collection string) error {
	defer f.lockDirectoryCreate(ctx, sharedCollectionMark(collection))()
	if marked, err := f.isMarkedShared(ctx, collection); err != nil {
		return fmt.Errorf("find its mark: %w", err)
	} else if marked {
		return fmt.Errorf("kept, others use it since: %s", sharedCollectionMark(collection))
	}
	return f.DoDeleteCollection(ctx, collection)
}

func (f *Filer) isMarkedShared(ctx context.Context, collection string) (bool, error) {
	_, err := f.FindEntry(ctx, sharedCollectionMark(collection))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	return err == nil, err
}

// noteCollectionBeforeBucket marks the collection of a bucket about to be made
// if it is there already: what it holds is not from this bucket.
func (f *Filer) noteCollectionBeforeBucket(ctx context.Context, bucket *Entry) error {
	if f.MasterClient == nil || ctx.Value(storeTransactionKey{}) != nil {
		return nil
	}
	// a bucket that fs.meta.load or filer.sync puts back comes after its volumes
	if !bucket.Crtime.IsZero() && time.Since(bucket.Crtime) > time.Hour {
		return nil
	}
	collection := f.collectionOfBucket(f.FilerConf.Snapshot(), bucket.Name())
	listCtx, cancel := context.WithTimeout(ctx, collectionListTimeout)
	defer cancel()
	found := false
	err := f.MasterClient.WithClient(listCtx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.CollectionList(listCtx, &master_pb.CollectionListRequest{IncludeNormalVolumes: true, IncludeEcVolumes: true})
		if err != nil {
			return err
		}
		found = slices.ContainsFunc(resp.Collections, func(c *master_pb.Collection) bool { return c.Name == collection })
		return nil
	})
	if err == nil && !found {
		return nil
	}
	if f.bucketCollection(ctx, bucket.Name()) == "" {
		return nil // it is known to be shared, as with other buckets by a rule
	}
	glog.WarningfCtx(ctx, "bucket %s is made while its collection %s may hold other data (found: %v, error: %v): deleting the bucket will keep the collection unless %s is removed",
		bucket.Name(), collection, found, err, sharedCollectionMark(collection))
	return f.markSharedCollection(ctx, collection)
}

func (f *Filer) onSharedCollectionEvents(event *filer_pb.SubscribeMetadataResponse) {
	message := event.EventNotification
	if event.Directory != SharedCollectionsDir || message.OldEntry == nil || filer_pb.IsUpdate(event) {
		return
	}
	if collection, err := url.PathUnescape(message.OldEntry.Name); err == nil {
		f.sharedCollections.Delete(collection)
	}
}
