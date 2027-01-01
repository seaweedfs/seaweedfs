package arangodb

import (
	"context"
	"time"

	"github.com/arangodb/go-driver"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

var _ filer.BucketAware = (*ArangodbStore)(nil)
var _ filer.BucketForgetter = (*ArangodbStore)(nil)

func (store *ArangodbStore) OnBucketCreation(bucket string) {
	timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// create the collection && add to cache
	_, err := store.ensureBucket(timeout, bucket)
	if err != nil {
		glog.Errorf("bucket create %s: %v", bucket, err)
	}
}
func (store *ArangodbStore) OnBucketDeletion(bucket string) {
	timeout, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := store.findBucket(timeout, bucket); err == filer_pb.ErrNotFound {
		return
	}
	collection, err := store.ensureBucket(timeout, bucket)
	if err != nil {
		glog.Errorf("bucket delete %s: %v", bucket, err)
		return
	}
	err = collection.Remove(timeout)
	if err != nil && !driver.IsNotFound(err) {
		glog.Errorf("bucket delete %s: %v", bucket, err)
		return
	}
	store.ForgetBucket(bucket)
}
func (store *ArangodbStore) ForgetBucket(bucket string) {
	store.mu.Lock()
	delete(store.buckets, bucketToCollectionName(bucket))
	store.mu.Unlock()
}
func (store *ArangodbStore) CanDropWholeBucket() bool {
	return true
}
