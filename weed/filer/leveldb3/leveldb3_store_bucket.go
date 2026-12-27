package leveldb

import (
	"context"
	"os"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var _ filer.BucketAware = (*LevelDB3Store)(nil)

func (store *LevelDB3Store) OnBucketCreation(bucket string) {
	if !isBucketFolder(bucket) {
		return
	}
	store.createDB(bucket)
}

func (store *LevelDB3Store) OnBucketDeletion(bucket string) {
	if !isBucketFolder(bucket) {
		return
	}
	if path := util.FullPath("/buckets/" + bucket); util.FolderExists(store.dir + "/" + bucket) {
		if err := store.DropInodePointers(context.Background(), path, nil); err != nil {
			glog.Warningf("remove the inodes of %s from the index: %v", path, err)
		}
	}
	store.closeDB(bucket)
	os.RemoveAll(store.dir + "/" + bucket)
}

func (store *LevelDB3Store) CanDropWholeBucket() bool {
	return true
}
