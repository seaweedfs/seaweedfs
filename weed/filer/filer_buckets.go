package filer

import (
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (f *Filer) IsBucket(entry *Entry) bool {
	if !entry.IsDirectory() {
		return false
	}
	parent, dirName := entry.FullPath.DirAndName()
	if parent != f.DirBucketsPath {
		return false
	}
	if strings.HasPrefix(dirName, ".") {
		return false
	}

	return true

}

// followsBucketLog reports whether the store gets the changes in the bucket of
// path from its owner's log, so that events must not make them.
func (f *Filer) followsBucketLog(path util.FullPath) bool {
	store := f.BucketLogStore()
	bucket := f.DetectBucket(path)
	return store != nil && bucket != "" && store.FollowsBucketLog(bucket)
}

// BucketLogStore returns nil if the store has no logs of its buckets.
func (f *Filer) BucketLogStore() BucketLogStore {
	if fsw, ok := f.Store.(*FilerStoreWrapper); ok {
		if store, ok := fsw.defaultStore.(BucketLogStore); ok {
			return store
		}
	}
	return nil
}

func (f *Filer) BucketOwner(path util.FullPath) (owner pb.ServerAddress, leased bool) {
	if f.FindBucketOwner == nil {
		return "", false
	}
	return f.FindBucketOwner(path)
}
