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

// bucketLogHas reports whether the store has a change below dir at tsNs from the
// log of the bucket, so that an event must not make it once more.
func (f *Filer) bucketLogHas(dir util.FullPath, tsNs int64) bool {
	store := f.BucketLogStore()
	bucket := f.DetectBucket(dir)
	return store != nil && bucket != "" && store.BucketLogHas(bucket, tsNs)
}

// followsBucketLog reports whether the bucket of path is a copy of its owner's.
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
