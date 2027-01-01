package filer

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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

// claimNewBucket claims the name of the bucket that storing entry makes: entry
// itself, or the missing bucket directory above it. An entry is stored before its
// parents, so without the name it would be left there without a directory.
func (f *Filer) claimNewBucket(ctx context.Context, entry *Entry) error {
	bucket := f.DetectBucket(entry.FullPath)
	if f.ClaimBucketName == nil || bucket == "" || strings.HasPrefix(bucket, ".") {
		return nil
	}
	if !f.IsBucket(entry) {
		if _, known := f.knownBuckets.Load(bucket); known {
			return nil
		}
		dir := util.FullPath(f.DirBucketsPath).Child(bucket)
		if dir == entry.FullPath {
			return nil // a file
		}
		dirEntry, err := f.FindEntry(context.WithValue(ctx, lazyFetchContextKey{}, true), dir)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			return err
		}
		// a file there becomes a bucket with the first entry below it
		if err == nil && dirEntry.IsDirectory() {
			f.knownBuckets.Store(bucket, true)
			return nil
		}
	}
	if err := f.ClaimBucketName(ctx, bucket); err != nil {
		return fmt.Errorf("make bucket %s: %w", bucket, err)
	}
	return nil
}

func (f *Filer) holdBucketName(ctx context.Context, bucket string) (release func(context.Context)) {
	f.knownBuckets.Delete(bucket)
	if f.HoldBucketName == nil {
		return func(context.Context) {}
	}
	return f.HoldBucketName(ctx, bucket)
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
