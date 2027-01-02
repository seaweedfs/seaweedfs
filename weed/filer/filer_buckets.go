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

// bucketAbove returns the path of the bucket that p is in, empty when p is in
// none, is a bucket itself or is below a directory such as .system.
func (f *Filer) bucketAbove(p util.FullPath) util.FullPath {
	bucket := f.DetectBucket(p)
	bucketPath := util.NewFullPath(f.DirBucketsPath, bucket)
	if bucket == "" || strings.HasPrefix(bucket, ".") || p == bucketPath {
		return ""
	}
	return bucketPath
}

// CheckBucketStillThere fails with ErrBucketDeleted if the bucket that p is in
// is missing.
func (f *Filer) CheckBucketStillThere(ctx context.Context, p util.FullPath) error {
	bucketPath := f.bucketAbove(p)
	if bucketPath == "" {
		return nil
	}
	_, err := f.FindEntryWithoutRemoteFetch(ctx, bucketPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return fmt.Errorf("%w: %s", filer_pb.ErrBucketDeleted, bucketPath.Name())
	}
	return err
}

type existingBucketKey struct{}

type existingBucket struct {
	inode     uint64
	elsewhere func(bucketPath util.FullPath) (inode uint64, err error)
}

// WithExistingBucket has the creates under ctx fail with ErrBucketDeleted when
// their bucket is missing, where others make it like any missing parent, or, if
// inode is not 0, when the bucket has another one (ShownInode). elsewhere looks up
// the bucket on another filer that may have one that this store lacks.
func WithExistingBucket(ctx context.Context, inode uint64, elsewhere func(bucketPath util.FullPath) (inode uint64, err error)) context.Context {
	return context.WithValue(ctx, existingBucketKey{}, existingBucket{inode, elsewhere})
}

// CheckExistingBucket is for the create of an entry at p, which is there already
// if overwrite is set.
func (f *Filer) CheckExistingBucket(ctx context.Context, p util.FullPath, overwrite bool) error {
	if wanted, _ := ctx.Value(existingBucketKey{}).(existingBucket); overwrite && wanted.inode == 0 {
		return nil
	}
	return f.lookUpExistingBucket(ctx, p)(overwrite)
}

// lookUpExistingBucket looks the bucket up beside what the caller does until it
// asks for the answer. In a store transaction, which has one connection, it
// does so when asked.
func (f *Filer) lookUpExistingBucket(ctx context.Context, p util.FullPath) (check func(overwrite bool) error) {
	wanted, required := ctx.Value(existingBucketKey{}).(existingBucket)
	bucketPath := f.bucketAbove(p)
	if !required || bucketPath == "" {
		return func(bool) error { return nil }
	}
	find := func() error {
		bucket, err := f.FindEntryWithoutRemoteFetch(ctx, bucketPath)
		if err == nil && wanted.inode != 0 && bucket.ShownInode() != wanted.inode {
			return filer_pb.ErrNotFound
		}
		return err
	}
	if ctx.Value(storeTransactionKey{}) == nil {
		answer := make(chan error, 1)
		look := find
		go func() { answer <- look() }()
		find = func() error { return <-answer }
	}
	return func(overwrite bool) error {
		if overwrite && wanted.inode == 0 {
			return nil
		}
		if err := find(); !errors.Is(err, filer_pb.ErrNotFound) {
			return err
		}
		switch inode, err := wanted.elsewhere(bucketPath); {
		case err != nil && !errors.Is(err, filer_pb.ErrNotFound):
			if wanted.inode == 0 {
				return nil
			}
			return fmt.Errorf("look up bucket %s: %w", bucketPath.Name(), err)
		case err == nil && (wanted.inode == 0 || inode == wanted.inode):
			return nil
		}
		return fmt.Errorf("%w: %s", filer_pb.ErrBucketDeleted, bucketPath.Name())
	}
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
