package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// bucketNameTimeout is enough for the masters to elect another leader.
const bucketNameTimeout = 10 * time.Second

// unusedBucketNameAge is longer than making a bucket takes, or deleting the
// collection of one.
const unusedBucketNameAge = time.Minute

type claimedBucketName struct {
	name *master_pb.BucketName
	at   time.Time
}

// askBucketNames asks until the leader answers. A master of an earlier version
// keeps no bucket names, so all are free.
func (fs *FilerServer) askBucketNames(ctx context.Context, ask func(context.Context, master_pb.SeaweedClient) error) error {
	ctx, cancel := context.WithTimeout(ctx, bucketNameTimeout)
	defer cancel()
	for {
		err := fs.filer.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error { return ask(ctx, client) })
		switch status.Code(err) {
		case codes.OK, codes.Unimplemented:
			return nil
		case codes.FailedPrecondition, codes.PermissionDenied, codes.InvalidArgument:
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// claimBucketNames returns who has the names after that, none if the masters do
// not keep names yet.
func (fs *FilerServer) claimBucketNames(ctx context.Context, buckets ...string) (names []*master_pb.BucketName, err error) {
	req := &master_pb.UpdateBucketNamesRequest{}
	for _, bucket := range buckets {
		req.Claims = append(req.Claims, &master_pb.BucketName{Bucket: bucket, FilerGroup: fs.option.FilerGroup})
	}
	err = fs.askBucketNames(ctx, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.UpdateBucketNames(ctx, req)
		names = resp.GetNames()
		return err
	})
	for _, name := range names {
		if name.FilerGroup == fs.option.FilerGroup {
			fs.claimedBucketNames.Store(name.Bucket, claimedBucketName{name: name, at: time.Now()})
		}
	}
	return names, err
}

func (fs *FilerServer) claimBucketName(ctx context.Context, bucket string) error {
	names, err := fs.claimBucketNames(ctx, bucket)
	if err != nil {
		return fmt.Errorf("claim the name at the master: %w", err)
	}
	for _, name := range names {
		if name.FilerGroup != fs.option.FilerGroup {
			return fmt.Errorf("%w: filer group %q has it", filer_pb.ErrBucketNameTaken, name.FilerGroup)
		}
	}
	return nil
}

func (fs *FilerServer) listBucketNames(ctx context.Context, buckets ...string) (names []*master_pb.BucketName, err error) {
	err = fs.askBucketNames(ctx, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.ListBucketNames(ctx, &master_pb.ListBucketNamesRequest{Buckets: buckets})
		names = resp.GetNames()
		return err
	})
	return names, err
}

func (fs *FilerServer) releaseBucketNames(ctx context.Context, names []*master_pb.BucketName) error {
	return fs.askBucketNames(ctx, func(ctx context.Context, client master_pb.SeaweedClient) error {
		_, err := client.UpdateBucketNames(ctx, &master_pb.UpdateBucketNamesRequest{Releases: names})
		return err
	})
}

// keepBucketNames claims the names of buckets that have none: they are from
// before the masters kept names, a filer of an earlier version made them, or the
// masters forgot their state.
func (fs *FilerServer) keepBucketNames(ctx context.Context) {
	reported := make(map[string]string)
	for ctx.Err() == nil {
		if err := fs.claimNamesOfBuckets(ctx, reported); err != nil && ctx.Err() == nil {
			glog.V(1).Infof("claim the names of the buckets: %v", err)
		}
		if err := fs.releaseUnusedBucketNames(ctx, time.Now().Add(-unusedBucketNameAge)); err != nil && ctx.Err() == nil {
			glog.V(1).Infof("release the names without a bucket: %v", err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Minute):
		}
	}
}

func (fs *FilerServer) claimNamesOfBuckets(ctx context.Context, reported map[string]string) error {
	const batch = 1000
	last := ""
	for hasMore := true; hasMore; {
		var entries []*filer.Entry
		var err error
		if entries, hasMore, err = fs.filer.ListDirectoryEntries(ctx, util.FullPath(fs.filer.DirBucketsPath), last, false, batch, "", "", ""); err != nil {
			return err
		}
		var buckets []string
		for _, entry := range entries {
			last = entry.Name()
			if entry.IsDirectory() && !strings.HasPrefix(last, ".") {
				buckets = append(buckets, last)
			}
		}
		if len(buckets) == 0 {
			continue
		}
		names, err := fs.listBucketNames(ctx, buckets...)
		if err != nil {
			return err
		}
		if len(names) < len(buckets) {
			claimed, err := fs.claimBucketNames(ctx, slices.DeleteFunc(buckets, func(bucket string) bool {
				return slices.ContainsFunc(names, func(name *master_pb.BucketName) bool { return name.Bucket == bucket })
			})...)
			if err != nil {
				return err
			}
			names = append(names, claimed...)
		}
		for _, name := range names {
			if owner, isReported := reported[name.Bucket]; name.FilerGroup != fs.option.FilerGroup && (!isReported || owner != name.FilerGroup) {
				reported[name.Bucket] = name.FilerGroup
				glog.Warningf("bucket %s of filer group %q: filer group %q has the name, see s3.bucket.names in weed shell", name.Bucket, fs.option.FilerGroup, name.FilerGroup)
			}
		}
	}
	return nil
}

// releaseUnusedBucketNames gives back names claimed before a time that have no
// bucket: it could not be stored, or was deleted while its name was claimed. A
// name claimed again since then has another version and stays.
func (fs *FilerServer) releaseUnusedBucketNames(ctx context.Context, before time.Time) (err error) {
	var unused []*master_pb.BucketName
	fs.claimedBucketNames.Range(func(bucket, value any) bool {
		claimed := value.(claimedBucketName)
		if claimed.at.After(before) {
			return true
		}
		entry, findErr := fs.filer.FindEntry(ctx, util.FullPath(fs.filer.DirBucketsPath).Child(claimed.name.Bucket))
		switch {
		case findErr == nil && !entry.IsDirectory(): // a file, in place of the bucket
			unused = append(unused, claimed.name)
		case findErr == nil:
			fs.claimedBucketNames.CompareAndDelete(bucket, value)
		case errors.Is(findErr, filer_pb.ErrNotFound):
			unused = append(unused, claimed.name)
		default:
			err = findErr
		}
		return ctx.Err() == nil
	})
	if len(unused) == 0 {
		return err
	}
	if err := fs.releaseBucketNames(ctx, unused); err != nil {
		return err
	}
	for _, name := range unused {
		if value, found := fs.claimedBucketNames.Load(name.Bucket); found && value.(claimedBucketName).name == name {
			fs.claimedBucketNames.CompareAndDelete(name.Bucket, value)
		}
	}
	return err
}

func (fs *FilerServer) holdBucketName(ctx context.Context, bucket string) (release func(context.Context)) {
	held, err := fs.listBucketNames(ctx, bucket)
	if err != nil {
		glog.Warningf("look up the name of bucket %s before its deletion, it stays with filer group %q: %v", bucket, fs.option.FilerGroup, err)
	}
	if len(held) > 0 {
		fs.claimedBucketNames.Delete(bucket) // it is up to the deletion now
	}
	return func(ctx context.Context) {
		if len(held) == 0 || held[0].FilerGroup != fs.option.FilerGroup {
			return
		}
		if err := fs.releaseBucketNames(ctx, held); err != nil {
			glog.Warningf("bucket %s is deleted, its name stays with filer group %q for now: %v", bucket, fs.option.FilerGroup, err)
			// keepBucketNames tries again, unless the bucket was made again
			fs.claimedBucketNames.LoadOrStore(bucket, claimedBucketName{name: held[0], at: time.Now()})
		}
	}
}
