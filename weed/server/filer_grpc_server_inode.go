package weed_server

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// indexInodeAttempts bounds how often a file is flagged again while other
// clients change it.
const indexInodeAttempts = 10

// concurrentIndexInodes is for the files that another filer serializes the
// writes of: each waits until that filer's event has come back.
const concurrentIndexInodes = 64

// IndexInodes flags entries as indexed. The flag is stored with the entry, so
// that every filer, also one with a store of its own, keeps a row for it.
func (fs *FilerServer) IndexInodes(ctx context.Context, req *filer_pb.IndexInodesRequest) (*filer_pb.IndexInodesResponse, error) {
	glog.V(4).InfofCtx(ctx, "IndexInodes %d items", len(req.Items))
	var failed error
	if len(fs.bucketShards.owners()) > 0 && fs.requestPath(req) == "" {
		items := make(map[string][]*filer_pb.IndexInodesRequest_Item)
		for _, item := range req.Items {
			bucket := fs.filer.DetectBucket(util.NewFullPath(item.Directory, item.Name))
			items[bucket] = append(items[bucket], item)
		}
		for _, ofBucket := range items {
			if _, err := callAtBucketOwner(fs, ctx, "IndexInodes", &filer_pb.IndexInodesRequest{Items: ofBucket, FromRoot: req.FromRoot, Signatures: req.Signatures}, fs.IndexInodes); err != nil && failed == nil {
				failed = err
			}
		}
		if failed != nil {
			return nil, failed
		}
		return &filer_pb.IndexInodesResponse{}, nil
	}
	signatures := slices.Clip(req.Signatures) // each update appends to them
	var g errgroup.Group
	g.SetLimit(concurrentIndexInodes)
	for _, item := range req.Items {
		g.Go(func() error { return fs.indexInode(ctx, item, req.FromRoot, signatures) })
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return &filer_pb.IndexInodesResponse{}, nil
}

func (fs *FilerServer) indexInode(ctx context.Context, item *filer_pb.IndexInodesRequest_Item, fromRoot bool, signatures []int32) error {
	fullpath := util.NewFullPath(item.Directory, item.Name)
	for attempt := range indexInodeAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return status.FromContextError(ctx.Err()).Err()
			case <-time.After(time.Duration(attempt) * 5 * time.Millisecond):
			}
		}
		entry, err := fs.filer.FindEntryWithoutRemoteFetch(ctx, fullpath)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("IndexInodes find %s: %w", fullpath, err)
		}
		if entry.Indexed && (entry.IndexedFromRoot || !fromRoot) || entry.ShownInode() != item.Inode {
			return nil
		}
		stored := proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry)
		indexed := proto.Clone(stored).(*filer_pb.Entry)
		indexed.Attributes.Inode, indexed.Attributes.Indexed = item.Inode, true
		indexed.Attributes.IndexedFromRoot = fromRoot || entry.IndexedFromRoot
		_, err = fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory:  item.Directory,
			Entry:      indexed,
			Signatures: signatures,
			Condition:  &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}},
		})
		if code := status.Code(err); code == codes.FailedPrecondition && !filer_pb.IsNotWriteOwner(err) || code == codes.NotFound {
			continue
		}
		return err
	}
	return status.Errorf(codes.Aborted, "%s keeps changing", fullpath)
}

// LookupInode finds an indexed file below a directory by its number.
func (fs *FilerServer) LookupInode(ctx context.Context, req *filer_pb.LookupInodeRequest) (*filer_pb.LookupInodeResponse, error) {
	dir := util.FullPath(path.Join("/", req.Under))
	if owners := fs.bucketShards.owners(); len(owners) > 0 && fs.filer.DetectBucket(dir) == "" {
		if resp, err := fs.lookupInodeOfBuckets(ctx, req, dir, owners); err != nil || resp != nil {
			return resp, err
		}
	}
	entry, err := fs.filer.FindEntryByInode(ctx, req.Inode, dir)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "no indexed file below %s has inode %d", req.Under, req.Inode)
	}
	if err != nil {
		return nil, fmt.Errorf("LookupInode %d: %w", req.Inode, err)
	}
	parent, _ := entry.FullPath.DirAndName()
	return &filer_pb.LookupInodeResponse{Directory: parent, Entry: entry.ToProtoEntry()}, nil
}

// lookupInodeOfBuckets finds a file by its number in the buckets below dir that
// other filers own, or returns nil. Only the filers that hold a bucket know
// which numbers it has, so one that does not asks the owners. Without an answer
// of them all a file is not said to be gone.
func (fs *FilerServer) lookupInodeOfBuckets(ctx context.Context, req *filer_pb.LookupInodeRequest, dir util.FullPath, owners []pb.ServerAddress) (*filer_pb.LookupInodeResponse, error) {
	// every filer has the directories of the buckets, and what is outside
	if entry, err := fs.filer.FindEntryByInode(ctx, req.Inode, dir); err == nil {
		if parent, _ := entry.DirAndName(); parent == fs.filer.DirBucketsPath || fs.filer.DetectBucket(entry.FullPath) == "" {
			return nil, nil
		}
	}
	bucket, err := fs.filer.BucketOfInode(ctx, req.Inode)
	if err != nil {
		return nil, err
	}
	asked, isForwarded := forwardedShardVersion(ctx)
	if bucket != "" && bucket.IsUnder(dir) {
		shard, _, _ := fs.bucketShards.get(fs.filer.DetectBucket(bucket))
		// whoever asks this filer knows that owner, and asks it as well
		if !isForwarded || shard.GetVersion() > asked || !fs.ownedElsewhere(bucket) {
			resp, err := callAtBucketOwner(fs, ctx, "LookupInode", &filer_pb.LookupInodeRequest{Inode: req.Inode, Under: string(bucket)}, fs.LookupInode)
			if status.Code(err) != codes.NotFound {
				return resp, err
			}
		}
	}
	if isForwarded {
		return nil, status.Errorf(codes.NotFound, "no indexed file here below %s has inode %d", dir, req.Inode)
	}
	_, _, version := fs.bucketShards.get("")
	var failed error
	for _, owner := range owners {
		if owner.Equals(fs.option.Host) {
			continue
		}
		var resp *filer_pb.LookupInodeResponse
		err := pb.WithFilerClient(false, 0, owner, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) (err error) {
			resp, err = client.LookupInode(withForwardedShardVersion(fs.peerContext(ctx), version), req)
			return err
		})
		if err == nil {
			return resp, nil
		}
		if status.Code(err) != codes.NotFound {
			failed = err
		}
	}
	if failed != nil {
		return nil, status.Errorf(codes.Unavailable, "inode %d: %v", req.Inode, failed)
	}
	return nil, nil
}
