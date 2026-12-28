package weed_server

import (
	"context"
	"errors"
	"fmt"
	"path"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// indexInodeAttempts bounds how often a file is flagged again while other
// clients change it.
const indexInodeAttempts = 10

// IndexInodes flags entries as indexed. The flag is stored with the entry, so
// that every filer, also one with a store of its own, keeps a row for it.
func (fs *FilerServer) IndexInodes(ctx context.Context, req *filer_pb.IndexInodesRequest) (*filer_pb.IndexInodesResponse, error) {
	glog.V(4).InfofCtx(ctx, "IndexInodes %d items", len(req.Items))
	var failed error
	for _, item := range req.Items {
		if err := fs.indexInode(ctx, item, req.FromRoot, req.Signatures); err != nil && failed == nil {
			failed = err
		}
	}
	if failed != nil {
		return nil, failed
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
	entry, err := fs.filer.FindEntryByInode(ctx, req.Inode, util.FullPath(path.Join("/", req.Under)))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "no indexed file below %s has inode %d", req.Under, req.Inode)
	}
	if err != nil {
		return nil, fmt.Errorf("LookupInode %d: %w", req.Inode, err)
	}
	dir, _ := entry.FullPath.DirAndName()
	return &filer_pb.LookupInodeResponse{Directory: dir, Entry: entry.ToProtoEntry()}, nil
}
