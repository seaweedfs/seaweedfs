package weed_server

import (
	"errors"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ListEntriesRecursive answers Unimplemented when the store cannot list the
// subtree in path order, so the caller can walk it directory by directory.
func (fs *FilerServer) ListEntriesRecursive(req *filer_pb.ListEntriesRecursiveRequest, stream filer_pb.SeaweedFiler_ListEntriesRecursiveServer) error {
	limit := int64(req.Limit)
	if limit == 0 {
		limit = int64(fs.option.DirListingLimit)
	}
	ctx := stream.Context()
	if req.ChunksAsEtag {
		ctx = filer_pb.WithChunksAsEtag(ctx)
	}
	_, err := fs.filer.StreamListRecursiveEntries(ctx, util.FullPath(req.Directory), util.FullPath(req.StartFrom), req.Prefix, limit, func(entry *filer.Entry) (bool, error) {
		dir, _ := entry.FullPath.DirAndName()
		pbEntry := entry.ToProtoEntry()
		if req.ChunksAsEtag {
			filer.ChunksToETag(pbEntry)
		}
		if err := stream.Send(&filer_pb.ListEntriesRecursiveResponse{Directory: dir, Entry: pbEntry}); err != nil {
			return false, err
		}
		return true, nil
	})
	if errors.Is(err, filer.ErrStoreCannotListRecursively) {
		return filer_pb.RecursiveListingNeverError(err.Error())
	}
	if errors.Is(err, filer.ErrUnsupportedRecursiveListing) {
		return status.Error(codes.Unimplemented, err.Error())
	}
	return err
}
