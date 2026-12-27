package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// linkEntryAttempts bounds how often a link starts over while other clients
// keep changing the file.
const linkEntryAttempts = 30

// LinkEntry gives the file a link id, which counts the one name it has, and
// then stores the new name, which is counted as it is stored. Ending between
// the two leaves a file with one name and a count of one.
func (fs *FilerServer) LinkEntry(ctx context.Context, req *filer_pb.LinkEntryRequest) (*filer_pb.LinkEntryResponse, error) {
	oldPath, newPath := util.NewFullPath(req.OldDirectory, req.OldName), util.NewFullPath(req.NewDirectory, req.NewName)
	glog.V(4).InfofCtx(ctx, "LinkEntry %s -> %s", oldPath, newPath)

	// The file's updates go to its write owner, whose store has them first.
	if req.IsMoved {
		if err := fs.checkForwardedWrite(ctx, entryRouteKey(oldPath)); err != nil {
			return nil, err
		}
	} else {
		var ownerResp *filer_pb.LinkEntryResponse
		if handled, err := fs.forwardToWriteOwner(ctx, entryRouteKey(oldPath), func(owner pb.ServerAddress) error {
			req.IsMoved = true
			return pb.WithFilerClient(false, 0, owner, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
				forwarded, e := client.LinkEntry(withCallerAuthContext(ctx), req)
				if e != nil {
					return e
				}
				fs.awaitOwnerEvents(ctx, owner, forwardedWriteTsNs(forwarded.GetSource().GetMetadataEvent(), forwarded.GetSource().GetLogTsNs()))
				ownerResp = forwarded
				return nil
			})
		}); handled {
			return ownerResp, err
		}
	}

	if _, err := fs.filer.FindEntry(ctx, newPath); err == nil {
		return &filer_pb.LinkEntryResponse{Created: &filer_pb.CreateEntryResponse{
			Error:     fmt.Sprintf("EEXIST: entry %s already exists", newPath),
			ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS,
		}}, nil
	} else if !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, fmt.Errorf("LinkEntry find %s: %w", newPath, err)
	}

	var source *filer_pb.UpdateEntryResponse
	var hardLinkId []byte
	for attempt := range linkEntryAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, status.FromContextError(ctx.Err()).Err()
			case <-time.After(time.Duration(min(attempt, 10)) * 5 * time.Millisecond):
			}
		}
		stored, err := fs.fileToLink(ctx, oldPath, req.Inode)
		if err != nil {
			return nil, err
		}
		linked := proto.Clone(stored).(*filer_pb.Entry)
		if source == nil || !bytes.Equal(stored.HardLinkId, hardLinkId) {
			if len(linked.HardLinkId) == 0 {
				linked.HardLinkId, linked.HardLinkCounter = filer.NewHardLinkId(), 1
				linked.Attributes.Inode = shownInode(oldPath, stored)
			}
			// link(2) changes the file's ctime, not its mtime
			now := time.Now()
			linked.Attributes.Ctime, linked.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
			source, err = fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
				Directory:  req.OldDirectory,
				Entry:      linked,
				Signatures: req.Signatures,
				Condition:  &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}},
			})
			if code := status.Code(err); code == codes.FailedPrecondition && !filer_pb.IsNotWriteOwner(err) || code == codes.NotFound {
				source = nil
				continue
			}
			if err != nil {
				return nil, err
			}
			hardLinkId = linked.HardLinkId
		}

		name := proto.Clone(linked).(*filer_pb.Entry)
		name.Name = req.NewName
		created, err := fs.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory:                req.NewDirectory,
			Entry:                    name,
			OExcl:                    true,
			LinkMustExist:            true,
			SkipCheckParentDirectory: true,
			Signatures:               req.Signatures,
		})
		if err != nil {
			return nil, err
		}
		if created.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
			// The file's last name went after the update. Or the new name's
			// owner has a store of its own, and has not heard of the link yet.
			continue
		}
		return &filer_pb.LinkEntryResponse{Source: source, Created: created}, nil
	}
	return nil, status.Errorf(codes.Aborted, "%s keeps changing", oldPath)
}

// fileToLink returns the file at path, with the content of a remote object
// cached: another name would resolve the object from its own path.
func (fs *FilerServer) fileToLink(ctx context.Context, path util.FullPath, inode uint64) (*filer_pb.Entry, error) {
	entry, err := fs.filer.FindEntry(ctx, path)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "%s not found", path)
	}
	if err != nil {
		return nil, fmt.Errorf("LinkEntry find %s: %w", path, err)
	}
	stored := entry.ToProtoEntry()
	if stored.IsDirectory || inode != 0 && shownInode(path, stored) != inode {
		return nil, status.Errorf(codes.FailedPrecondition, "another file has the name %s", path)
	}
	if worm, err := fs.wormEnforcedForEntry(ctx, string(path)); err != nil {
		return nil, err
	} else if worm {
		return nil, status.Errorf(codes.PermissionDenied, "%s is write once", path)
	}
	if stored.IsInRemoteOnly() {
		dir, name := path.DirAndName()
		cached, err := fs.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: dir, Name: name})
		if err != nil {
			return nil, err
		}
		if stored = cached.GetEntry(); stored == nil || stored.IsInRemoteOnly() {
			return nil, fmt.Errorf("%s is still remote only", path)
		}
	}
	return proto.Clone(stored).(*filer_pb.Entry), nil
}

// shownInode is the number mounts show for the entry at path.
func shownInode(path util.FullPath, entry *filer_pb.Entry) uint64 {
	if inode := entry.GetAttributes().GetInode(); inode != 0 {
		return inode
	}
	return path.AsInode(entry.GetAttributes().GetCrtime())
}
