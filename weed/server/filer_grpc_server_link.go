package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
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
	req.NewDirectory = cleanFolder(req.NewDirectory)
	oldPath, newPath := util.NewFullPath(req.OldDirectory, req.OldName), util.NewFullPath(req.NewDirectory, req.NewName)
	glog.V(4).InfofCtx(ctx, "LinkEntry %s -> %s", oldPath, newPath)

	// The file's updates go to its write owner, whose store has them first.
	if req.IsMoved {
		if err := fs.awaitLinkSource(ctx, oldPath, req.OldCommitTsNs); err != nil {
			return nil, err
		}
		if err := fs.awaitForwarderEvents(ctx, entryRouteKey(oldPath), func() bool {
			return fs.lacksEntry(ctx, util.FullPath(req.NewDirectory)) || fs.lacksEntry(ctx, oldPath) || !fs.lacksEntry(ctx, newPath)
		}); err != nil {
			return nil, err
		}
	} else {
		var ownerResp *filer_pb.LinkEntryResponse
		key := entryRouteKey(oldPath)
		if handled, err := fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
			req.IsMoved, req.OldCommitTsNs = true, 0
			if fs.ownerKeepsOwnStore(key) {
				if stored, e := fs.filer.Store.FindEntry(ctx, oldPath); e == nil {
					req.OldCommitTsNs = stored.CommitTsNs
				}
			}
			return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
				forwarded, e := client.LinkEntry(fs.withCallerAuthContext(ctx), req)
				if e != nil {
					return e
				}
				fs.awaitLinkEvents(ctx, owner, newPath, forwarded.GetSource(), forwarded.GetCreated())
				ownerResp = forwarded
				return nil
			})
		}); handled {
			return ownerResp, err
		}
	}

	// One at a time for each file. A link changes the entry of the file and the count of
	// its names, so those that are made at the same time would have each other start over,
	// until some give up.
	fs.linkLockOnce.Do(fs.makeLinkLocks)
	lock, err := waitForLock(ctx, fs.linkQueues, "LinkEntry", oldPath)
	if err != nil {
		return nil, status.FromContextError(err).Err()
	}
	defer fs.linkQueues.ReleaseLock(oldPath, lock)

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
			LinkCountSignature:       fs.filer.Signature,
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
		if created.LogSignature != fs.filer.Signature {
			if counted := fs.publishLinkCount(ctx, req, created); counted != nil {
				source = counted
			}
		}
		return &filer_pb.LinkEntryResponse{Source: source, Created: created}, nil
	}
	return nil, status.Errorf(codes.Aborted, "%s keeps changing", oldPath)
}

// awaitLinkSource is checkForwardedWrite for a link, which waits here until the file
// is as it was committed at commitTsNs on the filer that passed the link on. Plain
// creates and updates stay on the filer that gets them: linked from an older copy,
// the file would lose the last write everywhere. Once every change stamped up to then
// is replayed here, what is here is newer, or the file is gone. That a later event was
// delivered does not tell: events are logged out of stamp order, and replays fail.
func (fs *FilerServer) awaitLinkSource(ctx context.Context, path util.FullPath, commitTsNs int64) error {
	if err := fs.checkForwardedWrite(ctx, entryRouteKey(path)); err != nil {
		return err
	}
	ma := fs.filer.MetaAggregator
	if commitTsNs == 0 || ma == nil {
		return nil
	}
	if !waitFor(ctx, ownerEventsCatchUpCap, func() bool {
		if stored, err := fs.filer.Store.FindEntry(ctx, path); err == nil && stored.CommitTsNs >= commitTsNs {
			return true
		}
		// The sender may be in the ring already, and not be followed yet.
		if fs.filer.Dlm != nil && slices.ContainsFunc(fs.filer.Dlm.LockRing.GetSnapshot(), func(member pb.ServerAddress) bool { return !ma.HasPeer(member) }) {
			return false
		}
		isPeerKnown, through := ma.HasRemotePeers(), ma.ReplayedThroughTsNs()
		return through >= commitTsNs && (through != math.MaxInt64 || isPeerKnown)
	}) {
		return status.Errorf(codes.Unavailable, "link %s: its last change has not arrived", path)
	}
	return nil
}

// awaitLinkEvents waits until this filer has replayed a link that owner made: with
// the file's event alone it knows of one name, and a delete of that name here would
// take the chunks that the new one has.
func (fs *FilerServer) awaitLinkEvents(ctx context.Context, owner pb.ServerAddress, newPath util.FullPath, source *filer_pb.UpdateEntryResponse, created *filer_pb.CreateEntryResponse) {
	tsNs := forwardedWriteTsNs(source.GetMetadataEvent(), source.GetLogTsNs())
	createdTsNs := forwardedWriteTsNs(created.GetMetadataEvent(), created.GetLogTsNs())
	switch created.GetLogSignature() {
	case source.GetLogSignature():
		tsNs = max(tsNs, createdTsNs)
	case 0, fs.filer.Signature: // not stored, or stored here
	default: // the new name is a third filer's
		if third := fs.writeOwner(entryRouteKey(newPath)); third != "" {
			fs.awaitOwnerEvents(ctx, third, createdTsNs)
		}
		name := created.GetMetadataEvent().GetEventNotification().GetNewEntry()
		if stored, err := fs.filer.Store.FindEntry(ctx, newPath); name == nil || err == nil && bytes.Equal(stored.HardLinkId, name.HardLinkId) {
			break
		}
		// The rings differ, or the name is gone again.
		if err := fs.awaitPeerEvents(ctx); err != nil {
			glog.WarningfCtx(ctx, "answering a link without all changes of other filers: %v", err)
		}
	}
	fs.awaitOwnerEvents(ctx, owner, tsNs)
}

// publishLinkCount logs the file once more when the event of its new name counts
// too few. A filer with a store of its own made the name, and may not have heard
// of the names before it. Its event is the newest of the file, so a mount would
// go on showing that count. This filer has replayed it by now and has them all.
func (fs *FilerServer) publishLinkCount(ctx context.Context, req *filer_pb.LinkEntryRequest, created *filer_pb.CreateEntryResponse) *filer_pb.UpdateEntryResponse {
	name := created.GetMetadataEvent().GetEventNotification().GetNewEntry()
	oldPath := util.NewFullPath(req.OldDirectory, req.OldName)
	stored, err := fs.fileToLink(ctx, oldPath, req.Inode)
	if err != nil || name == nil || !bytes.Equal(stored.HardLinkId, name.HardLinkId) || stored.HardLinkCounter <= name.HardLinkCounter {
		return nil
	}
	linked := proto.Clone(stored).(*filer_pb.Entry)
	now := time.Now()
	linked.Attributes.Ctime, linked.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
	// Without the client's signature: a mount may skip the events that have it.
	counted, err := fs.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
		Directory: req.OldDirectory,
		Entry:     linked,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: stored}}},
	})
	if err != nil {
		// Refused, the file has changed since, and that event has the count.
		if status.Code(err) != codes.FailedPrecondition {
			glog.WarningfCtx(ctx, "publish the link count of %s: %v", oldPath, err)
		}
		return nil
	}
	return counted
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
	if worm, err := fs.wormEnforcedForEntry(ctx, string(path), keptWriteOnce); err != nil {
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
