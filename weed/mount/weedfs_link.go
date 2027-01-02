package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

/*
What is an inode?
If the file is an hardlinked file:
	use the hardlink id as inode
Otherwise:
	use the file path as inode

When creating a link:
	use the original file inode
*/

/** Create a hard link to a file */
func (wfs *WFS) Link(cancel <-chan struct{}, in *fuse.LinkIn, name string, out *fuse.EntryOut) (code fuse.Status) {
	if wfs.option.SSES3CSIWrite {
		return fuse.ENOTSUP
	}
	if wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}

	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}

	paths, unlock, code := wfs.lockResolved(func(paths []util.FullPath) func() {
		unlock, _ := filer.ShareEntryPaths(wfs.dirRenameTable(), "Link", paths[0], paths[1].Child(name))
		return unlock
	}, in.Oldnodeid, in.NodeId)
	if code != fuse.OK {
		return code
	}
	defer unlock()
	oldEntryPath, newParentPath := paths[0], paths[1]
	oldParentPath, _ := oldEntryPath.DirAndName()
	if wfs.parents.Load().refusesChange(newParentPath.Child(name)) {
		return fuse.EACCES
	}
	// Taken before the entry is read: a link of the file made meanwhile adds
	// its name after the entry got its link id.
	severalNames := len(wfs.inodeToPath.GetAllPaths(in.Oldnodeid)) > 1

	// The new link has to be reported with the node id the kernel already holds
	// for the source, which is what makes the two names share one file.
	// oldEntry.Attributes.Inode is not a substitute. It is a mount-runtime
	// number that only entries created through a mount carry: entries written
	// by the S3 API, WebDAV or a direct filer call persist inode 0, and the
	// kernel rejects a LINK reply with NodeId 0 as EIO (invalid_nodeid). It is
	// also the wrong key for inodeToPath, which is keyed by the numbers handed
	// to the kernel rather than by the persisted attribute; Lookup's collision
	// probe can move the two apart even for an entry that does carry one.
	sourceInode := in.Oldnodeid

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	if code := wfs.mayMakeNameIn(ctx, in.NodeId, newParentPath); code != fuse.OK {
		return code
	}
	// The filer does not have a file created here that was never flushed.
	var published uint64
	if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok && wfs.deferredCreatePending(fh) {
		if flushStatus := wfs.publishHeld(fh, metadataFlushTimeout); flushStatus != fuse.OK {
			return flushStatus
		}
		published, _, _ = fh.fileIdentity()
	}
	// A queued close may not have created or updated the source on the filer.
	if !wfs.waitForPendingAsyncFlush(ctx, sourceInode) {
		return fuse.EINTR
	}
	oldEntry, _, status := wfs.maybeLoadEntry(ctx, oldEntryPath)
	if status != fuse.OK {
		return wfs.linkSourceStatus(sourceInode, oldEntryPath, status)
	}

	// hardlink is not allowed in WORM mode
	if wormEnforced, _ := wfs.wormEnforcedForEntry(oldEntryPath, oldEntry); wormEnforced {
		return fuse.EPERM
	}
	// The link would keep its data in the source bucket's collection, which
	// deleting that bucket drops.
	if wfs.inDifferentBuckets(util.FullPath(oldParentPath), newParentPath) {
		return fuse.Status(syscall.EXDEV)
	}

	// If the source is already a hard link, serialize on its HardLinkId
	// so concurrent Link/Unlink operations on different siblings cannot
	// both compute a new counter from a stale base. Re-load the entry
	// under the lock to pick up any prior holder's sibling update.
	if len(oldEntry.HardLinkId) > 0 {
		hlKey := string(oldEntry.HardLinkId)
		lock := wfs.hardLinkLockTable.AcquireLock("link", hlKey, util.ExclusiveLock)
		defer wfs.hardLinkLockTable.ReleaseLock(hlKey, lock)
		// Under the lock, re-resolve the source alias from the inode.
		// A concurrent Unlink that held this same lock may have removed
		// the specific alias we picked pre-lock even though other
		// sibling hard links for the same inode are still around;
		// GetPath(Oldnodeid) returns whichever alias is still active.
		refreshedPath, refreshedStatus := wfs.inodeToPath.GetPath(in.Oldnodeid)
		if refreshedStatus != fuse.OK {
			return refreshedStatus
		}
		oldEntryPath = refreshedPath
		oldParentPath, _ = oldEntryPath.DirAndName()
		// Do not fall back to the pre-lock snapshot: if every alias
		// was deleted while we waited, abort instead of deriving the
		// next counter from a stale entry.
		fresh, _, freshStatus := wfs.maybeLoadEntry(ctx, oldEntryPath)
		if freshStatus != fuse.OK {
			return wfs.linkSourceStatus(sourceInode, oldEntryPath, freshStatus)
		}
		oldEntry = fresh
	}
	// Another file took the name since this mount stored the source there.
	if published != 0 && oldEntry.GetAttributes().GetInode() != published {
		return wfs.linkSourceStatus(sourceInode, oldEntryPath, fuse.Status(syscall.ESTALE))
	}

	// A new name resolves the remote object from its own path, so the names
	// have to share local chunks before the link.
	if oldEntry.IsInRemoteOnly() {
		// An open handle publishes its buffered writes, then caches as a read
		// does, so its base moves with the stored entry.
		if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok {
			if fh.dirtyMetadata.Load() || fh.dirtyPages.HasWrites() {
				if flushStatus := wfs.doFlush(context.Background(), fh, in.Uid, in.Gid, false, metadataFlushTimeout); flushStatus != fuse.OK {
					return flushStatus
				}
			}
			fhLock := wfs.fhLockTable.AcquireLock("Link", fh.fh, util.SharedLock)
			entry := fh.GetEntry()
			entry.RLock()
			remoteOnly := entry.Entry.IsInRemoteOnly()
			entry.RUnlock()
			var err error
			if remoteOnly {
				err = fh.downloadRemoteEntry(ctx, entry)
			}
			wfs.fhLockTable.ReleaseLock(fh.fh, fhLock)
			if err != nil {
				glog.V(0).Infof("Link %v: cache remote object: %v", oldEntryPath, err)
				return fuse.EIO
			}
		}
		cached, err := wfs.cacheRemoteOnlyEntry(ctx, oldEntryPath)
		if err != nil {
			glog.V(0).Infof("Link %v: cache remote object: %v", oldEntryPath, err)
			return fuse.EIO
		}
		// linkSource finds another file that took the name meanwhile
		if sameContentFile(cached, oldEntry) {
			oldEntry = cached
		}
	}

	// update old file to hardlink mode
	newEntryPath := newParentPath.Child(name)
	prior, err := oldEntry, errLinkSourceReplaced
	var linkVersionTsNs int64
	var linkSignature int32
	var linkedEntry *filer_pb.Entry
	// Every filer: the one asked may send the new name to another.
	onFiler := wfs.filerNowHas(ctx, filer_pb.OfEveryFiler(filer_pb.CapabilityLinkEntry))
	// A file with several names has a link id: an entry without one is another
	// file's, which the cache has been told of and the inode's names have not.
	if !oldEntry.IsDirectory && !(severalNames && len(oldEntry.HardLinkId) == 0 && oldEntry.Attributes.Inode != sourceInode) {
		if onFiler {
			linkedEntry, linkVersionTsNs, linkSignature, err = wfs.linkEntry(oldEntryPath, newEntryPath, oldEntry)
			onFiler = grpcstatus.Code(err) != codes.Unimplemented
		}
		if !onFiler {
			oldEntry, prior, err = wfs.linkSource(oldEntryPath, oldEntry)
		} else if err == nil {
			oldEntry = linkedEntry
		}
	}
	switch {
	case errors.Is(err, filer_pb.ErrNotFound):
		glog.V(0).Infof("Link %v -> %s: %v", oldEntryPath, newEntryPath, err)
		return wfs.linkSourceStatus(sourceInode, oldEntryPath, fuse.ENOENT)
	case errors.Is(err, errLinkSourceReplaced):
		glog.V(0).Infof("Link %v -> %s: %v", oldEntryPath, newEntryPath, err)
		return wfs.linkSourceStatus(sourceInode, oldEntryPath, fuse.Status(syscall.ESTALE))
	case errors.Is(err, filer_pb.ErrPreconditionFailed):
		glog.V(0).Infof("Link %v -> %s: the file keeps changing: %v", oldEntryPath, newEntryPath, err)
		return fuse.Status(syscall.EAGAIN)
	}

	// CreateLink 1.2 : update new file to hardlink mode
	request := &filer_pb.CreateEntryRequest{
		Directory: string(newParentPath),
		Entry: &filer_pb.Entry{
			Name:            name,
			IsDirectory:     false,
			Attributes:      oldEntry.Attributes,
			Chunks:          oldEntry.GetChunks(),
			Content:         oldEntry.Content,
			RemoteEntry:     oldEntry.RemoteEntry,
			Extended:        oldEntry.Extended,
			HardLinkId:      oldEntry.HardLinkId,
			HardLinkCounter: oldEntry.HardLinkCounter,
		},
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
		// link(2) fails on a name that exists. Without OExcl the filer stores
		// a duplicate as an update: a file another mount created there, which
		// this mount has not seen yet, would become the link, and the filer
		// would delete the file's data.
		OExcl: true,
	}

	if err == nil && onFiler {
		request.Entry = proto.Clone(linkedEntry).(*filer_pb.Entry)
		request.Entry.Name = name
		wfs.touchDirMtimeCtimeBest(newParentPath)
	} else if err == nil {
		var createResp *filer_pb.CreateEntryResponse
		var createEvent *filer_pb.SubscribeMetadataResponse
		var answerLost atomic.Bool
		createResp, err = wfs.streamCreateEntry(context.Background(), request, &answerLost)
		if err == nil {
			linkVersionTsNs = ackVersionTsNs(createResp)
			linkSignature = createResp.GetLogSignature()
			createEvent = createResp.GetMetadataEvent()
			if createEvent == nil {
				createEvent = metadataCreateEvent(string(newParentPath), request.Entry)
				if createEvent != nil {
					createEvent.TsNs = linkVersionTsNs
				}
			}
		} else if stored, tsNs, signature, known := wfs.storedLink(newEntryPath, request.Entry.HardLinkId, err, answerLost.Load()); stored != nil {
			// The create stored the link and its answer was lost: the retry
			// was refused over the name it had stored, or nothing answered.
			glog.V(0).Infof("Link %v -> %s: %v, but the name holds the link", oldEntryPath, newEntryPath, err)
			err = nil
			linkVersionTsNs, linkSignature = tsNs, signature
			createEvent = metadataCreateEvent(string(newParentPath), stored)
			if createEvent != nil {
				createEvent.TsNs = tsNs
			}
		} else if !known {
			// The source keeps the count that includes the name: one link too
			// many keeps the data past the last unlink, one too few deletes it
			// while the name still holds it.
			glog.Warningf("Link %v -> %s: %v, and whether the name holds the link is unknown: the link count stays", oldEntryPath, newEntryPath, err)
			err = fmt.Errorf("link %s: %v", newEntryPath, err)
			// The name may hold the link: the next lookup asks the filer.
			wfs.inodeToPath.InvalidateChildrenCache(newParentPath)
		} else {
			wfs.rollbackLinkSource(oldParentPath, oldEntryPath, oldEntry, prior.HardLinkId, prior.HardLinkCounter)
		}
		if err == nil {
			if stored := createEvent.GetEventNotification().GetNewEntry(); stored != nil {
				linkedEntry = proto.Clone(stored).(*filer_pb.Entry)
				linkedEntry.Name = oldEntry.Name
				// the filer stores the name with the file as its record has it
				request.Entry = proto.Clone(stored).(*filer_pb.Entry)
			}
			if applyErr := wfs.applyLocalMetadataEvent(context.Background(), createEvent); applyErr != nil {
				glog.Warningf("link %s: best-effort metadata apply failed: %v", newEntryPath, applyErr)
				wfs.inodeToPath.InvalidateChildrenCache(newParentPath)
			}
			wfs.touchDirMtimeCtimeBest(newParentPath)
		}
	}

	// Map back to local uid/gid before writing attributes to the kernel.
	wfs.mapPbIdFromFilerToLocal(request.Entry)

	if err != nil {
		glog.V(0).Infof("Link %v -> %s: %v", oldEntryPath, newEntryPath, err)
		// A filer that does not let this client link the file (a scoped
		// token never introduces a hard-link id) is a refusal, not an I/O
		// failure: link(2) reports EPERM, and callers such as git and uv
		// fall back to a copy or rename.
		if grpcstatus.Code(err) == codes.PermissionDenied {
			return fuse.EPERM
		}
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			// See Mkdir: the next lookup must fetch the entry holding the name.
			wfs.inodeToPath.InvalidateChildrenCache(newParentPath)
		}
		return entryCreateErrorToFuseStatus(err)
	}

	wfs.inodeToPath.AddPath(sourceInode, newEntryPath)
	if fh, found := wfs.fhMap.FindFileHandle(sourceInode); found {
		fh.adoptLinkChange(linkedEntry, linkVersionTsNs, linkSignature)
	}

	// Propagate the new HardLinkCounter to sibling cache entries and
	// invalidate the kernel's inode attr cache. Without this, `stat` on any
	// existing sibling link (other than the source we just wrote) returns
	// the old nlink from the local metacache — pjdfstest link/00.t catches
	// this after `link n1 n2` when it stats n0.
	wfs.syncHardLinkSiblings(ctx, sourceInode, oldEntry, linkVersionTsNs, oldEntryPath, newEntryPath)

	if fh, found := wfs.fhMap.FindFileHandle(sourceInode); found {
		wfs.outputLinkedHandle(out, sourceInode, fh, request.Entry)
	} else {
		wfs.outputPbEntry(out, sourceInode, request.Entry)
	}
	// The file's locks go by its link id from now on.
	wfs.followLockedFiles(oldEntryPath)

	return fuse.OK
}

// errLinkSourceReplaced fails a link whose source name holds another file now.
var errLinkSourceReplaced = errors.New("another file holds the name")

// linkSourceStatus is the answer to a link whose source was not found at path,
// or not there any more. ESTALE has the kernel resolve the source once more.
// When the file has another name here, the inode goes on with that one, and the
// link is then made over it. A file with no other name is gone, or it is in a
// directory that another client renamed, whose event is here before its own.
func (wfs *WFS) linkSourceStatus(inode uint64, path util.FullPath, status fuse.Status) fuse.Status {
	if status == fuse.ENOENT || status == fuse.Status(syscall.ESTALE) {
		if _, survives := wfs.inodeToPath.RemoveAliasOf(inode, path); survives {
			return fuse.Status(syscall.ESTALE)
		}
		return wfs.pathlessInodeStatus(inode, status)
	}
	return status
}

// linkEntry has the filer link source, the file at path, to newPath. linked is
// the file as it is stored now, under source's name and in filer ids.
func (wfs *WFS) linkEntry(path, newPath util.FullPath, source *filer_pb.Entry) (linked *filer_pb.Entry, versionTsNs int64, signature int32, err error) {
	dir, name := path.DirAndName()
	newDir, newName := newPath.DirAndName()
	defer wfs.lookupAnswers.change(path)()
	defer wfs.lookupAnswers.change(newPath)()
	request := &filer_pb.LinkEntryRequest{
		OldDirectory: dir,
		OldName:      name,
		Inode:        source.Attributes.Inode,
		NewDirectory: newDir,
		NewName:      newName,
		Signatures:   []int32{wfs.signature},
	}
	if request.Inode == 0 {
		request.Inode = path.AsInode(source.Attributes.Crtime)
	}
	var resp *filer_pb.LinkEntryResponse
	var sendErr, refused error
	var answerLost bool
	err = wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		answerLost = answerLost || sendErr != nil && !createRefused(sendErr)
		if resp, sendErr = client.LinkEntry(ctx, request); sendErr == nil {
			return filer_pb.CreateEntryResponseError(resp.GetCreated(), newDir, newName)
		}
		switch grpcstatus.Code(sendErr) {
		case codes.NotFound, codes.FailedPrecondition, codes.Aborted, codes.PermissionDenied, codes.Unimplemented:
			if !filer_pb.IsNotWriteOwner(sendErr) {
				refused = sendErr // every filer says the same
				return nil
			}
		}
		return sendErr
	})
	switch grpcstatus.Code(refused) {
	case codes.OK:
	case codes.NotFound:
		if wfs.asyncCreates.Load() == 0 {
			// not a file whose create is still on its way
			wfs.cacheLostLinkSource(path, source, nil, 0)
		}
		return nil, 0, 0, errors.Join(filer_pb.ErrNotFound, refused)
	case codes.FailedPrecondition:
		if stored, version, lookupErr := wfs.lookupOwnerEntry(context.Background(), path); lookupErr == nil {
			wfs.cacheLostLinkSource(path, source, stored, version.tsNs)
		}
		return nil, 0, 0, errors.Join(errLinkSourceReplaced, refused)
	case codes.Aborted:
		return nil, 0, 0, errors.Join(filer_pb.ErrPreconditionFailed, refused)
	default:
		return nil, 0, 0, refused
	}
	answerLost = answerLost || err != nil && createUnanswered(err)

	event := resp.GetCreated().GetMetadataEvent()
	if err == nil {
		versionTsNs, signature = ackVersionTsNs(resp.GetCreated()), resp.GetCreated().GetLogSignature()
		if sourceEvent := resp.GetSource().GetMetadataEvent(); sourceEvent != nil {
			wfs.applyLinkSourceUpdate(dir, sourceEvent.GetEventNotification().GetNewEntry(), resp.GetSource())
		}
	}
	if err == nil && event.GetEventNotification().GetNewEntry() == nil || err != nil && answerLost {
		// The link may be stored and its answer lost. What the name holds tells.
		stored, tsNs, storedSignature, lookupErr := filer_pb.GetEntry(context.Background(), wfs, newPath)
		if lookupErr != nil || stored == nil || len(stored.HardLinkId) == 0 || stored.GetAttributes().GetInode() != request.Inode {
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(newDir))
			if err == nil {
				err = fmt.Errorf("read the new link %s: %v", newPath, lookupErr)
			}
			return nil, 0, 0, err
		}
		// Without its link id here, an unlink of the source leaves the count of the new name.
		if linkedSource, version, sourceErr := wfs.lookupOwnerEntry(context.Background(), path); sourceErr == nil && bytes.Equal(linkedSource.HardLinkId, stored.HardLinkId) {
			wfs.applyLinkSourceUpdate(dir, linkedSource, &filer_pb.UpdateEntryResponse{LogTsNs: version.tsNs, LogSignature: version.signature})
		} else {
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
		}
		event, err = metadataCreateEvent(newDir, stored), nil
		event.TsNs = tsNs
		versionTsNs, signature = tsNs, storedSignature
	}
	if err != nil {
		return nil, 0, 0, err
	}
	linked = proto.Clone(event.GetEventNotification().GetNewEntry()).(*filer_pb.Entry)
	linked.Name = name
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("link %s: best-effort metadata apply failed: %v", newPath, applyErr)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(newDir))
	}
	return linked, versionTsNs, signature, nil
}

// maxLinkSourceUpdates bounds how often a link sends its source's update while
// other clients keep changing the file.
const maxLinkSourceUpdates = 30

// linkSource counts one more name on the file at path, under a new link id for
// the file's first link. The update replaces the whole entry, and source may
// be older than what the filer holds: the cache learns of another client's
// write from an event. So the filer takes the update only over the entry it
// was made from, and a refused one is made again from the entry stored by then,
// under the link id the file has by then. linked is the entry as sent and
// prior the one it replaced, in filer ids.
func (wfs *WFS) linkSource(path util.FullPath, source *filer_pb.Entry) (linked, prior *filer_pb.Entry, err error) {
	dir, _ := path.DirAndName()
	hardLinkId := filer.NewHardLinkId()
	prior = source
	wfs.mapPbIdFromLocalToFiler(prior)
	for attempt := 1; ; attempt++ {
		linked = proto.Clone(prior).(*filer_pb.Entry)
		if len(linked.HardLinkId) == 0 {
			linked.HardLinkId, linked.HardLinkCounter = hardLinkId, 1
		}
		linked.HardLinkCounter++
		// link(2) changes the file's ctime, not its mtime
		now := time.Now()
		linked.Attributes.Ctime, linked.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
		glog.V(4).Infof("Link: %s HardLinkId %x counter=%d", path, linked.HardLinkId, linked.HardLinkCounter)

		var resp *filer_pb.UpdateEntryResponse
		if resp, err = wfs.updateLinkSource(dir, linked, prior); err == nil {
			wfs.applyLinkSourceUpdate(dir, linked, resp)
			return linked, prior, nil
		}
		refused := err
		var stored *filer_pb.Entry
		var version entryVersion
		if errors.Is(err, filer_pb.ErrPreconditionFailed) {
			stored, version, err = wfs.lookupOwnerEntry(context.Background(), path)
		}
		if errors.Is(err, filer_pb.ErrNotFound) && wfs.asyncCreates.Load() == 0 {
			// not a file whose create is still on its way
			wfs.cacheLostLinkSource(path, prior, nil, 0)
		}
		if err != nil {
			return linked, prior, err
		}
		glog.V(1).Infof("Link: %s changed since it was read (attempt %d)", path, attempt)
		// An earlier send of this update may have stored it and lost its answer.
		// Nobody else has the id of a first link; otherwise the ctime is this
		// link's down to the nanosecond.
		if bytes.Equal(stored.HardLinkId, linked.HardLinkId) && (len(prior.HardLinkId) == 0 ||
			stored.Attributes.Ctime == linked.Attributes.Ctime && stored.Attributes.CtimeNs == linked.Attributes.CtimeNs) {
			wfs.applyLinkSourceUpdate(dir, stored, &filer_pb.UpdateEntryResponse{LogTsNs: version.tsNs, LogSignature: version.signature})
			prior = proto.Clone(stored).(*filer_pb.Entry)
			prior.HardLinkCounter-- // others may have linked the file since
			return stored, prior, nil
		}
		if !sameContentFile(stored, prior) {
			wfs.cacheLostLinkSource(path, prior, stored, version.tsNs)
			return linked, prior, errLinkSourceReplaced
		}
		if wormEnforced, _ := wfs.wormEnforcedForEntry(path, stored); wormEnforced {
			return linked, prior, grpcstatus.Error(codes.PermissionDenied, "write once")
		}
		if attempt == maxLinkSourceUpdates {
			return linked, prior, refused
		}
		if stored.IsInRemoteOnly() {
			// the next update is refused, too, and what the name holds by then
			// is read with its version
			if _, err = wfs.cacheRemoteOnlyEntry(context.Background(), path); err != nil {
				return linked, prior, err
			}
			continue
		}
		prior = stored
	}
}

// updateLinkSource stores linked over expected. The unary RPC carries a
// refusal in its status; over the stream the code is only recovered from text.
func (wfs *WFS) updateLinkSource(dir string, linked, expected *filer_pb.Entry) (resp *filer_pb.UpdateEntryResponse, err error) {
	defer wfs.lookupAnswers.change(util.NewFullPath(dir, linked.Name))()
	request := &filer_pb.UpdateEntryRequest{
		Directory:  dir,
		Entry:      linked,
		Signatures: []int32{wfs.signature},
		Condition:  &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}}},
	}
	var refused error
	err = wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var updateErr error
		resp, updateErr = client.UpdateEntry(ctx, request)
		switch grpcstatus.Code(updateErr) {
		case codes.FailedPrecondition:
			// the filer's verdict: no other filer's error replaces it
			return errors.Join(filer_pb.ErrPreconditionFailed, updateErr)
		case codes.NotFound:
			return errors.Join(filer_pb.ErrNotFound, updateErr)
		case codes.PermissionDenied:
			// every filer refuses it alike; end the walk on this answer
			refused = updateErr
			return nil
		}
		return updateErr
	})
	if refused != nil {
		return nil, refused
	}
	return resp, err
}

// outputLinkedHandle answers a link of a file that is open here. The kernel
// takes the size in the reply as the file's, whatever it wrote since, and the
// stored entry lacks the writes not flushed yet: the next append would land on
// them. So the size and the times come from the handle, and a mode or an owner
// changed through it. The rest is as linked: another client may have changed
// it unseen by the handle.
func (wfs *WFS) outputLinkedHandle(out *fuse.EntryOut, inode uint64, fh *FileHandle, linked *filer_pb.Entry) {
	lock := wfs.fhLockTable.AcquireLock("outputLinkedHandle", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	fh.entry.RLock()
	defer fh.entry.RUnlock()
	wfs.outputPbEntry(out, inode, fh.entry.Entry)
	held, base, stored := fh.entry.Entry.GetAttributes(), fh.baseEntry.Load().GetAttributes(), linked.Attributes
	pending := fh.pendingAttrs // also a change back to what base has
	if pending&fuse.FATTR_MODE == 0 && held.GetFileMode() == base.GetFileMode() {
		out.Mode = toSyscallMode(os.FileMode(stored.FileMode))
	}
	if pending&fuse.FATTR_UID == 0 && held.GetUid() == base.GetUid() {
		out.Uid = stored.Uid
	}
	if pending&fuse.FATTR_GID == 0 && held.GetGid() == base.GetGid() {
		out.Gid = stored.Gid
	}
	out.Nlink, out.Ctime, out.Ctimensec = uint32(linked.HardLinkCounter), uint64(stored.Ctime), uint32(stored.CtimeNs)
}

// applyLinkSourceUpdate applies the filer's answer to an update of a link's
// source to the local meta cache. The subscription skips the mount's own
// events under -writebackCache.
func (wfs *WFS) applyLinkSourceUpdate(dir string, entry *filer_pb.Entry, resp *filer_pb.UpdateEntryResponse) {
	event := resp.GetMetadataEvent()
	if event == nil {
		event = metadataUpdateEvent(dir, entry)
		if event != nil {
			event.TsNs = ackVersionTsNs(resp)
		}
	}
	if err := wfs.applyLocalMetadataEvent(context.Background(), event); err != nil {
		glog.Warningf("link %s: best-effort metadata apply failed: %v", util.NewFullPath(dir, entry.GetName()), err)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
	}
}

// cacheLostLinkSource replaces the cached entry of a name that another client
// took from source, the file to link, with what the filer holds there: stored,
// another file, or nothing. The old entry is removed first, by itself: another
// one stored over it takes a name off the cached link count, which may be up to
// date already, and at zero the file's other names could not be read. An entry
// the cache has got since then stays.
func (wfs *WFS) cacheLostLinkSource(path util.FullPath, source, stored *filer_pb.Entry, versionTsNs int64) {
	dir, name := path.DirAndName()
	if !wfs.metaCache.IsDirectoryCached(util.FullPath(dir)) {
		return // a listing under way finds it, or gets the event
	}
	events, options := []*filer_pb.SubscribeMetadataResponse{metadataDeleteEvent(dir, name, false)}, meta_cache.LocalMetadataResponseApplyOptions
	if stored == nil {
		// there is no version to go by: only the source's own entry is removed,
		// which may be from before the file's first link, or from after it
		options.OldEntryIs = func(cached *filer_pb.Entry) bool {
			return sameContentFile(cached, source) || sameContentFile(source, cached)
		}
	} else {
		if versionTsNs > 0 {
			events[0].TsNs = versionTsNs - 1 // at the version itself it would fence off stored
		}
		create := metadataCreateEvent(dir, stored)
		create.TsNs = versionTsNs
		events = append(events, create)
	}
	for _, event := range events {
		if err := wfs.metaCache.ApplyMetadataResponseOwned(context.Background(), event, options); err != nil {
			glog.Warningf("link %s: best-effort metadata apply failed: %v", path, err)
			wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
		}
	}
}

// rollbackLinkSource puts the source's link id and count back after the
// create of the new name failed. Only those change, over the entry the filer
// holds now and on condition that it still holds it, so a write that reached
// the file since the source update stays. A link or unlink of the file since
// then leaves the count as it is: too high keeps the data.
func (wfs *WFS) rollbackLinkSource(dir string, path util.FullPath, linked *filer_pb.Entry, hardLinkId []byte, counter int32) {
	stored, _, _, err := filer_pb.GetEntry(context.Background(), wfs, path)
	if err != nil || stored == nil || !bytes.Equal(stored.HardLinkId, linked.HardLinkId) || stored.HardLinkCounter != linked.HardLinkCounter {
		glog.Warningf("link rollback %s: the source changed since the link, its count stays: %v", path, err)
		return
	}
	expected := proto.Clone(stored).(*filer_pb.Entry)
	stored.HardLinkId, stored.HardLinkCounter = hardLinkId, counter
	request := &filer_pb.UpdateEntryRequest{
		Directory:  dir,
		Entry:      stored,
		Signatures: []int32{wfs.signature},
		Condition:  &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected}}},
	}
	resp, err := wfs.streamUpdateEntry(context.Background(), request)
	if err != nil {
		glog.Warningf("link rollback %s: %v", path, err)
		return
	}
	wfs.applyLinkSourceUpdate(dir, stored, resp)
}

// storedLink reads path back after the create of a hard link there, a name
// for the file whose link id is hardLinkId, failed with createErr. A create
// whose answer was lost may have stored the name: its retry is then refused
// over that very name, or no attempt answers at all. A name that holds the
// link id is returned, in filer ids, with its log position; known reports
// whether the filer showed that the name does not hold it, now or later: a
// free name may still get it from a send that has not been answered. A refusal
// that leaves the name as it was needs no read.
//
// A name that holds the link id is a name of this file, and this create's
// own only if one of its sends may have stored it: answerLost says a send
// ended without the filer's verdict. A create the filer refused on its only
// send found the name there: another client linked the same file to it, and
// link(2) fails on a name that exists, whatever it names. When an answer was
// lost and another mount linked the same file to the same name meanwhile, the
// two cannot be told apart; the link then succeeds on both, and the count
// errs high, which keeps the data.
func (wfs *WFS) storedLink(path util.FullPath, hardLinkId []byte, createErr error, answerLost bool) (stored *filer_pb.Entry, tsNs int64, signature int32, known bool) {
	answerLost = answerLost || createUnanswered(createErr)
	refused := errors.Is(createErr, filer_pb.ErrEntryAlreadyExists) || !isRetryableFilerError(createErr)
	if len(hardLinkId) == 0 || refused && !answerLost {
		return nil, 0, 0, true
	}
	// Not the request's context: an interrupted link still has to learn
	// whether the source's count may go back.
	entry, tsNs, signature, err := filer_pb.GetEntry(context.Background(), wfs, path)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.V(0).Infof("link %s: read back: %v", path, err)
		return nil, 0, 0, false
	}
	if entry == nil {
		return nil, 0, 0, !answerLost
	}
	if !bytes.Equal(entry.GetHardLinkId(), hardLinkId) {
		return nil, 0, 0, true
	}
	return entry, tsNs, signature, true
}

// cacheRemoteOnlyEntry has the filer download the remote object of the entry
// at path and returns the entry, in local ids, with its local chunks.
func (wfs *WFS) cacheRemoteOnlyEntry(ctx context.Context, path util.FullPath) (*filer_pb.Entry, error) {
	dir, name := path.DirAndName()
	var cached *filer_pb.Entry
	err := wfs.withFilerClient(ctx, false, 0, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{
			Directory: dir,
			Name:      name,
		})
		if err != nil {
			return err
		}
		cached = resp.GetEntry()
		return nil
	})
	if err != nil {
		return nil, err
	}
	if cached == nil || cached.IsInRemoteOnly() {
		return nil, fmt.Errorf("%s is still remote-only", path)
	}
	cached = proto.Clone(cached).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(cached)
	return cached, nil
}

// adoptLinkChange moves the handle past a hard link change this mount made,
// stored being the entry the filer now holds at the name the handle flushes
// through, in filer ids. A base that differs from it in more than the link
// fields and times is left alone, so a peer's write is still refused. Pending
// content stays pending.
func (fh *FileHandle) adoptLinkChange(stored *filer_pb.Entry, versionTsNs int64, signature int32) {
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("adoptLinkChange", fh.fh, util.ExclusiveLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	handleSignature := fh.entryVersionSignature.Load()
	provablyOtherClock := signature != 0 && handleSignature != 0 && signature != handleSignature
	if versionTsNs != 0 && !provablyOtherClock && versionTsNs <= fh.entryVersionTsNs.Load() {
		return
	}
	fh.adoptLinkChangeLocked(stored, versionTsNs, signature)
}

// adoptLinkChangeLocked is adoptLinkChange for an entry that is known not to be
// older than the handle's.
func (fh *FileHandle) adoptLinkChangeLocked(stored *filer_pb.Entry, versionTsNs int64, signature int32) {
	if stored == nil {
		return
	}
	if base := fh.baseEntry.Load(); base != nil && !fh.wfs.sameApartFromLink(stored, base) {
		return
	}
	linked := proto.Clone(stored).(*filer_pb.Entry)
	filer_pb.AfterEntryDeserialization(linked.Chunks)
	fh.wfs.mapPbIdFromFilerToLocal(linked)
	if fh.dirtyMetadata.Load() {
		fh.UpdateEntry(func(entry *filer_pb.Entry) {
			entry.Name = linked.Name
			entry.HardLinkId, entry.HardLinkCounter = linked.HardLinkId, linked.HardLinkCounter
			if a, b := entry.Attributes, linked.Attributes; a != nil && b != nil && (b.Ctime > a.Ctime || b.Ctime == a.Ctime && b.CtimeNs > a.CtimeNs) {
				a.Ctime, a.CtimeNs = b.Ctime, b.CtimeNs
			}
		})
		fh.adoptPeerBase(linked)
	} else {
		fh.SetEntry(proto.Clone(linked).(*filer_pb.Entry))
		fh.setAuthoritativeBase(linked)
	}
	fh.advanceEntryVersion(versionTsNs, signature)
}

// adoptStoredLink reads the entry stored at path and adopts it as a change of
// hardLinkId. A failed read, or a path already gone or holding another file,
// leaves the id on the handle, so its next flush reads again instead of
// publishing over a base the change made stale. The caller holds the handle's
// lock, so the read is not older than the handle, although the position the
// filer gives it can be below the handle's version.
func (wfs *WFS) adoptStoredLink(ctx context.Context, fh *FileHandle, path util.FullPath, hardLinkId []byte) error {
	stored, tsNs, signature, err := filer_pb.GetEntry(ctx, wfs, path)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		fh.linkRefresh = hardLinkId
		return err
	}
	if stored == nil || !bytes.Equal(stored.GetHardLinkId(), hardLinkId) {
		fh.linkRefresh = hardLinkId
		return nil
	}
	fh.linkRefresh = nil
	fh.adoptLinkChangeLocked(stored, tsNs, signature)
	return nil
}

// sameApartFromLink reports whether stored, in filer ids, still holds base
// apart from what a link or unlink rewrites: the link fields, the times, the
// name, the commit stamp and the derived size.
func (wfs *WFS) sameApartFromLink(stored, base *filer_pb.Entry) bool {
	current, observed := proto.Clone(stored).(*filer_pb.Entry), proto.Clone(base).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(current)
	for _, e := range []*filer_pb.Entry{current, observed} {
		e.Name, e.CommitTsNs = "", 0
		e.HardLinkId, e.HardLinkCounter = nil, 0
		if e.Attributes != nil {
			e.Attributes.Mtime, e.Attributes.MtimeNs = 0, 0
			e.Attributes.Ctime, e.Attributes.CtimeNs = 0, 0
			e.Attributes.FileSize = filer.FileSize(e)
		}
		filer_pb.BeforeEntrySerialization(e.Chunks)
	}
	return proto.Equal(current, observed)
}

// takeHardLinkCount asks the filer for the link count of the file at path after
// an unlink whose answer was lost, and its position with it. The content is no
// newer than what is cached then, but the count is. A count set meanwhile can be
// from before the unlink, and no event of the mount's own unlink follows: the
// filer is asked again. It reports whether the filer answered.
func (wfs *WFS) takeHardLinkCount(ctx context.Context, path util.FullPath, hardLinkId []byte, ctime time.Time) (answered bool) {
	for range 3 {
		before := wfs.metaCache.LinkCountState(ctx, path, hardLinkId)
		entry, tsNs, signature, err := filer_pb.GetEntry(ctx, wfs, path)
		if err != nil || entry == nil || !bytes.Equal(entry.HardLinkId, hardLinkId) || tsNs == 0 && signature != 0 {
			return answered
		}
		answered = true
		taken, err := wfs.metaCache.TakeHardLinkCount(ctx, path, hardLinkId, entry.HardLinkCounter, ctime, before)
		if err != nil {
			glog.V(4).Infof("link count of %s: %v", path, err)
		}
		if taken {
			break
		}
	}
	return answered
}

// syncHardLinkSiblings refreshes every sibling link of the given inode from
// the filer, so their cached HardLinkCounter (and any other fields) reflect
// the mutation. `authoritativeEntry` identifies the hard-link group;
// `versionTsNs` is the log position the mutation committed at — the fetch
// runs after the commit, so the fetched state already covers it, and the
// recorded position is the higher of the two. `skipPaths` are the link paths
// already updated by the caller (typically the source and/or the newly
// created/removed link).
func (wfs *WFS) syncHardLinkSiblings(ctx context.Context, inode uint64, authoritativeEntry *filer_pb.Entry, versionTsNs int64, skipPaths ...util.FullPath) {
	if authoritativeEntry == nil || len(authoritativeEntry.HardLinkId) == 0 {
		return
	}
	paths := wfs.inodeToPath.GetAllPaths(inode)
	if len(paths) == 0 {
		return
	}
	skip := make(map[util.FullPath]struct{}, len(skipPaths))
	for _, p := range skipPaths {
		skip[p] = struct{}{}
	}
	var ctime time.Time
	if attributes := authoritativeEntry.Attributes; attributes != nil {
		ctime = time.Unix(attributes.Ctime, int64(attributes.CtimeNs))
	}
	// One overall deadline for the sequential sibling lookups: they run
	// under the caller's exclusive hard-link lock, so a slow filer must not
	// stall every other link operation on this group.
	ctx, cancel := context.WithTimeout(ctx, metadataFlushTimeout)
	defer cancel()
	counted := false // by the filer, for all names
	for _, p := range paths {
		if _, skipped := skip[p]; skipped {
			continue
		}
		if sibling, _, err := wfs.metaCache.FindEntry(ctx, p); err != nil || sibling == nil {
			continue
		}
		if versionTsNs == 0 && wfs.takeHardLinkCount(ctx, p, authoritativeEntry.HardLinkId, ctime) {
			counted = true
		}
		// Refresh the sibling from the filer rather than stamping the cached
		// copy: the cache may predate an in-flight event of its own, and
		// claiming this mutation's version for that stale content would
		// fence the pending event out at the version gate, leaving old
		// chunks and attributes until a refresh.
		// An answer signed but without a position is a store replica's: it may
		// not have this mutation yet.
		pbEntry, entryTsNs, signature, fetchErr := filer_pb.GetEntry(ctx, wfs, p)
		if fetchErr == nil && (entryTsNs != 0 || signature == 0) {
			// A path the filer no longer knows is on its way out — leave the
			// cache alone. Only touch entries that genuinely share the same
			// hard-link id: inodeToPath's shared-inode invariant should
			// already guarantee this, but a mismatch can occur transiently
			// (e.g. a rename replaced one of the paths).
			if pbEntry == nil || !bytes.Equal(pbEntry.HardLinkId, authoritativeEntry.HardLinkId) {
				continue
			}
			if entryTsNs < versionTsNs {
				entryTsNs = versionTsNs
			}
			dir, _ := p.DirAndName()
			if err := wfs.metaCache.UpdateEntryChecked(ctx, filer.FromPbEntry(dir, pbEntry), entryTsNs); err != nil {
				glog.V(4).Infof("syncHardLinkSiblings update %s: %v", p, err)
			}
			continue
		}
		// Without that content give the sibling the count alone, so it is not left
		// stale. Its content can have changed since the look above, and it
		// keeps its version — a newer in-flight event still lands and corrects
		// it, while a replayed older delete stays fenced instead of removing a
		// live link. A count not known leaves it to that event.
		if counted || authoritativeEntry.HardLinkCounter < 1 {
			continue
		}
		if err := wfs.metaCache.UpdateHardLinkCount(ctx, p, authoritativeEntry.HardLinkId, authoritativeEntry.HardLinkCounter, ctime, versionTsNs); err != nil {
			glog.V(4).Infof("syncHardLinkSiblings update %s: %v", p, err)
		}
	}
	// Note: we deliberately do NOT call fuseServer.InodeNotify here. That
	// call would be made from the FUSE Link request handler goroutine, and
	// writes onto the same /dev/fuse fd that the kernel is still waiting to
	// read the Link reply from — causing a self-notify deadlock. The kernel
	// will re-stat siblings once its attr-cache TTL expires.
}
