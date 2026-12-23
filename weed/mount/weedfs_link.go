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

	newParentPath, code := wfs.inodeToPath.GetPath(in.NodeId)
	if code != fuse.OK {
		return
	}
	oldEntryPath, code := wfs.inodeToPath.GetPath(in.Oldnodeid)
	if code != fuse.OK {
		return
	}
	oldParentPath, _ := oldEntryPath.DirAndName()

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
		return status
	}

	// hardlink is not allowed in WORM mode
	if wormEnforced, _ := wfs.wormEnforcedForEntry(oldEntryPath, oldEntry); wormEnforced {
		return fuse.EPERM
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
			return freshStatus
		}
		oldEntry = fresh
	}
	// Another file took the name since this mount stored the source there.
	if published != 0 && oldEntry.GetAttributes().GetInode() != published {
		return fuse.ENOENT
	}

	// A new name resolves the remote object from its own path, so the names
	// have to share local chunks before the link.
	if oldEntry.IsInRemoteOnly() {
		// An open handle publishes its buffered writes, then caches as a read
		// does, so its base moves with the stored entry.
		if fh, ok := wfs.fhMap.FindFileHandle(sourceInode); ok {
			if fh.dirtyMetadata || fh.dirtyPages.HasWrites() {
				if flushStatus := wfs.doFlush(context.Background(), fh, in.Uid, in.Gid, false, metadataFlushTimeout); flushStatus != fuse.OK {
					return flushStatus
				}
			}
			fhLock := wfs.fhLockTable.AcquireLock("Link", fh.fh, util.SharedLock)
			fh.entryLock.RLock()
			entry := fh.GetEntry()
			entry.RLock()
			remoteOnly := entry.Entry.IsInRemoteOnly()
			entry.RUnlock()
			var err error
			if remoteOnly {
				err = fh.downloadRemoteEntry(ctx, entry)
			}
			fh.entryLock.RUnlock()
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
		oldEntry = cached
	}

	// update old file to hardlink mode
	origHardLinkId := oldEntry.HardLinkId
	origHardLinkCounter := oldEntry.HardLinkCounter
	var sourceCondition *filer_pb.WriteCondition
	if published != 0 {
		// the name still holds the file that passed the check above
		sourceCondition = ifEntryEqual(oldEntry)
		wfs.mapPbIdFromLocalToFiler(sourceCondition.Clauses[0].ExpectedEntry)
	}
	if len(oldEntry.HardLinkId) == 0 {
		oldEntry.HardLinkId = filer.NewHardLinkId()
		oldEntry.HardLinkCounter = 1
		glog.V(4).Infof("Link: new HardLinkId %x for %s", oldEntry.HardLinkId, oldEntryPath)
	}
	oldEntry.HardLinkCounter++
	linkedCounter := oldEntry.HardLinkCounter
	glog.V(4).Infof("Link: %s -> %s/%s HardLinkId %x counter=%d",
		oldEntryPath, newParentPath, name, oldEntry.HardLinkId, oldEntry.HardLinkCounter)
	updateOldEntryRequest := &filer_pb.UpdateEntryRequest{
		Directory:  oldParentPath,
		Entry:      oldEntry,
		Signatures: []int32{wfs.signature},
	}

	// CreateLink 1.2 : update new file to hardlink mode
	// link(2) changes the file's ctime, not its mtime
	linkNow := time.Now()
	oldEntry.Attributes.Ctime = linkNow.Unix()
	oldEntry.Attributes.CtimeNs = int32(linkNow.Nanosecond())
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

	// apply changes to the filer, and also apply to local metaCache
	wfs.mapPbIdFromLocalToFiler(request.Entry)

	var updateResp *filer_pb.UpdateEntryResponse
	var err error
	if len(origHardLinkId) > 0 && sourceCondition == nil {
		updateResp, err = wfs.streamUpdateEntry(context.Background(), updateOldEntryRequest)
	} else {
		// The file's first link, under a link id made up here, or a link of a
		// file stored here. Another client may have linked or changed the file
		// since the entry was read, and the filer refuses the file a second id
		// or a stale entry. The unary RPC carries that refusal in its status;
		// over the stream the code is only recovered from text.
		updateOldEntryRequest.Condition = sourceCondition
		update := func() error {
			var refused error
			err := wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
				var updateErr error
				updateResp, updateErr = client.UpdateEntry(ctx, updateOldEntryRequest)
				switch grpcstatus.Code(updateErr) {
				case codes.FailedPrecondition:
					// the filer's verdict: no other filer's error replaces it
					return errors.Join(filer_pb.ErrPreconditionFailed, updateErr)
				case codes.PermissionDenied:
					// every filer refuses it alike; end the walk on this answer
					refused = updateErr
					return nil
				}
				return updateErr
			})
			if refused != nil {
				return refused
			}
			return err
		}
		// no other client knows a link id made up here
		var minted []byte
		if len(origHardLinkId) == 0 {
			minted = oldEntry.HardLinkId
		}
		err = update()
		for rebuilt := false; errors.Is(err, filer_pb.ErrPreconditionFailed); rebuilt = true {
			// link under the id the file has by now
			stored, storedTsNs, _, getErr := filer_pb.GetEntry(ctx, wfs, oldEntryPath)
			if published != 0 && getErr == nil && stored.GetAttributes().GetInode() != published {
				return fuse.ENOENT
			}
			if getErr != nil || stored == nil || stored.Attributes == nil || (len(stored.HardLinkId) == 0 && published == 0) {
				break
			}
			// a send whose answer was lost stored this update, and its retry was refused over it
			replayed := len(minted) > 0 && bytes.Equal(stored.HardLinkId, minted) ||
				bytes.Equal(stored.HardLinkId, oldEntry.HardLinkId) &&
					stored.Attributes.Ctime == linkNow.Unix() && stored.Attributes.CtimeNs == int32(linkNow.Nanosecond())
			if !replayed {
				if rebuilt {
					break
				}
				if published != 0 {
					updateOldEntryRequest.Condition = ifEntryEqual(stored)
				}
				// a rollback puts back what the file has now
				origHardLinkId, origHardLinkCounter = stored.HardLinkId, stored.HardLinkCounter
				if len(stored.HardLinkId) > 0 {
					glog.V(1).Infof("Link: %s is hard link %x already, not %x", oldEntryPath, stored.HardLinkId, oldEntry.HardLinkId)
				} else {
					// changed since it was read, and still not linked
					stored.HardLinkId, stored.HardLinkCounter = oldEntry.HardLinkId, 1
				}
				stored.HardLinkCounter++
				linkedCounter = stored.HardLinkCounter
				stored.Attributes.Ctime, stored.Attributes.CtimeNs = linkNow.Unix(), int32(linkNow.Nanosecond())
			}
			// both writes carry the file as stored now, not as first read
			oldEntry = stored
			updateOldEntryRequest.Entry = oldEntry
			request.Entry.Attributes, request.Entry.Chunks, request.Entry.Extended = oldEntry.Attributes, oldEntry.GetChunks(), oldEntry.Extended
			request.Entry.Content, request.Entry.RemoteEntry = oldEntry.Content, oldEntry.RemoteEntry
			request.Entry.HardLinkId, request.Entry.HardLinkCounter = oldEntry.HardLinkId, oldEntry.HardLinkCounter
			if replayed {
				updateResp, err = &filer_pb.UpdateEntryResponse{LogTsNs: storedTsNs}, nil
			} else {
				err = update()
			}
		}
	}
	if err == nil {
		wfs.applyLinkSourceUpdate(oldParentPath, updateOldEntryRequest.Entry, updateResp)
	}
	newEntryPath := newParentPath.Child(name)
	var linkVersionTsNs int64
	var linkSignature int32
	var linkedEntry *filer_pb.Entry
	if err == nil {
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
			wfs.rollbackLinkSource(oldParentPath, oldEntryPath, oldEntry.HardLinkId, linkedCounter, origHardLinkId, origHardLinkCounter)
		}
		if err == nil {
			if stored := createEvent.GetEventNotification().GetNewEntry(); stored != nil {
				linkedEntry = proto.Clone(stored).(*filer_pb.Entry)
				linkedEntry.Name = oldEntry.Name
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

	return fuse.OK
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

func ifEntryEqual(entry *filer_pb.Entry) *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
		Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
		ExpectedEntry: proto.Clone(entry).(*filer_pb.Entry),
	}}}
}

// rollbackLinkSource puts the source's link id and count back after the
// create of the new name failed. Only those change, over the entry the filer
// holds now and on condition that it still holds it, so a write that reached
// the file since the source update stays. linkId and linkCounter are what the
// link stored: a link or unlink of the file since then leaves another count,
// and the count stays as it is: too high keeps the data.
func (wfs *WFS) rollbackLinkSource(dir string, path util.FullPath, linkId []byte, linkCounter int32, hardLinkId []byte, counter int32) {
	stored, _, _, err := filer_pb.GetEntry(context.Background(), wfs, path)
	if err != nil || stored == nil || !bytes.Equal(stored.HardLinkId, linkId) || stored.HardLinkCounter != linkCounter {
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
// whether the filer showed what the name holds. A refusal that leaves the
// name as it was needs no read.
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
	if len(hardLinkId) == 0 || (!errors.Is(createErr, filer_pb.ErrEntryAlreadyExists) && !isRetryableFilerError(createErr)) {
		return nil, 0, 0, true
	}
	if errors.Is(createErr, filer_pb.ErrEntryAlreadyExists) && !answerLost {
		return nil, 0, 0, true
	}
	// Not the request's context: an interrupted link still has to learn
	// whether the source's count may go back.
	entry, tsNs, signature, err := filer_pb.GetEntry(context.Background(), wfs, path)
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.V(0).Infof("link %s: read back: %v", path, err)
		return nil, 0, 0, false
	}
	if entry == nil || !bytes.Equal(entry.GetHardLinkId(), hardLinkId) {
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
	fh.adoptLinkChangeLocked(stored, versionTsNs, signature)
}

func (fh *FileHandle) adoptLinkChangeLocked(stored *filer_pb.Entry, versionTsNs int64, signature int32) {
	if stored == nil {
		return
	}
	handleSignature := fh.entryVersionSignature.Load()
	provablyOtherClock := signature != 0 && handleSignature != 0 && signature != handleSignature
	if versionTsNs != 0 && !provablyOtherClock && versionTsNs <= fh.entryVersionTsNs.Load() {
		return
	}
	if base := fh.baseEntry.Load(); base != nil && !fh.wfs.sameApartFromLink(stored, base) {
		return
	}
	linked := proto.Clone(stored).(*filer_pb.Entry)
	filer_pb.AfterEntryDeserialization(linked.Chunks)
	fh.wfs.mapPbIdFromFilerToLocal(linked)
	if fh.dirtyMetadata {
		fh.UpdateEntry(func(entry *filer_pb.Entry) {
			entry.Name = linked.Name
			entry.HardLinkId, entry.HardLinkCounter = linked.HardLinkId, linked.HardLinkCounter
			if a, b := entry.Attributes, linked.Attributes; a != nil && b != nil && (b.Ctime > a.Ctime || b.Ctime == a.Ctime && b.CtimeNs > a.CtimeNs) {
				a.Ctime, a.CtimeNs = b.Ctime, b.CtimeNs
			}
		})
	} else {
		fh.SetEntry(proto.Clone(linked).(*filer_pb.Entry))
	}
	fh.setAuthoritativeBase(linked)
	fh.advanceEntryVersion(versionTsNs, signature)
}

// adoptStoredLink reads the entry stored at path and adopts it as a change of
// hardLinkId. A failed read, or a path already gone or holding another file,
// leaves the id on the handle, so its next flush reads again instead of
// publishing over a base the change made stale. The caller holds the handle's
// lock.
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
	for _, p := range paths {
		if _, skipped := skip[p]; skipped {
			continue
		}
		if sibling, _, err := wfs.metaCache.FindEntry(ctx, p); err != nil || sibling == nil {
			continue
		}
		// Refresh the sibling from the filer rather than stamping the cached
		// copy: the cache may predate an in-flight event of its own, and
		// claiming this mutation's version for that stale content would
		// fence the pending event out at the version gate, leaving old
		// chunks and attributes until a refresh.
		pbEntry, entryTsNs, _, fetchErr := filer_pb.GetEntry(ctx, wfs, p)
		if fetchErr == nil {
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
		// The fetch failed: give the sibling the count alone, so it is not left
		// stale. Its content can have changed since the look above, and it
		// keeps its version — a newer in-flight event still lands and corrects
		// it, while a replayed older delete stays fenced instead of removing a
		// live link. A count not known leaves it to that event.
		if authoritativeEntry.HardLinkCounter < 1 {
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
