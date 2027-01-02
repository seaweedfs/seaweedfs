package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
)

/**
 * Create and open a file
 *
 * If the file does not exist, first create it with the specified
 * mode, and then open it.
 *
 * If this method is not implemented or under Linux kernel
 * versions earlier than 2.6.15, the mknod() and open() methods
 * will be called instead.
 */
func (wfs *WFS) Create(cancel <-chan struct{}, in *fuse.CreateIn, name string, out *fuse.CreateOut) (code fuse.Status) {
	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}
	if wfs.resolvedLostDir(&in.InHeader, name) {
		return fuse.Status(syscall.ESTALE)
	}

	// An exclusive create goes to the filer at open, so a name another mount
	// holds fails here rather than at close. Writeback assumes one writer.
	deferCreate := !wfs.option.SSES3CSIWrite && !wfs.option.EagerFilerCreate && (in.Flags&syscall.O_EXCL == 0 || wfs.option.WritebackCache)

	// An SSE-S3 create holds it through the initial publication or rollback.
	dirFullPath, unlock, code := wfs.lockCreateDir(in.NodeId, name)
	if code != fuse.OK {
		return code
	}
	defer unlock()

	entryFullPath := dirFullPath.Child(name)
	var inode uint64

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	newEntry, _, code := wfs.maybeLoadEntry(ctx, entryFullPath)
	if code == fuse.OK {
		return wfs.openExistingForCreate(ctx, in, entryFullPath, newEntry, out)
	}
	if code != fuse.ENOENT {
		return code
	}

	// Acquire the DLM lock before the filer create: a lock failure after an
	// eager create would return EAGAIN while the file stays persisted.
	var dlmLock *cluster.LiveLock
	if wfs.lockClient != nil {
		owner := fmt.Sprintf("mount-%d", wfs.signature)
		var err error
		dlmLock, err = wfs.lockClient.NewBlockingLongLivedLockContext(ctx,
			string(entryFullPath), owner, lock_manager.LiveLockTTL, 0,
		)
		if err != nil {
			if ctx.Err() != nil {
				return fuse.EINTR
			}
			glog.Warningf("create lock %s: %v", entryFullPath, err)
			return fuse.Status(syscall.EAGAIN)
		}
		// A deferred create does not ask the filer, so find a file the
		// previous lock holder created while this create waited.
		if deferCreate {
			if peerEntry, _, err := wfs.lookupFilerEntry(ctx, entryFullPath); err == nil {
				dlmLock.Stop()
				return wfs.openExistingForCreate(ctx, in, entryFullPath, peerEntry, out)
			}
		}
	}

	inode, newEntry, code = wfs.createRegularFile(ctx, dirFullPath, name, in.Mode, in.Uid, in.Gid, 0, deferCreate, true)
	if code == fuse.Status(syscall.EEXIST) && in.Flags&syscall.O_EXCL == 0 {
		// Race: another process created the file between our check and create.
		// Reopen the winner's entry; AcquireHandle takes its own lock.
		if dlmLock != nil {
			dlmLock.Stop()
		}
		newEntry, _, code = wfs.maybeLoadEntry(ctx, entryFullPath)
		if code != fuse.OK {
			return code
		}
		return wfs.openExistingForCreate(ctx, in, entryFullPath, newEntry, out)
	} else if code != fuse.OK {
		if dlmLock != nil {
			dlmLock.Stop()
		}
		return code
	}

	if !deferCreate && wfs.option.WritebackCache {
		opened := make(chan struct{})
		defer close(opened)
		wfs.asyncCreateEntry(dirFullPath, newEntry, opened)
	}

	var placeholder *filer_pb.Entry
	if wfs.option.SSES3CSIWrite {
		placeholder = proto.Clone(newEntry).(*filer_pb.Entry)
		wfs.mapPbIdFromLocalToFiler(placeholder)
	}

	created := entryFullPath
	fileHandle, openFh, existed, entryFullPath, code := wfs.openCreated(ctx, entryFullPath, inode, newEntry, deferCreate, in, &out.EntryOut)
	if code != fuse.OK {
		if placeholder != nil {
			wfs.deleteSSEPlaceholder(created, inode, placeholder)
		}
		if dlmLock != nil {
			dlmLock.Stop()
		}
		return code
	}
	inode = fileHandle.inode
	fileHandle.RememberPath(entryFullPath)
	if !existed {
		wfs.exportedHandles.AcquireHandle(inode, entryFullPath)
	}
	if deferCreate {
		// The event of the directory's rename can have been here before the handle.
		wfs.followDirectoryOf(fileHandle)
		if dir, code := wfs.inodeToPath.GetPath(in.NodeId); code == fuse.OK {
			dirFullPath = dir
		}
		wfs.touchDirFor(dirFullPath, fileHandle)
	}

	// Create bypasses AcquireHandle, so attach the lock acquired above.
	// A surviving handle may already hold one; ours is redundant then.
	if dlmLock != nil {
		if fileHandle.dlmLock == nil {
			fileHandle.dlmLock = dlmLock
			glog.V(1).Infof("DLM lock acquired for new file %s", entryFullPath)
		} else {
			dlmLock.Stop()
		}
	}

	if wfs.option.SSES3CSIWrite {
		if code := wfs.resizeCSIAtRevision(ctx, fileHandle, 0, placeholder, ""); code != fuse.OK {
			wfs.deleteSSEPlaceholder(entryFullPath, inode, placeholder)
			wfs.ReleaseHandle(openFh)
			wfs.Forget(inode, 1)
			return code
		}
		wfs.outputHandleEntry(&out.EntryOut, inode, fileHandle)
	}
	out.Fh = uint64(openFh)
	out.OpenFlags = wfs.appendDirectIOFlag(in.Flags)
	if wfs.option.SSES3CSIWrite {
		out.OpenFlags = fuse.FOPEN_DIRECT_IO
	}

	return fuse.OK
}

// openCreated gives the file Create just made at path an inode, under the
// number it is stored with if that is free here, and a handle, opened as
// openFh, at the name the file has by then. It returns none, with EINTR, when
// ctx ends first, and with EIO when it cannot tell where the file is any more.
//
// The inode has the name before it has the handle. In between, the late event
// of another mount's rename, about the file that had the name before, finds
// nothing open and takes the inode along to that file's new name, where this
// file would be published over it. Such an inode is given back for another one.
// If the rename was of this very file, it is opened at its new name.
func (wfs *WFS) openCreated(ctx context.Context, path util.FullPath, stored uint64, entry *filer_pb.Entry, deferred bool, in *fuse.CreateIn, out *fuse.EntryOut) (fh *FileHandle, openFh FileHandleId, existed bool, at util.FullPath, code fuse.Status) {
	created := path
	var followed uint64
	for {
		if path == created {
			wfs.releaseDeletedName(path)
		}
		inode := wfs.inodeToPath.Lookup(path, entry.Attributes.Crtime, false, false, stored, true)
		if followed != 0 {
			// The file's inode, held so far, has the new name still unless the
			// file moved on and another one took it.
			wfs.Forget(followed, 1)
			if inode != followed {
				wfs.Forget(inode, 1)
				return nil, 0, false, path, fuse.EIO
			}
		}
		createNamed(inode)
		wfs.outputPbEntry(out, inode, entry)

		// For deferred creates, bypass AcquireHandle (which calls maybeReadEntry
		// and would fail since the entry is not yet on the filer or in the meta cache).
		// We already have the entry from createRegularFile, so create the handle directly.
		// A deferred create is dirty, so its filer create happens on Flush even if
		// the file is closed without any writes; an eager create has already
		// persisted the entry, so its handle starts clean. A new handle is in that
		// state before anything can find it.
		var again bool
		fh, openFh, existed, again = wfs.fhMap.AcquireCreatedFileHandle(wfs, path, inode, entry, deferred, in)
		found := true
		if !again {
			createHandleVisible(fh)
			if !existed || wfs.installOverHandle(fh, path, path != created, entry, deferred, in) {
				return fh, openFh, existed, path, fuse.OK
			}
			wfs.ReleaseHandle(openFh)
			// The file has moved on from its new name, and another has it.
			found = path == created
		}
		// A prior incarnation's deferred flush can still be draining on this
		// inode; wait for it to release the handle before attaching ours.
		interrupted := ctx.Err() != nil || again && existed && !wfs.waitForPendingAsyncFlush(ctx, inode)
		followed = 0
		if found && !deferred && !interrupted {
			left := path
			path, found = wfs.createdFileNow(ctx, path, inode, entry)
			interrupted = ctx.Err() != nil
			if path != left && !interrupted {
				followed = inode
				continue
			}
		}
		wfs.Forget(inode, 1)
		if interrupted {
			return nil, 0, false, path, fuse.EINTR
		}
		if !found {
			return nil, 0, false, path, fuse.EIO
		}
	}
}

// createdFileNow returns where the file is that the filer has stored at path for
// Create, by now: another mount can rename it before Create has opened it, and
// the event of that takes the inode along. found is false when the filer has it
// at neither name: it was renamed again, or removed. An event that took the
// name off the inode leaves path alone to ask about. With writeback the filer
// may not have it yet, and no other mount can have renamed it then.
func (wfs *WFS) createdFileNow(ctx context.Context, path util.FullPath, inode uint64, created *filer_pb.Entry) (at util.FullPath, found bool) {
	now, status := wfs.inodeToPath.GetPath(inode)
	number := created.Attributes.Inode
	if now == path || number == 0 {
		return path, true
	}
	names := []util.FullPath{path}
	if status == fuse.OK {
		names = []util.FullPath{now, path}
	}
	for pending := wfs.sendingCreate(number); ; {
		for _, at := range names {
			if entry, _, err := wfs.lookupEntryOnFiler(ctx, at); err == nil && entry.GetAttributes().GetInode() == number {
				return at, true
			}
		}
		if !pending {
			return path, false
		}
		// Sent while it was looked for: look again.
		if pending = wfs.sendingCreate(number); pending {
			return path, true
		}
	}
}

// installOverHandle has the file created at path take over fh, the handle its
// inode had already. A create is authoritative for the entry it just made, so
// it takes effect even on a handle that outlived a previous incarnation, but
// not on one an event took to another name since. At a name the file was
// renamed to, fh is another open's, and is kept as it is if it holds the file.
// Installed under the handle's lock, as events install theirs.
func (wfs *WFS) installOverHandle(fh *FileHandle, path util.FullPath, renamed bool, entry *filer_pb.Entry, deferred bool, in *fuse.CreateIn) bool {
	fhActiveLock := wfs.fhLockTable.AcquireLock("Create", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if inode, found := wfs.inodeToPath.GetInode(path); !found || inode != fh.inode {
		return false
	}
	if renamed {
		held, _, _ := fh.fileIdentity()
		return held != 0 && held == entry.Attributes.Inode
	}
	fh.changedHere()
	fh.SetEntry(entry)
	fh.installCreated(entry, deferred, in)
	return true
}

// createTruncatedBy returns who opened a file by in to have it empty, whether
// it was there or not, and nil for an open that asked for something else.
func createTruncatedBy(in *fuse.CreateIn) *fuse.Owner {
	if in.Flags&(syscall.O_TRUNC|syscall.O_EXCL) != syscall.O_TRUNC {
		return nil
	}
	opener := in.Caller.Owner
	return &opener
}

// Delete only the acknowledged placeholder. The filer compares and deletes it
// under the same object lock as the gateway's conditional publication.
func (wfs *WFS) deleteSSEPlaceholder(entryFullPath util.FullPath, inode uint64, placeholder *filer_pb.Entry) bool {
	wfs.pendingAsyncFlushMu.Lock()
	if wfs.sseRollbackClosed {
		wfs.pendingAsyncFlushMu.Unlock()
		return false
	}
	wfs.asyncFlushWg.Add(1)
	wfs.pendingAsyncFlushMu.Unlock()
	defer wfs.asyncFlushWg.Done()

	dir, name := entryFullPath.DirAndName()
	dirFullPath := util.FullPath(dir)
	// This comparison is protected by the write owner's local path lock.
	// Prefer leaving an empty file to deleting a replacement if the mount
	// sees multiple Filers, an unknown owner or a recent change of owner.
	routeKey := s3_constants.ObjectWriteRouteKeyPrefix + string(entryFullPath)
	if placeholder.GetCommitTsNs() == 0 || filer.FileSize(placeholder) != 0 ||
		len(wfs.option.FilerAddresses) != 1 || wfs.lockClient != nil &&
		(wfs.lockClient.PrimaryForKey(routeKey) != wfs.option.FilerAddresses[0] || wfs.lockClient.PriorOwnerForKey(routeKey) != "") {
		wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req := &filer_pb.ObjectTransactionRequest{
		LockKey: string(entryFullPath), RouteKey: routeKey,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: placeholder,
		}}},
		Mutations:  []*filer_pb.ObjectMutation{{Type: filer_pb.ObjectMutation_DELETE, Directory: dirFullPath.Sanitized(), Name: name}},
		Signatures: []int32{wfs.signature},
	}
	var resp *filer_pb.ObjectTransactionResponse
	err := wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		var err error
		resp, err = client.ObjectTransaction(ctx, req)
		return err
	})
	if err != nil || resp == nil || resp.GetErrorCode() != filer_pb.FilerError_OK || resp.GetError() != "" {
		wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		return false
	}
	if wfs.metaCache != nil {
		event := metadataDeleteEvent(dir, name, false)
		event.TsNs = resp.GetLogTsNs()
		if err := wfs.applyLocalMetadataEvent(ctx, event); err != nil {
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		}
	}
	wfs.inodeToPath.RemovePathOf(inode, entryFullPath)
	return true
}

// createNamed runs when the name leads to the inode Create opens the file by,
// before there is a handle. A hook for tests.
var createNamed = func(inode uint64) {}

// createHandleVisible runs as soon as Create's handle can be found by other
// threads. A hook for tests.
var createHandleVisible = func(fh *FileHandle) {}

// openExistingForCreate answers a create whose name already exists: an
// exclusive create fails, any other opens the entry, truncating it if asked.
func (wfs *WFS) openExistingForCreate(ctx context.Context, in *fuse.CreateIn, entryFullPath util.FullPath, entry *filer_pb.Entry, out *fuse.CreateOut) (code fuse.Status) {
	if entry == nil || entry.Attributes == nil {
		return fuse.EIO
	}
	if in.Flags&syscall.O_EXCL != 0 {
		glog.V(0).Infof("Create O_EXCL %s: already exists (uid=%d gid=%d mode=%o)",
			entryFullPath, entry.Attributes.Uid, entry.Attributes.Gid, entry.Attributes.FileMode)
		return fuse.Status(syscall.EEXIST)
	}

	var inode uint64
	defer func() {
		// The kernel gets no entry with an error, so it never forgets this lookup.
		if code != fuse.OK {
			wfs.Forget(inode, 1)
		}
	}()
	wfs.releaseReplacedName(ctx, entryFullPath, entry)
	ctx = withFound(ctx)
	var fileHandle *FileHandle
	var openFh FileHandleId
	for {
		inode = wfs.inodeToPath.Lookup(entryFullPath, entry.Attributes.Crtime, false, len(entry.HardLinkId) > 0, wfs.hardLinkInode(entry.Attributes.Inode, entry.HardLinkId), true)
		createNamed(inode)
		var status fuse.Status
		if fileHandle, openFh, status = wfs.AcquireHandle(ctx, inode, in.Flags, in.Uid, in.Gid); status != fuse.OK {
			return status
		}
		if named, found := wfs.inodeToPath.GetInode(entryFullPath); found && named == inode {
			break
		}
		if number, _, _ := fileHandle.fileIdentity(); number != 0 && number == entry.Attributes.Inode {
			// The file itself has just been renamed, and is open at its new name.
			if now, status := wfs.inodeToPath.GetPath(inode); status == fuse.OK {
				entryFullPath = now
			}
			break
		}
		// The inode went with the file that had the name before: see openCreated.
		wfs.ReleaseHandle(openFh)
		wfs.Forget(inode, 1)
	}
	if in.Flags&syscall.O_TRUNC != 0 && in.Flags&fuse.O_ANYWRITE != 0 {
		opened := time.Now().UnixNano()
		openedBefore := fileHandle.openedToWrite.Swap(opened)
		var code fuse.Status
		if wfs.option.SSES3CSIWrite {
			code = wfs.resizeCSIEncryptedFile(ctx, fileHandle, 0)
		} else {
			code = wfs.truncateEntry(ctx, entryFullPath, entry, fileHandle)
		}
		if code != fuse.OK {
			fileHandle.openedToWrite.CompareAndSwap(opened, openedBefore) // not opened after all
			wfs.ReleaseHandle(openFh)
			if code == fuse.ENOENT || code == fuse.Status(syscall.ESTALE) {
				// Another client has taken the file from the name. The kernel looks
				// the name up again, on the filer now, and opens what is there or
				// creates the file.
				wfs.inodeToPath.NoteChanged(entryFullPath)
				code = wfs.pathlessInodeStatus(inode, code)
			}
			return code
		}
		wfs.outputHandleEntry(&out.EntryOut, inode, fileHandle)
		entry = fileHandle.GetEntry().GetEntry()
	} else {
		if in.Flags&fuse.O_ANYWRITE != 0 && wfs.noteOpenToWrite(ctx, fileHandle, entryFullPath) {
			// The event is not waited for: the kernel has the directory locked.
			wfs.ReleaseHandle(openFh)
			return wfs.pathlessInodeStatus(inode, fuse.ENOENT)
		}
		wfs.outputPbEntry(&out.EntryOut, inode, entry)
	}
	openFlags, sseStatus := wfs.encryptedOpenFlags(fileHandle, in.Flags)
	if sseStatus != fuse.OK {
		wfs.ReleaseHandle(openFh)
		return sseStatus
	}
	out.Fh = uint64(openFh)
	out.OpenFlags = openFlags | wfs.appendDirectIOFlag(in.Flags)
	wfs.reportOpenPath(in.Flags, entryFullPath, entry)
	return fuse.OK
}

/** Create a file node
 *
 * This is called for creation of all non-directory, non-symlink
 * nodes.  If the filesystem defines a create() method, then for
 * regular files that will be called instead.
 */
func (wfs *WFS) Mknod(cancel <-chan struct{}, in *fuse.MknodIn, name string, out *fuse.EntryOut) (code fuse.Status) {
	if wfs.option.SSES3CSIWrite {
		return fuse.ENOTSUP
	}

	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}

	dirFullPath, unlock, code := wfs.lockCreateDir(in.NodeId, name)
	if code != fuse.OK {
		return code
	}
	defer unlock()

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	inode, newEntry, code := wfs.createRegularFile(ctx, dirFullPath, name, in.Mode, in.Uid, in.Gid, in.Rdev, false, false)
	if code != fuse.OK {
		return code
	}

	// this is to increase nlookup counter
	entryFullPath := dirFullPath.Child(name)
	wfs.releaseDeletedName(entryFullPath)
	inode = wfs.inodeToPath.Lookup(entryFullPath, newEntry.Attributes.Crtime, false, false, inode, true)
	if wfs.option.WritebackCache {
		// not before the name has the inode, which a refused create takes away
		wfs.asyncCreateEntry(dirFullPath, newEntry, nil)
	}

	wfs.outputPbEntry(out, inode, newEntry)

	return fuse.OK

}

/** Remove a file */
func (wfs *WFS) Unlink(cancel <-chan struct{}, header *fuse.InHeader, name string) (code fuse.Status) {

	if !utf8.ValidString(name) {
		return fuse.ENOENT
	}

	dirFullPath, unlock, code := wfs.lockCreateDir(header.NodeId, name)
	if code != fuse.OK {
		if code == fuse.ENOENT {
			return fuse.OK
		}
		return code
	}
	defer unlock()
	entryFullPath := dirFullPath.Child(name)

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	entry, _, code := wfs.maybeLoadEntry(ctx, entryFullPath)
	if code != fuse.OK {
		if code == fuse.ENOENT {
			return fuse.OK
		}
		return code
	}

	if wormEnforced, _ := wfs.wormEnforcedForEntry(entryFullPath, entry); wormEnforced {
		return fuse.EPERM
	}

	// For hard-linked files, serialize all concurrent mutations on the
	// same HardLinkId so the filer-side blob decrement and the mount-side
	// sibling cache sync are observed atomically by other unlinkers.
	// Without this, two concurrent unlinks on different links of the same
	// file both read the same pre-decrement counter and both stamp their
	// siblings to counter-1, leaving the cache one higher than the blob.
	// Re-load the entry under the lock so we see any sibling update a
	// prior holder just applied.
	if entry != nil && len(entry.HardLinkId) > 0 {
		hlKey := string(entry.HardLinkId)
		lock := wfs.hardLinkLockTable.AcquireLock("unlink", hlKey, util.ExclusiveLock)
		defer wfs.hardLinkLockTable.ReleaseLock(hlKey, lock)
		// If another thread unlinked the entry while we waited for the
		// lock, the file is already gone — return OK like the initial
		// maybeLoadEntry path above. Do not fall back to the stale
		// pre-lock snapshot: proceeding with its HardLinkCounter would
		// reintroduce the stale-base update the lock is meant to prevent.
		fresh, _, freshCode := wfs.maybeLoadEntry(ctx, entryFullPath)
		if freshCode == fuse.ENOENT {
			return fuse.OK
		}
		if freshCode != fuse.OK {
			return freshCode
		}
		entry = fresh
	}

	// POSIX: enforce sticky bit on the parent directory.
	if dirEntry, _, dirCode := wfs.maybeLoadEntry(ctx, dirFullPath); dirCode != fuse.OK {
		return dirCode
	} else if dirEntry != nil && dirEntry.Attributes != nil {
		targetUid := uint32(0)
		if entry != nil && entry.Attributes != nil {
			targetUid = entry.Attributes.Uid
		}
		if code := checkStickyBit(dirEntry.Attributes.FileMode, dirEntry.Attributes.Uid, targetUid, header.Uid); code != fuse.OK {
			return code
		}
	}

	isHardLink := entry != nil && entry.Attributes != nil && len(entry.HardLinkId) > 0 && entry.HardLinkCounter > 1
	var markedInode, deleteEpoch uint64
	if inode, found := wfs.inodeToPath.GetInode(entryFullPath); found {
		markedInode = inode
	} else if entry != nil && entry.Attributes != nil && entry.Attributes.Inode != 0 {
		markedInode = entry.Attributes.Inode
	}
	if markedInode != 0 {
		if isHardLink {
			// Another link keeps the content, so a queued close publishes it.
			wfs.waitForPendingAsyncFlush(context.Background(), markedInode)
		}
	}

	// first, ensure the filer store can correctly delete
	glog.V(3).Infof("remove file: %v", entryFullPath)
	// Always let the filer decide whether to delete chunks based on its authoritative data.
	// The filer has the correct hard link count and will only delete chunks when appropriate.
	deleteReq := &filer_pb.DeleteEntryRequest{
		// See weedfs_dir_mkrm.go Mkdir for why Directory is sanitized.
		Directory:    dirFullPath.Sanitized(),
		Name:         name,
		IsDeleteData: true,
		Signatures:   []int32{wfs.signature},
	}
	// The handle's flushes wait for the filer's answer under its flush lock
	// and are marked only once the entry is gone: a flush skipped as unlinked
	// before a delete the filer then refused loses its writes, and a close
	// takes the handle with it.
	markDeleted, unlockHandle, openHandle := wfs.lockHandleForDelete(markedInode)
	if wfs.option.SSES3Incremental {
		if err := openHandle.materializeBeforeDelete(ctx); err != nil {
			unlockHandle()
			return csiEncryptedWriteError(err)
		}
	}
	var answerLost atomic.Bool
	resp, replaced, err := wfs.streamDeleteEntry(context.Background(), deleteReq, entry, &answerLost)
	if err != nil {
		unlockHandle()
		glog.V(0).Infof("remove %s: %v", entryFullPath, err)
		if strings.Contains(err.Error(), constants.ErrMsgOperationNotPermitted) {
			return fuse.EPERM // it became write-once on another mount
		}
		return fuse.EIO
	}
	wfs.noteAnswer(resp)
	if !isHardLink || !wfs.keepOtherName(openHandle, entryFullPath, entry.HardLinkId) {
		// By the filer's count, not the cached one: a peer may have linked the
		// file since.
		old := resp.GetMetadataEvent().GetEventNotification().GetOldEntry()
		link := openHandle.hardLinkIdIn(old)
		last := bytes.Equal(old.GetHardLinkId(), link) && old.GetHardLinkCounter() <= 1
		if len(link) == 0 && wfs.removedAnother(openHandle, resp, answerLost.Load()) {
			wfs.noteTakenName(openHandle, entryFullPath)
		} else if last || !wfs.leaveLastName(openHandle, link) {
			deleteEpoch = markDeleted()
		}
	}
	unlockHandle()
	// A queued close that was waiting for the answer sees the mark; let it
	// finish before the name is given up.
	wfs.waitForPendingAsyncFlush(context.Background(), markedInode)

	var event *filer_pb.SubscribeMetadataResponse
	if resp != nil && resp.MetadataEvent != nil {
		event = resp.MetadataEvent
	} else {
		event = metadataDeleteEvent(string(dirFullPath), name, false)
	}
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("unlink %s: best-effort metadata apply failed: %v", entryFullPath, applyErr)
		replaced = true
	}
	if replaced {
		// The filer has something else at the name than the cache.
		wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
	}
	wfs.inodeToPath.TouchDirectory(dirFullPath)
	wfs.touchDirMtimeCtimeBest(dirFullPath)

	wfs.inodeToPath.RemovePath(entryFullPath, nil)

	if isHardLink && markedInode != 0 {
		// Another client can have put another file at the name: its count says
		// nothing about this one.
		old := event.GetEventNotification().GetOldEntry()
		last := old.GetHardLinkCounter() == 1 && bytes.Equal(old.GetHardLinkId(), entry.HardLinkId)
		if _, status := wfs.inodeToPath.GetPath(markedInode); status != fuse.OK && !last {
			wfs.findOtherName(ctx, markedInode)
		}
		wfs.refreshOtherNames(ctx, markedInode, entry, event.GetTsNs(), entryFullPath, last)
		// A name looked up meanwhile keeps the handle publishing as well.
		if _, status := wfs.inodeToPath.GetPath(markedInode); status == fuse.OK {
			wfs.clearHandleDeleted(markedInode, deleteEpoch)
		}
	}

	return fuse.OK

}

func (wfs *WFS) createRegularFile(ctx context.Context, dirFullPath util.FullPath, name string, mode uint32, uid, gid, rdev uint32, deferFilerCreate bool, skipExistenceCheck bool) (inode uint64, newEntry *filer_pb.Entry, code fuse.Status) {
	if wfs.IsOverQuotaWithUncommitted() {
		return 0, nil, fuse.Status(syscall.ENOSPC)
	}

	// Load the parent directory to validate it exists (the create RPC sets
	// SkipCheckParentDirectory, so this is the only parent check). With
	// default_permissions the kernel already verified write+search on it before
	// Create/Mknod, so skip only the mode-bit check and its group lookup.
	parentEntry, _, parentStatus := wfs.maybeLoadEntry(ctx, dirFullPath)
	if parentStatus != fuse.OK {
		return 0, nil, parentStatus
	}
	if parentEntry == nil || parentEntry.Attributes == nil {
		return 0, nil, fuse.EIO
	}
	if !parentEntry.IsDirectory {
		return 0, nil, fuse.ENOENT // the directory is gone, and a file has its name
	}
	if !wfs.option.DefaultPermissions {
		if !hasAccess(uid, gid, parentEntry.Attributes.Uid, parentEntry.Attributes.Gid, parentEntry.Attributes.FileMode, fuse.W_OK|fuse.X_OK) {
			return 0, nil, fuse.Status(syscall.EACCES)
		}
	}

	entryFullPath := dirFullPath.Child(name)
	if !skipExistenceCheck {
		if _, _, status := wfs.maybeLoadEntry(ctx, entryFullPath); status == fuse.OK {
			return 0, nil, fuse.Status(syscall.EEXIST)
		} else if status != fuse.ENOENT {
			return 0, nil, status
		}
	}
	fileMode := toOsFileMode(mode)
	createTime := time.Now()
	now, nowNs := createTime.Unix(), createStampNs(createTime)
	inode = wfs.inodeToPath.AllocateInode()

	newEntry = &filer_pb.Entry{
		Name:        name,
		IsDirectory: false,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now,
			MtimeNs:  nowNs,
			Crtime:   now,
			Ctime:    now,
			CtimeNs:  nowNs,
			FileMode: uint32(fileMode),
			Uid:      uid,
			Gid:      gid,
			TtlSec:   wfs.option.TtlSec,
			Rdev:     rdev,
			Inode:    inode,
		},
	}

	inheritGroup(parentEntry, newEntry)
	wfs.markIndexed(newEntry.Attributes)

	if deferFilerCreate || wfs.option.WritebackCache {
		// Insert a local placeholder into the metadata cache so that
		// maybeLoadEntry() can find the file immediately (e.g., duplicate-
		// create checks, stat, readdir).
		// We use InsertEntry directly instead of applyLocalMetadataEvent to avoid
		// triggering directory hot-threshold eviction that would wipe the entry.
		cachedEntry := proto.Clone(newEntry).(*filer_pb.Entry)
		wfs.mapPbIdFromLocalToFiler(cachedEntry)
		if insertErr := wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry(string(dirFullPath), cachedEntry), 0); insertErr != nil {
			glog.Warningf("createFile %s: insert local entry: %v", entryFullPath, insertErr)
		}
		wfs.inodeToPath.TouchDirectory(dirFullPath)

		if deferFilerCreate {
			// Fully deferred: the caller (Create) will build a file handle
			// directly from newEntry, and set the directory's times with it.
			// The actual filer entry is created by flushMetadataToFiler on
			// close.
			glog.V(3).Infof("createFile %s: deferred to flush", entryFullPath)
		} else {
			wfs.touchDirMtimeCtimeBest(dirFullPath)
			// Async create: Mknod with writeback caching. The node is
			// visible locally; the caller fires the filer RPC in the
			// background (asyncCreateEntry).
			glog.V(3).Infof("createFile %s: async create", entryFullPath)
		}
		return inode, newEntry, fuse.OK
	}

	wfs.mapPbIdFromLocalToFiler(newEntry)
	defer wfs.mapPbIdFromFilerToLocal(newEntry)

	request := &filer_pb.CreateEntryRequest{
		Directory:                string(dirFullPath),
		Entry:                    newEntry,
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
		// Without OExcl the filer stores a duplicate as an update of the
		// existing file, so a name another mount holds would be replaced.
		OExcl: true,
	}

	glog.V(1).Infof("createFile: %s", entryFullPath)
	var answerLost atomic.Bool
	resp, err := wfs.streamCreateEntry(context.Background(), request, &answerLost)
	wfs.noteAnswer(resp)
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) && answerLost.Load() {
		if stored, tsNs := wfs.ownExclusiveCreate(dirFullPath, newEntry); stored != nil {
			glog.V(0).Infof("createFile %s: %v, but the file is this create's own: its answer was lost", entryFullPath, err)
			resp, err = &filer_pb.CreateEntryResponse{MetadataEvent: ownCreateEvent(dirFullPath, stored, tsNs)}, nil
		}
	}
	if err != nil {
		glog.V(0).Infof("createFile %s: %v", entryFullPath, err)
	} else {
		event := resp.GetMetadataEvent()
		if event == nil {
			event = metadataCreateEvent(string(dirFullPath), newEntry)
		}
		if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
			glog.Warningf("createFile %s: best-effort metadata apply failed: %v", entryFullPath, applyErr)
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		}
		wfs.inodeToPath.TouchDirectory(dirFullPath)
		wfs.touchDirMtimeCtimeBest(dirFullPath)
	}

	glog.V(3).Infof("createFile %s: %v", entryFullPath, err)

	if err != nil {
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			// See Mkdir: the next lookup must fetch the winner's entry.
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
			return 0, nil, fuse.Status(syscall.EEXIST)
		}
		return 0, nil, grpcErrorToFuseStatus(err)
	}

	return inode, wfs.ackedBase(resp, newEntry), fuse.OK
}

// createStampNs is the nanoseconds of a create's time, never 0, which the
// create stamps on its entry's modification and change times. Another create
// of the same path in the same second gets the same creation time, and from an
// earlier mount the same inode (AllocateInode), but its own nanoseconds, so a
// create whose answer was lost can tell its own entry from that one
// (ownExclusiveCreate). A clock that does not resolve nanoseconds leaves two
// such creates apart only by as much as it resolves.
func createStampNs(t time.Time) int32 {
	if ns := int32(t.Nanosecond()); ns != 0 {
		return ns
	}
	return 1
}

// ownExclusiveCreate reads the name sent, in filer ids, created in dir after
// the exclusive create of it was refused as a name that exists, and returns
// the entry there, in filer ids, with its log position, when it is the one
// that create stored: the create's answer was lost, and its retry was
// refused over its own entry. The entry is the create's own when it is still
// what the create sent (storedBySend), down to the nanoseconds the create
// stamped; an entry without the stamp could be another create's of the same
// second. The read takes the cached channel: the refusal it follows came over
// one that works. A read that does not finish within one filer call keeps the
// refusal.
func (wfs *WFS) ownExclusiveCreate(dir util.FullPath, sent *filer_pb.Entry) (stored *filer_pb.Entry, tsNs int64) {
	if sent.GetAttributes().GetInode() == 0 || sent.GetAttributes().GetMtimeNs() == 0 {
		return nil, 0
	}
	entry, tsNs, _ := wfs.lookupRefusedEntry(context.Background(), string(dir), sent.GetName())
	if !storedBySend(entry, sent, sent) {
		return nil, 0
	}
	return entry, tsNs
}

// ownCreateEvent is the event of the create that stored entry in dir, at the
// log position the entry was read at.
func ownCreateEvent(dir util.FullPath, entry *filer_pb.Entry, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	event := metadataCreateEvent(string(dir), entry)
	event.TsNs = tsNs
	return event
}

// markHandleDeleted flags the inode's open handle so its flushes stop writing
// the entry back, and reports which mark this was. Taken and released under
// the handle's flush lock: a flush already holding it finishes before the
// caller's delete runs, and any later flush sees the flag; setting the flag
// bare raced the flush's own check and resurrected the entry right after the
// delete.
func (wfs *WFS) markHandleDeleted(inode uint64) uint64 {
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return 0
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("markHandleDeleted", fh.fh, util.ExclusiveLock)
	fh.isDeleted = true
	fh.deleteEpoch++
	epoch := fh.deleteEpoch
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	return epoch
}

// The caller holds the handle lock. An open descriptor must retain its
// clean bytes after an unlink or a rename that replaces its name.
func (fh *FileHandle) materializeBeforeDelete(ctx context.Context) error {
	if fh == nil {
		return nil
	}
	stage := fh.sseStage
	load := func() error {
		fh.entryLock.Lock()
		defer fh.entryLock.Unlock()
		return stage.materialize(ctx)
	}
	if err := load(); !sseRevisionGone(err) {
		return err
	}
	// A peer replacement has already made the original bytes unavailable.
	// Our own delayed commit, however, still contains every clean range.
	if stage.uploadID == "" && len(stage.priorIDs) == 0 {
		return nil
	}
	ack, _, err := fh.wfs.lookupFilerEntry(ctx, fh.FullPath())
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	if !fh.wfs.rebaseOnPriorCSIPublication(fh, stage, ack) {
		if stage.uploadID == "" || ack.GetAttributes().GetInode() != stage.baseInode ||
			string(ack.Extended[s3_constants.MountSSES3UploadKey]) != stage.uploadID {
			return nil
		}
		if !hasCSIUploadDigest(ack) || stage.resize != nil || filer.FileSize(ack) != stage.publicationSize() {
			return filer_pb.ErrPreconditionFailed
		}
		fh.entryLock.Lock()
		stage.partial.etag, stage.partial.remoteSize = sseObjectETag(ack), int64(filer.FileSize(ack))
		fh.entryLock.Unlock()
	}
	return load()
}

// keepOtherName moves an open handle off path, a name of its file that an
// unlink or a rename here has just removed, to another one this mount knows: a
// hard-linked file lives on there. Marked deleted even for a moment, a close
// would drop its writes. The next flush reads the entry stored at the other
// name first. It reports whether there is one. The caller holds the handle's
// lock.
func (wfs *WFS) keepOtherName(fh *FileHandle, path util.FullPath, hardLinkId []byte) bool {
	if fh == nil || fh.isDeleted {
		return false
	}
	if !wfs.followSurvivingLink(fh, fh.inode, path) {
		// The rename has taken path off the inode already.
		survivor, status := wfs.inodeToPath.GetPath(fh.inode)
		if status != fuse.OK || survivor == path {
			return false
		}
		fh.RememberPath(survivor)
		wfs.readAuth.TrackHandle(survivor, fh)
	}
	fh.linkRefresh = hardLinkId
	return true
}

// leaveLastName is for an open file that lost the last name this mount knows of
// it. A file with hard links may live on under a name this mount does not know,
// and a handle marked deleted acknowledges writes it never stores. So the handle
// is not marked: its next flush asks the filer, or publishes if another name has
// been found by then. It reports false for a file without hard links, which is
// gone. The caller holds the handle's lock.
func (wfs *WFS) leaveLastName(fh *FileHandle, hardLinkId []byte) bool {
	if len(hardLinkId) == 0 {
		return false
	}
	fh.linkRefresh = hardLinkId
	fh.RememberPath(fh.linkedAt)
	wfs.readAuth.TrackHandle(fh.linkedAt, fh)
	if base := fh.baseEntry.Load(); base != nil && len(base.HardLinkId) == 0 {
		// A peer has just made the file's first link. The event that names the
		// file finds the handle by the link id of its base (FindHardLink).
		linked := proto.Clone(base).(*filer_pb.Entry)
		linked.HardLinkId = hardLinkId
		fh.adoptPeerBase(linked)
	}
	wfs.dropNameLease(fh)
	return true
}

// lastLinkGone returns nil if the filer holds no name of the hard-linked file
// any more. It keeps the content under the link id until the last one is gone.
// A mount with -filer.tokenFile may not read that: the file may live on then.
func (wfs *WFS) lastLinkGone(ctx context.Context, hardLinkId []byte) error {
	return wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.KvGet(ctx, &filer_pb.KvGetRequest{Key: hardLinkId})
		if grpcstatus.Code(err) == codes.PermissionDenied {
			return fmt.Errorf("the file may live on under a hard link name not known here: %v: %w", err, filer_pb.ErrPreconditionFailed)
		}
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return errors.New(resp.Error)
		}
		if len(resp.Value) > 0 {
			return fmt.Errorf("the file lives on under a hard link name not known here: %w", filer_pb.ErrPreconditionFailed)
		}
		return nil
	})
}

// refreshOtherNames brings what this mount holds of a hard-linked file to the
// link count and ctime the filer left when an unlink or a rename here removed
// path: the cached entries of its other names, which carry the count from
// before, and an open handle. An lstat of another name then shows the new count
// (pjdfstest link/00.t). removed is the entry path had, and last says that it
// was the file's last name by the filer's count.
func (wfs *WFS) refreshOtherNames(ctx context.Context, inode uint64, removed *filer_pb.Entry, tsNs int64, path util.FullPath, last bool) {
	decremented := proto.Clone(removed).(*filer_pb.Entry)
	decremented.HardLinkCounter = removed.HardLinkCounter - 1
	now := time.Now()
	decremented.Attributes.Ctime = now.Unix()
	decremented.Attributes.CtimeNs = int32(now.Nanosecond())
	wfs.syncHardLinkSiblings(ctx, inode, decremented, tsNs, path)

	fh, open := wfs.fhMap.FindFileHandle(inode)
	if !open {
		return
	}
	lock := wfs.fhLockTable.AcquireLock("refreshOtherNames", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	survivor, status := wfs.inodeToPath.GetPath(inode)
	if status != fuse.OK {
		return
	}
	for {
		if err := wfs.adoptStoredLink(ctx, fh, survivor, removed.HardLinkId); err != nil {
			glog.V(1).Infof("%s removed: read %s again at the next flush: %v", path, survivor, err)
			return
		}
		if fh.linkRefresh == nil || fh.isDeleted {
			return
		}
		// A peer took that name too, and this mount has not heard yet.
		if !wfs.followSurvivingLink(fh, inode, survivor) {
			// If it was renamed, the file lives on: until the event tells, a
			// flush has to fail and not be skipped as one of a deleted file.
			if last {
				fh.isDeleted = true
				fh.deleteEpoch++
				wfs.dropNameLease(fh)
			}
			return
		}
		survivor = fh.FullPath()
	}
}

// handleDeleted reads the unlink mark under the handle's lock, which Unlink
// sets it under while the delete is in flight.
func (wfs *WFS) handleDeleted(fh *FileHandle) bool {
	lock := wfs.fhLockTable.AcquireLock("handleDeleted", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	return fh.isDeleted
}

// lockHandleForDelete holds the flush lock of the inode's open handle over a
// delete whose outcome is not known yet. mark flags the handle as
// markHandleDeleted does, without taking the lock again.
func (wfs *WFS) lockHandleForDelete(inode uint64) (mark func() uint64, unlock func(), handle *FileHandle) {
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return func() uint64 { return 0 }, func() {}, nil
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("Unlink", fh.fh, util.ExclusiveLock)
	return func() uint64 {
			fh.isDeleted = true
			fh.deleteEpoch++
			wfs.dropNameLease(fh)
			return fh.deleteEpoch
		}, func() {
			wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		}, fh
}

// markHandleReplaced marks the handle of a file another mount's rename
// replaced, so its flush does not put the old content back over what took
// the name. A file this mount created and has not published was never on the
// filer, so the rename replaced nothing of it: its handle keeps its writes,
// but the name is no longer its own. Its publication is refused, so the
// writes are reported or retained instead of landing later at a name that
// was unlinked or whose directory moved since. A handle that already holds the
// file the rename moved, or one that took the name since, was opened at the name
// after it.
func (wfs *WFS) markHandleReplaced(inode uint64, rename meta_cache.EntryInvalidation) {
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("markHandleReplaced", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if fh.tookNameAfter(rename) {
		return
	}
	if fh.unpublishedCreate() {
		fh.nameTaken = true
		return
	}
	if fh.holdsFileOf(rename) || fh.holdsHardLink(rename.HardLinkId) {
		return
	}
	if wfs.leaveLastName(fh, fh.baseEntry.Load().GetHardLinkId()) {
		return
	}
	wfs.endHandle(fh, rename.RenamedTo, rename)
}

// markNameTaken tells the handle of a file made here and not on the filer yet
// that a peer's rename took its name, unless it was made since.
func (wfs *WFS) markNameTaken(inode uint64, rename meta_cache.EntryInvalidation) {
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("markNameTaken", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if fh.unpublishedCreate() && !fh.tookNameAfter(rename) {
		fh.nameTaken = true
	}
}

// followDirectories has the files that only this mount has yet go along with the
// directories they were made in, as another client renamed one: no event tells of a
// file that no filer has. Published at its old path, a file would be missing in the
// renamed directory, and the filer would make one of the old name for it.
func (wfs *WFS) followDirectories() {
	for _, fh := range wfs.unpublishedCreates() {
		wfs.followDirectoryOf(fh)
	}
}

// unpublishedCreates returns the handles of the files that no filer has yet.
func (wfs *WFS) unpublishedCreates() (created []*FileHandle) {
	wfs.fhMap.RLock()
	defer wfs.fhMap.RUnlock()
	for _, fh := range wfs.fhMap.inode2fh {
		if fh.unpublishedCreate() {
			created = append(created, fh)
		}
	}
	return created
}

// followDirectoryOf is followDirectory for a caller without the handle's lock.
func (wfs *WFS) followDirectoryOf(fh *FileHandle) {
	if was, now := wfs.placeInDirectory(fh); was == now {
		return
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("followDirectory", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	wfs.followDirectory(fh)
}

// followDirectory gives a file that only this mount has yet its path in the
// directory it was made in, if that was renamed. If another open file has the name
// there by now, this one has none any more, as after a rename onto it. The caller holds
// the handle's lock.
func (wfs *WFS) followDirectory(fh *FileHandle) {
	was, now := wfs.placeInDirectory(fh)
	if was == now || fh.isDeleted {
		return
	}
	// One that was only looked up there may be gone, with an earlier directory of the
	// name. If it is not, the filer refuses this one. A directory that is gone has no
	// number any more, and a program may work in one that has.
	if holder, taken := wfs.inodeToPath.GetInode(now); taken && holder != fh.inode {
		if _, open := wfs.fhMap.FindFileHandle(holder); !open && wfs.inodeToPath.DirectoryNumber(holder) == 0 {
			wfs.inodeToPath.RemovePathOf(holder, now)
		}
	}
	if !wfs.inodeToPath.MovePathOf(fh.inode, was, now) {
		if holder, found := wfs.inodeToPath.GetInode(now); found && holder != fh.inode {
			fh.nameTaken = true
		}
		return
	}
	glog.V(3).Infof("%s: not stored yet, goes along with its directory to %s", was, now)
	fh.RememberPath(now)
	wfs.readAuth.TrackHandle(now, fh)
	dir, _ := now.DirAndName()
	entry := fh.GetEntry().filerEntry(dir)
	entry.Attr.Uid, entry.Attr.Gid = wfs.option.UidGidMapper.LocalToFiler(entry.Attr.Uid, entry.Attr.Gid)
	if err := wfs.metaCache.MoveUnstored(context.Background(), was, entry); err != nil {
		glog.Warningf("%s: insert local entry: %v", now, err)
	}
}

// placeInDirectory returns the path that a file which only this mount has yet has
// here, and the one it has in the directory it was made in. The two are the same for
// any other file, and if one of them is not known.
func (wfs *WFS) placeInDirectory(fh *FileHandle) (was, now util.FullPath) {
	if !fh.unpublishedCreate() {
		return "", ""
	}
	was, code := wfs.inodeToPath.GetPath(fh.inode)
	if code != fuse.OK {
		return "", ""
	}
	dir, code := wfs.inodeToPath.GetPath(fh.createdIn.Load())
	if code != fuse.OK {
		return "", ""
	}
	return was, dir.Child(was.Name())
}

// holdsFileAt reports whether the inode at path has an open handle on the file
// the event is about.
func (wfs *WFS) holdsFileAt(path util.FullPath, event meta_cache.EntryInvalidation) bool {
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return false
	}
	fh, open := wfs.fhMap.FindFileHandle(inode)
	return open && fh.holdsFileOf(event)
}

// holdsLaterFileAt reports whether the inode at path is a file that took the
// name after the rename, or a directory that did. The cache tells of a file that
// is not open: a rename made here puts one there ahead of the events of what came
// before.
func (wfs *WFS) holdsLaterFileAt(path util.FullPath, rename meta_cache.EntryInvalidation) bool {
	if wfs.holdsLaterDirectoryAt(path, rename) {
		return true
	}
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return false
	}
	if fh, open := wfs.fhMap.FindFileHandle(inode); open {
		return fh.tookNameAfter(rename)
	}
	cached, _, newer := wfs.cachedEntrySince(path, rename.TsNs)
	return newer && cached.Inode == wfs.inodeToPath.StoredNumber(inode) && rename.FileInode() != 0 && rename.FileInode() != cached.Inode
}

// holdsLaterDirectoryAt reports whether the filer stored another directory at path
// after the rename. One that was renamed without a number may have got it since.
func (wfs *WFS) holdsLaterDirectoryAt(path util.FullPath, rename meta_cache.EntryInvalidation) bool {
	return (rename.Inode != 0 || !rename.WasDirectory) && wfs.inodeToPath.DirectoryStoredAfter(path, rename.Inode, rename.RenamedNs)
}

// dropVacatedName takes a rename's old name off its inode, if that may be the
// renamed file: fileInode, when nonzero, is the one the rename moved. An open
// that read the name before it went has a handle on the file by now, which
// then follows it to the new name. A handle on another file, one that took the
// old name since, keeps it.
func (wfs *WFS) dropVacatedName(rename meta_cache.EntryInvalidation, fileInode uint64) bool {
	inode, found := wfs.inodeToPath.GetInode(rename.Path)
	if !found {
		return false
	}
	// An open file is told by its entry: its inode here is not its number if
	// another file had that one when it was looked up.
	if fh, open := wfs.fhMap.FindFileHandle(inode); open {
		if !fh.holdsFileOf(rename) {
			return false
		}
	} else if fileInode != 0 && inode != fileInode {
		return false
	}
	if !wfs.inodeToPath.RemovePathOf(inode, rename.Path) {
		return false
	}
	if fh, open := wfs.fhMap.FindFileHandle(inode); open {
		fhActiveLock := wfs.fhLockTable.AcquireLock("dropVacatedName", fh.fh, util.ExclusiveLock)
		fh.entryLock.Lock()
		holds := fh.holdsFileOf(rename)
		if holds {
			wfs.followRename(fh, rename.RenamedTo, rename.TsNs)
			wfs.noteRenamedTo(fh, rename)
		}
		fh.entryLock.Unlock()
		wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
		// Opened since the check above, after it read the name.
		if !holds && wfs.inodeToPath.RestorePathOf(inode, rename.Path) {
			return false
		}
	}
	return true
}

// dropNameLease gives up the distributed lock of a handle whose name is gone,
// as a rename over it does: the handle never publishes there again. An SSE-S3
// create of a new file at the name waits for that lock while it holds the path
// lock the old handle's write takes. Caller holds fh's lock, so the release
// RPC runs on its own: the metadata invalidation worker calls this too.
func (wfs *WFS) dropNameLease(fh *FileHandle) {
	if wfs.option.SSES3CSIWrite && fh.dlmLock != nil {
		lease := fh.dlmLock
		fh.dlmLock = nil
		go lease.Stop()
	}
}

// clearHandleDeleted lifts a mark whose delete did not go through. Only the
// mark epoch names: an unlink that raised the flag after it owns the entry's
// fate and keeps it.
func (wfs *WFS) clearHandleDeleted(inode uint64, epoch uint64) {
	if epoch == 0 {
		return
	}
	fh, found := wfs.fhMap.FindFileHandle(inode)
	if !found {
		return
	}
	fhActiveLock := wfs.fhLockTable.AcquireLock("clearHandleDeleted", fh.fh, util.ExclusiveLock)
	if fh.deleteEpoch == epoch {
		fh.isDeleted = false
	}
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
}

// asyncCreateEntry sends a CreateEntry RPC to the filer in the background.
// The entry is already in the local meta cache; this persists it to the filer.
// Used by Mknod with writeback caching — the node is visible locally right away.
//
// If the filer RPC fails after retries, the local cache entry is removed so the
// phantom file does not persist across cache invalidation or mount restart.
// A refusal takes the name off the inode, once named is closed if not nil.
func (wfs *WFS) asyncCreateEntry(dirFullPath util.FullPath, entry *filer_pb.Entry, named <-chan struct{}) {
	// Clone so the goroutine has its own copy for uid/gid mapping.
	requestEntry := proto.Clone(entry).(*filer_pb.Entry)
	dirInode, _ := wfs.inodeToPath.GetInode(dirFullPath)
	entryPath := dirFullPath.Child(entry.Name)
	number := entry.GetAttributes().GetInode()
	wfs.asyncCreates.Add(1)
	wfs.asyncCreating.Store(number, struct{}{})
	go func() {
		defer wfs.asyncCreates.Add(-1)
		defer wfs.asyncCreating.Delete(number)
		wfs.mapPbIdFromLocalToFiler(requestEntry)
		inode := requestEntry.GetAttributes().GetInode()
		// Held against a rename of the directory, as by the call that made the
		// node, through the retries: they go where the first attempt went.
		now, unlock, st := wfs.lockCreateDir(dirInode, requestEntry.Name)
		for st == fuse.EAGAIN { // renamed again and again meanwhile
			now, unlock, st = wfs.lockCreateDir(dirInode, requestEntry.Name)
		}
		if st == fuse.OK {
			if moved := now.Child(requestEntry.Name); moved != entryPath {
				wfs.inodeToPath.MovePathOf(inode, entryPath, moved)
				dirFullPath, entryPath = now, moved
			}
		} else { // the kernel forgot it: held by the name it had
			unlock, _ = filer.ShareEntryPaths(wfs.dirRenameTable(), "Create", entryPath)
		}
		defer unlock()
		dir := string(dirFullPath)
		request := &filer_pb.CreateEntryRequest{
			Directory:                dir,
			Entry:                    requestEntry,
			Signatures:               []int32{wfs.signature},
			SkipCheckParentDirectory: true,
			OExcl:                    true,
		}
		var refused bool
		err := retryMetadataFlushIf(context.Background(), func() error {
			resp, createErr := wfs.streamCreateEntry(context.Background(), request, nil)
			refused = errors.Is(createErr, filer_pb.ErrEntryAlreadyExists)
			if refused {
				stored, tsNs, _ := wfs.lookupRefusedEntry(context.Background(), dir, requestEntry.Name)
				if stored == nil { // removed again, or no answer
					return fmt.Errorf("create %s: what refused it is not there", entryPath)
				}
				if stored.GetAttributes().GetInode() == inode { // an earlier send, or a flush of the file
					resp, createErr = &filer_pb.CreateEntryResponse{MetadataEvent: ownCreateEvent(dirFullPath, stored, tsNs)}, nil
				}
			}
			if createErr != nil {
				return createErr
			}
			event := resp.GetMetadataEvent()
			if event == nil {
				event = metadataCreateEvent(dir, requestEntry)
			}
			if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
				glog.Warningf("async createFile %s: metadata apply: %v", entryPath, applyErr)
				wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
			}
			return nil
		}, func(err error) bool {
			return !errors.Is(err, filer_pb.ErrEntryAlreadyExists)
		}, func(nextAttempt, totalAttempts int, backoff time.Duration, err error) {
			glog.Warningf("async createFile %s: retrying (attempt %d/%d) after %v: %v",
				entryPath, nextAttempt, totalAttempts, backoff, err)
		})
		if err != nil {
			glog.Errorf("async createFile %s: %v — removing local entry", entryPath, err)
			if cached, _, findErr := wfs.metaCache.FindEntry(context.Background(), entryPath); findErr == nil && cached.Attr.Inode == inode {
				wfs.metaCache.DeleteEntry(context.Background(), entryPath)
			}
			// The file the filer has at the name is another's.
			if refused {
				wfs.asyncCreating.Delete(number)
				if named != nil {
					<-named
				}
				if wfs.inodeToPath.RemovePathOf(inode, entryPath) {
					wfs.invalidateKernelEntrySoon(entryPath)
				}
			}
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		}
	}()
}

// sendingCreate reports whether the file with this number was made here, and the
// filer may not have it yet: see asyncCreateEntry.
func (wfs *WFS) sendingCreate(number uint64) bool {
	_, sending := wfs.asyncCreating.Load(number)
	return sending
}

// truncateEntry empties the file as a conditional update: like an attribute
// change it goes to the entry's write owner and, refused, is replayed on the
// owner's entry. Written unconditionally to another filer, it dropped chunks
// that a write already accepted by the owner put back.
func (wfs *WFS) truncateEntry(ctx context.Context, entryFullPath util.FullPath, entry *filer_pb.Entry, fh *FileHandle) fuse.Status {
	if entry == nil {
		return fuse.EIO
	}
	opened := fh.openedToWrite.Load()
	truncated, code := wfs.saveEntryAttributes(ctx, entryFullPath, entry, 0, func(next *filer_pb.Entry) fuse.Status {
		if next.Attributes == nil {
			next.Attributes = &filer_pb.FuseAttributes{}
		}
		next.Content = nil
		next.Chunks = nil
		next.Attributes.FileSize = 0
		next.ClearContentDigest()
		next.MarkRemoteCut()
		next.ClearSSE()
		truncNow := time.Now()
		next.Attributes.Mtime = truncNow.Unix()
		next.Attributes.MtimeNs = int32(truncNow.Nanosecond())
		next.Attributes.Ctime = truncNow.Unix()
		next.Attributes.CtimeNs = int32(truncNow.Nanosecond())
		return fuse.OK
	}, func(live, acked *filer_pb.Entry) {})
	if code != fuse.OK {
		return code
	}

	// fh, not the handle at the name: the file can have been renamed on, and
	// another file can have the name by now.
	wfs.invalidateOpenMtimeCache(fh.inode)
	fhActiveLock := wfs.fhLockTable.AcquireLock("truncateEntry", fh.fh, util.ExclusiveLock)
	number := truncated.GetAttributes().GetInode()
	if held, _, _ := fh.fileIdentity(); held == 0 || number == 0 || held == number {
		fh.ResetDirtyPages()
		fh.changedHere()
		fh.SetEntry(truncated)
		fh.setAuthoritativeBase(proto.Clone(truncated).(*filer_pb.Entry))
		if held != 0 && held == number {
			fh.openedToWrite.CompareAndSwap(opened, 0)
		}
	}
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)

	return fuse.OK
}
