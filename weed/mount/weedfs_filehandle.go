package mount

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime"
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// AcquireHandle returns the shared handle for inode plus this open's own fh
// value — the id handed to the kernel and seen again at RELEASE.
func (wfs *WFS) AcquireHandle(ctx context.Context, inode uint64, flags, uid, gid uint32) (fileHandle *FileHandle, openFh FileHandleId, status fuse.Status) {
	var path util.FullPath
	aliased := false
	for try := 0; ; try++ {
		// If there is an in-flight async flush for this inode, wait for it to
		// complete before reopening.  Otherwise the new handle would be built
		// from pre-close filer metadata and its next flush could overwrite the
		// data that was just written asynchronously.
		if !wfs.waitForPendingAsyncFlush(ctx, inode) {
			return nil, 0, fuse.EINTR
		}

		// An event from here on may find no handle to go to.
		events := wfs.fileEvents.count.Load()
		var pathStatus fuse.Status
		path, pathStatus = wfs.inodeToPath.GetPath(inode)
		if pathStatus != fuse.OK {
			return nil, 0, wfs.pathlessInodeStatus(inode, pathStatus)
		}

		// A fresh lookup returns the entry with the filer log position it
		// reflects; the handle takes that entry and version as one decision in
		// AcquireFileHandle, so a slower concurrent opener cannot
		// overwrite a newer install. An existing handle keeps its own entry and
		// version — they did not come from this lookup.
		var entry *filer_pb.Entry
		var entryVersionTsNs entryVersion
		var heldLinkId []byte
		var answer *lookupAnswer
		freshLookup := false
		existingFh, found := wfs.fhMap.FindFileHandle(inode)
		if found {
			entry = existingFh.UpdateEntry(func(entry *filer_pb.Entry) {
				if entry != nil && existingFh.entry.Attributes == nil {
					entry.Attributes = &filer_pb.FuseAttributes{}
				}
			})
			entryVersionTsNs = entryVersion{tsNs: existingFh.entryVersionTsNs.Load(), signature: existingFh.entryVersionSignature.Load()}
			heldLinkId = existingFh.baseEntry.Load().GetHardLinkId()
		} else {
			if flags&fuse.O_ANYWRITE == 0 {
				answer = wfs.lookupAnswers.take(path, inode)
			}
			if answer != nil {
				entry, entryVersionTsNs, status = answer.entry.ToProtoEntry(), answer.version, fuse.OK
			} else {
				entry, entryVersionTsNs, status = wfs.maybeLoadEntry(ctx, path)
			}
			if status == fuse.ENOENT {
				// Another client removed this name of a hard-linked file, and
				// its event has not arrived: the inode goes on with another
				// of its names, which the event would leave.
				if _, survives := wfs.inodeToPath.RemoveAliasOf(inode, path); survives {
					wfs.invalidateKernelEntrySoon(path)
					aliased = true
					continue
				}
				// The name the kernel resolved is gone from the filer: ESTALE
				// has the open look it up again (with O_CREAT, create it),
				// where ENOENT failed it.
				return nil, 0, wfs.pathlessInodeStatus(inode, status)
			}
			if status != fuse.OK {
				return nil, 0, status
			}
			// The other name may hold another file by now. An inode has other
			// names only as a hard link, so that name must still be one, of the
			// file the inode stands for; one that cannot show that is looked up again.
			if aliased && (len(entry.GetHardLinkId()) == 0 || entry.GetAttributes().GetInode() != inode && linkIdInode(entry.GetHardLinkId()) != inode) {
				return nil, 0, wfs.pathlessInodeStatus(inode, fuse.ENOENT)
			}
			freshLookup = true
		}
		// An open gives the inode, not the name the caller resolved, and a name
		// of this file is gone. If it was that one, the caller means another
		// file or a new one: Linux walks the path again and tells.
		if runtime.GOOS == "linux" && (aliased || flags&fuse.O_ANYWRITE != 0 && wfs.dropRemovedNames(ctx, inode, heldLinkId, entry.GetHardLinkId())) {
			return nil, 0, wfs.pathlessInodeStatus(inode, fuse.ENOENT)
		}
		if wormEnforced, _ := wfs.wormEnforcedForEntry(path, entry); wormEnforced && flags&fuse.O_ANYWRITE != 0 {
			return nil, 0, fuse.EPERM
		}
		// Check unix permission bits for the requested access mode. With
		// default_permissions the kernel already enforced them before this
		// open, so the check (and its supplementary-group lookup) is redundant.
		mask := openFlagsToAccessMask(flags)
		if wfs.option.DefaultPermissions {
			mask = 0
		}
		if mask != 0 {
			if !wfs.admitsOpen(existingFh, entry, uid, gid, mask) {
				if answer != nil {
					// The answer may have ended during the check: a refusal
					// goes by what the filer has now.
					continue
				}
				return nil, 0, fuse.EACCES
			}
		}
		// need to AcquireFileHandle again to ensure correct handle counter
		var existed, draining bool
		fileHandle, openFh, existed, draining = wfs.fhMap.acquireFileHandle(wfs, inode, entry, entryVersionTsNs.tsNs, entryVersionTsNs.signature, flags&syscall.O_APPEND != 0, existingFh, func(fh *FileHandle) bool {
			// Not later: a change through this mount finds the handle from
			// then on, and resets this.
			wfs.takeKernelSize(fh)
			// A change that ended the answer found no handle to go to either,
			// and a slow permission check may have outlived it. An open does not
			// wait for a file that changes all the time to stop: the next event
			// finds the handle.
			return (try >= 10 || !wfs.fileEvents.since(events, path, entry.GetHardLinkId())) && (answer == nil || wfs.lookupAnswers.serves(answer))
		})
		if draining {
			// A RELEASE slipped between waitForPendingAsyncFlush and this
			// attach: the handle's last open closed and its deferred flush
			// is draining.  The pending-flush flag is registered under the
			// same mutex that dropped the counter, so the next iteration
			// blocks on the drain (or finds the handle already removed)
			// and rebuilds state from post-flush metadata.
			continue
		}
		if existed && answer != nil {
			// Another open made the handle meanwhile: this one goes by the
			// handle's entry, which has the events since.
			wfs.ReleaseHandle(openFh)
			continue
		}
		fileHandle.RememberPath(path)
		if !existed {
			wfs.exportedHandles.AcquireHandle(inode, path)
		}
		if existed && freshLookup {
			// Another opener created the handle while our lookup was in flight;
			// install only state that provably improves on what it holds.
			fileHandle.installAckedEntry(entry, entryVersionTsNs.tsNs, entryVersionTsNs.signature)
		}
		if existed && mask != 0 {
			// The handle may have gone on with another client's file since the
			// check above, or be about to.
			if !wfs.admitsOpen(fileHandle, nil, uid, gid, mask) {
				wfs.ReleaseHandle(openFh)
				return nil, 0, fuse.EACCES
			}
		}
		// A peer's rename may have taken the name off the inode since it was
		// read, when a handle at the new name keeps the file: the kernel looks
		// the name up again.
		if _, pathStatus = wfs.inodeToPath.GetPath(inode); pathStatus != fuse.OK {
			wfs.ReleaseHandle(openFh)
			return nil, 0, wfs.pathlessInodeStatus(inode, pathStatus)
		}
		break
	}

	// Acquire distributed lock for write opens. The lock is held with
	// auto-renewal until the file handle is released (close).
	// Use the filer path as the lock key since inode numbers are
	// assigned per-mount and differ across mount instances.
	if wfs.lockClient != nil && flags&fuse.O_ANYWRITE != 0 && (fileHandle.dlmLock.Load() == nil || fileHandle.dlmAsk.Load() != nil || fileHandle.dlmUnread.Load()) {
		if err := wfs.lockForWriting(ctx, fileHandle); err != nil {
			wfs.ReleaseHandle(openFh)
			if ctx.Err() != nil {
				// interrupted while another mount holds the file
				return nil, 0, fuse.EINTR
			}
			// No lock server is reachable: proceeding would silently drop
			// cross-mount write serialization, so fail the open instead.
			glog.Warningf("create lock %s: %v", fileHandle.FullPath(), err)
			return nil, 0, fuse.Status(syscall.EAGAIN)
		}
	}
	return fileHandle, openFh, fuse.OK
}

// dlmAsk is an open that waits at the filer for the lock of its handle.
type dlmAsk struct {
	stop context.CancelFunc // ends the wait: the handle has got a lock
	done chan struct{}      // closed when the open waits no more
	err  error              // set before done: no lock server gave or refused the lock
}

// lockForWriting returns when fh holds the distributed lock on its path, which all
// write opens of the file on this mount share. One of them at a time asks the
// filer: it refuses a second one while the first has the lock, and the lock is
// let go at the last close, which does not come before the second open is done.
func (wfs *WFS) lockForWriting(ctx context.Context, fh *FileHandle) error {
	for {
		askCtx, stop := context.WithCancel(ctx)
		ask := &dlmAsk{stop: stop, done: make(chan struct{})}
		if fh.dlmAsk.CompareAndSwap(nil, ask) {
			var err error
			// Looked at after dlmAsk is set: giveLock does the reverse, so one of
			// the two sees the other.
			locked := fh.dlmLock.Load() != nil
			if !locked {
				locked, err = wfs.askForWriting(askCtx, fh)
			}
			if locked && fh.dlmUnread.Load() {
				err = wfs.readAfterLock(ctx, fh)
			}
			fh.dlmAsk.Store(nil)
			stopped := askCtx.Err() != nil && ctx.Err() == nil
			if askCtx.Err() == nil {
				ask.err = err
			}
			close(ask.done)
			stop()
			if locked || !stopped {
				return err
			}
			continue // the handle has got a lock, and may have lost it again
		}
		stop()
		other := fh.dlmAsk.Load()
		if other == nil {
			continue
		}
		select {
		case <-other.done:
			if other.err != nil {
				return other.err
			}
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// askForWriting takes the lock on the path of fh from the filer. It reports whether
// fh has got one, this or another. It has not when the file was renamed meanwhile:
// giveLock has ended ctx then, and the open asks again.
func (wfs *WFS) askForWriting(ctx context.Context, fh *FileHandle) (locked bool, err error) {
	path := fh.FullPath()
	owner := fmt.Sprintf("mount-%d", wfs.signature)
	lock, err := wfs.lockClient.NewBlockingLongLivedLockContext(ctx, string(path), owner, lock_manager.LiveLockTTL, 0)
	if err != nil {
		return false, err
	}
	if !fh.giveLock(lock) {
		lock.Stop()
		return true, nil
	}
	fh.dlmUnread.Store(true)
	if wfs.takeBackLeftLock(fh, lock) {
		return false, ctx.Err()
	}
	glog.V(1).Infof("DLM lock acquired for %s", path)
	return true, nil
}

// takeBackLeftLock takes lock, just given to fh, off it again when it is not for the
// path of fh: a rename that came before found no lock to take along.
func (wfs *WFS) takeBackLeftLock(fh *FileHandle, lock *cluster.LiveLock) bool {
	if lock.Key() == string(fh.FullPath()) {
		return false // a rename from here on finds the lock
	}
	// A rename that did find it may be taking it along.
	handleLock := wfs.fhLockTable.AcquireLock("renameDLM", fh.fh, util.ExclusiveLock)
	left := lock.Key() != string(fh.FullPath()) && fh.dlmLock.CompareAndSwap(lock, nil)
	wfs.fhLockTable.ReleaseLock(fh.fh, handleLock)
	if left {
		lock.Stop()
	}
	return left
}

// readAfterLock takes the filer's entry once fh has the lock: the flush of the
// previous holder may not have reached the local cache, and the lock orders this
// writer after it. An interrupted read is left to the next write open.
func (wfs *WFS) readAfterLock(ctx context.Context, fh *FileHandle) error {
	for {
		path := fh.FullPath()
		entry, version, err := wfs.lookupFilerEntry(ctx, path)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if fh.FullPath() != path {
			continue // renamed meanwhile: path can name another file, or none
		}
		if err == nil {
			fh.installAckedEntry(entry, version.tsNs, version.signature)
		}
		fh.dlmUnread.Store(false)
		return nil
	}
}

// giveLock makes lock the distributed lock of fh, unless it holds one, and ends the
// wait at the filer of an open of fh, which would wait for this handle. It does not
// wait for the handle's lock: a rename that takes the distributed lock along to the
// new path has that, and can be asking for the one given here.
func (fh *FileHandle) giveLock(lock *cluster.LiveLock) bool {
	if !fh.dlmLock.CompareAndSwap(nil, lock) {
		return false
	}
	if ask := fh.dlmAsk.Load(); ask != nil {
		ask.stop()
	}
	return true
}

// admitsOpen checks an open by the file fh has, or by entry without a handle.
// While joinCreatedFile, which holds the handle's lock, settles which file that
// is, the handle can show an owner and a mode that are taken back.
func (wfs *WFS) admitsOpen(fh *FileHandle, entry *filer_pb.Entry, uid, gid, mask uint32) bool {
	for {
		var joining uint32
		if fh != nil {
			if joining = fh.joining.Load(); joining%2 != 0 {
				lock := wfs.fhLockTable.AcquireLock("admitsOpen", fh.fh, util.SharedLock)
				wfs.fhLockTable.ReleaseLock(fh.fh, lock)
				continue
			}
		}
		owner, group, mode, ok := wfs.accessPermissions(fh, entry)
		admitted := !ok || hasAccess(uid, gid, owner, group, mode, mask)
		if fh == nil || fh.joining.Load() == joining {
			return admitted
		}
	}
}

// dropRemovedNames asks the filer for every name this mount knows of a
// hard-linked file about to be opened for writing: another client may have
// removed one, with the event still to come, and what a caller writes to that
// name must not reach the file through the names it has left. The names the
// file no longer has are taken off the inode. It reports whether there were
// any. heldLinkId is the link id of the file open here. Without one there is
// readLinkId, of the entry the caller found, maybe of another file that took
// one of the names.
func (wfs *WFS) dropRemovedNames(ctx context.Context, inode uint64, heldLinkId, readLinkId []byte) (dropped bool) {
	names := wfs.inodeToPath.GetAllPaths(inode)
	if len(names) < 2 && len(heldLinkId) == 0 && len(readLinkId) == 0 {
		return false
	}
	stored := make([]*filer_pb.Entry, len(names))
	hardLinkId, ambiguous := heldLinkId, false
	for i, name := range names {
		entry, _, err := wfs.lookupOwnerEntry(ctx, name)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			// Nothing to go by: the open goes on with the names it has.
			glog.V(0).Infof("open inode %d: look up %s: %v", inode, name, err)
			return false
		}
		stored[i] = entry
		id := entry.GetHardLinkId()
		if len(heldLinkId) > 0 || len(id) == 0 || entry.GetAttributes().GetInode() != inode {
			continue
		}
		// Two files can store one inode number, and nothing here tells which
		// of them the inode is.
		ambiguous = ambiguous || len(hardLinkId) > 0 && !bytes.Equal(hardLinkId, id)
		hardLinkId = id
	}
	if len(hardLinkId) == 0 {
		hardLinkId = readLinkId
	}
	if len(hardLinkId) == 0 {
		return false
	}
	for i, name := range names {
		// With two such files every name goes: the walk brings one back.
		if !ambiguous && bytes.Equal(stored[i].GetHardLinkId(), hardLinkId) {
			continue
		}
		dropped = true
		// A listing that still shows the name would bring it back.
		dir, _ := name.DirAndName()
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
		// A rename made here holds this lock until the table has followed it.
		unlock := wfs.lockMetadataPublication(name)
		if wfs.inodeToPath.RemovePathOf(inode, name) {
			wfs.invalidateKernelEntrySoon(name)
		}
		unlock()
	}
	return dropped
}

// lookupFilerEntry reads path from the filer, bypassing the local cache, in
// local ids and with the log position the answer reflects.
func (wfs *WFS) lookupFilerEntry(ctx context.Context, path util.FullPath) (*filer_pb.Entry, entryVersion, error) {
	entry, version, err := wfs.lookupOwnerEntry(ctx, path)
	if err != nil {
		return nil, entryVersion{}, err
	}
	if entry.Attributes == nil {
		entry.Attributes = &filer_pb.FuseAttributes{}
	}
	wfs.mapPbIdFromFilerToLocal(entry)
	return entry, version, nil
}

// lookupOwnerEntry reads path in filer ids from the filer that checks path's
// write conditions, since another filer may lag it.
func (wfs *WFS) lookupOwnerEntry(ctx context.Context, path util.FullPath) (*filer_pb.Entry, entryVersion, error) {
	dir, name := path.DirAndName()
	var entry *filer_pb.Entry
	var version entryVersion
	lookup := func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry, version = resp.Entry, entryVersion{tsNs: resp.LogTsNs, signature: resp.LogSignature}
		return nil
	}
	var err error
	if owner := wfs.entryWriteOwner(path); owner != "" {
		err = wfs.callFiler(ctx, false, wfs.filerRPCWait(), owner.ToGrpcAddress(), lookup)
	} else {
		err = wfs.withFilerClient(ctx, false, wfs.filerRPCWait(), lookup)
	}
	if err != nil {
		return nil, entryVersion{}, err
	}
	return entry, version, nil
}

// ReleaseHandle is called from FUSE Release.  For handles with a pending
// async flush, the map removal and the pendingAsyncFlush registration are
// done under a single lock hold so that a concurrent AcquireHandle cannot
// slip through the gap between the two (P1-1 TOCTOU fix).
//
// The handle intentionally stays in fhMap during the drain so that rename
// and unlink can still find it via FindFileHandle (P1-2 fix).  It is
// removed from fhMap only after the drain completes (RemoveFileHandle).
func (wfs *WFS) ReleaseHandle(handleId FileHandleId) {
	released := wfs.releaseHandle(handleId)
	if released != nil && released.kernelInodeOld.Load() {
		go wfs.renewKernelInode(released.inode, released.lastKnownPath())
	}
}

// releaseHandle returns the handle that is gone with this release, nil if it is
// still open or has its flush to come.
func (wfs *WFS) releaseHandle(handleId FileHandleId) *FileHandle {
	// Hold pendingAsyncFlushMu across the counter decrement and the
	// pending-flush registration.  Lock ordering: pendingAsyncFlushMu → fhMap.
	wfs.pendingAsyncFlushMu.Lock()
	fhToRelease := wfs.fhMap.ReleaseByHandle(handleId)
	workLeft := false
	if fhToRelease != nil {
		wfs.exportedHandles.ReleaseHandle(fhToRelease.inode)
		// The map goes on with a handle that has something left to do.
		kept, _ := wfs.fhMap.FindFileHandle(fhToRelease.inode)
		workLeft = kept == fhToRelease
	}
	if workLeft {
		done := make(chan struct{})
		if wfs.pendingAsyncFlush == nil {
			wfs.pendingAsyncFlush = make(map[uint64]chan struct{})
		}
		wfs.pendingAsyncFlush[fhToRelease.inode] = done
		if !fhToRelease.asyncFlushPending.Load() {
			// Rollback can perform a Filer RPC. Fence only this inode, without
			// holding the map mutex or delaying unrelated opens. The
			// deletion itself joins the shutdown drain before its RPC.
			wfs.pendingAsyncFlushMu.Unlock()
			wfs.dropUnstoredCreate(fhToRelease)
			fhToRelease.ReleaseHandle()
			wfs.pendingAsyncFlushMu.Lock()
			wfs.fhMap.RemoveFileHandle(fhToRelease.fh, fhToRelease.inode)
			delete(wfs.pendingAsyncFlush, fhToRelease.inode)
			close(done)
			wfs.pendingAsyncFlushMu.Unlock()
			return fhToRelease
		}
		// Add(1) while holding the mutex so WaitForAsyncFlush cannot
		// observe a zero counter and close the channel before we send.
		wfs.asyncFlushWg.Add(1)
		wfs.pendingAsyncFlushMu.Unlock()

		// Send after unlock to avoid deadlock — workers acquire the
		// same mutex during cleanup.
		wfs.asyncFlushCh <- &asyncFlushItem{fh: fhToRelease, done: done}
		return nil
	}
	wfs.pendingAsyncFlushMu.Unlock()

	if fhToRelease != nil {
		fhToRelease.ReleaseHandle()
	}
	return fhToRelease
}

// waitForPendingAsyncFlush blocks until any in-flight async flush for
// the given inode completes.  Called from AcquireHandle before building
// new handle state, so the filer metadata reflects the flushed data.
func (wfs *WFS) waitForPendingAsyncFlush(ctx context.Context, inode uint64) bool {
	wfs.pendingAsyncFlushMu.Lock()
	done, found := wfs.pendingAsyncFlush[inode]
	wfs.pendingAsyncFlushMu.Unlock()

	if !found {
		return true
	}
	glog.V(3).Infof("waitForPendingAsyncFlush: waiting for inode %d", inode)
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

func (wfs *WFS) GetHandle(handleId FileHandleId) *FileHandle {
	return wfs.fhMap.GetFileHandle(handleId)
}
