package mount

import (
	"context"
	"maps"
	"os"
	"runtime"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (wfs *WFS) GetAttr(cancel <-chan struct{}, input *fuse.GetAttrIn, out *fuse.AttrOut) (code fuse.Status) {
	glog.V(4).Infof("GetAttr %v", input.NodeId)
	if input.NodeId == 1 {
		wfs.setRootAttr(out)
		if wfs.option.PosixDirNlink {
			wfs.applyDirNlink(&out.Attr, util.FullPath(wfs.option.FilerMountRootPath))
		}
		return fuse.OK
	}

	inode := input.NodeId
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	path, fh, entry, status := wfs.readNode(ctx, inode)
	if status != fuse.OK {
		return status
	}
	out.AttrValid = wfs.attrValidSec
	// An open handle's entry has two sets of writers: async upload workers
	// append chunks under the LockedEntry lock, while Write and the metadata
	// flush rewrite size, times and the whole chunk slice under the handle
	// lock. Hold both for reading, in that order, so FileSize never iterates a
	// slice mid-reallocation. Re-read the entry under them in case SetEntry
	// swapped the pointer since maybeReadEntry.
	if fh != nil {
		fhActiveLock := wfs.fhLockTable.AcquireLock("GetAttr", fh.fh, util.SharedLock)
		fh.entry.RLock()
		entry = fh.entry.Entry
		wfs.setCSIHandleAttrLocked(&out.Attr, inode, fh)
		fh.entry.RUnlock()
		wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	} else {
		wfs.setAttrByPbEntry(&out.Attr, inode, entry, true)
	}
	wfs.applyInMemoryAtime(&out.Attr, inode)
	applyUnlinkedNlink(&out.Attr, path)
	if entry.GetIsDirectory() {
		wfs.applyInMemoryDirMtime(&out.Attr, inode)
		if wfs.option.PosixDirNlink {
			wfs.applyDirNlink(&out.Attr, path)
		}
	}
	return status
}

func (wfs *WFS) SetAttr(cancel <-chan struct{}, input *fuse.SetAttrIn, out *fuse.AttrOut) fuse.Status {
	if wfs.madeUpNode(input.NodeId) {
		return fuse.EACCES
	}
	_, sizeSet := input.GetSize()
	_, byHandle := input.GetFh()
	if !byHandle {
		wfs.awaitMove(cancel, input.NodeId)
	}
	if !sizeSet || byHandle || !wfs.opensByPath() {
		return wfs.setAttr(cancel, input, out, "")
	}
	// A truncate by path, or the one of an open with O_TRUNC, is for the file
	// at the name.
	since := time.Now()
	name, _ := wfs.inodeToPath.GetPath(input.NodeId)
	if wfs.resolvedLostName(&input.InHeader) {
		return fuse.Status(syscall.ESTALE)
	}
	code := wfs.setAttr(cancel, input, out, name)
	if code == nameLost {
		code = wfs.awaitLostName(&input.InHeader, name, since)
	}
	return code
}

// setAttr returns nameLost, with nothing changed, when the size is to be set
// only while the file has name and it lost it to another client.
func (wfs *WFS) setAttr(cancel <-chan struct{}, input *fuse.SetAttrIn, out *fuse.AttrOut, name util.FullPath) (code fuse.Status) {
	began := time.Now()
	sseResized := false
	if wfs.option.SSES3CSIWrite {
		if size, ok := input.GetSize(); ok {
			ctx, cancelFunc := ctxFromCancel(cancel)
			defer cancelFunc()
			var fh *FileHandle
			if id, ok := input.GetFh(); ok {
				fh = wfs.GetHandle(FileHandleId(id))
				if fh == nil || fh.inode != input.NodeId {
					return fuse.EBADF
				}
			} else {
				handle, id, status := wfs.AcquireHandle(ctx, input.NodeId, syscall.O_WRONLY, input.Caller.Uid, input.Caller.Gid)
				if status != fuse.OK {
					return status
				}
				defer wfs.ReleaseHandle(id)
				fh = handle
			}
			otherValid := input.Valid & (fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_GID | fuse.FATTR_MTIME | fuse.FATTR_ATIME)
			if input.Valid&fuse.FATTR_MTIME_NOW != 0 {
				// The publication already stamped the current time.
				otherValid &^= fuse.FATTR_MTIME
			}
			modeMatches := func() bool {
				mode, ok := input.GetMode()
				return otherValid == fuse.FATTR_MODE && ok && wfs.handleModeMatches(fh, mode)
			}
			if otherValid != 0 && !modeMatches() && wfs.IsOverQuotaWithUncommitted() {
				return fuse.Status(syscall.ENOSPC)
			}
			// Commit a requested timestamp in the same conditional upload. A
			// failed metadata RPC must not leave a truncated file behind.
			var mtime string
			if stamp, ok := input.GetMTime(); ok && input.Valid&fuse.FATTR_MTIME_NOW == 0 {
				mtime = stamp.UTC().Format(time.RFC3339Nano)
			}
			if status := wfs.resizeCSIAtRevision(withFlushName(ctx, name, nil), fh, size, nil, mtime); status != fuse.OK {
				return status
			}
			sseResized = true
			name = "" // the rest goes where the resized file goes
			otherValid &^= fuse.FATTR_MTIME
			// The publication adopts the filer's entry, which a peer may have changed.
			if modeMatches() {
				otherValid = 0
			}
			if otherValid == 0 {
				out.AttrValid = wfs.attrValidSec
				wfs.setHandleAttr(&out.Attr, input.NodeId, fh)
				wfs.applyInMemoryAtime(&out.Attr, input.NodeId)
				path, _ := wfs.inodeToPath.GetPath(input.NodeId)
				applyUnlinkedNlink(&out.Attr, path)
				return fuse.OK
			}
			stripped := *input
			stripped.Valid &^= fuse.FATTR_SIZE | fuse.FATTR_MTIME | fuse.FATTR_MTIME_NOW
			input = &stripped
		} else {
			ctx, cancelFunc := ctxFromCancel(cancel)
			status := wfs.flushOpenCSIHandle(ctx, input.NodeId)
			cancelFunc()
			if status != fuse.OK {
				return status
			}
		}
	}

	// Check quota including uncommitted writes for real-time enforcement.
	// Over quota, a truncate is how space is freed: a call that sets a size
	// is let through, with the other attributes it sets (a truncate carries
	// its times, and the mode when it clears set-id bits), and resizeEntry
	// refuses a size that grows the file.
	if _, sizeSet := input.GetSize(); !sizeSet && !sseResized && wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}

	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	// Deferred ahead of the unlock of the node so it runs after it: the save of
	// the directory's times may wait for a rename that waits for the node.
	var flushed *FileHandle
	defer func() {
		if flushed != nil {
			flushed.awaitDirSaved()
		}
	}()
	defer wfs.lockNode(input.NodeId)()
	path, fh, entry, status := wfs.maybeReadEntry(ctx, input.NodeId)
	if status != fuse.OK || entry == nil {
		return status
	}
	was := modeOf(fh, entry) // before a flush below takes a peer's
	if size, ok := input.GetSize(); ok && size != 0 && isSSEAtSize(fh, entry, size) {
		// Nothing to change, and the size path's flush would merge the
		// ciphertext chunks. Other sizes are refused under the lock below.
		input.Valid &^= fuse.FATTR_SIZE
		if fh != nil && wfs.option.SSES3CSIWrite {
			if st := wfs.flushOpenCSIHandle(ctx, input.NodeId); st != fuse.OK {
				return st
			}
			if path, fh, entry, status = wfs.maybeReadEntry(ctx, input.NodeId); status != fuse.OK || entry == nil {
				return status
			}
		}
	}
	// A size other than zero keeps bytes of the remote object, which a later
	// cache would otherwise install over the new size.
	if size, ok := input.GetSize(); ok && size != 0 && fh == nil && path != "" && entry.IsInRemoteOnly() {
		cached, err := wfs.cacheRemoteOnlyEntry(ctx, path)
		if err != nil {
			glog.Errorf("setattr %v size=%v: %v", path, size, err)
			return fuse.EIO
		}
		if !sameContentFile(cached, entry) {
			glog.Errorf("setattr %v size=%v: the name holds another file now", path, size)
			return fuse.EIO
		}
		entry = cached
	}
	// Without an open handle a size change is saved like the other attributes:
	// the remembered entry may be one the filer no longer holds.
	_, sizeSet := input.GetSize()
	if (!sizeSet || fh == nil) && path != "" {
		var unlock func()
		if path, fh, entry, unlock, status = wfs.lockNodePublication(ctx, input.NodeId, path, fh, entry); status != fuse.OK || entry == nil {
			return status
		}
		if sizeSet && fh != nil {
			unlock() // opened while this waited: the handle's flush takes the lock
		} else {
			defer unlock()
		}
	}
	if name != "" && path != name {
		return nameLost
	}
	if snapshot, ok := wfs.attributeEntrySnapshot(fh, entry); ok && (!sizeSet || fh == nil) && path != "" {
		var grown uint64
		entry, status = wfs.saveEntryAttributes(ctx, path, snapshot, input.Valid&(fuse.FATTR_UID|fuse.FATTR_GID), func(next *filer_pb.Entry) fuse.Status {
			wfs.keepDirMtime(input.NodeId, next)
			// An S3-encrypted file that long already has nothing to cut.
			if size, ok := input.GetSize(); ok && (size == 0 || !isSSEAtSize(nil, next, size)) {
				if wormEnforced, _ := wfs.wormEnforcedForEntry(path, next); wormEnforced {
					return fuse.EPERM
				}
				// The filer uncached the object after the cache above.
				if size != 0 && next.IsInRemoteOnly() {
					return fuse.Status(syscall.EAGAIN)
				}
				g, code := wfs.resizeEntry(ctx, input.NodeId, path, nil, next, size)
				if code != fuse.OK {
					return code
				}
				if g > grown {
					grown = g
				}
			}
			return wfs.applySetAttr(path, withPeersMode(input, was, next), next)
		}, func(live, acked *filer_pb.Entry) {
			retainSetAttr(input, live, acked)
		})
		// Charged once, the most any attempt grew, failed or not: a resend
		// whose first answer was lost replays on the entry it already grew,
		// and a failure after a lost answer may follow stored growth.
		wfs.AddUncommittedBytes(int64(grown))
		if name != "" && (status == fuse.ENOENT || status == fuse.Status(syscall.ESTALE)) {
			return nameLost // the filer has another file at the name, or none
		}
		if status != fuse.OK {
			return status
		}
		if atime, ok := input.GetATime(); ok {
			wfs.setAtime(input.NodeId, atime)
		}
		out.AttrValid = wfs.attrValidSec
		wfs.setAttrByPbEntry(&out.Attr, input.NodeId, entry, true)
		wfs.applyInMemoryAtime(&out.Attr, input.NodeId)
		return fuse.OK
	}
	if size, ok := input.GetSize(); ok && fh != nil && (fh.dirtyPages.HasWrites() && size < uint64(fh.servedSize()) || (name != "" || size == 0 && fh.baseEntry.Load() == nil) && fh.dirtyMetadata.Load() && !wfs.option.WritebackCache) {
		// The truncation below trims chunks; dirty pages it cannot see. Left
		// alone, pages beyond the new size come back with the next flush and
		// grow the file again, so turn them into chunks first. Runs before
		// the entry locks below: the flush takes its own. It also leaves only
		// the truncate to undo when the file lost its name, and has a new file
		// that is to be emptied go on with one made at its name since.
		ctx := context.Background()
		if size == 0 {
			ctx = withEmptying(ctx)
		}
		if flushStatus := wfs.doFlush(withFlushName(ctx, name, nil), fh, input.Uid, input.Gid, false, metadataFlushTimeout); flushStatus != fuse.OK {
			return flushStatus
		}
		flushed = fh
	}
	// A failure from here on can come after the reply's attributes were
	// recorded: the kernel never gets them and keeps the ones it has. Those
	// of a resize stay unknown until all of it succeeded, and count from then.
	resized := false
	defer func() {
		if code != fuse.OK {
			wfs.distrustKernelAttr(input.NodeId)
		} else if resized {
			wfs.noteKernelAttr(input.NodeId, &out.Attr)
		}
	}()
	var quotaCut *overQuotaCut // a cut made over quota, set under the locks below
	var cut truncateMark
	if fh != nil {
		if _, ok := input.GetSize(); ok && path != "" {
			// A size change is stored before the reply, as it is without an
			// open handle; with the writeback cache only under an NFS export,
			// or over quota, where the close's flush would refuse it.
			// Deferred ahead of the unlocks below so it runs after them: the
			// flush takes these locks itself.
			defer func() {
				if _, ok := input.GetSize(); ok && code == fuse.OK && (quotaCut != nil || !wfs.option.WritebackCache || wfs.option.NfsExport) {
					code = wfs.doFlush(withFlushName(withOverQuotaCut(context.Background(), quotaCut), name, &cut), fh, input.Uid, input.Gid, false, metadataFlushTimeout)
					flushed = fh
				}
			}()
		}
		active := wfs.fhLockTable.AcquireLock("SetAttr", fh.fh, util.ExclusiveLock)
		defer wfs.fhLockTable.ReleaseLock(fh.fh, active)
		if wfs.shuttingDown.Load() {
			return fuse.EIO
		}
		// A size other than zero keeps bytes of the remote object, which a
		// later cache would otherwise install over the new size.
		if size, ok := input.GetSize(); ok && size != 0 {
			if err := fh.cacheRemoteOnlyEntry(cancel); err != nil {
				glog.Errorf("setattr %v size=%v: %v", path, size, err)
				return fuse.EIO
			}
		}
		fh.entryLock.Lock()
		defer fh.entryLock.Unlock()
		// entry is the handle's shared LockedEntry.Entry. Async upload workers
		// mutate its Chunks slice under the LockedEntry lock (AddChunks); hold
		// that same lock so the truncate and FileSize reads below don't tear
		// against a concurrent append. Re-read under the lock in case SetEntry
		// swapped the pointer since maybeReadEntry, so we don't mutate an
		// orphaned entry and lose the update.
		fh.entry.Lock()
		defer fh.entry.Unlock()
		entry = fh.entry.Entry
		if cut.writes = fh.pageWrites.Load(); fh.dirtyMetadata.Load() {
			name = "" // written to since: goes where the file goes
		}
		// The cache may show the object encrypted at the size asked for:
		// nothing to change, as when that showed before it.
		if size, ok := input.GetSize(); ok && size != 0 && isSSEAtSize(nil, entry, size) {
			input.Valid &^= fuse.FATTR_SIZE
		}
	}

	wormEnforced, _ := wfs.wormEnforcedForEntry(path, entry)
	if wormEnforced {
		return fuse.EPERM
	}
	if _, ok := input.GetSize(); ok && fh != nil && path != "" && wfs.IsOverQuotaWithUncommitted() {
		// Over quota, the flush stores a cut but not the handle's other
		// unstored changes: refused before anything is cut.
		if fh.dirtyMetadata.Load() || fh.dirtyPages.HasPendingUploads() {
			return fuse.Status(syscall.ENOSPC)
		}
		quotaCut = &overQuotaCut{}
	}

	if size, ok := input.GetSize(); ok {
		var grown uint64
		if grown, status = wfs.resizeEntry(ctx, input.NodeId, path, fh, entry, size); status != fuse.OK {
			return status
		}
		// The writes that fill the range will not grow the file, so they
		// charge nothing; the growth is counted here or the quota never
		// sees it. Matches Write and Fallocate.
		wfs.AddUncommittedBytes(int64(grown))
		if fh != nil {
			cut.former = fh.former.Swap(nil)
			fh.changedHere()
		}
	}

	input = withPeersMode(input, was, entry)
	modeBefore := entry.GetAttributes().GetFileMode()
	if code := wfs.applySetAttr(path, input, entry); code != fuse.OK {
		return code
	}
	if atime, ok := input.GetATime(); ok {
		wfs.setAtime(input.NodeId, atime)
	}

	out.AttrValid = wfs.attrValidSec
	size, includeSize := input.GetSize()
	if includeSize {
		out.Attr.Size = size
	}
	wfs.setAttrByPbEntry(&out.Attr, input.NodeId, entry, !includeSize)
	wfs.applyInMemoryAtime(&out.Attr, input.NodeId)
	applyUnlinkedNlink(&out.Attr, path)
	if includeSize {
		// The flush or the save of the new size comes after the handle's
		// locks: an open meanwhile serves it, and the kernel has the old one.
		wfs.distrustKernelReply(input.NodeId, began)
		resized = true
	}

	if fh != nil {
		fh.pendingAttrs |= input.Valid & (fuse.FATTR_MODE | fuse.FATTR_UID | fuse.FATTR_GID | fuse.FATTR_MTIME)
		if input.Valid&fuse.FATTR_MODE != 0 && !modeSentAlong(input, modeBefore, entry.GetAttributes().GetFileMode()) {
			fh.markBase(func(m *baseMark) { m.chmod = true })
		}
		if input.Valid&(fuse.FATTR_MTIME|fuse.FATTR_MTIME_NOW) == fuse.FATTR_MTIME {
			fh.pendingAttrs |= pendingMtimeSet
		}
		fh.attrChanges++
		if entry.GetAttributes().GetFileMode() != modeBefore {
			// a chown that cleared the set-id bits
			fh.pendingAttrs |= fuse.FATTR_MODE
		}
		fh.dirtyMetadata.Store(true)
		if includeSize {
			fh.dirtyContent = true
			if quotaCut != nil {
				quotaCut.writes, quotaCut.size = fh.pageWrites.Load(), size
			}
		}
		cut.attrs = fh.attrChanges
		return fuse.OK
	}
	// A directory removed while open: an entry with a name and no handle was
	// saved above. The remembered entry is all there is to update.
	wfs.updateRemovedDir(input.NodeId, entry)
	return fuse.OK

}

// resizeEntry makes entry size bytes long. fh is the open handle entry belongs
// to; without one entry is a copy that is saved by path. grown is the growth
// the caller charges to the quota once the size is kept.
func (wfs *WFS) resizeEntry(ctx context.Context, inode uint64, path util.FullPath, fh *FileHandle, entry *filer_pb.Entry, size uint64) (grown uint64, code fuse.Status) {
	if fh != nil && fh.sseStage != nil {
		return 0, fuse.ENOTSUP
	}
	glog.V(4).Infof("%v setattr set size=%v chunks=%d", path, size, len(entry.GetChunks()))
	// Cutting an S3 object's ciphertext, or padding it with plain zeros,
	// corrupts it: S3 keeps the key metadata. Size 0 drops the
	// encryption with the content.
	if size != 0 && entry.SSEType() != filer_pb.SSEType_NONE {
		return 0, fuse.ENOTSUP
	}
	// Refused before anything changes: the flush would refuse it after.
	if current := filer.FileSize(entry); size > current && wfs.isOverQuotaAfter(size-current) {
		return 0, fuse.Status(syscall.ENOSPC)
	}
	// Invalidate the open-mtime cache so the next Open does not set
	// FOPEN_KEEP_CACHE with stale kernel page cache data.
	wfs.invalidateOpenMtimeCache(inode)
	// Content inside the entry is cut to the new size, or stored as a
	// chunk when the file grows past it.
	if chunked, err := resizeInlineContent(entry, size, time.Now().UnixNano(), wfs.option.ChunkSizeLimit, wfs.saveDataAsChunk(path)); err != nil {
		glog.Errorf("setattr %v size=%v: %v", path, size, err)
		return 0, writeErrorToFuseStatus(err)
	} else if chunked && fh != nil {
		fh.wfs.readAuth.Track(fh.FullPath(), entry.Chunks)
		fh.entryChunkGroup.SetChunks(entry.Chunks)
	}
	oldFileSize := filer.FileSize(entry)
	if size < oldFileSize {
		// A manifest the cut goes through is cut as the chunks it holds.
		cut, expanded, err := wfs.cutThroughManifests(ctx, path, entry.GetChunks(), int64(size))
		if err != nil {
			if ctx.Err() != nil {
				return 0, fuse.EINTR
			}
			glog.Warningf("%v truncate to %d: %v", path, size, err)
			return 0, fuse.EIO
		}
		if fh != nil {
			fh.noteTruncate(size)
			if expanded {
				// Its chunks are not in the handle's base: a merge would take
				// them for writes of this handle and put back the ones a
				// peer's truncate dropped. Like a rewrite, they cannot go over
				// a peer's chunk change.
				fh.noteRewrite()
			}
		}
		chunks := filer.CutChunksAt(cut, int64(size))
		// set the new chunks and reset entry cache
		entry.Chunks = chunks
		if fh != nil {
			fh.wfs.readAuth.Track(fh.FullPath(), chunks)
			fh.entryChunkGroup.SetChunks(chunks)
		}
	}
	if size > oldFileSize && fh != nil {
		fh.noteGrow(size)
	}
	truncNow := time.Now()
	entry.Attributes.Mtime = truncNow.Unix()
	entry.Attributes.MtimeNs = int32(truncNow.Nanosecond())
	entry.Attributes.FileSize = size
	if size == 0 {
		entry.MarkRemoteCut()
		entry.ClearSSE()
		if fh != nil {
			fh.entry.sseCheck = sync.Once{}
		}
	}
	if size != oldFileSize {
		filer.ResetResizedDigest(entry)
	}
	if size > oldFileSize {
		grown = size - oldFileSize
	}
	return grown, fuse.OK
}

func retainSetAttr(input *fuse.SetAttrIn, live, acked *filer_pb.Entry) {
	if _, ok := input.GetMode(); ok {
		live.Attributes.FileMode = chmod(live.Attributes.FileMode, acked.Attributes.FileMode)
		live.WormEnforcedAtTsNs = acked.WormEnforcedAtTsNs
		retainXAttr(live, acked, accessACLKey)
	}
	_, uidSet := input.GetUID()
	_, gidSet := input.GetGID()
	if uidSet {
		live.Attributes.Uid = acked.Attributes.Uid
	}
	if gidSet {
		live.Attributes.Gid = acked.Attributes.Gid
	}
	if (uidSet || gidSet) && chownKillsSetId(runtime.GOOS, input.Caller.Uid, live.IsDirectory) {
		live.Attributes.FileMode &^= 0o6000
	}
	if _, ok := input.GetMTime(); ok {
		live.Attributes.Mtime, live.Attributes.MtimeNs = acked.Attributes.Mtime, acked.Attributes.MtimeNs
	}
	retainCtime(live, acked)
}

// retainCtime gives live the ctime of acked, unless a write has set a later one.
func retainCtime(live, acked *filer_pb.Entry) {
	a := acked.GetAttributes()
	if changedBefore(live, time.Unix(a.GetCtime(), int64(a.GetCtimeNs()))) {
		live.Attributes.Ctime, live.Attributes.CtimeNs = a.Ctime, a.CtimeNs
	}
}

// chownKillsSetId reports whether the mount clears the SUID and SGID bits on a
// chown. Linux sends the cleared mode with the chown itself, since the mount
// does not handle killpriv. Elsewhere a caller other than root clears them,
// except on a directory. input.Uid is the new owner; the caller is
// input.Caller.Uid.
func chownKillsSetId(goos string, callerUid uint32, isDirectory bool) bool {
	return goos != "linux" && callerUid != 0 && !isDirectory
}

func (wfs *WFS) applySetAttr(path util.FullPath, input *fuse.SetAttrIn, entry *filer_pb.Entry) fuse.Status {
	wormEnforced, wormEnabled := wfs.wormEnforcedForEntry(path, entry)
	if wormEnforced {
		return fuse.EPERM
	}
	if mode, ok := input.GetMode(); ok {
		// commit the file to worm when it is set to readonly at the first time
		if entry.WormEnforcedAtTsNs == 0 && wormEnabled && !hasWritePermission(mode) {
			entry.WormEnforcedAtTsNs = time.Now().UnixNano()
		}

		// glog.V(4).Infof("setAttr mode %o", mode)
		was := entry.Attributes.FileMode
		entry.Attributes.FileMode = chmod(was, mode)
		if !modeSentAlong(input, was, entry.Attributes.FileMode) {
			chmodACL(entry)
		}
		if input.NodeId == 1 {
			wfs.option.MountMode = os.FileMode(chmod(uint32(wfs.option.MountMode), mode))
		}
	}

	ownerChanged := false
	if uid, ok := input.GetUID(); ok {
		entry.Attributes.Uid = uid
		ownerChanged = true
		if input.NodeId == 1 {
			wfs.option.MountUid = uid
		}
	}

	if gid, ok := input.GetGID(); ok {
		entry.Attributes.Gid = gid
		ownerChanged = true
		if input.NodeId == 1 {
			wfs.option.MountGid = gid
		}
	}

	if ownerChanged && chownKillsSetId(runtime.GOOS, input.Caller.Uid, entry.IsDirectory) {
		entry.Attributes.FileMode &^= 0o6000
	}

	if mtime, ok := input.GetMTime(); ok {
		entry.Attributes.Mtime = mtime.Unix()
		entry.Attributes.MtimeNs = int32(mtime.Nanosecond())
	}

	stampCtime(entry)
	return fuse.OK
}

// stampCtime sets the ctime, which POSIX wants on any metadata change.
func stampCtime(entry *filer_pb.Entry) {
	now := time.Now()
	entry.Attributes.Ctime = now.Unix()
	entry.Attributes.CtimeNs = int32(now.Nanosecond())
}

// clearsSetID reports whether mode is was, or was without set-ID bits: what a write
// or a chown leaves, which is no chmod.
func clearsSetID(was, mode uint32) bool {
	return mode&^was == 0 && was&^mode&^0o6000 == 0
}

// modeSentAlong reports whether the mode of input is no chmod: Linux sends the one that
// a chown or a truncate leaves with it.
func modeSentAlong(input *fuse.SetAttrIn, was, mode uint32) bool {
	return input.Valid&(fuse.FATTR_UID|fuse.FATTR_GID|fuse.FATTR_SIZE) != 0 && clearsSetID(was, mode)
}

// modeOf returns the mode of entry, which is fh's if that is not nil.
func modeOf(fh *FileHandle, entry *filer_pb.Entry) uint32 {
	if fh != nil {
		fh.entry.RLock()
		defer fh.entry.RUnlock()
		entry = fh.entry.Entry
	}
	return entry.GetAttributes().GetFileMode()
}

// withPeersMode returns input for entry, which may have a peer's mode in place of was:
// a mode that was sent along only takes the set-ID bits from it.
func withPeersMode(input *fuse.SetAttrIn, was uint32, entry *filer_pb.Entry) *fuse.SetAttrIn {
	mode, ok := input.GetMode()
	if mode = chmod(was, mode); !ok || !modeSentAlong(input, was, mode) {
		return input
	}
	settled := *input
	settled.Mode = entry.GetAttributes().GetFileMode() &^ (was &^ mode)
	return &settled
}

func (wfs *WFS) setRootAttr(out *fuse.AttrOut) {
	// To the nanosecond: to an NFS client, two changes at the same time are one.
	now := time.Now()
	sec, nsec := uint64(now.Unix()), uint32(now.Nanosecond())
	out.AttrValid = 119
	out.Ino = 1
	setBlksize(&out.Attr, blockSize)
	out.Uid = wfs.option.MountUid
	out.Gid = wfs.option.MountGid
	out.Mtime, out.Mtimensec = sec, nsec
	out.Ctime, out.Ctimensec = sec, nsec
	out.Atime, out.Atimensec = sec, nsec
	out.Mode = toSyscallType(os.ModeDir) | uint32(wfs.option.MountMode)
	out.Nlink = 2
}

func (wfs *WFS) setAttrByPbEntry(out *fuse.Attr, inode uint64, entry *filer_pb.Entry, calculateSize bool) {
	out.Ino = inode
	setBlksize(out, blockSize)
	if entry == nil {
		return
	}
	if calculateSize {
		out.Size = filer.FileSize(entry)
	}
	if entry.FileMode()&os.ModeSymlink != 0 {
		out.Size = uint64(len(entry.Attributes.SymlinkTarget))
	}
	out.Blocks = (out.Size + blockSize - 1) / blockSize
	out.Mtime = uint64(entry.Attributes.Mtime)
	out.Mtimensec = uint32(entry.Attributes.MtimeNs)
	ctime, ctimeNs := filer.CtimeOf(entry.Attributes)
	out.Ctime = uint64(ctime)
	out.Ctimensec = uint32(ctimeNs)
	out.Atime = uint64(entry.Attributes.Mtime)
	out.Atimensec = uint32(entry.Attributes.MtimeNs)
	// In-memory atime overlay is applied by the caller via applyInMemoryAtime.
	out.Mode = toSyscallMode(os.FileMode(entry.Attributes.FileMode))
	if entry.IsDirectory {
		out.Nlink = 2
	} else if entry.HardLinkCounter > 0 {
		out.Nlink = uint32(entry.HardLinkCounter)
	} else {
		out.Nlink = 1
	}
	out.Uid = entry.Attributes.Uid
	out.Gid = entry.Attributes.Gid
	out.Rdev = entry.Attributes.Rdev
	wfs.noteKernelAttr(inode, out)
}

func (wfs *WFS) setAttrByFilerEntry(out *fuse.Attr, inode uint64, entry *filer.Entry) {
	out.Ino = inode
	out.Size = entry.FileSize
	if entry.Mode&os.ModeSymlink != 0 {
		out.Size = uint64(len(entry.SymlinkTarget))
	}
	out.Blocks = (out.Size + blockSize - 1) / blockSize
	setBlksize(out, blockSize)
	out.Atime = uint64(entry.Attr.Mtime.Unix())
	out.Atimensec = uint32(entry.Attr.Mtime.Nanosecond())
	out.Mtime = uint64(entry.Attr.Mtime.Unix())
	out.Mtimensec = uint32(entry.Attr.Mtime.Nanosecond())
	ctime := entry.CtimeOrMtime()
	out.Ctime = uint64(ctime.Unix())
	out.Ctimensec = uint32(ctime.Nanosecond())
	out.Mode = toSyscallMode(entry.Attr.Mode)
	if entry.IsDirectory() {
		out.Nlink = 2
	} else if entry.HardLinkCounter > 0 {
		out.Nlink = uint32(entry.HardLinkCounter)
	} else {
		out.Nlink = 1
	}
	out.Uid = entry.Attr.Uid
	out.Gid = entry.Attr.Gid
	out.Rdev = entry.Attr.Rdev
	wfs.noteKernelAttr(inode, out)
}

func (wfs *WFS) outputPbEntry(out *fuse.EntryOut, inode uint64, entry *filer_pb.Entry) {
	out.NodeId = inode
	out.Generation = 1
	out.EntryValid = wfs.entryValidSec
	out.AttrValid = wfs.attrValidSec
	wfs.setAttrByPbEntry(&out.Attr, inode, entry, true)
}

func (wfs *WFS) outputFilerEntry(out *fuse.EntryOut, inode uint64, entry *filer.Entry) {
	out.NodeId = inode
	out.Generation = 1
	out.EntryValid = wfs.entryValidSec
	out.AttrValid = wfs.attrValidSec
	wfs.setAttrByFilerEntry(&out.Attr, inode, entry)
}

// touchDirMtimeCtimeBest sets a directory's mtime and ctime to now after an
// entry in it was created or removed, as POSIX requires. With -writebackCache
// they stay in an in-memory overlay (setDirMtime), avoiding LevelDB reads and
// writes. Otherwise they are saved to the filer in the background (dirTimes),
// and the mount shows them meanwhile (dirMtimeOverlay).
func (wfs *WFS) touchDirMtimeCtimeBest(dirPath util.FullPath) {
	wfs.touchDirFor(dirPath, nil)
}

// touchDirFor is touchDirMtimeCtimeBest for the create of the open file fh, or
// with nil for a change that is on the filer already. With a filer that does
// not run a rename again (renameRunsAgain), nothing is left to save by the time
// other mounts can act on the change: once the operation returns, or for a file
// whose entry the filer gets at its first flush, once that does (awaitDirSaved).
func (wfs *WFS) touchDirFor(dirPath util.FullPath, fh *FileHandle) {
	// The kernel holds the directory an operation changes an entry of, so the
	// table knows it unless a rename moved it meanwhile.
	inodes := wfs.inodeToPath.InodesOf(dirPath)
	if len(inodes) == 0 {
		return
	}
	if len(inodes) > 1 {
		// The kernel drops what it keeps of the directory only for the inode
		// the operation came by. Not waited for, as in invalidateKernelEntrySoon.
		go wfs.invalidateKernelListingsOf(inodes)
	}
	now := time.Now()
	if wfs.option.NfsExport {
		now = now.Round(0) // compared as shown, also when the clock was set back
		// A peer's change can show a time from a clock ahead (touchDirForPeer).
		// Kept past the save, for the next change to move past it as well.
		if shown, ok := wfs.shownDirTime(inodes[0]); ok && !now.After(shown) {
			now = shown.Add(time.Nanosecond)
			wfs.setDirMtime(inodes[0], now)
		}
	}
	if wfs.option.WritebackCache {
		for _, inode := range inodes {
			wfs.setDirMtime(inode, now)
		}
		return
	}
	inode := inodes[0]
	if string(dirPath) == wfs.option.FilerMountRootPath {
		return // its times are the mount's own (setRootAttr), and never saved
	}
	switch {
	case wfs.dirTimes == nil:
		// A WFS not made by NewSeaweedFileSystem has no background saves.
	case wfs.renameRunsAgain():
		if wfs.dirTimes.touch(inode, dirPath, now) {
			return
		}
	case fh != nil:
		if saved := wfs.dirTimes.touchNow(inode, dirPath, now); saved != nil {
			fh.dirSaved.Store(saved)
			return
		}
	}
	wfs.saveDirTimes(inode, dirPath, now)
}

// dirTimesCurrent is the status of a directory times save that found nothing
// to save.
const dirTimesCurrent = fuse.Status(syscall.EALREADY)

// saveDirTimes saves t as the mtime and ctime of the directory inode on the
// filer, unless the directory changed at t or later (changedBefore). path is
// the directory's name at t, for a directory the kernel forgot since. The save
// holds the directory's publication lock and is conditional on the entry it
// was made from, like a chmod's: when another change replaced the entry
// meanwhile, the filer's entry is read and the rule applied to it, up to three
// times (saveEntryAttributes), and a stale copy is never written back. Errors
// are not retried: callers ignore the outcome, and retrying a write conflict
// on a directory many writers share only adds to the conflicts. The mount
// keeps showing times it did not save, as with -writebackCache, unless a
// later change superseded them or the directory is gone.
func (wfs *WFS) saveDirTimes(inode uint64, path util.FullPath, t time.Time) {
	ctx := context.Background()
	unlock := func() {}
	keep := true
	defer func() {
		unlock()
		if keep && wfs.inodeToPath.HasInode(inode) {
			wfs.setDirMtime(inode, t)
		}
	}()
	current, _, entry, status := wfs.maybeReadEntry(ctx, inode)
	switch {
	case status == fuse.OK && current == "":
		keep = false // removed, still open: Rmdir kept its times
		return
	case status == fuse.OK:
		if current, _, entry, unlock, status = wfs.lockNodePublication(ctx, inode, current, nil, entry); status != fuse.OK {
			return
		}
		if current == "" {
			keep = false
			return
		}
		path = current
	case wfs.inodeToPath.HasInode(inode):
		return // the filer failed, or the kernel holds it under a name that went
	default:
		// The kernel forgot the directory: it goes by the name it had, while
		// that still names it. A rename may have put another one there.
		unlock = wfs.lockMetadataPublication(path)
		if entry, _, status = wfs.maybeLoadEntry(ctx, path); status != fuse.OK {
			return
		}
		if dir, _ := path.DirAndName(); !sameFile(inode, path, filer.FromPbEntry(dir, entry)) {
			return
		}
	}
	// The mount root reports its own times (setRootAttr), and maybeLoadEntry
	// synthesizes its entry from the mount options instead of reading the
	// filer. Saving that entry would replace the real directory on the filer,
	// dropping what only the filer holds: its extended attributes and, when the
	// root is a bucket, the bucket's quota and the settings S3 keeps on it.
	// The filer would refuse the made-up parents of what the token grants.
	if string(path) == wfs.option.FilerMountRootPath || wfs.parents.Load().has(path) || !entry.GetIsDirectory() {
		keep = false
		return
	}
	// The cached entry first, the filer's after a refused comparison.
	_, status = wfs.saveEntryAttributes(ctx, path, entry, 0, func(next *filer_pb.Entry) fuse.Status {
		if !changedBefore(next, t) {
			return dirTimesCurrent
		}
		next.Attributes.Mtime, next.Attributes.MtimeNs = t.Unix(), int32(t.Nanosecond())
		next.Attributes.Ctime, next.Attributes.CtimeNs = t.Unix(), int32(t.Nanosecond())
		return fuse.OK
	}, func(live, acked *filer_pb.Entry) {})
	if status == fuse.OK || status == dirTimesCurrent {
		keep = false
		return
	}
	glog.V(1).Infof("save times of directory %s: %v", path, status)
}

// saveDirTimesHeld is saveDirTimes for the background saves. It holds the
// directory, and those above it, against a rename, as a create in it does: on a
// store with transactions a save while the filer moves the directory makes one
// of the two fail, and the lookup of the save could list the directory under
// its new name before the filer has committed the move.
func (wfs *WFS) saveDirTimesHeld(inode uint64, path util.FullPath, t time.Time) {
	_, unlock, status := wfs.lockCreateDir(inode, "")
	for status == fuse.EAGAIN { // renamed again and again meanwhile
		_, unlock, status = wfs.lockCreateDir(inode, "")
	}
	if status != fuse.OK { // the kernel forgot it: held by the name it had
		unlock, _ = filer.LockEntryPaths(wfs.dirRenameTable(), "Save times", "", path.Child(""))
	}
	defer unlock()
	wfs.saveDirTimes(inode, path, t)
}

// changedBefore reports whether the entry records no change at t or later: its
// ctime, or its mtime when it has no ctime, is before t. A later change of the
// directory, by this mount or another, wins over one at t: a create or remove
// there set times as late already, and an explicit mtime, as tar and rsync -a
// set after filling a directory, must not be replaced by the time of a change
// made before it.
func changedBefore(entry *filer_pb.Entry, t time.Time) bool {
	attr := entry.GetAttributes()
	if attr == nil {
		return false
	}
	sec, nsec := filer.CtimeOf(attr)
	return t.After(time.Unix(sec, int64(nsec)))
}

// dirMtimeOverlay is the time of the latest change in the directory inode the
// mount shows over its entry: kept in memory with -writebackCache or when its
// save failed, otherwise until its save ends.
func (wfs *WFS) dirMtimeOverlay(inode uint64) (t time.Time, ok bool) {
	for _, same := range wfs.inodeToPath.SameDirectory(inode) {
		if kept, found := wfs.inodeMtimeOverlay(same); found && (!ok || kept.After(t)) {
			t, ok = kept, true
		}
	}
	if wfs.option.NfsExport {
		if path, status := wfs.inodeToPath.GetPath(inode); status == fuse.OK {
			wfs.dirMtimeMu.Lock()
			kept, found := wfs.peerDirTimes[path]
			wfs.dirMtimeMu.Unlock()
			if found && (!ok || kept.After(t)) {
				t, ok = kept, true
			}
		}
	}
	return t, ok
}

// shownDirTime is dirMtimeOverlay, and no earlier than dirTimesFrom. That one is
// no change of the directory, so it is not for what gets saved.
func (wfs *WFS) shownDirTime(inode uint64) (t time.Time, ok bool) {
	t, ok = wfs.dirMtimeOverlay(inode)
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	if wfs.dirTimesFrom.After(t) {
		return wfs.dirTimesFrom, true
	}
	return t, ok
}

// startDirTimes sets dirTimesFrom, once, before the mount serves requests.
func (wfs *WFS) startDirTimes() {
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	if wfs.option.NfsExport && wfs.dirTimesFrom.IsZero() {
		wfs.dirTimesFrom = time.Now().Round(0)
	}
}

// inodeMtimeOverlay is dirMtimeOverlay for the changes noted for this inode, of
// the several a directory can have.
func (wfs *WFS) inodeMtimeOverlay(inode uint64) (t time.Time, ok bool) {
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	return wfs.inodeMtimeOverlayLocked(inode)
}

func (wfs *WFS) inodeMtimeOverlayLocked(inode uint64) (t time.Time, ok bool) {
	// The save first: a failed one keeps its time below before it ends.
	if wfs.dirTimes != nil {
		t, ok = wfs.dirTimes.latest(inode)
	}
	kept, found := wfs.dirMtimeMap[inode]
	if found && (!ok || kept.After(t)) {
		t, ok = kept, true
	}
	return t, ok
}

// keepDirMtime gives a directory the mtime the mount shows for it
// (dirMtimeOverlay) in the entry an attribute change saves, before a SetAttr
// sets its own mtime, if any, over it: the ctime of the change hides the
// overlay from then on, and makes the save in the background skip the
// directory.
func (wfs *WFS) keepDirMtime(inode uint64, entry *filer_pb.Entry) {
	if !entry.GetIsDirectory() {
		return
	}
	if t, ok := wfs.dirMtimeOverlay(inode); ok && changedBefore(entry, t) {
		entry.Attributes.Mtime, entry.Attributes.MtimeNs = t.Unix(), int32(t.Nanosecond())
	}
}

const dirMtimeMapMaxSize = 8192

func (wfs *WFS) setDirMtime(inode uint64, t time.Time) {
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	wfs.setDirMtimeLocked(inode, t)
}

func (wfs *WFS) setDirMtimeLocked(inode uint64, t time.Time) {
	if wfs.dirMtimeMap == nil {
		wfs.dirMtimeMap = make(map[uint64]time.Time)
	}
	makeRoomForDirTime(wfs, wfs.dirMtimeMap, inode)
	keepDirTime(wfs.dirMtimeMap, inode, t)
}

// makeRoomForDirTime drops the oldest times of a full map with -nfsExport. An
// NFS client can have a listing from before one of these changes, so from then
// on no directory shows a time before them. They go many at once, because each
// time clients list the directories without a later change again.
func makeRoomForDirTime[K comparable](wfs *WFS, times map[K]time.Time, key K) {
	if _, found := times[key]; found || !wfs.option.NfsExport || len(times) < dirMtimeMapMaxSize {
		return
	}
	last := slices.SortedFunc(maps.Values(times), time.Time.Compare)[len(times)/4]
	maps.DeleteFunc(times, func(_ K, t time.Time) bool { return !t.After(last) })
	if last.After(wfs.dirTimesFrom) {
		wfs.dirTimesFrom = last
	}
}

func keepDirTime[K comparable](times map[K]time.Time, key K, t time.Time) {
	kept, found := times[key]
	if found && !t.After(kept) {
		return // a later time is kept already, as when saves fail out of order
	}
	if !found && len(times) >= dirMtimeMapMaxSize {
		for k := range times {
			delete(times, k)
			break
		}
	}
	times[key] = t
}

// touchDirForPeer moves the times of a directory in which another client added
// or removed a name, by the event at tsNs. An NFS client keeps a listing until
// the directory's times move, and the filer moves them for no such change. They
// are not saved: every mount that exports the directory would write them.
func (wfs *WFS) touchDirForPeer(dirPath util.FullPath, tsNs int64) {
	now := time.Now().Round(0)
	// The times to move past can be from the filer's clock, and that be ahead.
	if at := time.Unix(0, tsNs); at.After(now) {
		now = at
	}
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	// A rename made here is applied ahead of the events before it.
	names := []util.FullPath{dirPath}
	for _, rename := range wfs.movedDirs {
		if rename.from == dirPath && rename.tsNs > tsNs {
			dirPath, tsNs = rename.to, rename.tsNs
			names = append(names, dirPath)
		}
	}
	renamed := len(names) > 1
	// The time shown can be from a clock ahead of this change's. Until the
	// rename has moved it, it is that of an earlier name.
	shown := wfs.dirTimesFrom
	var inodes []uint64
	for _, name := range names {
		if kept := wfs.peerDirTimes[name]; kept.After(shown) {
			shown = kept
		}
		inodes = wfs.inodeToPath.InodesOf(name)
		for _, inode := range inodes {
			if kept, _ := wfs.inodeMtimeOverlayLocked(inode); kept.After(shown) {
				shown = kept
			}
		}
	}
	if !now.After(shown) {
		now = shown.Add(time.Nanosecond)
	}
	for _, inode := range inodes {
		wfs.setDirMtimeLocked(inode, now)
	}
	if len(inodes) > 0 && !renamed {
		return
	}
	// The kernel forgot the directory, or never asked for it. An NFS client can
	// have its listing all the same. Or the rename is noted and its inode not
	// moved yet: the new name can still be that of the directory it replaces.
	if wfs.peerDirTimes == nil {
		wfs.peerDirTimes = make(map[util.FullPath]time.Time)
	}
	makeRoomForDirTime(wfs, wfs.peerDirTimes, dirPath)
	keepDirTime(wfs.peerDirTimes, dirPath, now)
}

const dirRenamesMaxSize = 1024

// dirRename is a rename of a directory, at the log position tsNs.
type dirRename struct {
	from, to util.FullPath
	tsNs     int64
}

// noteDirRename is for a rename applied here ahead of the events before it,
// which come for the old name (touchDirForPeer). Call it before movePeerDirTime.
func (wfs *WFS) noteDirRename(from, to util.FullPath, tsNs int64) {
	if !wfs.option.NfsExport || tsNs == 0 {
		return
	}
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	if len(wfs.movedDirs) >= dirRenamesMaxSize {
		wfs.movedDirs = slices.Delete(wfs.movedDirs, 0, dirRenamesMaxSize/4)
	}
	wfs.movedDirs = append(wfs.movedDirs, dirRename{from: from, to: to, tsNs: tsNs})
}

// movePeerDirTime is for a renamed directory. Those below it have events of
// their own.
func (wfs *WFS) movePeerDirTime(from, to util.FullPath) {
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	wfs.movePeerDirTimeLocked(from, to)
}

// movePeerDirTimesBelow is for a renamed directory when the events of those
// below it are lost. The known ones are moved, or left, one by one.
func (wfs *WFS) movePeerDirTimesBelow(from, to util.FullPath, known map[util.FullPath]pathBelow) {
	wfs.dirMtimeMu.Lock()
	defer wfs.dirMtimeMu.Unlock()
	for _, path := range slices.Collect(maps.Keys(wfs.peerDirTimes)) {
		if _, found := known[path]; !found && path.IsUnder(from) {
			wfs.movePeerDirTimeLocked(path, to+path[len(from):])
		}
	}
}

func (wfs *WFS) movePeerDirTimeLocked(from, to util.FullPath) {
	if t, found := wfs.peerDirTimes[from]; found {
		delete(wfs.peerDirTimes, from)
		keepDirTime(wfs.peerDirTimes, to, t)
	}
}

// applyInMemoryDirMtime overlays the in-memory mtime/ctime onto fuse.Attr
// for directories that had recent child mutations, unless the attributes
// record a change at that time or later (changedBefore).
func (wfs *WFS) applyInMemoryDirMtime(out *fuse.Attr, inode uint64) {
	t, ok := wfs.shownDirTime(inode)
	// out.Ctime is the entry's ctime, or its mtime when it has none
	if !ok || !t.After(time.Unix(int64(out.Ctime), int64(out.Ctimensec))) {
		return
	}
	sec, nsec := uint64(t.Unix()), uint32(t.Nanosecond())
	out.Mtime, out.Mtimensec = sec, nsec
	out.Ctime, out.Ctimensec = sec, nsec
}

const atimeMapMaxSize = 8192

// setAtime stores an in-memory atime for an inode. The map is bounded;
// when full, a random entry is evicted.
func (wfs *WFS) setAtime(inode uint64, t time.Time) {
	wfs.atimeMu.Lock()
	defer wfs.atimeMu.Unlock()
	if len(wfs.atimeMap) >= atimeMapMaxSize {
		// evict one random entry
		for k := range wfs.atimeMap {
			delete(wfs.atimeMap, k)
			break
		}
	}
	wfs.atimeMap[inode] = t
}

// applyInMemoryAtime overlays the in-memory atime onto a fuse.Attr if present.
// forgetInMemoryTimes drops the overlays for an inode. All these maps are keyed
// by inode and inodes are derived from the path, so a delete and recreate can
// hand the same number to a different file — which would then inherit the
// previous one's access or modification time, or a removed directory's entry.
func (wfs *WFS) forgetInMemoryTimes(inode uint64) {
	wfs.atimeMu.Lock()
	delete(wfs.atimeMap, inode)
	wfs.atimeMu.Unlock()

	// An NFS client that comes back to the directory must not find the times from
	// before a change. A later directory with the number has later times itself.
	if !wfs.option.NfsExport {
		wfs.dirMtimeMu.Lock()
		delete(wfs.dirMtimeMap, inode)
		wfs.dirMtimeMu.Unlock()
	}

	wfs.removedDirMu.Lock()
	delete(wfs.removedDirs, inode)
	wfs.removedDirMu.Unlock()
}

// rememberRemovedDir keeps the last-known entry of a directory removed while
// the kernel still references its inode. A directory has no file handle to
// live on through, so this is what serves fstat/fchmod/f*xattr on a still-open
// descriptor until the final forget. Mutations replace the stored entry wholesale
// (updateRemovedDir).
//
// The final forget's cleanup cannot miss an insert: Rmdir inserts inside
// RemovePath's callback, under the same inode table lock the forget releases
// under, and an update runs inside a request whose open descriptor keeps the
// kernel from issuing that forget at all.
func (wfs *WFS) rememberRemovedDir(inode uint64, entry *filer_pb.Entry) {
	wfs.removedDirMu.Lock()
	if wfs.removedDirs == nil {
		wfs.removedDirs = make(map[uint64]*filer_pb.Entry)
	}
	wfs.removedDirs[inode] = entry
	wfs.removedDirMu.Unlock()
}

// updateRemovedDir publishes a change of the entry of a removed directory, unless
// a later directory at its name was found or removed since the entry was read.
func (wfs *WFS) updateRemovedDir(inode uint64, entry *filer_pb.Entry) {
	wfs.removedDirMu.Lock()
	defer wfs.removedDirMu.Unlock()
	if known := wfs.removedDirs[inode]; known != nil && known.GetAttributes().GetInode() == entry.GetAttributes().GetInode() {
		wfs.removedDirs[inode] = entry
	}
}

// noteRemovedDir remembers a directory that another client removed at tsNs, before
// the cache stops having it. Its inode keeps the name, by which nothing is found
// any more, but a program here can have the directory open (see openRemovedDir).
func (wfs *WFS) noteRemovedDir(dir util.FullPath, entry *filer_pb.Entry, tsNs int64) {
	if entry.GetAttributes() == nil {
		return
	}
	entry = proto.Clone(entry).(*filer_pb.Entry)
	wfs.mapPbIdFromFilerToLocal(entry)
	wfs.inodeToPath.NoteRemoved(dir, entry, tsNs, func(inode uint64) { wfs.rememberRemovedDir(inode, entry) })
}

// foundDirAgain drops what noteRemovedDir remembered for an inode: a lookup, a
// listing or a mkdir has a directory at its name now. If that is the removed one,
// it is remembered, with what was changed in it since. removed is nil also when
// the name was noted too long ago.
func (wfs *WFS) foundDirAgain(inode, fileInode uint64, removed *filer_pb.Entry) {
	if known := wfs.removedDirEntry(inode); fileInode != 0 && known.GetAttributes().GetInode() == fileInode {
		return
	}
	if removed != nil {
		wfs.rememberRemovedDir(inode, removed)
		return
	}
	wfs.removedDirMu.Lock()
	delete(wfs.removedDirs, inode)
	wfs.removedDirMu.Unlock()
}

// openRemovedDir returns the entry of the directory that another client removed
// from path while a program here has it open, and nil for any other inode. The
// kernel asks for the attributes also before it looks up or removes a name in
// the directory. On ESTALE, which has a call by path find that the name is gone,
// one that goes by the open directory fails: two clients that run rm -rf on the
// same tree would both give up on what the other has just removed, and leave
// the directories above it.
func (wfs *WFS) openRemovedDir(ctx context.Context, inode uint64, path util.FullPath) *filer_pb.Entry {
	if wfs.dhMap == nil || !wfs.dhMap.hasOpen(inode) {
		return nil
	}
	// The filer can say that the name is gone before the event says how.
	for start := time.Now(); ; {
		now, _ := wfs.inodeToPath.GetPath(inode) // before a removal by this mount is remembered
		if entry := wfs.removedDirAt(inode, path); entry != nil {
			return entry
		}
		if now != path || time.Since(start) > lostNameWait {
			return nil // it was renamed, or nothing tells
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// removedDirAt returns the entry of the directory inode if it was removed from path.
func (wfs *WFS) removedDirAt(inode uint64, path util.FullPath) *filer_pb.Entry {
	if entry := wfs.removedDirEntry(inode); entry != nil {
		if wfs.inodeToPath.IsOtherDirectory(inode, entry.GetAttributes().GetInode()) {
			return nil
		}
		return entry
	}
	wfs.inodeToPath.RemovedFrom(path, inode, func(entry *filer_pb.Entry) {
		if wfs.removedDirEntry(inode) == nil { // else noted or changed since
			wfs.rememberRemovedDir(inode, entry)
		}
	})
	return wfs.removedDirEntry(inode)
}

// mayMakeNameIn refuses to make a name in a directory that another client
// removed: the kernel lets a program that has it open try, and the filer would
// make the directory again.
func (wfs *WFS) mayMakeNameIn(ctx context.Context, inode uint64, dir util.FullPath) fuse.Status {
	if wfs.removedDirAt(inode, dir) == nil {
		return fuse.OK
	}
	entry, _, status := wfs.maybeLoadEntry(ctx, dir) // it may be there again
	if status == fuse.OK && !entry.IsDirectory {
		return fuse.ENOENT // the filer would make the name below a file
	}
	return status
}

// removedDirEntry hands out a private copy: stored entries are never mutated
// in place, so concurrent readers cannot see a half-applied change.
func (wfs *WFS) removedDirEntry(inode uint64) *filer_pb.Entry {
	wfs.removedDirMu.Lock()
	entry := wfs.removedDirs[inode]
	wfs.removedDirMu.Unlock()
	if entry == nil {
		return nil
	}
	return proto.Clone(entry).(*filer_pb.Entry)
}

func (wfs *WFS) applyInMemoryAtime(out *fuse.Attr, inode uint64) {
	wfs.atimeMu.Lock()
	if t, ok := wfs.atimeMap[inode]; ok {
		out.Atime = uint64(t.Unix())
		out.Atimensec = uint32(t.Nanosecond())
	}
	wfs.atimeMu.Unlock()
}

// applyUnlinkedNlink zeroes nlink for an inode no name points at any more: the
// file was unlinked while open and lives on only through its handle. Every
// reply carrying attributes must say so, or the kernel caches a live nlink.
func applyUnlinkedNlink(out *fuse.Attr, path util.FullPath) {
	if path == "" {
		out.Nlink = 0
	}
}

// applyDirNlink sets nlink = 2 + number_of_subdirectories for a directory.
// Uses the in-memory subdirectory count tracked by mkdir/rmdir/rename.
func (wfs *WFS) applyDirNlink(out *fuse.Attr, dirPath util.FullPath) {
	count := wfs.inodeToPath.GetSubdirCount(dirPath)
	if count > 0 {
		out.Nlink = 2 + uint32(count)
	}
}

func chmod(existing uint32, mode uint32) uint32 {
	return existing&^07777 | mode&07777
}

// inheritGroup passes on what a directory with the set-group-ID bit gives to a new
// entry in it: its group, and the bit to a directory. The kernel leaves that to a
// FUSE file system. A program of a caller outside that group does not run as it.
func inheritGroup(dir, entry *filer_pb.Entry) {
	if dir.GetAttributes().GetFileMode()&0o2000 == 0 {
		return
	}
	attr := entry.Attributes
	if entry.IsDirectory {
		attr.FileMode |= 0o2000
	} else if attr.FileMode&0o2010 == 0o2010 && attr.Uid != 0 && !inGroup(attr.Uid, attr.Gid, dir.Attributes.Gid) {
		attr.FileMode &^= 0o2000
	}
	attr.Gid = dir.Attributes.Gid
}

const ownerWrite = 0o200
const groupWrite = 0o020
const otherWrite = 0o002

func hasWritePermission(mode uint32) bool {
	return (mode&ownerWrite != 0) || (mode&groupWrite != 0) || (mode&otherWrite != 0)
}

func toSyscallMode(mode os.FileMode) uint32 {
	return toSyscallType(mode) | uint32(mode)
}

func toSyscallType(mode os.FileMode) uint32 {
	switch mode & os.ModeType {
	case os.ModeDir:
		return syscall.S_IFDIR
	case os.ModeSymlink:
		return syscall.S_IFLNK
	case os.ModeNamedPipe:
		return syscall.S_IFIFO
	case os.ModeSocket:
		return syscall.S_IFSOCK
	case os.ModeDevice:
		return syscall.S_IFBLK
	case os.ModeCharDevice:
		return syscall.S_IFCHR
	default:
		return syscall.S_IFREG
	}
}

func toOsFileType(mode uint32) os.FileMode {
	switch mode & (syscall.S_IFMT & 0xffff) {
	case syscall.S_IFDIR:
		return os.ModeDir
	case syscall.S_IFLNK:
		return os.ModeSymlink
	case syscall.S_IFIFO:
		return os.ModeNamedPipe
	case syscall.S_IFSOCK:
		return os.ModeSocket
	case syscall.S_IFBLK:
		return os.ModeDevice
	case syscall.S_IFCHR:
		return os.ModeCharDevice
	default:
		return 0
	}
}

func toOsFileMode(mode uint32) os.FileMode {
	return toOsFileType(mode) | os.FileMode(mode&07777)
}

// isSSEAtSize reports whether the entry is S3-encrypted and already size
// bytes long, reading through the handle's lock when one is open, since
// upload workers change its chunk list.
func isSSEAtSize(fh *FileHandle, entry *filer_pb.Entry, size uint64) bool {
	if fh != nil && fh.entry != nil {
		fh.entry.RLock()
		defer fh.entry.RUnlock()
		return fh.entry.sseTypeLocked() != filer_pb.SSEType_NONE && size == filer.FileSize(fh.entry.Entry)
	}
	return entry.SSEType() != filer_pb.SSEType_NONE && size == filer.FileSize(entry)
}
