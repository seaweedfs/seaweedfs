package mount

import (
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
)

/** Create a directory
 *
 * Note that the mode argument may not have the type specification
 * bits set, i.e. S_ISDIR(mode) can be false.  To obtain the
 * correct directory type bits use  mode|S_IFDIR
 * */
func (wfs *WFS) Mkdir(cancel <-chan struct{}, in *fuse.MkdirIn, name string, out *fuse.EntryOut) (code fuse.Status) {

	if wfs.IsOverQuotaWithUncommitted() {
		return fuse.Status(syscall.ENOSPC)
	}

	var s fuse.Status
	if name, s = checkName(name); s != fuse.OK {
		return s
	}

	createTime := time.Now()
	now, nowNs := createTime.Unix(), createStampNs(createTime)

	moves := wfs.inodeToPath.DirMoves()
	dirFullPath, unlock, code := wfs.lockCreateDir(in.NodeId, name)
	if code != fuse.OK {
		return code
	}
	defer unlock()
	if code := wfs.mayMakeNameIn(context.Background(), in.NodeId, dirFullPath); code != fuse.OK {
		return code
	}

	parentEntry, _, code := wfs.maybeLoadEntry(context.Background(), dirFullPath)
	if code != fuse.OK {
		return code
	}

	entryFullPath := dirFullPath.Child(name)

	// Pre-allocate the mount's local inode and stamp it into the create
	// request so both the mount and the filer agree on object identity from
	// the start. Without this, the filer assigns its own inode in CreateEntry
	// and the cached entry then reports a different value than the one we
	// return to the kernel here.
	inode := wfs.inodeToPath.AllocateInode()
	newEntry := &filer_pb.Entry{
		Name:        name,
		IsDirectory: true,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now,
			MtimeNs:  nowNs,
			Crtime:   now,
			Ctime:    now,
			CtimeNs:  nowNs,
			FileMode: uint32(os.ModeDir) | in.Mode,
			Uid:      in.Uid,
			Gid:      in.Gid,
			Inode:    inode,
		},
	}

	inheritGroup(parentEntry, newEntry)
	wfs.markIndexed(newEntry.Attributes)
	wfs.mapPbIdFromLocalToFiler(newEntry)
	// Defer restoring to local uid/gid AFTER the entry is sent to the filer
	// but BEFORE outputPbEntry writes attributes to the kernel.  We restore
	// explicitly below instead of using defer so the kernel gets local values.

	request := &filer_pb.CreateEntryRequest{
		// Defensive: dirFullPath is clean by construction for mount-originated
		// mutations, but could carry invalid-UTF-8 bytes if metaCache was
		// populated from a non-gRPC source (direct store write, legacy import).
		// Sanitizing here keeps the marshal strictly per-request on the off
		// chance invalid bytes do reach us.
		Directory:                dirFullPath.Sanitized(),
		Entry:                    newEntry,
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
		// mkdir(2) is exclusive by contract: creating an existing path must
		// fail with EEXIST. Without OExcl the filer treats a concurrent
		// duplicate as an update and reports success to both callers; the
		// kernel's pre-mkdir lookup only catches the duplicate when the
		// winner's create is already visible, which a cross-node race defeats.
		// The filer routes an OExcl create to the entry's ring owner, so its
		// per-path lock arbitrates every creator in the cluster.
		OExcl: true,
	}

	glog.V(1).Infof("mkdir: %v", request)
	wfs.metaCache.BeginNewDirectory(entryFullPath, inode)
	var answerLost atomic.Bool
	resp, err := wfs.streamCreateEntry(context.Background(), request, &answerLost)
	// A directory this mkdir stored before its answer was lost may hold what
	// others put in it since: S3 and the filer's HTTP API create children
	// without touching its times. It is not taken for empty below.
	ownLost := false
	var madeTsNs, storedNs int64
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) && answerLost.Load() {
		if stored, tsNs := wfs.ownExclusiveCreate(dirFullPath, newEntry); stored != nil {
			glog.V(0).Infof("mkdir %s: %v, but the directory is this mkdir's own: its answer was lost", entryFullPath, err)
			resp, err, ownLost = &filer_pb.CreateEntryResponse{MetadataEvent: ownCreateEvent(dirFullPath, stored, tsNs)}, nil, true
		}
	}
	if err != nil {
		wfs.metaCache.AbortNewDirectory(entryFullPath)
		glog.V(0).Infof("mkdir %s: %v", entryFullPath, err)
	} else {
		event := resp.GetMetadataEvent()
		if event == nil {
			event = metadataCreateEvent(string(dirFullPath), newEntry)
		}
		madeTsNs, storedNs = event.TsNs, event.GetEventNotification().GetNewEntry().GetCommitTsNs()
		if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
			glog.Warningf("mkdir %s: best-effort metadata apply failed: %v", entryFullPath, applyErr)
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
		}
		wfs.inodeToPath.TouchDirectory(dirFullPath)
		wfs.touchDirMtimeCtimeBest(dirFullPath)
		wfs.inodeToPath.AdjustSubdirCount(dirFullPath, 1)
	}

	glog.V(3).Infof("mkdir %s: %v", entryFullPath, err)

	if err != nil {
		wfs.mapPbIdFromFilerToLocal(newEntry)
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
			// Lost a create race: the path exists on the filer but not yet in
			// this mount's cache. Drop the parent's children cache so the next
			// lookup fetches the winner's entry instead of waiting for the
			// metadata subscription to deliver it.
			wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
			return fuse.Status(syscall.EEXIST)
		}
		return entryCreateErrorToFuseStatus(err)
	}

	// Map uid/gid back to local-space before writing attributes to the
	// kernel.  The kernel (especially macFUSE) caches these and uses them
	// for subsequent permission checks on children.
	wfs.mapPbIdFromFilerToLocal(newEntry)

	wfs.releaseDeletedName(entryFullPath)
	inode = wfs.inodeToPath.LookupStored(0, entryFullPath, newEntry.Attributes.Crtime, true, false, inode, true, storedNs, moves)

	// A new directory is empty, so it is cached right away: the first Lookup
	// or ReadDir inside it needs no filer round-trip.
	wfs.metaCache.PublishNewDirectory(context.Background(), entryFullPath, newEntry.Attributes.Inode, madeTsNs, !ownLost)

	wfs.outputPbEntry(out, inode, newEntry)

	return fuse.OK

}

/** Remove a directory */
func (wfs *WFS) Rmdir(cancel <-chan struct{}, header *fuse.InHeader, name string) (code fuse.Status) {

	if name == "." {
		return fuse.Status(syscall.EINVAL)
	}
	if name == ".." {
		return fuse.Status(syscall.ENOTEMPTY)
	}

	if !utf8.ValidString(name) {
		return fuse.ENOENT
	}

	dirFullPath, unlockDir, code := wfs.lockCreateDir(header.NodeId, name)
	if code != fuse.OK {
		return code
	}
	defer unlockDir()
	entryFullPath := dirFullPath.Child(name)

	// A save of the directory's times that is under way ends first: the filer
	// it went to may be another than the one that takes the delete, and would
	// then store the removed directory again. A later save finds it removed.
	// The entry is checked after the wait.
	unlock := sync.OnceFunc(wfs.lockMetadataPublication(entryFullPath))
	defer unlock()
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	targetEntry, _, targetCode := wfs.maybeLoadEntry(ctx, entryFullPath)
	if targetCode == fuse.EINTR {
		return targetCode
	}
	if targetCode != fuse.OK {
		targetEntry = nil
	}

	// POSIX: enforce sticky bit on the parent directory.
	if dirEntry, _, dirCode := wfs.maybeLoadEntry(ctx, dirFullPath); dirCode != fuse.OK {
		return dirCode
	} else if dirEntry != nil && dirEntry.Attributes != nil {
		targetUid := uint32(0)
		if targetEntry != nil && targetEntry.Attributes != nil {
			targetUid = targetEntry.Attributes.Uid
		}
		if code := checkStickyBit(dirEntry.Attributes.FileMode, dirEntry.Attributes.Uid, targetUid, header.Uid); code != fuse.OK {
			return code
		}
	}

	// The filer takes a directory for empty while a new file in it is only here.
	if wfs.holdsUnstoredFile(entryFullPath) {
		return fuse.Status(syscall.ENOTEMPTY)
	}

	glog.V(3).Infof("remove directory: %v", entryFullPath)
	deleteReq := &filer_pb.DeleteEntryRequest{
		Directory:            string(dirFullPath),
		Name:                 name,
		IsDeleteData:         true,
		IgnoreRecursiveError: true, // ignore recursion error since the OS should manage it
		Signatures:           []int32{wfs.signature},
	}
	resp, replaced, err := wfs.streamDeleteEntry(context.Background(), deleteReq, targetEntry, new(atomic.Bool))
	if err != nil {
		glog.V(1).Infof("remove %s: %v", entryFullPath, err)
		if filer.IsNonEmptyFolderError(err) {
			return fuse.Status(syscall.ENOTEMPTY)
		}
		if strings.Contains(err.Error(), constants.ErrMsgOperationNotPermitted) {
			return fuse.EPERM // it is a write-once object, or one is in it
		}
		// The filer answers the delete of a missing entry as done, so the
		// directory may still be there: not ENOENT, which rm -rf takes for
		// a directory someone else removed.
		return fuse.EIO
	}
	wfs.noteAnswer(resp)

	event := metadataDeleteEvent(string(dirFullPath), name, true)
	if resp != nil && resp.MetadataEvent != nil {
		event = resp.MetadataEvent
	}
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("rmdir %s: best-effort metadata apply failed: %v", entryFullPath, applyErr)
		replaced = true
	}
	if replaced {
		// The filer has something else at the name than the cache.
		wfs.inodeToPath.InvalidateChildrenCache(dirFullPath)
	}
	// The filer serialized the delete against concurrent updates and returned
	// the entry as it stood; the snapshot loaded above may predate one.
	if oldEntry := resp.GetMetadataEvent().GetEventNotification().GetOldEntry(); oldEntry.GetAttributes() != nil {
		targetEntry = proto.Clone(oldEntry).(*filer_pb.Entry)
		wfs.mapPbIdFromFilerToLocal(targetEntry)
	}
	// The directory's change waiting for its save is not saved now. An open
	// directory keeps showing its times.
	var unsaved time.Time
	if inode, found := wfs.inodeToPath.GetInode(entryFullPath); found && wfs.dirTimes != nil {
		unsaved, _ = wfs.dirTimes.latest(inode)
		wfs.dirTimes.drop(inode)
	}
	wfs.inodeToPath.RemovePath(entryFullPath, func(inode uint64) {
		if targetEntry != nil {
			if !unsaved.IsZero() && changedBefore(targetEntry, unsaved) {
				targetEntry.Attributes.Mtime, targetEntry.Attributes.MtimeNs = unsaved.Unix(), int32(unsaved.Nanosecond())
				targetEntry.Attributes.Ctime, targetEntry.Attributes.CtimeNs = unsaved.Unix(), int32(unsaved.Nanosecond())
			}
			wfs.rememberRemovedDir(inode, targetEntry)
		}
	})
	unlock()
	wfs.inodeToPath.TouchDirectory(dirFullPath)
	wfs.touchDirMtimeCtimeBest(dirFullPath)
	wfs.inodeToPath.AdjustSubdirCount(dirFullPath, -1)

	return fuse.OK

}
