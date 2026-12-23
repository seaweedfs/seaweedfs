package mount

import (
	"context"
	"fmt"
	"runtime"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// The kernel sends an open, and the truncate of an open with O_TRUNC, for the
// inode its lookup of the path found. By then another client may have renamed
// or removed that name, and the inode goes by another name here: the content
// written would replace that of the renamed file. On ESTALE, Linux looks the
// path up again.

// errNameLost ends the flush of a truncate by path once the handle's file no
// longer has the name; nothing was stored. The truncate then has the status
// nameLost, which the kernel never sees.
var errNameLost = fmt.Errorf("another client took the name from the file: %w", filer_pb.ErrPreconditionFailed)

const nameLost = fuse.Status(syscall.EREMCHG)

// opensByPath reports whether the kernel looks a path up again on ESTALE. An
// NFS server opens files by handles, which follow a rename.
func (wfs *WFS) opensByPath() bool {
	return runtime.GOOS == "linux" && wfs.exportedHandles == nil
}

// resolvedLostName reports whether a request that changes a file's content by
// its inode alone may be for a name another client has just taken from it. The
// event that says so has been applied by then: a lookup before that could still
// find the inode by the name. Not for a request the kernel sends with the
// directory locked, which the event may be waiting for.
func (wfs *WFS) resolvedLostName(header *fuse.InHeader) bool {
	if !wfs.opensByPath() || !wfs.inodeToPath.OpenedByLostName(header.NodeId, header.Pid) {
		return false
	}
	wfs.metaCache.WaitForEntryInvalidationsWithin(lostNameWait)
	return true
}

// resolvedLostDir reports whether a request to create name in a directory may
// be for a name another client has just taken from the directory.
func (wfs *WFS) resolvedLostDir(header *fuse.InHeader, name string) bool {
	return wfs.opensByPath() && wfs.inodeToPath.CreatedByLostName(header.NodeId, name, header.Pid)
}

// losingName returns the inodes another client takes a name from with the
// change invalidation tells of: of what it renames or removes, and of what had
// the new name before.
func (wfs *WFS) losingName(invalidation meta_cache.EntryInvalidation) (inodes []uint64) {
	if wfs.ownEvent(invalidation) || invalidation.RenamedTo == "" && !invalidation.Deleted {
		return nil
	}
	if inode, found := wfs.inodeToPath.GetInode(invalidation.Path); found {
		// A delete that comes late finds a later file at its path. A hard link
		// can go by another number here than the one it is stored with.
		later := invalidation.Inode != 0 && invalidation.Inode != inode &&
			(len(invalidation.HardLinkId) == 0 || len(wfs.inodeToPath.GetAllPaths(inode)) == 1)
		if invalidation.RenamedTo != "" || !later {
			inodes = append(inodes, inode)
		}
	}
	if inode, found := wfs.inodeToPath.GetInode(invalidation.RenamedTo); found {
		inodes = append(inodes, inode)
	}
	return inodes
}

// awaitLostName answers a truncate by path that came at since and found that
// the file no longer has name on the filer. The event that says so may still
// be on its way: before it, the kernel would find the same inode at a path in
// a cached directory.
func (wfs *WFS) awaitLostName(header *fuse.InHeader, name util.FullPath, since time.Time) fuse.Status {
	for start := time.Now(); !wfs.inodeToPath.LostNameSince(header.NodeId, name, since) && time.Since(start) < lostNameWait; {
		time.Sleep(5 * time.Millisecond)
	}
	// The thread is told here, not at its next open.
	wfs.resolvedLostName(header)
	return fuse.Status(syscall.ESTALE)
}

// awaitTakenName reports whether the event comes, within lostNameWait, of
// another client's change that took name from the handle's file. It does not
// wait when the filer has the file there, nor for a file opened for writing as
// shortly before: the name may have been gone by then, and the open was meant
// for what has it now.
func (wfs *WFS) awaitTakenName(fh *FileHandle, name util.FullPath) bool {
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), lostNameWait)
	defer cancel()
	if start.Sub(time.Unix(0, fh.openedToWrite.Load())) < lostNameWait || !wfs.lostNameOnFiler(ctx, fh, name, nil) {
		return false
	}
	for ; time.Since(start) < lostNameWait && !wfs.keepsTakenName(fh, name); time.Sleep(5 * time.Millisecond) {
		if inode, found := wfs.inodeToPath.GetInode(name); !found || inode != fh.inode {
			// The table is changed first, then the handle.
			if !wfs.metaCache.WaitForEntryInvalidationsWithin(lostNameWait) {
				return false
			}
			// A hard-linked file without a name here may have one elsewhere:
			// a flush of it is not that of a removed file.
			_, named := wfs.inodeToPath.GetPath(fh.inode)
			return named == fuse.OK || len(fh.baseEntry.Load().GetHardLinkId()) == 0
		}
	}
	return false
}

// keepsTakenName reports whether the event came and left the handle at name,
// which another client's file has.
func (wfs *WFS) keepsTakenName(fh *FileHandle, name util.FullPath) bool {
	lock := wfs.fhLockTable.AcquireLock("keepsTakenName", fh.fh, util.SharedLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	return fh.takenName == name
}

type flushNameKey struct{}

// flushName keeps a flush to path: if the file lost it, the flush fails with
// errNameLost instead of following the file to its new name. cut is set for
// the flush of a truncate, which is then undone.
type flushName struct {
	path util.FullPath
	cut  *truncateMark
}

// truncateMark is the handle's pageWrites and attrChanges right after a
// truncate. A handle that changed since goes where the file goes.
type truncateMark struct {
	writes uint64
	attrs  uint64
}

func withFlushName(ctx context.Context, name util.FullPath, cut *truncateMark) context.Context {
	if name == "" {
		return ctx
	}
	return context.WithValue(ctx, flushNameKey{}, flushName{name, cut})
}

func flushNameFrom(ctx context.Context) flushName {
	name, _ := ctx.Value(flushNameKey{}).(flushName)
	return name
}

// lostNameOnFiler reports whether the filer, which refused to store the
// handle's file at name, has another file there, or none, or cannot say.
func (wfs *WFS) lostNameOnFiler(ctx context.Context, fh *FileHandle, name util.FullPath, commit *commitBudget) bool {
	ctx, end := commit.begin(ctx)
	defer end()
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	stored, _, _, err := filer_pb.GetEntry(ctx, wfs, name)
	return err != nil || replacedByAnotherFile(stored, fh.baseEntry.Load())
}

// undoTruncate gives a handle that was clean before a truncate, which was not
// stored, the content of its file back: its next flush would store the
// truncate under the file's new name. The caller holds the handle's lock, so
// no other flush stores the truncate first.
func (fh *FileHandle) undoTruncate(cut *truncateMark) {
	fh.entryLock.Lock()
	defer fh.entryLock.Unlock()
	base := fh.baseEntry.Load()
	if cut == nil || base == nil || fh.pageWrites.Load() != cut.writes || fh.attrChanges != cut.attrs {
		return
	}
	entry := proto.Clone(base).(*filer_pb.Entry)
	entry.Name = fh.GetEntry().GetEntry().GetName()
	fh.SetEntry(entry)
	fh.sinceBase.Store(nil)
	fh.dirtyMetadata, fh.dirtyContent, fh.pendingAttrs = false, false, 0
}
