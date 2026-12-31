package mount

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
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
// nameLost, which the kernel never sees: it is no error number of any system.
var errNameLost = fmt.Errorf("another client took the name from the file: %w", filer_pb.ErrPreconditionFailed)

const nameLost = fuse.Status(1 << 16)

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
// change invalidation tells of: of what it renames or removes, had being the
// inode at that path, and of what had the new name before, unless that came to
// it since or is the renamed directory, found there already.
func (wfs *WFS) losingName(invalidation meta_cache.EntryInvalidation, had uint64) (inodes []uint64) {
	if wfs.ownEvent(invalidation) || invalidation.RenamedTo == "" && !invalidation.Deleted {
		return nil
	}
	if had != 0 {
		// A delete that comes late finds a later file at its path. A hard link
		// can go by another number here than the one it is stored with.
		later := invalidation.Inode != 0 && invalidation.Inode != had &&
			(len(invalidation.HardLinkId) == 0 || len(wfs.inodeToPath.GetAllPaths(had)) == 1)
		if invalidation.RenamedTo != "" || !later {
			inodes = append(inodes, had)
		}
	}
	if inode, found := wfs.inodeToPath.GetInode(invalidation.RenamedTo); found &&
		!wfs.inodeToPath.IsDirectoryOf(inode, invalidation.Inode) && !wfs.holdsLaterFileAt(invalidation.RenamedTo, invalidation) {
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

// awaitMove waits while the event is still to come that moves a file along with a
// directory above it (see MoveToCome), for at most lostNameWait. By its old path, an
// open could still find the file in the cached listing of a directory below, and
// what is written would be refused. Not for a request the kernel sends with a
// directory locked, which an event may be waiting for.
func (wfs *WFS) awaitMove(cancel <-chan struct{}, inode uint64) {
	for start := time.Now(); wfs.inodeToPath.MoveToCome(inode) && time.Since(start) < lostNameWait; {
		select {
		case <-cancel:
			return
		case <-time.After(time.Millisecond):
		}
	}
}

// awaitTakenName reports whether the event comes, within lostNameWait, of
// another client's change that took name from the handle's file. It does not
// wait when the filer has the file there, nor for a file opened for writing as
// shortly before and not stored since: the name may have been gone by then, and
// the open was meant for what has it now. An open with O_TRUNC stores the file.
func (wfs *WFS) awaitTakenName(fh *FileHandle, name util.FullPath) bool {
	start := time.Now()
	deadline := start.Add(lostNameWait)
	ctx, cancel := context.WithDeadline(context.Background(), deadline)
	defer cancel()
	if fh.openedLately() || !wfs.lostNameOnFiler(ctx, fh, name, nil) {
		return false
	}
	// It ends as well when the event leaves the handle at a name which another
	// client's file has.
	const poll = 5 * time.Millisecond
	for fh.takenName.Load() != name {
		if inode, found := wfs.inodeToPath.GetInode(name); !found || inode != fh.inode {
			// The table is changed first, then the handle.
			wait := time.Until(deadline)
			if wait < poll {
				wait = poll
			}
			if !wfs.metaCache.WaitForEntryInvalidationsWithin(wait) {
				return false
			}
			// A hard-linked file without a name here may have one elsewhere:
			// a flush of it is not that of a removed file. Or the event is
			// still to come: the table never has the file at linkedAt, nor one
			// that a change here took the name from (see noteTakenName).
			_, named := wfs.inodeToPath.GetPath(fh.inode)
			toCome := len(fh.baseEntry.Load().GetHardLinkId()) > 0 || slices.Contains(wfs.fhMap.NotedAt(name), fh) && !wfs.handleDeleted(fh)
			if named == fuse.OK || fh.FullPath() != name {
				return true
			}
			if !toCome {
				return wfs.handleDeleted(fh) // or left to be refused, see endHandle
			}
		}
		if !time.Now().Before(deadline) {
			return false
		}
		time.Sleep(poll)
	}
	return false
}

// noteOpenToWrite notes an open for writing of the file that fh stands for, see
// openedToWrite. After an open that is noted, a close does not wait for the event of
// another client's change, and what is written after the event is refused as well. So
// where others take names from files, the filer is asked whether it still has the file
// there: then the open is meant for that file, and needs no note. If not, it is meant
// for what has the name now, and starts over.
func (wfs *WFS) noteOpenToWrite(ctx context.Context, fh *FileHandle, name util.FullPath) (lost bool) {
	opened := fh.openedToWrite.Load()
	byPath := wfs.opensByPath() && fh.takenName.Load() != name
	if byPath && wfs.inodeToPath.NamesTakenLately(name) && wfs.hasName(fh, name) {
		if left, known := wfs.leftName(ctx, fh, name); known {
			if !left {
				fh.openedToWrite.CompareAndSwap(opened, 0)
			}
			return left
		}
	}
	noted := time.Now().UnixNano()
	opened = fh.openedToWrite.Swap(noted)
	if byPath && !wfs.hasName(fh, name) {
		// The event has come meanwhile. Writes to a handle that it ended before
		// the note are dropped.
		fh.openedToWrite.CompareAndSwap(noted, opened)
		return true
	}
	return false
}

// hasName reports whether name leads to the handle's file here.
func (wfs *WFS) hasName(fh *FileHandle, name util.FullPath) bool {
	inode, found := wfs.inodeToPath.GetInode(name)
	return found && inode == fh.inode
}

// endHandle is for the handle of a file that another client's change removed from name,
// or replaced there: it is marked deleted, and what is written to it from then on is
// dropped, as on any file without a name. But a program that opened the file for
// writing only shortly before the change, or after it and before its event, may mean
// what has the name now. The handle then keeps what is written, and a flush of that is
// refused: the program is told. Caller holds the handle's lock.
func (wfs *WFS) endHandle(fh *FileHandle, name util.FullPath, change meta_cache.EntryInvalidation) {
	wfs.dropNameLease(fh)
	if !wfs.ownEvent(change) && fh.openedAround(change) {
		fh.RememberPath(name)
		// A deferred flush is sent too, see savedPathOwned. No later event is about
		// this file: one that found it by a note would end the handle after all.
		fh.followedRename = followedRename{to: name}
		wfs.fhMap.DropRenamedTo(fh)
		return
	}
	fh.isDeleted = true
	fh.deleteEpoch++
}

// openedAround reports whether the file was opened for writing after the change, or less
// than lostNameWait before, as far as the clocks of the filer and of this machine tell,
// and not stored since.
func (fh *FileHandle) openedAround(change meta_cache.EntryInvalidation) bool {
	opened, at := fh.openedToWrite.Load(), cmp.Or(change.MutationTsNs, change.TsNs)
	return opened != 0 && opened > min(at, time.Now().UnixNano())-int64(lostNameWait)
}

// foundKey is the context key for the number of the file that the filer had at the
// name of an open, see withFound.
type foundKey struct{}

// withFound is for the context of an open for writing: when the open has to look the
// file up on the filer, leftName need not ask again.
func withFound(ctx context.Context) context.Context {
	return context.WithValue(ctx, foundKey{}, new(uint64))
}

// noteFound notes the filer's answer to the lookup of an open.
func noteFound(ctx context.Context, entry *filer_pb.Entry) {
	if number, ok := ctx.Value(foundKey{}).(*uint64); ok {
		*number = entry.GetAttributes().GetInode()
	}
}

// leftName asks the filer whether the handle's file, which it has had, is no longer
// at name: another client has renamed, removed or replaced it. known is false if the
// filer does not answer, does not have the file yet, or cannot tell it from another,
// as with a hard link.
func (wfs *WFS) leftName(ctx context.Context, fh *FileHandle, name util.FullPath) (left, known bool) {
	base := fh.baseEntry.Load()
	if !noteFindable(base) || len(base.HardLinkId) > 0 || wfs.sendingCreate(base.Attributes.Inode) {
		return false, false
	}
	if number, ok := ctx.Value(foundKey{}).(*uint64); ok && *number == base.Attributes.Inode {
		return false, true
	}
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	stored, _, _, err := filer_pb.GetEntry(ctx, wfs, name)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, true
	}
	return replacedByAnotherFile(stored, base), err == nil && stored.GetAttributes().GetInode() != 0
}

// openedLately reports whether what is written to the handle may be meant for
// another file, one that had taken the name when it was opened: see openedToWrite.
func (fh *FileHandle) openedLately() bool {
	return time.Since(time.Unix(0, fh.openedToWrite.Load())) < lostNameWait
}

// noteTakenName is for an open file that a change made here takes path from, but
// which is not what the filer had there: another client has renamed or removed
// the file, and the event that tells is still to come. Marked deleted, the
// handle would drop what is written from now on without an error, also when the
// file lives on under a new name. It is noted by path instead, where the event
// finds it (see followFromTakenName), and a flush waits for that. Noted before
// path leads elsewhere, or the event could miss it. The caller holds the
// handle's lock.
func (wfs *WFS) noteTakenName(fh *FileHandle, path util.FullPath) {
	if fh.FullPath() != path {
		return // the event has come meanwhile
	}
	fh.RememberPath(path)
	fh.followedRename = followedRename{to: path}
	wfs.fhMap.NoteLeft(path, fh)
	wfs.dropNameLease(fh)
}

// noteFindable reports whether an event can find the handle of the stored file
// base by a note: holdsFileOf needs its inode number and its creation time.
func noteFindable(base *filer_pb.Entry) bool {
	a := base.GetAttributes()
	return a.GetInode() != 0 && a.GetCrtime() != 0
}

// noteAnswer learns from the filer's answer to a create or a delete whether its
// answers carry the event of the change, see answersTell.
func (wfs *WFS) noteAnswer(resp interface {
	GetMetadataEvent() *filer_pb.SubscribeMetadataResponse
}) {
	if resp.GetMetadataEvent() != nil {
		wfs.answersTell.Store(true)
	}
}

// removedAnother reports whether the delete that the filer answered with resp did
// not remove the handle's file: the filer had another at the name, or none. After
// an answer that was lost, none may be the work of the first send. The caller
// holds the handle's lock.
func (wfs *WFS) removedAnother(fh *FileHandle, resp *filer_pb.DeleteEntryResponse, answerLost bool) bool {
	if fh == nil || fh.isDeleted || !noteFindable(fh.baseEntry.Load()) || answerLost {
		return false
	}
	event := resp.GetMetadataEvent()
	if event == nil {
		return wfs.answersTell.Load()
	}
	return replacedByAnotherFile(event.GetEventNotification().GetOldEntry(), fh.baseEntry.Load())
}

// leftBeforeRename asks the filer whether the file open here as inode is still
// at path, which a rename is about to replace: the answer to the rename does not
// say what it replaced. If another client has taken the name from the file, the
// handle is noted as noteTakenName describes. The name of a hard-linked file is
// not all that leads to it (see leaveLastName).
func (wfs *WFS) leftBeforeRename(ctx context.Context, inode uint64, path util.FullPath) bool {
	fh, open := wfs.fhMap.FindFileHandle(inode)
	if !open {
		return false
	}
	lock := wfs.fhLockTable.AcquireLock("leftBeforeRename", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	if fh.isDeleted {
		return false
	}
	left, _ := wfs.leftName(ctx, fh, path)
	if left {
		wfs.noteTakenName(fh, path)
	}
	return left
}

// releaseReplacedName takes path off the inode of an open file if another client has
// put the file stored as entry there, and the event is still to come. A create that
// found entry then opens it by an inode of its own. A handle that no event finds by a
// note (see noteFindable) is not marked deleted: its flush fails, as the file may live on.
func (wfs *WFS) releaseReplacedName(ctx context.Context, path util.FullPath, entry *filer_pb.Entry) {
	inode, found := wfs.inodeToPath.GetInode(path)
	if !found {
		return
	}
	fh, open := wfs.fhMap.FindFileHandle(inode)
	if !open || !replacedByAnotherFile(entry, fh.baseEntry.Load()) {
		return
	}
	lock := wfs.fhLockTable.AcquireLock("releaseReplacedName", fh.fh, util.ExclusiveLock)
	defer wfs.fhLockTable.ReleaseLock(fh.fh, lock)
	base := fh.baseEntry.Load()
	if fh.isDeleted || wfs.sendingCreate(base.GetAttributes().GetInode()) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, wfs.filerRPCWait())
	defer cancel()
	stored, _, _, err := filer_pb.GetEntry(ctx, wfs, path)
	if err != nil || !replacedByAnotherFile(stored, base) {
		return
	}
	if len(base.HardLinkId) > 0 && wfs.followSurvivingLink(fh, inode, path) {
		fh.linkRefresh = base.HardLinkId
		return
	}
	if !wfs.leaveLastName(fh, base.HardLinkId) && noteFindable(base) {
		wfs.noteTakenName(fh, path)
	}
	wfs.inodeToPath.RemovePathOf(inode, path)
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
// truncate, and its former content from before. A handle that changed since
// goes where the file goes.
type truncateMark struct {
	writes uint64
	attrs  uint64
	former *formerContent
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
	fh.former.Store(cut.former)
	fh.sinceBase.Store(nil)
	fh.dirtyMetadata.Store(false)
	fh.dirtyContent, fh.pendingAttrs = false, 0
}
