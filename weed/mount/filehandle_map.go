package mount

import (
	"bytes"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type FileHandleToInode struct {
	sync.RWMutex
	inode2fh map[uint64]*FileHandle
	fh2inode map[FileHandleId]uint64
	// renamedTo has the open files a late rename brought to a name that leads
	// to a file made since here, by that name.
	renamedTo map[util.FullPath]renamedNote
	// leftName has the open files that another client took from a name before a
	// change made here did, by that name, until the events come that tell. One
	// after the other, several can have left it by then.
	leftName map[util.FullPath][]*FileHandle
}

// renamedNote is an open file noted by the name the rename at tsNs brought it to.
type renamedNote struct {
	fh   *FileHandle
	tsNs int64
}

func NewFileHandleToInode() *FileHandleToInode {
	return &FileHandleToInode{
		inode2fh:  make(map[uint64]*FileHandle),
		fh2inode:  make(map[FileHandleId]uint64),
		renamedTo: make(map[util.FullPath]renamedNote),
		leftName:  make(map[util.FullPath][]*FileHandle),
	}
}

func (i *FileHandleToInode) GetFileHandle(fh FileHandleId) *FileHandle {
	i.RLock()
	defer i.RUnlock()
	inode, found := i.fh2inode[fh]
	if found {
		return i.inode2fh[inode]
	}
	return nil
}

func (i *FileHandleToInode) FindFileHandle(inode uint64) (fh *FileHandle, found bool) {
	i.RLock()
	defer i.RUnlock()
	fh, found = i.inode2fh[inode]
	return
}

// SetRenamedTo notes fh, unless it is closed by now, by the name the rename at
// tsNs brought its file to. It gives up its previous one. Another file a later
// rename brought there keeps the name, and SetRenamedTo reports false: fh then
// keeps its previous one. So it does while keep, if not nil, is noted there.
func (i *FileHandleToInode) SetRenamedTo(name util.FullPath, fh *FileHandle, tsNs int64, keep *FileHandle) bool {
	i.Lock()
	defer i.Unlock()
	noted, found := i.renamedTo[name]
	if found && noted.fh != fh && noted.tsNs > tsNs {
		return false
	}
	if found && noted.fh == keep {
		return true
	}
	i.dropRenamedTo(fh)
	if i.inode2fh[fh.inode] == fh {
		i.renamedTo[name] = renamedNote{fh: fh, tsNs: tsNs}
	}
	return true
}

// NoteLeft notes fh, unless it is closed by now, as one of the files that have
// left the name. It gives up its previous note.
func (i *FileHandleToInode) NoteLeft(name util.FullPath, fh *FileHandle) {
	i.Lock()
	defer i.Unlock()
	i.dropRenamedTo(fh)
	if i.inode2fh[fh.inode] == fh {
		i.leftName[name] = append(i.leftName[name], fh)
	}
}

// NotedAt returns the handles noted by the name: of the file a rename brought
// there, and of those that have left it, the first one first.
func (i *FileHandleToInode) NotedAt(name util.FullPath) (noted []*FileHandle) {
	i.RLock()
	defer i.RUnlock()
	if renamed, found := i.renamedTo[name]; found {
		noted = append(noted, renamed.fh)
	}
	return append(noted, i.leftName[name]...)
}

// FindRenamedTo returns the handle of the file noted as brought to the name by a
// rename, or nil.
func (i *FileHandleToInode) FindRenamedTo(name util.FullPath) *FileHandle {
	i.RLock()
	defer i.RUnlock()
	return i.renamedTo[name].fh
}

// IsRenamedTo reports whether fh is noted by a name, one a rename brought it to
// or one it has left.
func (i *FileHandleToInode) IsRenamedTo(fh *FileHandle) bool {
	i.RLock()
	defer i.RUnlock()
	for _, noted := range i.renamedTo {
		if noted.fh == fh {
			return true
		}
	}
	for _, left := range i.leftName {
		if slices.Contains(left, fh) {
			return true
		}
	}
	return false
}

// DropRenamedTo removes the notes of fh, see SetRenamedTo and NoteLeft.
func (i *FileHandleToInode) DropRenamedTo(fh *FileHandle) {
	i.Lock()
	defer i.Unlock()
	i.dropRenamedTo(fh)
}

// dropRenamedTo needs the lock held.
func (i *FileHandleToInode) dropRenamedTo(fh *FileHandle) {
	maps.DeleteFunc(i.renamedTo, func(_ util.FullPath, noted renamedNote) bool { return noted.fh == fh })
	for name, left := range i.leftName {
		if left = slices.DeleteFunc(left, func(noted *FileHandle) bool { return noted == fh }); len(left) > 0 {
			i.leftName[name] = left
		} else {
			delete(i.leftName, name)
		}
	}
}

// FindHardLink returns the open handles on the file hardLinkId names,
// whichever of its names they are open by: the one on inode first, if that is
// such a handle.
func (i *FileHandleToInode) FindHardLink(hardLinkId []byte, inode uint64) (found []*FileHandle) {
	if len(hardLinkId) == 0 {
		return nil
	}
	i.RLock()
	defer i.RUnlock()
	for at, fh := range i.inode2fh {
		if bytes.Equal(fh.baseEntry.Load().GetHardLinkId(), hardLinkId) {
			found = append(found, fh)
			if at == inode {
				last := len(found) - 1
				found[0], found[last] = found[last], found[0]
			}
		}
	}
	return found
}

// MarkInodeRenamed sets or clears isRenamed on the inode's open handle.
func (i *FileHandleToInode) MarkInodeRenamed(inode uint64, renamed bool) {
	i.RLock()
	defer i.RUnlock()
	if fh, ok := i.inode2fh[inode]; ok {
		fh.isRenamed.Store(renamed)
	}
}

// AcquireFileHandle fully initializes a handle — entry and the log position it
// reflects — before exposing it in the map, and reports whether one already
// existed. An existing handle only gets its counter bumped: its entry belongs
// to whoever holds the handle lock, so callers install there (AcquireHandle)
// rather than under this one.
// Every open gets its own fh value over the shared FileHandle so that
// RELEASE — which identifies nothing else about the dying description — can
// scope per-open state (e.g. OFD lock owners) to the open that is closing.
//
// A handle whose counter already reached zero is draining its deferred flush:
// it stays in the map only so rename/unlink can still find it, and
// RemoveFileHandle will drop it (and every fh id minted for it) when the drain
// completes. Attaching here would hand the kernel an fh id that vanishes mid-
// open — reads on it return ENOENT, which the kernel reports to read() as EIO.
// Callers must treat a draining report as "wait for the pending flush, then
// retry the whole acquire", not as success.
func (i *FileHandleToInode) AcquireFileHandle(wfs *WFS, inode uint64, entry *filer_pb.Entry, versionTsNs int64, signature int32, appendMode ...bool) (*FileHandle, FileHandleId, bool, bool) {
	return i.acquireFileHandle(wfs, inode, entry, versionTsNs, signature, len(appendMode) > 0 && appendMode[0], nil, nil)
}

// AcquireCreatedFileHandle is AcquireFileHandle for the file Create just made.
// A new handle is in the state the create leaves it in before any other thread
// can find it: a deferred create dirty with no filer base (an unpublished
// create), an eager one clean on the entry the filer acknowledged. Setting that
// state after the handle was in the map left a window in which an event
// applied to the inode found a clean handle with a base and took it for a
// published file. An existing handle, whose inode number outlived an earlier
// file, comes back as from AcquireFileHandle; the caller installs the create
// under its lock.
//
// No new handle is made for an inode path does not lead to any more: an event
// took the name off it. With the handle in the map it no longer can, unseen by
// the handle: see moveUnopened.
func (i *FileHandleToInode) AcquireCreatedFileHandle(wfs *WFS, path util.FullPath, inode uint64, entry *filer_pb.Entry, deferred bool, in *fuse.CreateIn) (*FileHandle, FileHandleId, bool, bool) {
	return i.acquireFileHandle(wfs, inode, entry, 0, 0, in.Flags&syscall.O_APPEND != 0, nil, func(fh *FileHandle) bool {
		if named, found := wfs.inodeToPath.GetInode(path); !found || named != inode {
			return false
		}
		fh.installCreated(entry, deferred, in)
		return true
	})
}

// acquireFileHandle runs prepare, if given, on a new handle before the handle
// is in the map. Where prepare returns false the handle is not used, and the
// caller goes again as for a draining one.
func (i *FileHandleToInode) acquireFileHandle(wfs *WFS, inode uint64, entry *filer_pb.Entry, versionTsNs int64, signature int32, appendMode bool, observed *FileHandle, prepare func(fh *FileHandle) bool) (*FileHandle, FileHandleId, bool, bool) {
	// Bind before publishing the handle or queuing any async close. Capture
	// under the inode-table lock, but release it before taking the fhMap lock.
	var writebackError *atomic.Bool
	if wfs.option.WritebackCache {
		wfs.inodeToPath.RLock()
		state, found := wfs.writebackContentErrors.Load(inode)
		if !found {
			state, _ = wfs.writebackContentErrors.LoadOrStore(inode, new(atomic.Bool))
		}
		writebackError = state.(*atomic.Bool)
		wfs.inodeToPath.RUnlock()
	}
	i.Lock()
	defer i.Unlock()
	fh, found := i.inode2fh[inode]
	if observed != nil && observed != fh {
		// The handle that supplied entry finished retiring during open, and
		// entry may be one the filer does not have (dropUnstoredCreate).
		// Rebuild the open from the name and metadata as they are now.
		return nil, 0, false, true
	}
	if !found {
		fh = newFileHandle(wfs, FileHandleId(util.RandomUint64()), inode, entry)
		fh.writebackContentError = writebackError
		fh.fhs[fh.fh] = appendMode
		fh.openedToAppend.Store(appendMode)
		fh.entryVersionTsNs.Store(versionTsNs)
		fh.entryVersionSignature.Store(signature)
		if prepare != nil && !prepare(fh) {
			return nil, 0, false, true
		}
		i.inode2fh[inode] = fh
		i.fh2inode[fh.fh] = inode
		return fh, fh.fh, false, false
	}
	if fh.counter <= 0 {
		return nil, 0, true, true
	}
	fh.counter++
	openFh := FileHandleId(util.RandomUint64())
	fh.fhs[openFh] = appendMode
	if appendMode {
		fh.openedToAppend.Store(true)
	}
	i.fh2inode[openFh] = inode
	return fh, openFh, true, false
}

// hold opens fh once more if it is still open, so a release meanwhile cannot
// tear it down; ReleaseHandle of the returned id gives the open back.
func (i *FileHandleToInode) hold(fh *FileHandle) (FileHandleId, bool) {
	i.Lock()
	defer i.Unlock()
	if i.inode2fh[fh.inode] != fh || fh.counter <= 0 {
		return 0, false
	}
	fh.counter++
	openFh := FileHandleId(util.RandomUint64())
	fh.fhs[openFh] = false
	if fh.holds == nil {
		fh.holds = make(map[FileHandleId]bool)
	}
	fh.holds[openFh] = true
	i.fh2inode[openFh] = fh.inode
	return openFh, true
}

func (i *FileHandleToInode) isAppendHandle(openFh FileHandleId) bool {
	i.RLock()
	defer i.RUnlock()
	if fh := i.inode2fh[i.fh2inode[openFh]]; fh != nil {
		return fh.fhs[openFh]
	}
	return false
}

// hasAppendOpen reports whether one of fh's opens is O_APPEND.
func (i *FileHandleToInode) hasAppendOpen(fh *FileHandle) bool {
	i.RLock()
	defer i.RUnlock()
	for _, appendMode := range fh.fhs {
		if appendMode {
			return true
		}
	}
	return false
}

// giveUpAppend counts an append of fh that gives its bytes up. Whose they are is
// not known: the next close or fsync of each O_APPEND open fails. The caller holds
// the handle's lock.
func (i *FileHandleToInode) giveUpAppend(fh *FileHandle) {
	i.Lock()
	defer i.Unlock()
	fh.givenUp.Add(1)
	for open, appendMode := range fh.fhs {
		if appendMode {
			if fh.appendLost == nil {
				fh.appendLost = make(map[FileHandleId]bool)
			}
			fh.appendLost[open] = true
		}
	}
}

// takeAppendLost reports, once for an O_APPEND open, that an append gave bytes up
// since open was made, or since fh.givenUp was givenUp.
func (i *FileHandleToInode) takeAppendLost(fh *FileHandle, open FileHandleId, givenUp uint64) bool {
	i.Lock()
	defer i.Unlock()
	lost := fh.appendLost[open] || fh.givenUp.Load() != givenUp
	delete(fh.appendLost, open)
	return lost
}

// hasOtherOpen reports whether a program has fh open besides the one that made it.
func (i *FileHandleToInode) hasOtherOpen(fh *FileHandle) bool {
	i.RLock()
	defer i.RUnlock()
	for open := range fh.fhs {
		if open != fh.fh && !fh.holds[open] {
			return true
		}
	}
	return false
}

func (i *FileHandleToInode) ReleaseByHandle(fh FileHandleId) *FileHandle {
	i.Lock()
	defer i.Unlock()

	inode, found := i.fh2inode[fh]
	if !found {
		return nil
	}
	// The released id never resolves again: a duplicate RELEASE on it must
	// not decrement the counter a second time.
	delete(i.fh2inode, fh)

	fhHandle, fhFound := i.inode2fh[inode]
	if !fhFound {
		return nil
	}
	delete(fhHandle.fhs, fh)
	delete(fhHandle.holds, fh)
	delete(fhHandle.appendLost, fh)

	// If the counter is already <= 0, a prior Release already started the
	// drain.  Return nil to prevent double-processing.
	if fhHandle.counter <= 0 {
		return nil
	}

	fhHandle.counter--
	if fhHandle.counter <= 0 {
		if fhHandle.asyncFlushPending.Load() || fhHandle.wfs.option.SSES3CSIWrite {
			// Keep the zero-count handle visible until its deferred flush or
			// synchronous SSE rollback finishes. Acquires must wait and retry.
			return fhHandle
		}
		// Fence before a reopen can see the inode without this handle.
		if fhHandle.dirtyContent && !fhHandle.isDeleted {
			(&contentPublication{failure: fhHandle.writebackContentError}).abandon()
		}
		if fhHandle.unpublishedCreate() {
			// As above, until its entry is off the metadata cache.
			return fhHandle
		}
		delete(i.inode2fh, inode)
		i.dropRenamedTo(fhHandle)
		for openFh := range fhHandle.fhs {
			delete(i.fh2inode, openFh)
		}
		fhHandle.fhs = nil
		return fhHandle
	}
	return nil
}

// RemoveFileHandle removes a handle from both maps.  Called after an async
// drain completes to clean up the handle that was intentionally kept in the
// maps during the flush.
func (i *FileHandleToInode) RemoveFileHandle(fh FileHandleId, inode uint64) {
	i.Lock()
	defer i.Unlock()
	if fhHandle, ok := i.inode2fh[inode]; ok {
		i.dropRenamedTo(fhHandle)
		for openFh := range fhHandle.fhs {
			delete(i.fh2inode, openFh)
		}
	}
	delete(i.inode2fh, inode)
	delete(i.fh2inode, fh)
}

// openFhIds returns the live fh values minted for an inode's shared handle —
// one per still-open description.
func (i *FileHandleToInode) openFhIds(inode uint64) []FileHandleId {
	i.RLock()
	defer i.RUnlock()
	fh := i.inode2fh[inode]
	if fh == nil {
		return nil
	}
	ids := make([]FileHandleId, 0, len(fh.fhs))
	for id := range fh.fhs {
		ids = append(ids, id)
	}
	return ids
}
