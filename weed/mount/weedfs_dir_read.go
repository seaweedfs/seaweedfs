package mount

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"golang.org/x/sync/semaphore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type DirectoryHandleId uint64

const (
	directoryStreamBaseOffset = 2 // . & ..
	batchSize                 = 1000
)

// readdirContext marks the meta cache listing as reading attributes only. A
// readdir never looks at a chunk list, and building one per child is most of
// the cost of decoding a wide directory.
var readdirContext = filer_pb.WithChunksOmitted(context.Background())

// DirectoryHandle represents an open directory handle.
// It maintains state for directory listing pagination and is protected by a mutex
// to handle concurrent readdir operations from NFS-Ganesha and other multi-threaded clients.
type DirectoryHandle struct {
	inode atomic.Uint64 // of the directory; 0 if not known: an older mount handed it over
	sync.Mutex
	isFinished        bool
	entryStream       []*filer.Entry
	entryStreamOffset uint64
	// lastListedName is how far the store itself reached, which runs ahead of
	// the last visible entry whenever children are dropped as expired. On a
	// handle put at an offset it holds no entries for, it is the name that
	// offset was sent with: where the listing the offset comes from had reached.
	lastListedName string
	snapshotTsNs   int64 // snapshot timestamp for consistent readdir in direct mode
	left           bool  // the filer has the directory at another path than this mount
}

func (dh *DirectoryHandle) reset() {
	dh.isFinished = false
	dh.lastListedName = ""
	dh.snapshotTsNs = 0
	// Nil out pointers to allow garbage collection of old entries,
	// then reuse the slice's capacity to avoid re-allocations.
	for i := range dh.entryStream {
		dh.entryStream[i] = nil
	}
	dh.entryStream = dh.entryStream[:0]
	dh.entryStreamOffset = directoryStreamBaseOffset
}

// dropConsumed releases the entries the client has already walked past.
// Offsets are indexes into the stream from entryStreamOffset, so advancing the
// two together keeps them lined up; one entry is kept back because the next
// batch resumes from the name immediately before the offset.
func (dh *DirectoryHandle) dropConsumed(offset uint64) {
	if offset < dh.entryStreamOffset {
		return
	}
	trim := int(offset-dh.entryStreamOffset) - 1
	if trim <= 0 || trim > len(dh.entryStream) {
		return
	}
	copy(dh.entryStream, dh.entryStream[trim:])
	for i := len(dh.entryStream) - trim; i < len(dh.entryStream); i++ {
		dh.entryStream[i] = nil
	}
	dh.entryStream = dh.entryStream[:len(dh.entryStream)-trim]
	dh.entryStreamOffset += uint64(trim)
}

type DirectoryHandleToInode struct {
	sync.Mutex
	dir2inode map[DirectoryHandleId]*DirectoryHandle
}

func NewDirectoryHandleToInode() *DirectoryHandleToInode {
	return &DirectoryHandleToInode{
		dir2inode: make(map[DirectoryHandleId]*DirectoryHandle),
	}
}

// hasOpen reports whether a program has the directory open.
func (dm *DirectoryHandleToInode) hasOpen(inode uint64) bool {
	dm.Lock()
	defer dm.Unlock()
	for _, dh := range dm.dir2inode {
		if dh.inode.Load() == inode {
			return true
		}
	}
	return false
}

func (wfs *WFS) AcquireDirectoryHandle() (DirectoryHandleId, *DirectoryHandle) {
	fh := DirectoryHandleId(util.RandomUint64())

	wfs.dhMap.Lock()
	defer wfs.dhMap.Unlock()
	dh := &DirectoryHandle{}
	dh.reset()
	wfs.dhMap.dir2inode[fh] = dh
	return fh, dh
}

func (wfs *WFS) GetDirectoryHandle(dhid DirectoryHandleId) *DirectoryHandle {
	wfs.dhMap.Lock()
	defer wfs.dhMap.Unlock()
	if dh, found := wfs.dhMap.dir2inode[dhid]; found {
		return dh
	}
	dh := &DirectoryHandle{}
	dh.reset()
	wfs.dhMap.dir2inode[dhid] = dh
	return dh
}

func (wfs *WFS) ReleaseDirectoryHandle(dhid DirectoryHandleId) {
	wfs.dhMap.Lock()
	defer wfs.dhMap.Unlock()
	delete(wfs.dhMap.dir2inode, dhid)
}

// Directory handling

/** Open directory
 *
 * Unless the 'default_permissions' mount option is given,
 * this method should check if opendir is permitted for this
 * directory. Optionally opendir may also return an arbitrary
 * filehandle in the fuse_file_info structure, which will be
 * passed to readdir, releasedir and fsyncdir.
 */
func (wfs *WFS) OpenDir(cancel <-chan struct{}, input *fuse.OpenIn, out *fuse.OpenOut) (code fuse.Status) {
	if !wfs.inodeToPath.HasInode(input.NodeId) {
		return fuse.ENOENT
	}
	if _, status := wfs.inodeToPath.GetPath(input.NodeId); status != fuse.OK {
		// Listing it would fail with ENOENT, which readdir(3) takes for the end
		// of the directory: the program would see an empty one.
		if status = wfs.pathlessDirStatus(input.NodeId, status); status != fuse.ENOENT {
			return status
		}
	}
	dhid, dh := wfs.AcquireDirectoryHandle()
	dh.inode.Store(input.NodeId)
	out.Fh = uint64(dhid)
	// Let the kernel keep the listing in the directory's page cache, so
	// reopening the directory does not reach the mount at all. Local mutations
	// drop that cache in the kernel; remote ones arrive through the metadata
	// subscription, which notifies the kernel per changed directory. A kernel
	// too old for the flag ignores it. A local change drops it for the inode it
	// is made through only: a directory held by several is listed here every time.
	if len(wfs.inodeToPath.SameDirectory(input.NodeId)) == 1 {
		out.OpenFlags |= fuse.FOPEN_CACHE_DIR | fuse.FOPEN_KEEP_CACHE
	}
	return fuse.OK
}

/** Release directory
 *
 * If the directory has been removed after the call to opendir, the
 * path parameter will be NULL.
 */
func (wfs *WFS) ReleaseDir(input *fuse.ReleaseIn) {
	wfs.ReleaseDirectoryHandle(DirectoryHandleId(input.Fh))
}

/** Synchronize directory contents
 *
 * If the directory has been removed after the call to opendir, the
 * path parameter will be NULL.
 *
 * If the datasync parameter is non-zero, then only the user data
 * should be flushed, not the meta data
 */
func (wfs *WFS) FsyncDir(cancel <-chan struct{}, input *fuse.FsyncIn) (code fuse.Status) {
	return fuse.OK
}

/** Read directory
 *
 * The filesystem may choose between two modes of operation:
 *
 * 1) The readdir implementation ignores the offset parameter, and
 * passes zero to the filler function's offset.  The filler
 * function will not return '1' (unless an error happens), so the
 * whole directory is read in a single readdir operation.
 *
 * 2) The readdir implementation keeps track of the offsets of the
 * directory entries.  It uses the offset parameter and always
 * passes non-zero offset to the filler function.  When the buffer
 * is full (or an error happens) the filler function will return
 * '1'.
 */
func (wfs *WFS) ReadDir(cancel <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) (code fuse.Status) {
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	return wfs.doReadDirectory(ctx, input, fuseDirEntryList{out}, false)
}

func (wfs *WFS) ReadDirPlus(cancel <-chan struct{}, input *fuse.ReadIn, out *fuse.DirEntryList) (code fuse.Status) {
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
	return wfs.doReadDirectory(ctx, input, fuseDirEntryList{out}, true)
}

func (wfs *WFS) doReadDirectory(ctx context.Context, input *fuse.ReadIn, out DirEntrySink, isPlusMode bool) (code fuse.Status) {
	// A rename here moves what is in the directory on the filer before the mount
	// has the new path. Listed at the old one in between, the directory would
	// end early, and nothing would tell.
	unlock, code := wfs.lockListed(ctx, input.NodeId)
	if code != fuse.OK {
		return code
	}
	defer unlock()

	// Get the directory handle and lock it for the duration of this operation.
	// This serializes concurrent readdir calls on the same handle, fixing the
	// race condition that caused hangs with NFS-Ganesha.
	dh := wfs.GetDirectoryHandle(DirectoryHandleId(input.Fh))
	dh.Lock()
	defer dh.Unlock()

	// So does a rename by another client, and its event comes a moment later.
	for {
		if code = wfs.readDirectory(ctx, input, out, dh, isPlusMode); code != nameLost {
			return code
		}
	}
}

// readDirectory is doReadDirectory with the locks held. The status is nameLost, with
// nothing in the reply, if the filer turns out not to have the directory where it was
// listed. The handle keeps that, and the next call first asks where it is.
func (wfs *WFS) readDirectory(ctx context.Context, input *fuse.ReadIn, out DirEntrySink, dh *DirectoryHandle, isPlusMode bool) (code fuse.Status) {
	listingCtx := filer_pb.WithChunksOmitted(ctx)

	if input.Offset == 0 {
		dh.reset()
	} else if input.Offset < dh.entryStreamOffset {
		// Seeking back before what the handle still holds. Start the directory
		// again rather than reporting nothing; the preload below refills up to
		// the requested offset.
		dh.reset()
	} else if dh.isFinished && input.Offset == dh.entryStreamOffset+uint64(len(dh.entryStream)) {
		// Right after the last entry of a directory listed to its end. An
		// offset further on comes from another listing and starts over below.
		return fuse.OK
	}

	var at util.FullPath // where the filer has the directory
	if dh.left {
		if at, code = wfs.awaitDirPath(ctx, input.NodeId); code != fuse.OK {
			return code
		}
	}
	moves := wfs.inodeToPath.DirMoves()
	dirPath, code := wfs.inodeToPath.GetPath(input.NodeId)
	if code != fuse.OK {
		return wfs.pathlessDirStatus(input.NodeId, code)
	}
	wfs.inodeToPath.TouchDirectory(dirPath)
	if !dh.left {
		at = dirPath
	}
	dh.left = at != dirPath

	inDir := string(dirPath.Child(""))
	var dirEntry fuse.DirEntry
	// Only a reference makes a child worth entering in the inode table: without
	// one nothing ever arrives to take the entry back out again. While the table
	// has the directory at its old path, the kernel gets no more than the names.
	namesOnly := at != dirPath && out.TakesLookupRef()
	takesLookupRef := isPlusMode && out.TakesLookupRef() && !namesOnly
	// The kernel never gets the entry a reply has no room for, so it never
	// forgets it. The reference goes back after the walk, which holds the lock
	// of the metadata cache: a directory's last one waits for the cache's queue.
	var unsent uint64
	defer func() {
		if unsent != 0 {
			wfs.Forget(unsent, 1)
		}
	}()
	// So does the lookup of what has the name now that was listed with another
	// directory: the entry can be from before or after the change.
	type listedDir struct {
		path   util.FullPath
		seenNs int64
	}
	var another []listedDir
	defer func() {
		for _, dir := range another {
			if entry, _, status := wfs.maybeLoadEntry(ctx, dir.path); status == fuse.OK && entry.IsDirectory {
				wfs.inodeToPath.FoundDirectory(dir.path, dir.seenNs, entry.GetAttributes().GetInode(), entry.CommitTsNs, moves)
			}
		}
	}()
	// A failed reply never reaches the kernel: the attributes recorded for its
	// entries stay unknown, and their references are not the kernel's to forget.
	var replied []uint64
	began := time.Now()
	// The names this reply carries, and the offset of the first: what a later
	// request resumes after when its handle no longer holds, or never held,
	// the entries before its offset.
	var sentNames []string
	var sentOffset uint64
	defer func() {
		if code != fuse.OK {
			for _, inode := range replied {
				wfs.distrustKernelReply(inode, began)
				if takesLookupRef {
					wfs.Forget(inode, 1)
				}
			}
			return
		}
		wfs.listedNames.record(input.NodeId, sentOffset, sentNames)
	}()
	startsWithDots := input.Offset < directoryStreamBaseOffset
	left := false // the directory was renamed while it was listed
	defer func() {
		if left && code == fuse.OK {
			code = nameLost
		}
		if code != nameLost {
			return
		}
		dh.left = true
		// What the reply has goes out, and the next request asks for the rest.
		if startsWithDots || len(sentNames) > 0 {
			code = fuse.OK
		}
	}()

	// index is the position in entryStream, used to calculate the offset for next readdir
	processEachEntryFn := func(entry *filer.Entry, index int64) bool {
		dirEntry.Name = entry.Name()
		dirEntry.Mode = toSyscallMode(entry.Mode)
		// Rebuild only for a sanitized name, the one a LOOKUP carries, or for an
		// entry the handle took before the directory was renamed.
		childPath := entry.FullPath
		if name, below := strings.CutPrefix(string(childPath), inDir); !below || name != dirEntry.Name {
			childPath = dirPath.Child(dirEntry.Name)
		}
		var inode uint64
		if takesLookupRef {
			inode = wfs.inodeToPath.LookupListed(input.NodeId, childPath, entry.Crtime.Unix(), entry.IsDirectory(), len(entry.HardLinkId) > 0, wfs.hardLinkInode(entry.Inode, entry.HardLinkId), entry.CommitTsNs, moves)
			if left = inode == 0; left {
				return false
			}
			wfs.indexInode(ctx, childPath, entry)
			if entry.IsDirectory() {
				if seenNs, found := wfs.inodeToPath.ListedAnother(childPath, entry.Inode); found {
					another = append(another, listedDir{childPath, seenNs})
				}
			}
		} else {
			inode = wfs.inodeToPath.InodeForListing(childPath, entry.Crtime.Unix(), entry.Inode)
		}
		dirEntry.Ino = inode

		// Set Off to the next offset so client can resume from correct position
		dirEntry.Off = dh.entryStreamOffset + uint64(index) + 1

		if !isPlusMode {
			if !out.AddEntry(dirEntry) {
				return false
			}
		} else {
			entryOut := out.AddEntryPlus(dirEntry)
			if entryOut == nil {
				if takesLookupRef {
					unsent = inode
				}
				return false
			}
			if !namesOnly {
				if fh, found := wfs.fhMap.FindFileHandle(inode); found {
					glog.V(4).Infof("readdir opened file %s", childPath)
					if opened := fh.GetEntry().filerEntry(string(dirPath)); opened != nil {
						entry = opened
					}
				}
				wfs.outputFilerEntry(entryOut, inode, entry)
				replied = append(replied, inode)
				if entry.IsDirectory() {
					wfs.applyInMemoryDirMtime(&entryOut.Attr, inode)
				}
			}
		}
		if len(sentNames) == 0 {
			sentOffset = dirEntry.Off
		}
		sentNames = append(sentNames, dirEntry.Name)
		return true
	}

	if input.Offset < directoryStreamBaseOffset {
		if !isPlusMode {
			if input.Offset == 0 {
				out.AddEntry(fuse.DirEntry{Mode: fuse.S_IFDIR, Name: ".", Off: 1})
			}
			out.AddEntry(fuse.DirEntry{Mode: fuse.S_IFDIR, Name: "..", Off: 2})
		} else {
			if input.Offset == 0 {
				out.AddEntryPlus(fuse.DirEntry{Mode: fuse.S_IFDIR, Name: ".", Off: 1})
			}
			out.AddEntryPlus(fuse.DirEntry{Mode: fuse.S_IFDIR, Name: "..", Off: 2})
		}
		input.Offset = directoryStreamBaseOffset
	}

	var lastEntryName string

	// Both the cached and the direct walk page through the same stream, and a
	// directory read through is precisely one too big to hold, so drop the
	// consumed head before either of them appends to it.
	dh.dropConsumed(input.Offset)

	// The handle holds nothing up to this offset: it is new, was started over
	// above, or a seekdir moved it ahead. The kernel has the offset from an
	// earlier listing, so the handle starts over there, and the walk carries on
	// after the name that listing sent with it. Only an offset with no name on
	// record is found by counting entries from the first child, below.
	if input.Offset > dh.entryStreamOffset+uint64(len(dh.entryStream)) {
		name, found := wfs.listedNames.sentWith(input.NodeId, input.Offset)
		dh.reset()
		if found {
			dh.entryStreamOffset = input.Offset
			dh.lastListedName = name
		}
	}

	if at != dirPath || wfs.inodeToPath.ShouldReadDirectoryDirect(dirPath) {
		return wfs.readDirectoryDirect(ctx, input, out, dh, at, processEachEntryFn)
	}

	// Read from cache first, then load next batch if needed
	if input.Offset >= dh.entryStreamOffset {
		// Handle case: new handle with non-zero offset but empty cache
		// This happens when NFS-Ganesha opens multiple directory handles
		if len(dh.entryStream) == 0 && input.Offset > dh.entryStreamOffset {
			skipCount := int64(input.Offset - dh.entryStreamOffset)

			if err := wfs.ensureDirectoryVisited(ctx, dirPath); err != nil {
				if errors.Is(err, meta_cache.ErrDirectoryLeft) {
					return nameLost
				}
				var tooLarge *meta_cache.DirectoryTooLargeError
				if errors.As(err, &tooLarge) {
					return wfs.readDirectoryDirect(ctx, input, out, dh, dirPath, processEachEntryFn)
				}
				var refused *meta_cache.LocalStoreError
				if errors.As(err, &refused) {
					return wfs.readDirectoryDirectStoreRefused(ctx, input, out, dh, dirPath, processEachEntryFn)
				}
				return dirReadStatus(ctx, err, "dir ReadDirAll %s: %v", dirPath, err)
			}

			// Serve the maintained-but-unverified cache if the filer is unreachable.
			if err := meta_cache.EnsureListingFresh(ctx, wfs.metaCache, wfs, dirPath, ""); err != nil {
				if errors.Is(err, meta_cache.ErrRefreshRangeTooLarge) {
					// re-tile with a full rebuild; serve this request direct
					wfs.purgeDirectoryCache(dirPath)
					return wfs.readDirectoryDirect(ctx, input, out, dh, dirPath, processEachEntryFn)
				}
				glog.V(1).Infof("refresh %s sections: %v", dirPath, err)
			}

			// Load entries from beginning to fill cache up to the requested offset
			storeLastName, loadErr := wfs.metaCache.ListDirectoryEntries(listingCtx, dirPath, "", false, skipCount+int64(batchSize), func(entry *filer.Entry) (bool, error) {
				dh.entryStream = append(dh.entryStream, entry)
				return true, nil
			})
			if errors.Is(loadErr, meta_cache.ErrDirectoryNotCached) {
				return wfs.readDirectoryDirect(ctx, input, out, dh, dirPath, processEachEntryFn)
			}
			dh.lastListedName = storeLastName
			if loadErr != nil {
				return dirReadStatus(ctx, loadErr, "list meta cache: %v", loadErr)
			}
		}

		if input.Offset > dh.entryStreamOffset {
			entryPreviousIndex := (input.Offset - dh.entryStreamOffset) - 1
			if uint64(len(dh.entryStream)) > entryPreviousIndex {
				lastEntryName = dh.entryStream[entryPreviousIndex].Name()
			} else {
				// The stream runs from the directory's first child, so failing to
				// reach the entry before this offset means the directory has since
				// shrunk past it. Listing on from an empty name would replay the
				// directory from the start and hand the client every name twice.
				dh.isFinished = true
				return fuse.OK
			}
		}

		entryCurrentIndex := int64(input.Offset - dh.entryStreamOffset)
		for int64(len(dh.entryStream)) > entryCurrentIndex {
			entry := dh.entryStream[entryCurrentIndex]
			if processEachEntryFn(entry, entryCurrentIndex) {
				lastEntryName = entry.Name()
				entryCurrentIndex++
			} else {
				return fuse.OK
			}
		}

		// A hand-over to the direct path below keeps the pagination state on
		// dh, so it carries on from wherever the cached walk reached -- within
		// this request too: the entries the walk just put in the reply are not
		// to be sent again.
		resumed := *input
		resumed.Offset = dh.entryStreamOffset + uint64(entryCurrentIndex)

		// Cache exhausted, load next batch
		if err := wfs.ensureDirectoryVisited(ctx, dirPath); err != nil {
			if errors.Is(err, meta_cache.ErrDirectoryLeft) {
				return nameLost
			}
			var tooLarge *meta_cache.DirectoryTooLargeError
			if errors.As(err, &tooLarge) {
				return wfs.readDirectoryDirect(ctx, &resumed, out, dh, dirPath, processEachEntryFn)
			}
			var refused *meta_cache.LocalStoreError
			if errors.As(err, &refused) {
				return wfs.readDirectoryDirectStoreRefused(ctx, &resumed, out, dh, dirPath, processEachEntryFn)
			}
			return dirReadStatus(ctx, err, "dir ReadDirAll %s: %v", dirPath, err)
		}

		// Page from where the store itself reached, not from the last entry the
		// sink saw. An expired child is counted against the batch and then
		// dropped, so resuming from the last visible name would re-read it every
		// round and never get past a batch that was entirely expired.
		if dh.lastListedName > lastEntryName {
			lastEntryName = dh.lastListedName
		}

		// Serve the maintained-but-unverified cache if the filer is unreachable.
		if err := meta_cache.EnsureListingFresh(ctx, wfs.metaCache, wfs, dirPath, lastEntryName); err != nil {
			if errors.Is(err, meta_cache.ErrRefreshRangeTooLarge) {
				// re-tile with a full rebuild; serve this request direct
				wfs.purgeDirectoryCache(dirPath)
				return wfs.readDirectoryDirect(ctx, &resumed, out, dh, dirPath, processEachEntryFn)
			}
			glog.V(1).Infof("refresh %s sections: %v", dirPath, err)
		}

		// A batch the store filled with expired entries only adds nothing, and
		// a reply left empty ends the listing in the kernel: list the next one.
		for {
			streamLen := len(dh.entryStream)
			bufferFull := false
			storeLastName, loadErr := wfs.metaCache.ListDirectoryEntries(listingCtx, dirPath, lastEntryName, false, int64(batchSize), func(entry *filer.Entry) (bool, error) {
				currentIndex := int64(len(dh.entryStream))
				dh.entryStream = append(dh.entryStream, entry)
				if !processEachEntryFn(entry, currentIndex) {
					bufferFull = true
					return false, nil
				}
				return true, nil
			})
			if errors.Is(loadErr, meta_cache.ErrDirectoryNotCached) {
				return wfs.readDirectoryDirect(ctx, &resumed, out, dh, dirPath, processEachEntryFn)
			}
			if loadErr != nil {
				return dirReadStatus(ctx, loadErr, "list meta cache: %v", loadErr)
			}
			dh.lastListedName = storeLastName

			// The store reaching nothing is the only sound end-of-directory signal:
			// a batch can come back short because entries expired, not because the
			// directory ran out.
			if !bufferFull && storeLastName == "" {
				dh.isFinished = true
			}
			if storeLastName == "" || len(dh.entryStream) > streamLen {
				break
			}
			if err := ctx.Err(); err != nil {
				return dirReadStatus(ctx, err, "list meta cache: %v", err)
			}
			lastEntryName = storeLastName
		}
	}

	return fuse.OK
}

// leftPath is dirLeft for the directory this mount has at path.
func (wfs *WFS) leftPath(ctx context.Context, path util.FullPath) bool {
	inode, _ := wfs.inodeToPath.GetInode(path)
	return wfs.dirLeft(ctx, inode, path)
}

// dirLeft reports whether the filer no longer has the directory inode at path. An
// answer that does not tell is a no.
func (wfs *WFS) dirLeft(ctx context.Context, inode uint64, path util.FullPath) bool {
	there, err := wfs.dirAt(ctx, inode, path)
	return err == nil && !there
}

// dirAt reports whether the filer has the directory inode at path.
func (wfs *WFS) dirAt(ctx context.Context, inode uint64, path util.FullPath) (there bool, err error) {
	if string(path) == wfs.option.FilerMountRootPath {
		return true, nil
	}
	entry, _, _, err := filer_pb.GetEntry(ctx, wfs, path)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !wfs.inodeToPath.IsOtherDirectory(inode, entry.GetAttributes().GetInode()), nil
}

// awaitDirPath returns where the filer has the directory inode, which it no longer
// has at its path here: another client renamed it, and the event may be still to
// come. The cache tells the new path first. The inode table has it once the kernel
// was told of every change before, and for one in this directory, it waits until the
// listing is answered.
func (wfs *WFS) awaitDirPath(ctx context.Context, inode uint64) (path util.FullPath, code fuse.Status) {
	for start, pause := time.Now(), 5*time.Millisecond; ; pause *= 2 {
		if path, code = wfs.inodeToPath.GetPath(inode); code != fuse.OK {
			return "", wfs.pathlessDirStatus(inode, code)
		}
		if to, found := wfs.metaCache.RenamedDir(wfs.inodeToPath.DirectoryNumber(inode)); found {
			path = to
		}
		// It has left once: without an answer, it is not taken to be there.
		if there, _ := wfs.dirAt(ctx, inode, path); there {
			return path, fuse.OK
		}
		if wfs.removedDirAt(inode, path) != nil {
			return "", fuse.ENOENT // the end, as of any removed directory
		}
		if ctx.Err() != nil {
			return "", fuse.EINTR // also when the lookup outlasted the wait
		}
		if time.Since(start) > lostNameWait {
			return "", fuse.Status(syscall.ESTALE)
		}
		select {
		case <-ctx.Done():
			return "", fuse.EINTR
		case <-time.After(pause):
		}
	}
}

// dirReadStatus maps a failed directory read to a FUSE status.
//
// A canceled read is retryable and must be reported as EINTR, never as EIO:
// the kernel hands EIO from readdirent straight to the caller, and kubelet's
// applyFSGroup then fails the volume mount instead of retrying. A cancellation
// that arrives with the local context still alive belongs to a shared build
// that another requester abandoned — the read itself can still be retried, and
// a gRPC cancellation of the listing classifies the same way. Only real
// failures are worth an error log; interruptions are ordinary.
func dirReadStatus(ctx context.Context, err error, format string, args ...any) fuse.Status {
	if ctx.Err() != nil ||
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		status.Code(err) == codes.Canceled || status.Code(err) == codes.DeadlineExceeded {
		return fuse.EINTR
	}
	glog.Errorf(format, args...)
	return fuse.EIO
}

// ensureDirectoryVisited pulls the directory into the local cache, unless it is
// too large to cache: then the directory is marked read-through, so later
// listings go straight to the filer without re-asking. A directory the local
// store refused (cache disk full) is not marked: the store's own backoff
// decides when a listing tries to cache again.
func (wfs *WFS) ensureDirectoryVisited(ctx context.Context, dirPath util.FullPath) error {
	err := meta_cache.EnsureVisited(ctx, wfs.metaCache, wfs, dirPath, wfs.option.CacheDirMaxEntries)
	var tooLarge *meta_cache.DirectoryTooLargeError
	if errors.As(err, &tooLarge) {
		wfs.inodeToPath.MarkDirectoryReadThrough(dirPath, time.Now())
	}
	return err
}

// storeRefusedListingLimit caps the directory listings one mount reads through
// at once while its local store refuses writes. Every listing of the mount
// then goes to the filer instead of the cache; the cap spreads a burst out
// rather than sending it all at once.
const storeRefusedListingLimit = 4

// readDirectoryDirectStoreRefused serves a listing from the filer because the
// local store could not cache the directory, at most storeRefusedListingLimit
// of them at a time per mount.
func (wfs *WFS) readDirectoryDirectStoreRefused(ctx context.Context, input *fuse.ReadIn, out DirEntrySink, dh *DirectoryHandle, dirPath util.FullPath, processEachEntryFn func(entry *filer.Entry, index int64) bool) fuse.Status {
	slots := wfs.storeRefusedListingSlots()
	if err := slots.Acquire(ctx, 1); err != nil {
		return fuse.EINTR
	}
	defer slots.Release(1)
	return wfs.readDirectoryDirect(ctx, input, out, dh, dirPath, processEachEntryFn)
}

func (wfs *WFS) storeRefusedListingSlots() *semaphore.Weighted {
	wfs.storeRefusedListingsOnce.Do(func() {
		wfs.storeRefusedListings = semaphore.NewWeighted(storeRefusedListingLimit)
	})
	return wfs.storeRefusedListings
}

func (wfs *WFS) readDirectoryDirect(ctx context.Context, input *fuse.ReadIn, out DirEntrySink, dh *DirectoryHandle, dirPath util.FullPath, processEachEntryFn func(entry *filer.Entry, index int64) bool) fuse.Status {
	listingCtx := filer_pb.WithChunksOmitted(ctx)
	var lastEntryName string

	if input.Offset >= dh.entryStreamOffset {
		if len(dh.entryStream) == 0 && input.Offset > dh.entryStreamOffset {
			skipCount := uint32(input.Offset-dh.entryStreamOffset) + batchSize
			entries, listed, snapshotTs, err := loadDirectoryEntriesDirect(listingCtx, wfs, wfs.option.UidGidMapper, dirPath, "", false, skipCount, dh.snapshotTsNs, wfs.option.IncludeSystemEntries)
			if err != nil {
				return dirReadStatus(ctx, err, "list filer directory: %v", err)
			}
			if listed.MayHaveLeft() && wfs.dirLeft(ctx, input.NodeId, dirPath) {
				return nameLost
			}
			dh.entryStream = append(dh.entryStream, wfs.withLocalOnly(listingCtx, dirPath, entries, "", listed.Count < int(skipCount))...)
			if dh.snapshotTsNs == 0 {
				dh.snapshotTsNs = snapshotTs
			}
		}

		if input.Offset > dh.entryStreamOffset {
			entryPreviousIndex := (input.Offset - dh.entryStreamOffset) - 1
			if uint64(len(dh.entryStream)) > entryPreviousIndex {
				lastEntryName = dh.entryStream[entryPreviousIndex].Name()
			} else {
				// See the cached path: the directory shrank past this offset, and
				// resuming from an empty name would replay it from the start.
				dh.isFinished = true
				return fuse.OK
			}
		}

		entryCurrentIndex := int64(input.Offset - dh.entryStreamOffset)
		for int64(len(dh.entryStream)) > entryCurrentIndex {
			entry := dh.entryStream[entryCurrentIndex]
			if processEachEntryFn(entry, entryCurrentIndex) {
				lastEntryName = entry.Name()
				entryCurrentIndex++
			} else {
				return fuse.OK
			}
		}

		// As in the cached walk, page from where the listing reached: that is
		// all a handle put at its offset by name has to go by.
		if dh.lastListedName > lastEntryName {
			lastEntryName = dh.lastListedName
		}

		entries, listed, snapshotTs, err := loadDirectoryEntriesDirect(listingCtx, wfs, wfs.option.UidGidMapper, dirPath, lastEntryName, false, batchSize, dh.snapshotTsNs, wfs.option.IncludeSystemEntries)
		if err != nil {
			return dirReadStatus(ctx, err, "list filer directory: %v", err)
		}
		if listed.MayHaveLeft() && wfs.dirLeft(ctx, input.NodeId, dirPath) {
			return nameLost
		}
		if dh.snapshotTsNs == 0 {
			dh.snapshotTsNs = snapshotTs
		}
		// Only a short page from the filer ends the directory: the hidden
		// system entries the loader leaves out shorten a full one.
		lastPage := listed.Count < int(batchSize)
		entries = wfs.withLocalOnly(listingCtx, dirPath, entries, lastEntryName, lastPage)

		// The whole page goes on the handle, and the next requests take what
		// this reply has no room for from there, as from the cache, rather
		// than listing the filer again and merging the unflushed creates again
		// for every reply.
		bufferFull := false
		for _, entry := range entries {
			currentIndex := int64(len(dh.entryStream))
			dh.entryStream = append(dh.entryStream, entry)
			if !bufferFull && !processEachEntryFn(entry, currentIndex) {
				bufferFull = true
			}
		}
		if !bufferFull && lastPage {
			dh.isFinished = true
			// After a full successful read-through listing, exit direct mode
			// so subsequent reads can use the cache instead of hitting the filer.
			wfs.inodeToPath.MarkDirectoryRefreshed(dirPath, time.Now())
		}
	}

	return fuse.OK
}

// withLocalOnly merges into a page listed from the filer the children this
// mount holds that are not on the filer yet (MetaCache.LocalOnlyChildren),
// such as a file created and not flushed, so a listing read through shows them
// as a cached one does. It takes those named after `after` and up to the
// page's last name, or every one past `after` on the directory's last page;
// later ones come with later pages. The page stays in name order, and a name
// the filer has by now is listed once, as the filer has it.
func (wfs *WFS) withLocalOnly(ctx context.Context, dirPath util.FullPath, page []*filer.Entry, after string, lastPage bool) []*filer.Entry {
	upTo := ""
	if !lastPage {
		if len(page) == 0 {
			return page
		}
		upTo = page[len(page)-1].Name()
	}
	local, err := wfs.metaCache.LocalOnlyChildren(ctx, dirPath, after, upTo)
	if err != nil {
		glog.V(1).Infof("list unflushed children of %s: %v", dirPath, err)
		return page
	}
	if len(local) == 0 {
		return page
	}
	merged := make([]*filer.Entry, 0, len(page)+len(local))
	i, j := 0, 0
	for i < len(page) && j < len(local) {
		switch a, b := page[i].Name(), local[j].Name(); {
		case a < b:
			merged = append(merged, page[i])
			i++
		case b < a:
			merged = append(merged, local[j])
			j++
		default:
			merged = append(merged, page[i])
			i++
			j++
		}
	}
	merged = append(merged, page[i:]...)
	return append(merged, local[j:]...)
}

// loadDirectoryEntriesDirect lists up to limit entries from the filer. listed
// counts every entry the filer sent, the hidden system entries left out of
// entries included, so a caller can tell a full page from the last one.
func loadDirectoryEntriesDirect(ctx context.Context, client filer_pb.FilerClient, uidGidMapper *meta_cache.UidGidMapper, dirPath util.FullPath, startFileName string, includeStart bool, limit uint32, snapshotTsNs int64, includeSystemEntries bool) (entries []*filer.Entry, listed meta_cache.Listed, actualSnapshotTsNs int64, err error) {
	// limit can be a client-supplied resume offset rather than a batch size, so
	// preallocating for it would size the slice from where the caller happened to
	// seek. Reserve a batch and let append find the rest.
	prealloc := limit
	if prealloc > batchSize {
		prealloc = batchSize
	}
	entries = make([]*filer.Entry, 0, prealloc)
	err = client.WithFilerClient(false, func(sc filer_pb.SeaweedFilerClient) error {
		// reset in case a failover retry re-runs a partly streamed page
		entries, listed = entries[:0], meta_cache.Listed{}
		var innerErr error
		actualSnapshotTsNs, innerErr = filer_pb.DoSeaweedListWithSnapshot(ctx, sc, dirPath, "", func(entry *filer_pb.Entry, isLast bool) error {
			listed.Note(entry)
			if !includeSystemEntries && meta_cache.IsHiddenSystemEntry(string(dirPath), entry.Name) {
				return nil
			}
			if uidGidMapper != nil && entry.Attributes != nil {
				entry.Attributes.Uid, entry.Attributes.Gid = uidGidMapper.FilerToLocal(entry.Attributes.Uid, entry.Attributes.Gid)
			}
			entries = append(entries, filer.FromPbEntry(string(dirPath), entry))
			return nil
		}, startFileName, includeStart, limit, snapshotTsNs)
		return innerErr
	})
	if err != nil {
		return nil, listed, actualSnapshotTsNs, err
	}
	return entries, listed, actualSnapshotTsNs, nil
}
