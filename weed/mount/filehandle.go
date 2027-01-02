package mount

import (
	"bytes"
	"crypto/sha256"
	"maps"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mount/meta_cache"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type FileHandleId uint64

var IsDebugFileReadWrite = false

type FileHandle struct {
	fh      FileHandleId
	counter int64
	fhs     map[FileHandleId]bool // live fh values, one per open; guarded by fhMap's lock
	holds   map[FileHandleId]bool // those of fhs that are the mount's own, see hold
	// appendLost: the O_APPEND opens not told yet that an append gave bytes up; guarded by fhMap's lock
	appendLost map[FileHandleId]bool
	joining    atomic.Uint32 // odd while joinCreatedFile settles which file this is
	entry      *LockedEntry
	// Nested handle lock order: wfs.fhLockTable[fh.fh] -> entryLock ->
	// LockedEntry.RWMutex. Paths may use a subset, but must never acquire an
	// earlier lock while holding a later one. Release in reverse order.
	// Only CopyFileRange holds the fhLockTable locks of two handles at once; it
	// takes them in ascending FileHandleId order.
	entryLock       sync.RWMutex
	entryChunkGroup *filer.ChunkGroup
	inode           uint64
	wfs             *WFS
	// former is what the handle served before another client made the file
	// shorter, replaced under the handle lock.
	former atomic.Pointer[formerContent]
	// kernelSize is one more than the size the last attribute reply gave the
	// kernel for the file. Zero: there was none since the handle was made or the
	// file was written here. kernelSizeUnsure: the one with that size failed.
	kernelSize atomic.Int64
	// kernelSizeSince is when kernelSize last changed, a time.Time.
	kernelSizeSince atomic.Value
	// kernelSizeReply numbers the last attribute reply kernelSize accounts for,
	// under openMtimeMu.
	kernelSizeReply uint64
	// kernelInodeOld: a peer changed the file while it was open here, and the
	// kernel is to look it up again once it is closed, see renewKernelInode.
	kernelInodeOld atomic.Bool
	// formerEnd is the page the kernel is to drop before it is told that
	// another client made the file longer.
	formerEnd formerEnd

	// cache file has been written to
	pendingAppend       bool
	pendingAppendOffset uint64
	// nonAppendWrite: a write without O_APPEND, a copy_file_range into the
	// file or a fallocate that grew it reached the handle; its flushes never
	// publish through AppendToEntry again.
	nonAppendWrite bool
	// interruptedCopy: the copy into the file that a signal ended while the
	// filer made it. The filer may store it all the same, until a flush gives
	// the file content. The mount makes the copies itself until then.
	interruptedCopy *interruptedCopy
	// appendUnsettled: an append went out and the entry after it could not be
	// read; until one is adopted, no flush appends the handle's chunks again.
	appendUnsettled bool
	// appendKept: the record a failed flush kept with its outcome unknown,
	// which the next append flush sends only after a look at the entry.
	appendKept *keptAppend
	// stream is where the program has what it appends, openedToAppend that one has
	// opened the file with O_APPEND since the last append. See appendStream.
	stream         appendStream
	openedToAppend atomic.Bool
	// unusedChunks are the handle's own that no entry names or will name, as others
	// have stored their bytes. The next flush has the filer delete them.
	unusedChunks []*filer_pb.FileChunk
	// pendingAttrs: the attribute changes (fuse.FATTR_MODE, _UID, _GID,
	// _MTIME, pendingMtimeSet and pendingXattr) made while the handle was dirty, which its
	// flush still publishes. An append flush publishes them after the append.
	pendingAttrs          uint32
	attrChanges           uint64 // attribute changes made through the handle
	writebackContentError *atomic.Bool
	dirtyMetadata         atomic.Bool // also read without the handle lock by cache rebuilds, lookup and rename
	dirtyContent          bool
	dirtyPages            *PageWriter
	sseStage              *sseCSIStage
	sseCreate             *sseEmptyCreate // original empty publication, under the active handle lock
	sseWriteErr           fuse.Status     // protected by the active handle lock
	reader                *filer.ChunkReadAt
	contentType           string
	asyncFlushPending     atomic.Bool // set in writebackCache mode to defer flush to Release
	asyncFlushUid         uint32      // saved uid for deferred metadata flush
	asyncFlushGid         uint32      // saved gid for deferred metadata flush
	// savedPath is the last known path, for when the inode-to-path state is
	// forgotten. An event can change it while an upload or a flush that waits
	// for the event reads it without the handle's lock.
	savedPath atomic.Pointer[util.FullPath]

	isDeleted bool
	// deleteEpoch counts the times isDeleted was raised, all of them under the
	// handle's flush lock. A caller that raised it and then found it had
	// nothing to delete after all can tell its own mark from a later one.
	deleteEpoch uint64
	// isRenamed is set by a rename whose outcome the mount could not read:
	// the filer may have moved the file, so the deferred flush skips the
	// name the mount still has. A rename that moves the file clears it.
	isRenamed atomic.Bool
	// nameTaken is set when another mount's rename took the name of this
	// unpublished create; its publication is refused from then on.
	nameTaken bool
	// truncatedBy is who made this unpublished create by an open with O_TRUNC,
	// nil for any other: it may replace a file made at its name since. See
	// createAgain.
	truncatedBy *fuse.Owner
	// createFlags are the flags of the open that made this unpublished create: they
	// decide whether it takes a file made at its name since. See openStored.
	createFlags uint32
	// createGid is the group of who made this unpublished create: the file may have
	// that of its directory, see inheritGroup.
	createGid uint32
	// createdIn is the directory this unpublished create was made in, by its inode
	// for the kernel: the file goes along when another client renames it, see
	// followDirectory.
	createdIn atomic.Uint64
	// linkRefresh is the hard link id of a link change whose stored entry
	// could not be read; the next flush reads it before publishing.
	linkRefresh []byte
	// linkedAt is the name a peer last gave the hard-linked file where another
	// file had it here, see nameOpenHandle. A handle whose last name goes is
	// flushed there, if the filer still has the file at it.
	linkedAt util.FullPath
	// followedRename is the rename event the handle last followed to a new
	// name. The event's other half, for that name, brings the handle its own
	// file.
	followedRename followedRename
	// takenName is the name another client's file took from this one, which
	// had unflushed writes: the handle keeps it, and its flushes fail.
	takenName atomic.Value // util.FullPath
	// openedToWrite is the time of the last open for writing, in Unix
	// nanoseconds, or zero once the filer has stored the file at its name
	// since: see awaitTakenName and endHandle.
	openedToWrite atomic.Int64
	// dirSaved is closed once the times are saved that the file's create gave
	// its directory, when its flushes wait for that: see awaitDirSaved.
	dirSaved atomic.Value // <-chan struct{}

	// leftOutTsNs is the time of the latest chunk that the last periodic flush
	// left out, see flushFileMetadata. Under the handle lock.
	leftOutTsNs int64
	// growth is the size the file was grown to, see fileGrowth.
	growth fileGrowth

	// pageWrites counts the pages added to dirtyPages, under the handle lock.
	pageWrites atomic.Uint64
	// givenUp counts the appends that gave their bytes up unstored, before they do.
	givenUp atomic.Uint64
	// takenOver holds the opens a handover brought: the kernel keeps the page
	// cache mode the mount before gave them. It is filled before the handle is
	// in the maps and only read after.
	takenOver map[FileHandleId]bool

	// writeAfterTsNs is the latest chunk or write time the handle has seen,
	// which a write of its own orders after.
	writeAfterTsNs atomic.Int64

	// entryVersionTsNs is the filer log position the handle's entry reflects.
	// State at or below it must not replace the entry — that rolls it back.
	entryVersionTsNs atomic.Int64

	// entryVersionSignature identifies the filer whose clock stamped
	// entryVersionTsNs, when it came from an RPC fence. Positions from a
	// different filer are not comparable, so an event that filer did not log
	// is applied rather than fenced out. Zero when the version came from an
	// event, whose ordering the subscription already provides.
	entryVersionSignature atomic.Int32

	// renamedTsNs is the commit stamp of the last rename of the file made here.
	// The base keeps the stamp from before it.
	renamedTsNs atomic.Int64

	// baseEntry snapshots the filer state last installed or acknowledged.
	// Local writes move the live entry away from it, so "is this event new"
	// must be judged here, not against the live entry. Always store a clone.
	baseEntry atomic.Pointer[filer_pb.Entry]

	// sinceBase marks a truncate or chunk rewrite over baseEntry that a
	// merge must honor: later writes can grow the file past a truncate, and
	// rewritten chunks carry the handle's view of the base.
	sinceBase atomic.Pointer[baseMark]

	// chunkViewStale marks a read view whose manifest resolution failed; the
	// next read or lseek resolves the entry's chunks again.
	chunkViewStale atomic.Bool

	// dlmLock holds the distributed lock for cross-mount write coordination.
	// Non-nil only when -dlm is enabled and the file was opened for writing.
	// Acquired in AcquireHandle, released in ReleaseHandle.
	// An empty one is filled by giveLock.
	dlmLock atomic.Pointer[cluster.LiveLock]

	// dlmAsk is the open that waits for dlmLock at the filer, or reads the entry
	// after it, if any.
	dlmAsk atomic.Pointer[dlmAsk]

	// dlmUnread is set from when an open gets dlmLock until the entry is read.
	dlmUnread atomic.Bool

	// remoteInstallMu keeps a remote install from splitting an upload's
	// append to the entry and its chunk group. An invalidate can
	// destroy dirty pages under entryLock, so uploads holding attachLock
	// must not acquire entryLock.
	remoteInstallMu sync.Mutex

	// for debugging
	mirrorFile *os.File
}

func newFileHandle(wfs *WFS, handleId FileHandleId, inode uint64, entry *filer_pb.Entry) *FileHandle {
	fh := &FileHandle{
		fh:      handleId,
		counter: 1,
		fhs:     map[FileHandleId]bool{handleId: false},
		inode:   inode,
		wfs:     wfs,
	}
	// dirtyPages: newContinuousDirtyPages(file, writeOnly),
	fh.dirtyPages = newPageWriter(fh, wfs.option.ChunkSizeLimit)
	fh.entry = &LockedEntry{
		Entry: entry,
	}
	if entry != nil {
		fh.SetEntry(entry)
		fh.baseEntry.Store(proto.Clone(entry).(*filer_pb.Entry))
	}

	if IsDebugFileReadWrite {
		var err error
		fh.mirrorFile, err = os.OpenFile("/tmp/sw/"+entry.Name, os.O_RDWR|os.O_CREATE, 0600)
		if err != nil {
			println("failed to create mirror:", err.Error())
		}
	}

	return fh
}

func (fh *FileHandle) FullPath() util.FullPath {
	if fp, status := fh.wfs.inodeToPath.GetPath(fh.inode); status == fuse.OK {
		return fp
	}
	return fh.lastKnownPath()
}

// lastKnownPath is the path that RememberPath was last given, or "".
func (fh *FileHandle) lastKnownPath() util.FullPath {
	if saved := fh.savedPath.Load(); saved != nil {
		return *saved
	}
	return ""
}

func (fh *FileHandle) RememberPath(fullPath util.FullPath) {
	if fullPath == "" {
		return
	}
	dir, name := fullPath.DirAndName()
	saved := util.FullPath(dir).Child(name)
	fh.savedPath.Store(&saved)
	if fh.wfs != nil {
		fh.wfs.exportedHandles.RememberPath(fh.inode, fullPath)
	}
}

func (fh *FileHandle) GetEntry() *LockedEntry {
	return fh.entry
}

// entrySnapshot copies the handle's entry under the locks of both of its
// writers, as GetAttr reads it: Write and the metadata flush change size,
// times and chunks under the handle lock, while async upload workers append
// chunks under the LockedEntry lock.
func (fh *FileHandle) entrySnapshot(dir string) *filer.Entry {
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("entrySnapshot", fh.fh, util.SharedLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	fh.entry.RLock()
	var snapshot *filer_pb.Entry
	if fh.entry.Entry != nil {
		snapshot = proto.Clone(fh.entry.Entry).(*filer_pb.Entry)
	}
	fh.entry.RUnlock()
	if snapshot == nil {
		return nil
	}
	return filer.FromPbEntry(dir, snapshot)
}

// writeTsNs is the time a write of the handle's at now orders by: after the
// chunks it has seen, which another clock may have stamped later, as the
// filer stamps those of a cached object with its own, and after its earlier
// writes, should the clock step back.
func (fh *FileHandle) writeTsNs(now int64) int64 {
	now = max(now, fh.writeAfterTsNs.Load()+1)
	fh.writeAfterTsNs.Store(now)
	return now
}

func (fh *FileHandle) SetEntry(entry *filer_pb.Entry) {
	if entry != nil {
		// Readers under different locks call GetFileIdString, which writes a
		// missing id string, so the chunks get theirs before they are shared.
		filer_pb.AfterEntryDeserialization(entry.Chunks)
		fh.writeAfterTsNs.Store(max(fh.writeAfterTsNs.Load(), filer.LatestModifiedTsNs(entry.Chunks)))
		fileSize := filer.FileSize(entry)
		entry.Attributes.FileSize = fileSize
		fh.growth.cut(int64(fileSize))
		if fh.entryChunkGroup != nil {
			_ = fh.entryChunkGroup.Close()
		}
		// Record the chunk -> path index before the chunk group resolves any
		// manifest chunk: that resolution reads the manifest from a volume server
		// and needs the entry's read token.
		fh.wfs.readAuth.Track(fh.FullPath(), entry.Chunks)
		var resolveManifestErr error
		fh.entryChunkGroup, resolveManifestErr = filer.NewChunkGroup(fh.wfs.LookupFn(), fh.wfs.chunkCache, entry.Chunks, fh.wfs.option.ConcurrentReaders, fh.wfs.CacheInvalidator(), fh.wfs.manifestCache, fh.wfs.readerCacheBudget)
		if resolveManifestErr != nil {
			glog.Warningf("failed to resolve manifest chunks in %+v", filer_pb.ScrubCipherKeys(entry))
		}
		fh.chunkViewStale.Store(resolveManifestErr != nil)
	} else {
		glog.Fatalf("setting file handle entry to nil")
	}
	fh.entry.SetEntry(entry)
}

// installAckedEntry installs filer-acknowledged state under the handle lock
// when it outranks the handle. A version never advances without its value:
// stamping alone would fence out the events carrying what the handle lacks.
// Dirty handles are skipped — local writes supersede the ack. Deleted and
// nameless ones too: their path may already name a different file, and no
// acknowledged state belongs to this handle anymore.
func (fh *FileHandle) installAckedEntry(entry *filer_pb.Entry, versionTsNs int64, signature int32) {
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("installAckedEntry", fh.fh, util.ExclusiveLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	if versionTsNs == 0 || fh.dirtyMetadata.Load() || fh.hasDirtySSEStage() || fh.isDeleted || fh.nameless() || entry == fh.GetEntry().GetEntry() {
		return
	}
	// Refuse only what is provably older. Two known, differing filer
	// signatures mean the positions come from unrelated clocks and say
	// nothing about each other; dropping the acknowledgment there would leave
	// the handle holding the very state this mutation replaced. Unknown
	// signatures still compare, as they did before.
	handleSignature := fh.entryVersionSignature.Load()
	provablyOtherClock := signature != 0 && handleSignature != 0 && signature != handleSignature
	if !provablyOtherClock && versionTsNs <= fh.entryVersionTsNs.Load() {
		return
	}
	fh.takePeerEntry(entry)
	fh.setAuthoritativeBase(proto.Clone(entry).(*filer_pb.Entry))
	fh.advanceEntryVersion(versionTsNs, signature)
}

// rebaseEntry installs an entry merged with a peer's changes, keeping the
// chunks and growth writers added after sent was taken, and refreshes the
// read view.
func (fh *FileHandle) rebaseEntry(merged, sent *filer_pb.Entry) {
	inSent := make(map[string]bool, len(sent.Chunks))
	for _, c := range sent.Chunks {
		inSent[contentChunkKey(c)] = true
	}
	merged = proto.Clone(merged).(*filer_pb.Entry)
	filer_pb.AfterEntryDeserialization(merged.Chunks)
	defer fh.beforeLonger(merged)()
	fh.wfs.readAuth.Track(fh.FullPath(), merged.Chunks)
	fh.writeAfterTsNs.Store(max(fh.writeAfterTsNs.Load(), filer.LatestModifiedTsNs(merged.Chunks)))
	// merged's digest does not count bytes the handle holds beyond sent
	pending := fh.dirtyPages.HasPendingUploads()
	ownBytes := pending
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		final := &filer_pb.Entry{Attributes: merged.Attributes, Extended: merged.Extended, Content: merged.Content, Chunks: merged.Chunks}
		for _, c := range e.Chunks {
			if !inSent[contentChunkKey(c)] {
				final.Chunks = append(final.Chunks, c)
				ownBytes = true
			}
		}
		if size := e.GetAttributes().GetFileSize(); size > sent.GetAttributes().GetFileSize() && size > final.Attributes.FileSize {
			final.Attributes.FileSize = size
			ownBytes = true
		}
		if ownBytes {
			copyContentDigest(final, e)
			// the handle's digest names the handle's content; a resize ETag made
			// from the merged chunks could repeat the peer's while writes are
			// still on their way to chunks
			hasDigest := len(e.GetAttributes().GetMd5()) != 0 || len(e.Extended[s3_constants.ExtETagKey]) != 0
			if hasDigest && !sameEntryContent(final, e) {
				if pending {
					final.ClearContentDigest()
				} else {
					filer.ResetResizedDigest(final)
				}
			}
		}
		e.Attributes, e.Extended, e.Content, e.Chunks = final.Attributes, final.Extended, final.Content, final.Chunks
		fh.growth.cut(int64(e.GetAttributes().GetFileSize()))
		// The merge published the stored link id and count, which a peer's
		// link or unlink moved; kept as they were, the next flush would store
		// the old ones.
		if len(e.HardLinkId) == 0 || bytes.Equal(e.HardLinkId, merged.HardLinkId) {
			e.HardLinkId, e.HardLinkCounter = merged.HardLinkId, merged.HardLinkCounter
		}
		err := fh.entryChunkGroup.SetChunks(final.Chunks)
		if err != nil {
			glog.Warningf("rebase %s: resolve chunks: %v", fh.FullPath(), err)
		}
		fh.chunkViewStale.Store(err != nil)
	})
}

// installRewrittenChunks replaces the chunks a merge rewrote, taken from
// snapshot, with rewritten, and moves the read view to the result: the filer
// deletes the replaced chunks once the merge is committed, and a view still
// naming them would send reads to needles a vacuum removes. Chunks attached
// after snapshot was taken were not part of the merge and stay.
func (fh *FileHandle) installRewrittenChunks(snapshot, rewritten []*filer_pb.FileChunk) {
	fh.wfs.readAuth.Track(fh.FullPath(), rewritten)
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		chunks := withChunksAttachedSince(snapshot, rewritten, e.Chunks)
		e.Chunks = chunks
		err := fh.entryChunkGroup.SetChunks(chunks)
		if err != nil {
			glog.Warningf("merge %s: resolve chunks: %v", fh.FullPath(), err)
		}
		fh.chunkViewStale.Store(err != nil)
	})
}

// installStoredChunks gives the handle the chunks an acknowledged create
// stored when they differ from those sent held (the filer folds a flat list):
// they are its base, and a later merge takes the chunks the handle holds that
// its base lacks for writes of its own.
func (fh *FileHandle) installStoredChunks(stored, sent *filer_pb.Entry) {
	count := make(map[string]int, len(sent.GetChunks()))
	for _, c := range sent.GetChunks() {
		count[contentChunkKey(c)]++
	}
	same := len(stored.GetChunks()) == len(sent.GetChunks())
	for _, c := range stored.GetChunks() {
		key := contentChunkKey(c)
		same = same && count[key] > 0
		count[key]--
	}
	if !same {
		fh.installRewrittenChunks(sent.Chunks, stored.Chunks)
	}
}

// adoptIdentity gives the handle's file the inode number and the creation time
// that an acknowledged create left it with. They are not those the create sent
// when it went over another client's file (see createAgain): the filer keeps
// that file's, and later events name the file by them. The link count is not
// the one sent either when another name went meanwhile: the next flush would
// bring that one back.
func (fh *FileHandle) adoptIdentity(stored *filer_pb.Entry) {
	was := stored.GetAttributes()
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		if was.GetInode() != 0 && e.Attributes != nil {
			e.Attributes.Inode, e.Attributes.Crtime = was.Inode, was.Crtime
		}
		if len(e.HardLinkId) > 0 && bytes.Equal(e.HardLinkId, stored.GetHardLinkId()) {
			e.HardLinkCounter = stored.HardLinkCounter
		}
	})
}

// withChunksAttachedSince returns processed, the chunks a flush made from
// snapshot, followed by the chunks uploads attached to current after snapshot
// was taken: they attach without the handle lock.
func withChunksAttachedSince(snapshot, processed, current []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	inSnapshot := make(map[string]bool, len(snapshot))
	for _, c := range snapshot {
		inSnapshot[contentFileIdKey(c)] = true
	}
	chunks := append([]*filer_pb.FileChunk{}, processed...)
	for _, c := range current {
		if !inSnapshot[contentFileIdKey(c)] {
			chunks = append(chunks, c)
		}
	}
	return chunks
}

// refreshChunkView retries a read view whose manifest resolution failed.
func (fh *FileHandle) refreshChunkView() {
	if !fh.chunkViewStale.Load() {
		return
	}
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		fh.chunkViewStale.Store(fh.entryChunkGroup.SetChunks(e.Chunks) != nil)
	})
}

// mergePeerContent folds a peer's change into a dirty handle, so its own
// writes stay on top of the peer's instead of being discarded.
func (fh *FileHandle) mergePeerContent(peer, base *filer_pb.Entry) bool {
	// Writes still buffered are not chunks yet: a copy that cannot be
	// ordered under them waits for the flush.
	if replaced, fresh := replacedBaseCopy(peer, base); replaced && !fresh {
		return false
	}
	var local *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		local = proto.Clone(e).(*filer_pb.Entry)
	})
	mark := fh.markSince(base)
	if fh.wfs.mayHaveSame(fh) && peerChangedChunks(mark.unfoldOwn(peer, local), base, local) {
		return false // the flush compares them with the handle's
	}
	own := local
	placed := fh.appendKept != nil && withoutPlacedOwnChunks(peer, base, local, &own)
	if placed {
		// A failed flush can have sent these chunks too: own not having them
		// does not mean that the handle has cut or replaced them since.
		mark.sent = mark.sent.without(local.GetChunks())
	}
	merged, ok := fh.wfs.mergeOwnContent(peer, base, own, own, mark)
	ok = ok && mergeKeepsBuffered(merged, local)
	if ok {
		fh.rebaseEntry(merged, local)
		if placed {
			fh.appendKept = nil
		}
	}
	return ok
}

// withoutPlacedOwnChunks sets *own to local without the chunks of its own
// (those base lacks) that stored lists, and reports whether there were any.
// Only an append the handle kept with its outcome unknown puts them there,
// at the offsets the filer chose: the handle takes those, as its next flush
// would otherwise find the record twice.
func withoutPlacedOwnChunks(stored, base, local *filer_pb.Entry, own **filer_pb.Entry) bool {
	inBase := make(map[string]bool, len(base.GetChunks()))
	for _, c := range base.GetChunks() {
		inBase[contentFileIdKey(c)] = true
	}
	inStored := make(map[string]bool, len(stored.GetChunks()))
	for _, c := range stored.GetChunks() {
		inStored[contentFileIdKey(c)] = true
	}
	var chunks []*filer_pb.FileChunk
	end := filer.FileSize(base)
	for _, c := range local.GetChunks() {
		key := contentFileIdKey(c)
		if !inBase[key] {
			if inStored[key] {
				continue
			}
			if e := uint64(c.Offset) + c.Size; e > end {
				end = e
			}
		}
		chunks = append(chunks, c)
	}
	if len(chunks) == len(local.GetChunks()) {
		return false
	}
	stripped := proto.Clone(local).(*filer_pb.Entry)
	stripped.Chunks = chunks
	stripped.Attributes.FileSize = end
	*own = stripped
	return true
}

// mergeKeepsBuffered reports whether merged leaves room for writes still
// buffered over local. They are not chunks yet, so a merge that shrinks the
// file or brings in inline content (read ahead of chunks) waits for the flush.
func mergeKeepsBuffered(merged, local *filer_pb.Entry) bool {
	return merged.Attributes.FileSize >= filer.FileSize(local) && bytes.Equal(merged.Content, local.Content)
}

// baseMark records what the handle did over base that its entry does not
// show: the lowest size a truncate set (-1 for none), a truncate that grew the
// file, a whole-file rewrite of its chunks, a chmod, an access ACL that was set
// or removed, not only changed by a chmod, and what the flushes that failed over
// base sent where the filer may have stored one (committed with its answer lost).
type baseMark struct {
	base        *filer_pb.Entry
	truncatedTo int64
	grew        bool
	rewrote     bool
	chmod       bool
	aclSet      bool
	aclRemoved  bool
	folds       []*chunkFold
	sent        *sentChunks
	// sends are the entries such flushes of an unpublished create sent: a
	// refused create is the handle's own when the filer holds one of them.
	// Past maxFailedFolds, bareSends keeps a send without its chunks, which
	// sent holds.
	sends []*filer_pb.Entry
	// visible digests each of sends as bareSend does, taken while the
	// flush's own fold is at hand: past maxFailedFolds the mark keeps none.
	visible   [][sha256.Size]byte
	bareSends []bareSend
	// rewrites keeps, as bareSends does, what such flushes sent with the
	// handle's chunks rewritten. An entry with those chunks and attributes has
	// the rewrite, and no peer's change that it could have been made without.
	rewrites []bareSend
}

// bareSend is a send without its chunks, and the digest of those a read of
// it takes with its fold undone (see visibleChunks).
type bareSend struct {
	entry   *filer_pb.Entry
	visible [sha256.Size]byte
}

// sentChunks holds what the chunks such flushes sent add over base: the file
// ids base lacks, and the references a truncate shortened from base's files.
// Every copy of a mark over one base shares it, and it only grows until the
// base moves: the filer may hold any of those flushes, and a merge that
// forgot one of its chunks would refuse the handle's own cut write as a
// peer's. Each id is kept once.
type sentChunks struct {
	sync.Mutex
	ids map[string]bool
}

// without is a copy of s that lacks the files of chunks.
func (s *sentChunks) without(chunks []*filer_pb.FileChunk) *sentChunks {
	if s == nil {
		return nil
	}
	s.Lock()
	ids := maps.Clone(s.ids)
	s.Unlock()
	for _, c := range chunks {
		delete(ids, contentFileIdKey(c))
	}
	return &sentChunks{ids: ids}
}

// maxFailedFolds bounds the folds of failed flushes a handle keeps over one
// base. A stored manifest of a fold past it is read when a refused merge
// cannot place it.
const maxFailedFolds = 4

// noteFailedFlush records a flush that failed over the current base: its
// fold, the chunks it sent, and, for an unpublished create, the entry it sent.
func (fh *FileHandle) noteFailedFlush(f *chunkFold, sent []*filer_pb.FileChunk, entry *filer_pb.Entry) {
	fh.markBase(func(m *baseMark) {
		if f != nil && len(m.folds) < maxFailedFolds {
			m.folds = append(m.folds[:len(m.folds):len(m.folds)], f)
		}
		if m.base == nil && entry != nil && (len(m.sends) == 0 || !proto.Equal(m.sends[len(m.sends)-1], entry)) {
			// The filer refuses every send of the create after one it stored,
			// so the first is the likeliest on it: keep it, and the newest.
			// Any other may be the stored one too.
			m.sends = append(m.sends[:len(m.sends):len(m.sends)], proto.Clone(entry).(*filer_pb.Entry))
			unfolded := f.unfold(entry)
			for _, kept := range m.folds {
				unfolded = kept.unfold(unfolded)
			}
			m.visible = append(m.visible[:len(m.visible):len(m.visible)], visibleChunks(unfolded.GetChunks()))
			if len(m.sends) > maxFailedFolds {
				m.bareSends = append(m.bareSends[:len(m.bareSends):len(m.bareSends)], bareSend{entry: withoutChunks(m.sends[1]), visible: m.visible[1]})
				m.sends = append(m.sends[:1:1], m.sends[2:]...)
				m.visible = append(m.visible[:1:1], m.visible[2:]...)
			}
		}
		if m.base != nil && m.rewrote && entry != nil {
			rewrite := bareSend{entry: withoutChunks(entry), visible: visibleChunks(sent)}
			if !slices.ContainsFunc(m.rewrites, func(r bareSend) bool { return r.visible == rewrite.visible && proto.Equal(r.entry, rewrite.entry) }) {
				m.rewrites = append(m.rewrites[:len(m.rewrites):len(m.rewrites)], rewrite)
			}
		}
		if m.sent == nil {
			m.sent = &sentChunks{ids: make(map[string]bool, len(sent))}
		}
		inBase := make(map[string]bool, 2*len(m.base.GetChunks()))
		for _, c := range m.base.GetChunks() {
			inBase[contentFileIdKey(c)] = true
			inBase[contentChunkKey(c)] = true
		}
		m.sent.Lock()
		defer m.sent.Unlock()
		for _, c := range sent {
			if key := contentFileIdKey(c); !inBase[key] {
				m.sent.ids[key] = true
			} else if ref := contentChunkKey(c); !inBase[ref] {
				m.sent.ids[ref] = true
			}
		}
	})
}

// withoutChunks is e with no chunks, its size kept.
func withoutChunks(e *filer_pb.Entry) *filer_pb.Entry {
	bare := &filer_pb.Entry{Attributes: proto.Clone(e.GetAttributes()).(*filer_pb.FuseAttributes), Content: e.Content, Extended: e.Extended}
	if bare.Attributes != nil {
		bare.Attributes.FileSize = filer.FileSize(e)
	}
	return bare
}

// holdsAll reports whether every chunk is one the failed flushes sent.
func (s *sentChunks) holdsAll(chunks []*filer_pb.FileChunk) bool {
	if s == nil {
		return false
	}
	s.Lock()
	defer s.Unlock()
	for _, c := range chunks {
		if !s.ids[contentFileIdKey(c)] {
			return false
		}
	}
	return true
}

// unfoldOwn returns stored with the manifests of the handle's failed flushes
// replaced by the chunks they hold, and without the chunks those flushes sent
// that local no longer holds: they are the handle's own writes, which it has
// cut or replaced since, not a peer's.
func (m baseMark) unfoldOwn(stored, local *filer_pb.Entry) *filer_pb.Entry {
	stored = m.unfold(stored)
	if m.sent == nil || stored == nil {
		return stored
	}
	inLocal := make(map[string]bool, len(local.GetChunks()))
	for _, c := range local.GetChunks() {
		inLocal[contentChunkKey(c)] = true
	}
	var kept []*filer_pb.FileChunk
	m.sent.Lock()
	for _, c := range stored.Chunks {
		key := contentChunkKey(c)
		if !m.sent.ids[contentFileIdKey(c)] && !m.sent.ids[key] || inLocal[key] {
			kept = append(kept, c)
		}
	}
	m.sent.Unlock()
	if len(kept) == len(stored.Chunks) {
		return stored
	}
	stored = proto.Clone(stored).(*filer_pb.Entry)
	stored.Chunks = kept
	return stored
}

// storedRewrite reports whether the filer has what a send of the handle's
// rewritten chunks left, and no change since: this flush's, which only it can
// have stored, or one of an earlier flush that failed over the same base.
func (m baseMark) storedRewrite(stored, sent *filer_pb.Entry) bool {
	stored = m.unfold(stored)
	digest := visibleChunks(stored.GetChunks())
	if digest == visibleChunks(sent.GetChunks()) && storedAttributesBySend(stored, sent, sent) {
		return true
	}
	return slices.ContainsFunc(m.rewrites, func(r bareSend) bool {
		return r.visible == digest && storedAttributesBySend(stored, r.entry, r.entry)
	})
}

// unfold returns e with the manifests of the handle's failed flushes replaced
// by the chunks they hold.
func (m baseMark) unfold(e *filer_pb.Entry) *filer_pb.Entry {
	for _, f := range m.folds {
		e = f.unfold(e)
	}
	return e
}

func (fh *FileHandle) markBase(update func(m *baseMark)) {
	for {
		base, old := fh.baseEntry.Load(), fh.sinceBase.Load()
		next := baseMark{base: base, truncatedTo: -1}
		if old != nil && old.base == base {
			next = *old
		}
		update(&next)
		if fh.sinceBase.CompareAndSwap(old, &next) {
			return
		}
	}
}

// noteTruncate records a truncate to size over the current base.
func (fh *FileHandle) noteTruncate(size uint64) {
	fh.markBase(func(m *baseMark) {
		if m.truncatedTo < 0 || int64(size) < m.truncatedTo {
			m.truncatedTo = int64(size)
		}
	})
	fh.growth.cut(int64(size))
	fh.stream = appendStream{}
}

// noteGrow records a truncate or fallocate that grew the file to size over the
// current base.
func (fh *FileHandle) noteGrow(size uint64) {
	fh.markBase(func(m *baseMark) { m.grew = true })
	fh.growth.grow(int64(size))
	fh.stream = appendStream{}
}

// noteRewrite records that the handle's chunks were rewritten from its view
// of the current base.
func (fh *FileHandle) noteRewrite() {
	fh.markBase(func(m *baseMark) { m.rewrote = true })
}

// adoptPeerBase moves a dirty handle's base to a peer's entry. What the
// handle has not published yet still applies over the new base.
func (fh *FileHandle) adoptPeerBase(base *filer_pb.Entry) {
	old := fh.baseEntry.Swap(base)
	if m := fh.sinceBase.Load(); m != nil && m.base == old {
		moved := *m
		moved.base, moved.folds, moved.sent, moved.rewrites = base, nil, nil, nil
		fh.sinceBase.CompareAndSwap(m, &moved)
	}
}

// markSince is what the handle did over base.
func (fh *FileHandle) markSince(base *filer_pb.Entry) baseMark {
	if m := fh.sinceBase.Load(); m != nil && m.base == base {
		return *m
	}
	return baseMark{base: base, truncatedTo: -1}
}

// setAuthoritativeBase installs the base snapshot a local ack acknowledged.
func (fh *FileHandle) setAuthoritativeBase(base *filer_pb.Entry) {
	fh.baseEntry.Store(base)
}

// installCreated puts the handle in the state Create leaves it in: a deferred
// create dirty with no filer base, an eager one clean on the entry the filer
// acknowledged. The caller holds the handle's lock, or has not exposed the handle
// yet.
func (fh *FileHandle) installCreated(entry *filer_pb.Entry, deferred bool, in *fuse.CreateIn) {
	fh.sseCreate = nil
	fh.truncatedBy = createTruncatedBy(in)
	fh.createFlags, fh.createGid = in.Flags, in.Gid
	fh.createdIn.Store(in.NodeId)
	fh.dirtyMetadata.Store(deferred)
	if deferred {
		// A local placeholder, not an acknowledged filer base.
		fh.baseEntry.Store(nil)
		return
	}
	fh.setAuthoritativeBase(proto.Clone(entry).(*filer_pb.Entry))
}

// fileIdentity is the inode number, creation time and hard link id of the file
// the handle holds, as its entry records them.
func (fh *FileHandle) fileIdentity() (inode uint64, crtime int64, hardLinkId []byte) {
	fh.entry.RLock()
	defer fh.entry.RUnlock()
	if e := fh.entry.Entry; e != nil {
		if a := e.Attributes; a != nil {
			inode, crtime = a.Inode, a.Crtime
		}
		hardLinkId = e.HardLinkId
	}
	return
}

// holdsAnotherFileThan reports whether the handle holds a file other than the
// one the event is about.
func (fh *FileHandle) holdsAnotherFileThan(inv meta_cache.EntryInvalidation) bool {
	heldInode, _, heldLink := fh.fileIdentity()
	return anotherFile(inv, heldInode, heldLink)
}

// holdsFileOf reports whether the handle holds the file the event is about, by
// the inode number and the creation time its entry records. Without a stored
// number the creation second proves nothing.
func (fh *FileHandle) holdsFileOf(inv meta_cache.EntryInvalidation) bool {
	heldInode, heldCrtime, heldLink := fh.fileIdentity()
	eventInode := inv.FileInode()
	return eventInode != 0 && len(heldLink) == 0 && heldInode == eventInode && heldCrtime == inv.Crtime && heldCrtime != 0
}

// tookNameAfter reports whether the handle's file came to its name after the
// rename: the filer stored it since, or it was made here since and is not on the
// filer yet. Creation times are whole seconds, and the clocks of a filer and a
// mount may be a second apart. Where that leaves it open the file counts as made
// since: the filer refuses it while something else has the name. A hard-linked
// file can have been stored by another of its names, which tells nothing. A
// stored file that nothing orders counts as the later one too, see unordered.
func (fh *FileHandle) tookNameAfter(rename meta_cache.EntryInvalidation) bool {
	_, crtime, link := fh.fileIdentity()
	if rename.TsNs == 0 || len(link) > 0 {
		return false
	}
	if fh.unpublishedCreate() {
		return rename.TsNs < time.Unix(crtime+2, 0).UnixNano()
	}
	return fh.storedAfter(rename) || fh.unordered(rename) ||
		rename.TsNs < fh.entryVersionTsNs.Load() && sameClockDomain(fh.entryVersionSignature.Load(), rename.Signatures)
}

// unordered reports whether nothing tells which came first, the change or what
// the handle holds: the filer that stored that is one that sets no commit stamp,
// and the change has its place in the log of another one. So the change can be
// from before the handle's file came to the name. Taken for a later one that
// replaced the file, it would have the handle marked deleted, and what is
// written from then on would be dropped without an error. A change that did
// replace the file names it, or the filer sends its removal as well.
func (fh *FileHandle) unordered(change meta_cache.EntryInvalidation) bool {
	base := fh.baseEntry.Load()
	return base != nil && base.CommitTsNs == 0 && !sameClockDomain(fh.entryVersionSignature.Load(), change.Signatures)
}

// storedAfter reports whether the filer stored the handle's file, or renamed it
// for this mount, after the change was made, going by the commit stamps. Unlike
// the positions in two filers' logs these compare: filers take them by the
// fastest of their clocks, unless that is far off. A hard-linked file can have
// been stored by another of its names, which tells nothing.
func (fh *FileHandle) storedAfter(change meta_cache.EntryInvalidation) bool {
	base := fh.baseEntry.Load()
	return change.MutationTsNs != 0 && change.MutationTsNs < max(base.GetCommitTsNs(), fh.renamedTsNs.Load()) && len(base.GetHardLinkId()) == 0
}

// holdsHardLink reports whether the handle holds the hard-linked file the link
// record names.
func (fh *FileHandle) holdsHardLink(hardLinkId []byte) bool {
	return len(hardLinkId) > 0 && bytes.Equal(fh.baseEntry.Load().GetHardLinkId(), hardLinkId)
}

// holdsLaterFileThan reports whether the event is about an earlier file of
// the name than the one the handle holds: another file, created before it or
// within its second.
func (fh *FileHandle) holdsLaterFileThan(inv meta_cache.EntryInvalidation) bool {
	heldInode, heldCrtime, heldLink := fh.fileIdentity()
	return inv.Crtime != 0 && anotherFile(inv, heldInode, heldLink) && inv.Crtime <= heldCrtime
}

// anotherFile reports whether the event is about another file than the held
// one. Two hard link ids tell; without both, the inode numbers from the files'
// creators do, as a file keeps its number when it is linked. Zero says nothing.
func anotherFile(inv meta_cache.EntryInvalidation, heldInode uint64, heldLink []byte) bool {
	if len(inv.HardLinkId) > 0 && len(heldLink) > 0 {
		return !bytes.Equal(inv.HardLinkId, heldLink)
	}
	return inv.Inode != 0 && heldInode != 0 && inv.Inode != heldInode
}

// hardLinkIdIn returns the link id of the handle's file, or nil without one. It
// takes it from stored if that is the file's entry and the handle's base is from
// before the first link.
func (fh *FileHandle) hardLinkIdIn(stored *filer_pb.Entry) []byte {
	if fh == nil {
		return nil
	}
	if base := fh.baseEntry.Load(); !isLinkOf(stored, base) {
		return base.GetHardLinkId()
	}
	return stored.HardLinkId
}

// nameless reports whether this mount knows no name of the handle's hard-linked
// file (see leaveLastName).
func (fh *FileHandle) nameless() bool {
	_, status := fh.wfs.inodeToPath.GetPath(fh.inode)
	return fh.linkRefresh != nil && status != fuse.OK
}

// lookAgain has the next flush read the stored entry first, as this one did, if
// this mount has no name of the hard-linked file: no event tells the handle
// when the file leaves the name it was flushed through (linkedAt).
func (fh *FileHandle) lookAgain() {
	if _, status := fh.wfs.inodeToPath.GetPath(fh.inode); status != fuse.OK && fh.linkRefresh == nil {
		fh.linkRefresh = fh.baseEntry.Load().GetHardLinkId()
	}
}

// unpublishedCreate reports a file this mount created whose deferred create
// has not reached the filer yet: Create leaves such a handle dirty with no
// base, and the first successful flush installs one. The filer holds nothing
// of the file, so an event at its name from another mount is about another
// file. The caller holds the handle's lock.
func (fh *FileHandle) unpublishedCreate() bool {
	return fh.dirtyMetadata.Load() && fh.baseEntry.Load() == nil
}

// advanceEntryVersion raises the entry version, never regresses it, and
// records the clock domain the new position belongs to: a filer signature for
// an RPC fence, zero for an event. The signature travels with the timestamp so
// the two never disagree. A zero position (an unversioned old filer) is a
// no-op, leaving the handle open to refreshes.
func (fh *FileHandle) advanceEntryVersion(tsNs int64, signature int32) {
	if tsNs == 0 {
		return
	}
	for {
		current := fh.entryVersionTsNs.Load()
		if tsNs <= current {
			return
		}
		if fh.entryVersionTsNs.CompareAndSwap(current, tsNs) {
			fh.entryVersionSignature.Store(signature)
			return
		}
	}
}

func (fh *FileHandle) ResetDirtyPages() {
	fh.dirtyPages.Destroy()
	fh.dirtyPages = newPageWriter(fh, fh.wfs.option.ChunkSizeLimit)
	fh.dirtyMetadata.Store(false)
	fh.dirtyContent = false
	fh.pendingAppend = false
	fh.pendingAttrs = 0
	fh.contentType = ""
}

func (fh *FileHandle) UpdateEntry(fn func(entry *filer_pb.Entry)) *filer_pb.Entry {
	result := fh.entry.UpdateEntry(fn)

	return result
}

func (fh *FileHandle) AddChunks(chunks []*filer_pb.FileChunk) {
	fh.wfs.readAuth.Track(fh.FullPath(), chunks)
	fh.entry.AppendChunks(chunks)
}

func (fh *FileHandle) ReleaseHandle() {
	fhActiveLock := fh.wfs.fhLockTable.AcquireLock("ReleaseHandle", fh.fh, util.ExclusiveLock)
	defer fh.wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)

	// Release distributed lock before cleaning up, so other mounts can
	// proceed as soon as this handle is done flushing.
	if lock := fh.dlmLock.Swap(nil); lock != nil {
		lock.Stop()
		glog.V(1).Infof("DLM lock released for inode %d", fh.inode)
	}

	if fh.sseStage != nil || fh.sseCreate != nil {
		fh.wfs.dropCSIStageLocked(fh)
	}
	fh.dropFormer()
	if fh.entryChunkGroup != nil {
		_ = fh.entryChunkGroup.Close()
	}
	fh.dirtyPages.Destroy()
	if IsDebugFileReadWrite {
		fh.mirrorFile.Close()
	}
}
