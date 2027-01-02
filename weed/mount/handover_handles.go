package mount

import (
	"fmt"
	"github.com/seaweedfs/go-fuse/v2/fuse"
	"slices"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	hpb "github.com/seaweedfs/seaweedfs/weed/pb/mount_handover_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// How a FileHandle crosses a handover. Every field is one of: crosses
// (exported, restored as is), rebuilt (derived again on import), or empty
// (must hold nothing at export; the export is refused otherwise, and the
// importer starts it empty). TestHandoverClassifiesEveryHandleField fails when
// a field is added without a line here.
//
//	fh, fhs, counter            crosses: fhs are the ids the kernel holds, one per open, and counter
//	                            their number. fh is the id of the first open and keys the handle's
//	                            lock for as long as the handle lives, also once that open is closed.
//	appendLost                  crosses with the opens that it names.
//	inode                       crosses.
//	entry                       crosses (filer_pb.Entry); the chunk group over it is rebuilt without
//	                            any RPC, a manifest chunk is resolved lazily (chunkViewStale).
//	baseEntry                   crosses: the filer state last acknowledged, merges judge events by it.
//	entryVersionTsNs/Signature  crosses: events at or below it must not roll the entry back.
//	renamedTsNs                 crosses: events from before the rename can still come.
//	savedPath                   crosses: the path of a handle whose inode was forgotten.
//	isDeleted, deleteEpoch,     cross: they change what a later flush, rename or unlink does.
//	isRenamed, nameTaken,
//	linkRefresh, linkedAt
//	truncatedBy, createFlags,   dropped: only an unpublished create goes by them, which does not cross.
//	createGid, createdIn
//	contentType                 crosses: the mime the next flush stamps.
//	sinceBase                   crosses its scalars (truncatedTo, rewrote) when it still marks the
//	                            current base; empty of failed-flush folds, sent chunks and sent
//	                            entries. grew and those of the ACL do not cross: they make the handle dirty,
//	                            and a dirty handle does not cross (an unlinked file's never flushes).
//	sseStage, sseWriteErr       empty: local encrypted pages and failed sequences cannot cross.
//	sseCreate                   empty: only the creator knows the exact revision it can roll back.
//	dirtyMetadata, dirtyContent, pendingAppend, pendingAppendOffset
//	                            cross, but only an unlinked file's handle may carry them set: its
//	                            flushes are skipped, so it stays dirty for good and its entry, with
//	                            the chunk list its uploads built, exists only in the handle.
//	dirtyPages                  empty: unflushed data cannot be carried; a new page writer is built.
//	appendUnsettled             empty: an append of unknown outcome is settled by this process first.
//	appendKept                  dropped: it names the record of a dirty handle, which does not cross.
//	stream                      crosses its to and same, unless openedToAppend is set: the next append
//	                            begins anew then. The rest speaks for unpublished content.
//	openedToAppend              dropped with it.
//	unusedChunks                dropped: a dirty handle has them, which does not cross.
//	nonAppendWrite              crosses as appends_only, its negation, so an absent word (an older
//	                            sender) reads as set: not known, the ordinary flush.
//	interruptedCopy             dropped: it only speaks for the handle's unpublished content, and a dirty
//	                            handle does not cross. A clean one takes on such a copy from its event.
//	pendingAttrs                empty: only an unlinked file's handle crosses dirty, and it never flushes.
//	asyncFlushPending/Uid/Gid   empty: a deferred close flush has to finish first.
//	dlmLock                     empty: a lease held by a live renewal goroutine of this process.
//	dlmAsk                      empty: it ends with the open that waits.
//	dlmUnread                   empty: set with dlmLock only.
//	entryChunkGroup, chunkViewStale, reader
//	                            rebuilt: read state.
//	former                      dropped: read state of a few seconds, the content of the file before
//	                            a peer made it shorter.
//	kernelSize                  dropped: not known until the next attribute reply.
//	kernelSizeSince             dropped with it.
//	kernelSizeReply             dropped with it.
//	formerEnd                   dropped: a notify on its way.
//	kernelInodeOld              rebuilt: set with writeback caching, where the kernel looks the file up
//	                            again once it is closed. That is one time too many if no peer changed it.
//	writeAfterTsNs              rebuilt from the entry's chunks, which hold those of the handle's
//	                            writes: dirtyPages is empty.
//	writebackContentError       rebuilt: bound to the per-inode flag in wfs.writebackContentErrors,
//	                            which crosses on its own (set flags only).
//	wfs, entryLock, remoteInstallMu, pageWrites, givenUp, attrChanges, mirrorFile
//	                            rebuilt: process-local; the counters only compare against themselves.
//	openedToWrite               rebuilt: as if opened now, when a flush does not follow a rename.
//	dirSaved                    dropped: the export is refused while a directory's times are still to
//	                            be saved, so a flush after it has nothing to wait for.
//	takenOver                   rebuilt: set on import.
//	leftOutTsNs                 dropped: a handle with data left to upload does not cross.
//	growth                      dropped: growth not published yet keeps the handle dirty, and a dirty
//	                            handle does not cross.

// handoverBlocker returns why fh cannot cross, or "". The caller holds fh's
// lock.
func (fh *FileHandle) handoverBlocker() string {
	name := fh.FullPath()
	switch {
	case fh.counter <= 0 || fh.asyncFlushPending.Load():
		return fmt.Sprintf("%s: close flush still deferred", name)
	case fh.dlmLock.Load() != nil:
		return fmt.Sprintf("%s: holds a distributed lock", name)
	case fh.dirtyPages.HasPendingUploads():
		return fmt.Sprintf("%s: dirty pages or uploads in flight", name)
	case fh.appendUnsettled:
		return fmt.Sprintf("%s: an append of unknown outcome is not settled", name)
	case fh.sseStage != nil || fh.sseWriteErr != fuse.OK:
		return fmt.Sprintf("%s: unflushed SSE-S3 state", name)
	case fh.sseCreate != nil:
		return fmt.Sprintf("%s: SSE-S3 create awaiting first publication or close", name)
	case fh.isDeleted:
		// Never published again; its dirty flags cross as they are.
	case fh.unpublishedCreate():
		return fmt.Sprintf("%s: unpublished create", name)
	case fh.dirtyMetadata.Load() || fh.dirtyContent || fh.pendingAppend:
		return fmt.Sprintf("%s: unflushed changes", name)
	}
	if m := fh.sinceBase.Load(); m != nil && m.base == fh.baseEntry.Load() {
		if len(m.folds) > 0 || m.sent.size() > 0 || len(m.sends) > 0 {
			return fmt.Sprintf("%s: a failed flush left state over its base", name)
		}
	}
	return ""
}

func (s *sentChunks) size() int {
	if s == nil {
		return 0
	}
	s.Lock()
	defer s.Unlock()
	return len(s.ids)
}

// lockHandlesForHandover takes every open handle's flush lock without waiting
// and checks each can cross. A lock that is held means an operation on the
// handle is in flight (a delete, a rename, a flush, a write). The locks stay
// held until release, so the handles cannot change while they are exported.
func (wfs *WFS) lockHandlesForHandover() (handles []*FileHandle, release func(), blockers handoverBlockers) {
	wfs.fhMap.RLock()
	handles = make([]*FileHandle, 0, len(wfs.fhMap.inode2fh))
	for _, fh := range wfs.fhMap.inode2fh {
		handles = append(handles, fh)
	}
	openIds := 0
	for _, fh := range handles {
		openIds += len(fh.fhs)
		for id := range fh.fhs {
			if wfs.fhMap.fh2inode[id] != fh.inode {
				blockers.add("file handle %d of inode %d is not registered", id, fh.inode)
			}
		}
	}
	if openIds != len(wfs.fhMap.fh2inode) {
		blockers.add("%d registered file handle ids, %d open", len(wfs.fhMap.fh2inode), openIds)
	}
	wfs.fhMap.RUnlock()
	slices.SortFunc(handles, func(a, b *FileHandle) int { return compareU64(uint64(a.fh), uint64(b.fh)) })

	type held struct {
		fh   FileHandleId
		lock *util.ActiveLock
	}
	var locks []held
	release = func() {
		for _, h := range locks {
			wfs.fhLockTable.ReleaseLock(h.fh, h.lock)
		}
	}
	for _, fh := range handles {
		lock, ok := wfs.fhLockTable.TryAcquireLock("handover", fh.fh, util.ExclusiveLock)
		if !ok {
			blockers.add("%s: busy, an operation on it is in flight", fh.FullPath())
			continue
		}
		locks = append(locks, held{fh.fh, lock})
		if why := fh.handoverBlocker(); why != "" {
			blockers.add("%s", why)
		}
		// The note that leads a late rename to it does not cross; a deleted
		// file needs it no more.
		if _, status := wfs.inodeToPath.GetPath(fh.inode); status != fuse.OK && !fh.isDeleted && wfs.fhMap.IsRenamedTo(fh) {
			blockers.add("%s: a late rename left it without a name here", fh.FullPath())
		}
	}
	return handles, release, blockers
}

func compareU64(a, b uint64) int {
	switch {
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

func (wfs *WFS) exportFileHandles(e *handoverEncoder, handles []*FileHandle) error {
	for _, fh := range handles {
		var savedDir, savedName string
		if saved := fh.lastKnownPath(); saved != "" {
			savedDir, savedName = saved.DirAndName()
		}
		rec := &hpb.FileHandle{
			Fh:                  uint64(fh.fh),
			Inode:               fh.inode,
			Counter:             fh.counter,
			VersionTsNs:         fh.entryVersionTsNs.Load(),
			VersionSignature:    fh.entryVersionSignature.Load(),
			SavedDir:            savedDir,
			SavedName:           savedName,
			IsDeleted:           fh.isDeleted,
			DeleteEpoch:         fh.deleteEpoch,
			IsRenamed:           fh.isRenamed.Load(),
			NameTaken:           fh.nameTaken,
			LinkRefresh:         fh.linkRefresh,
			LinkedAt:            string(fh.linkedAt),
			ContentType:         fh.contentType,
			DirtyMetadata:       fh.dirtyMetadata.Load(),
			DirtyContent:        fh.dirtyContent,
			PendingAppend:       fh.pendingAppend,
			PendingAppendOffset: fh.pendingAppendOffset,
			AppendsOnly:         !fh.nonAppendWrite,
			RenamedTsNs:         fh.renamedTsNs.Load(),
		}
		if !fh.openedToAppend.Load() {
			rec.AppendedTo, rec.AppendedSame, rec.AppendedApart = fh.stream.to, fh.stream.same, fh.stream.apart
		}
		for id, appendMode := range fh.fhs {
			rec.Opens = append(rec.Opens, &hpb.OpenFh{Fh: uint64(id), Append: appendMode, AppendLost: fh.appendLost[id]})
		}
		slices.SortFunc(rec.Opens, func(a, b *hpb.OpenFh) int { return compareU64(a.Fh, b.Fh) })
		fh.entry.RLock()
		if fh.entry.Entry != nil {
			// The frame is marshalled below, still under the lock.
			rec.Entry = fh.entry.Entry
		}
		base := fh.baseEntry.Load()
		rec.Base = base
		if m := fh.sinceBase.Load(); m != nil && m.base == base {
			rec.Mark = &hpb.BaseMark{TruncatedTo: m.truncatedTo, Rewrote: m.rewrote}
		}
		err := e.write(&hpb.HandoverFrame{Body: &hpb.HandoverFrame_FileHandle{FileHandle: rec}})
		fh.entry.RUnlock()
		if err != nil {
			return fmt.Errorf("export file handle %d (%s): %w", fh.fh, fh.FullPath(), err)
		}
	}
	return nil
}

// captureDirHandles copies the directory handles, with the window of entries
// each holds: the kernel's next READDIR continues inside it, and a handle
// rebuilt empty would list again from the start and skip by position (the
// fallback for a handle the process has never seen, not a faithful resume).
// lastListedName is how far the store listing reached, ahead of what the
// kernel has consumed, so it only makes sense together with the entries.
// That the directory has left its path here is not copied: the next listing
// at that path finds it again.
func (wfs *WFS) captureDirHandles() (records []*hpb.DirHandle, blockers handoverBlockers) {
	wfs.dhMap.Lock()
	defer wfs.dhMap.Unlock()
	for id, dh := range wfs.dhMap.dir2inode {
		if !dh.TryLock() {
			blockers.add("directory handle %d: a read is in flight", id)
			continue
		}
		rec := &hpb.DirHandle{
			Fh:                uint64(id),
			EntryStreamOffset: dh.entryStreamOffset,
			IsFinished:        dh.isFinished,
			LastListedName:    dh.lastListedName,
			SnapshotTsNs:      dh.snapshotTsNs,
			Inode:             dh.inode.Load(),
		}
		for _, entry := range dh.entryStream {
			dir, _ := entry.FullPath.DirAndName()
			rec.Entries = append(rec.Entries, &hpb.StreamEntry{Dir: dir, Entry: entry.ToProtoEntry()})
		}
		dh.Unlock()
		records = append(records, rec)
	}
	return records, blockers
}

func restoreDirHandles(records []*hpb.DirHandle) map[DirectoryHandleId]*DirectoryHandle {
	handles := make(map[DirectoryHandleId]*DirectoryHandle, len(records))
	for _, rec := range records {
		dh := &DirectoryHandle{
			isFinished:        rec.IsFinished,
			entryStreamOffset: rec.EntryStreamOffset,
			lastListedName:    rec.LastListedName,
			snapshotTsNs:      rec.SnapshotTsNs,
		}
		dh.inode.Store(rec.Inode)
		for _, se := range rec.Entries {
			dh.entryStream = append(dh.entryStream, filer.FromPbEntry(se.Dir, se.Entry))
		}
		handles[DirectoryHandleId(rec.Fh)] = dh
	}
	return handles
}

// exportContentErrors lists the inodes whose writeback refusal flag is set: it
// outlives the handle, until the kernel forgets the inode.
func (wfs *WFS) exportContentErrors() []*hpb.ContentError {
	var records []*hpb.ContentError
	wfs.writebackContentErrors.Range(func(key, value any) bool {
		if value.(*atomic.Bool).Load() {
			records = append(records, &hpb.ContentError{Inode: key.(uint64)})
		}
		return true
	})
	return records
}

// checkHandoverHandles refuses records that would leave the handle maps
// inconsistent, before any state is replaced.
func checkHandoverHandles(imp *handoverImport) error {
	byInode := make(map[uint64]bool, len(imp.fileHandles))
	lockKeys := make(map[uint64]bool, len(imp.fileHandles))
	ids := make(map[uint64]bool)
	for _, rec := range imp.fileHandles {
		if byInode[rec.Inode] {
			return fmt.Errorf("two file handles for inode %d", rec.Inode)
		}
		byInode[rec.Inode] = true
		// The handle's own id need not be among its opens: it is the first
		// open's, which may have been closed while later ones stay.
		if lockKeys[rec.Fh] {
			return fmt.Errorf("two file handles with the id %d", rec.Fh)
		}
		lockKeys[rec.Fh] = true
		if len(rec.Opens) == 0 || int64(len(rec.Opens)) != rec.Counter {
			return fmt.Errorf("file handle %d of inode %d: %d opens, counter %d", rec.Fh, rec.Inode, len(rec.Opens), rec.Counter)
		}
		for _, o := range rec.Opens {
			if ids[o.Fh] {
				return fmt.Errorf("file handle id %d appears twice", o.Fh)
			}
			ids[o.Fh] = true
		}
	}
	return nil
}

func (wfs *WFS) importContentErrors(records []*hpb.ContentError) {
	if !wfs.option.WritebackCache {
		return
	}
	for _, rec := range records {
		state, _ := wfs.writebackContentErrors.LoadOrStore(rec.Inode, new(atomic.Bool))
		state.(*atomic.Bool).Store(true)
	}
}

// installFileHandles builds the handles of the records and enters them in the
// maps. Their entries are bound to the inode table, which must be installed.
func (wfs *WFS) installFileHandles(records []*hpb.FileHandle) {
	restored := make([]*FileHandle, 0, len(records))
	for _, rec := range records {
		restored = append(restored, wfs.restoreFileHandle(rec))
	}
	wfs.fhMap.Lock()
	defer wfs.fhMap.Unlock()
	for _, fh := range restored {
		wfs.fhMap.inode2fh[fh.inode] = fh
		for id := range fh.fhs {
			wfs.fhMap.fh2inode[id] = fh.inode
		}
	}
}

// restoreFileHandle builds the handle a record describes, as AcquireFileHandle
// built it at open. It is not yet in the maps, and makes no RPC.
func (wfs *WFS) restoreFileHandle(rec *hpb.FileHandle) *FileHandle {
	fh := newFileHandle(wfs, FileHandleId(rec.Fh), rec.Inode, nil)
	fh.counter = rec.Counter
	fh.fhs = make(map[FileHandleId]bool, len(rec.Opens))
	fh.takenOver = make(map[FileHandleId]bool, len(rec.Opens))
	for _, o := range rec.Opens {
		fh.fhs[FileHandleId(o.Fh)] = o.Append
		fh.takenOver[FileHandleId(o.Fh)] = true
		if o.AppendLost {
			if fh.appendLost == nil {
				fh.appendLost = make(map[FileHandleId]bool)
			}
			fh.appendLost[FileHandleId(o.Fh)] = true
		}
	}
	if rec.SavedName != "" {
		saved := util.FullPath(rec.SavedDir).Child(rec.SavedName)
		fh.savedPath.Store(&saved)
	}
	fh.isDeleted, fh.deleteEpoch = rec.IsDeleted, rec.DeleteEpoch
	fh.isRenamed.Store(rec.IsRenamed)
	fh.openedToWrite.Store(time.Now().UnixNano())
	fh.nameTaken = rec.NameTaken
	fh.linkRefresh = rec.LinkRefresh
	fh.linkedAt = util.FullPath(rec.LinkedAt)
	fh.contentType = rec.ContentType
	fh.dirtyMetadata.Store(rec.DirtyMetadata)
	fh.dirtyContent = rec.DirtyContent
	fh.pendingAppend, fh.pendingAppendOffset = rec.PendingAppend, rec.PendingAppendOffset
	// Only a positive word keeps the append path: a record without it does
	// not say which writes were appends.
	fh.nonAppendWrite = !rec.AppendsOnly
	fh.stream = appendStream{to: rec.AppendedTo, same: rec.AppendedSame, apart: rec.AppendedApart}
	fh.entryVersionTsNs.Store(rec.VersionTsNs)
	fh.entryVersionSignature.Store(rec.VersionSignature)
	fh.renamedTsNs.Store(rec.RenamedTsNs)
	if wfs.option.WritebackCache {
		wfs.inodeToPath.RLock()
		state, found := wfs.writebackContentErrors.Load(rec.Inode)
		if !found {
			state, _ = wfs.writebackContentErrors.LoadOrStore(rec.Inode, new(atomic.Bool))
		}
		wfs.inodeToPath.RUnlock()
		fh.writebackContentError = state.(*atomic.Bool)
		fh.kernelInodeOld.Store(true)
	}
	if rec.Base != nil {
		filer_pb.AfterEntryDeserialization(rec.Base.Chunks)
		fh.baseEntry.Store(rec.Base)
	}
	if rec.Mark != nil {
		fh.sinceBase.Store(&baseMark{base: rec.Base, truncatedTo: rec.Mark.TruncatedTo, rewrote: rec.Mark.Rewrote})
	}
	if rec.Entry != nil {
		if rec.Entry.Attributes == nil {
			rec.Entry.Attributes = &filer_pb.FuseAttributes{}
		}
		fh.restoreEntry(rec.Entry)
	}
	return fh
}

// restoreEntry installs an entry and the read view over it without a remote
// call. A manifest chunk is resolved from a volume server, so a handle that
// has one starts with the view of its plain chunks and marked stale: its first
// read or lseek resolves the rest (refreshChunkView), as after a failed
// resolution.
func (fh *FileHandle) restoreEntry(entry *filer_pb.Entry) {
	filer_pb.AfterEntryDeserialization(entry.Chunks)
	fh.writeAfterTsNs.Store(filer.LatestModifiedTsNs(entry.Chunks))
	fh.wfs.readAuth.Track(fh.FullPath(), entry.Chunks)
	plain := make([]*filer_pb.FileChunk, 0, len(entry.Chunks))
	for _, c := range entry.Chunks {
		if !c.IsChunkManifest {
			plain = append(plain, c)
		}
	}
	fh.entryChunkGroup, _ = filer.NewChunkGroup(fh.wfs.LookupFn(), fh.wfs.chunkCache, plain, fh.wfs.option.ConcurrentReaders, fh.wfs.CacheInvalidator(), fh.wfs.manifestCache, fh.wfs.readerCacheBudget)
	fh.chunkViewStale.Store(len(plain) != len(entry.Chunks))
	fh.entry.SetEntry(entry)
}
