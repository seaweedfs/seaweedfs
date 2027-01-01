package mount

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// loopFlushDirtyMetadata periodically flushes dirty file metadata to the filer.
// This protects newly uploaded chunks from being purged by volume.fsck orphan cleanup
// for files that remain open for extended periods without being closed.
//
// The problem: When a file is opened and written to continuously, chunks are uploaded
// to volume servers but the file metadata (containing chunk references) is only saved
// to the filer on file close or fsync. If volume.fsck runs during this window, it may
// identify these chunks as orphans (since they're not referenced in filer metadata)
// and purge them.
//
// This background task periodically flushes metadata for open files, ensuring chunk
// references are visible to volume.fsck even before files are closed.
func (wfs *WFS) loopFlushDirtyMetadata() {
	if wfs.option.MetadataFlushSeconds <= 0 {
		glog.V(0).Infof("periodic metadata flush disabled")
		return
	}

	flushInterval := time.Duration(wfs.option.MetadataFlushSeconds) * time.Second
	glog.V(0).Infof("periodic metadata flush enabled, interval: %v", flushInterval)

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	for range ticker.C {
		if !wfs.beginBackgroundWork() {
			continue
		}
		wfs.flushAllDirtyMetadata()
		wfs.endBackgroundWork()
	}
}

// flushAllDirtyMetadata iterates through all open file handles and flushes
// metadata for files that have dirty metadata (chunks uploaded but not yet persisted).
func (wfs *WFS) flushAllDirtyMetadata() {
	wfs.forEachOpenHandle(true, func(fh *FileHandle) {
		if err := wfs.flushFileMetadata(fh); err != nil {
			glog.Warningf("failed to flush metadata for %s: %v", fh.FullPath(), err)
		}
	})
}

// flushOpenFiles uploads the buffered data of every open file and commits
// its metadata, as fsync would, so a terminated mount keeps the writes it
// already acknowledged. Writes are refused from here on, and taking the
// handle lock once waits out the writes already admitted.
func (wfs *WFS) flushOpenFiles() bool {
	wfs.shuttingDown.Store(true)
	var failed atomic.Bool
	wfs.forEachOpenHandle(false, func(fh *FileHandle) {
		lock := wfs.fhLockTable.AcquireLock("flushOpenFiles", fh.fh, util.ExclusiveLock)
		dirty := fh.dirtyMetadata.Load() || fh.sseStage != nil || fh.sseWriteErr != fuse.OK
		wfs.fhLockTable.ReleaseLock(fh.fh, lock)
		if !dirty {
			return
		}
		if status := wfs.doFlush(context.Background(), fh, unknownCallerId, unknownCallerId, false, metadataFlushTimeout); status != fuse.OK {
			failed.Store(true)
			glog.Warningf("failed to flush open file %s: %v", fh.FullPath(), status)
		}
	})
	return !failed.Load()
}

func (wfs *WFS) forEachOpenHandle(dirtyOnly bool, fn func(fh *FileHandle)) {
	var handles []*FileHandle
	wfs.fhMap.RLock()
	for _, fh := range wfs.fhMap.inode2fh {
		if !dirtyOnly || fh.dirtyMetadata.Load() {
			handles = append(handles, fh)
		}
	}
	wfs.fhMap.RUnlock()

	if len(handles) == 0 {
		return
	}

	glog.V(3).Infof("flushing %d open files", len(handles))

	var wg sync.WaitGroup
	concurrency := wfs.option.ConcurrentWriters
	if concurrency <= 0 {
		concurrency = 16
	}
	sem := make(chan struct{}, concurrency)

	for _, fh := range handles {
		wg.Add(1)
		sem <- struct{}{}
		go func(handle *FileHandle) {
			defer wg.Done()
			defer func() { <-sem }()
			fn(handle)
		}(fh)
	}
	wg.Wait()
}

// errFilerAppends: the filer is to append the handle's records, where the periodic
// flush would store them over another client's.
var errFilerAppends = errors.New("the filer is to append the records")

// flushFileMetadata is the periodic flush of fh. Records that the filer is to append
// go the way of an fsync, and so does a handle that has to read first what became of its
// last append. If records are given up, the next close or fsync reports it.
func (wfs *WFS) flushFileMetadata(fh *FileHandle) error {
	err := wfs.publishFileMetadata(fh)
	if !errors.Is(err, errFilerAppends) {
		return err
	}
	if code := wfs.doFlush(context.Background(), fh, unknownCallerId, unknownCallerId, false, metadataFlushTimeout); code != fuse.OK {
		return fmt.Errorf("append: %v", code)
	}
	return nil
}

// publishFileMetadata flushes the current file metadata to the filer without
// flushing dirty pages from memory. This updates chunk references in the filer
// so volume.fsck can see them, while keeping data in the write buffer.
//
// A reader elsewhere gets no zeros for that data: the entry ends before the
// first of it, and chunks that come after are left out. Not twice though, as
// with a file that is written in several places at once: volume.fsck takes a
// chunk for an orphan if nothing names it for long.
//
// When -dlm is enabled, the distributed lock is already held by the FileHandle
// from open-for-write through close, so no additional distributed lock is
// needed here. The local locks below serialize within this mount: like a
// close, the publication waits for a rename of the file in flight and then
// writes the name the rename left.
func (wfs *WFS) publishFileMetadata(fh *FileHandle) error {
	err := wfs.publishOnce(fh, false)
	var again *flushAgainError
	if errors.As(err, &again) {
		err = wfs.publishOnce(fh, true)
	}
	return err
}

// publishOnce is one attempt of publishFileMetadata. raced says that others have
// changed the file since the handle has heard of it, and that what it has appended may be
// the same as theirs: see layWaitingAppends.
func (wfs *WFS) publishOnce(fh *FileHandle, raced bool) error {
	dir, name := fh.FullPath().DirAndName()
	fileFullPath, dir, name, release, err := wfs.lockFlushTarget(fh, "flushMetadata", dir, name)
	if err != nil {
		return err
	}
	defer release()

	// Double-check dirty flag under lock
	if !fh.dirtyMetadata.Load() {
		return nil
	}
	// Unlink marks under this lock; publishing would recreate the name.
	if fh.isDeleted {
		return nil
	}

	glog.V(4).Infof("flushFileMetadata %s fh %d", fileFullPath, fh.fh)

	if fh.GetEntry() == nil {
		return nil
	}
	if fh.appendUnsettled {
		// The entry lacks a record that the file may have: published, it would take it away.
		return errFilerAppends
	}
	if fh.linkRefresh != nil {
		defer fh.lookAgain()
		if err := wfs.adoptStoredLink(context.Background(), fh, fileFullPath, fh.linkRefresh); err != nil {
			return err
		}
		if fh.nameless() {
			return nil // the next close or fsync reports it
		}
	}

	if !fh.inlineContentStored() {
		go fh.dirtyPages.SealData() // which waits for a free upload slot
		return nil                  // a pass after its upload publishes it
	}
	if err := wfs.layWaitingAppends(context.Background(), fh, fileFullPath, raced); err != nil {
		return err
	}

	unstored := fh.unstoredRanges()
	if fh.dirtyPages.HasLostUploads() {
		return nil // the bytes are gone, and every flush of the handle fails
	}
	base, filerAppends := wfs.appendFlushBase(fh)
	appends := filerAppends || fh.appendKept != nil
	below := false
	if appends {
		fh.UpdateEntry(func(e *filer_pb.Entry) { below = unpublishedBelow(e, base, base) })
	}
	if below && !filerAppends {
		return nil // a kept append, and other writes since: left to the next close or fsync
	}
	if below {
		return errFilerAppends
	}

	// Snapshot the current chunk list. Async uploader goroutines call
	// entry.AppendChunks while we run CompactFileChunks / MaybeManifestize
	// below — those steps can take seconds (manifest upload is a round trip).
	// We must remember the snapshot length so we can splice any chunks that
	// land after the snapshot back in once we reassign entry.Chunks; without
	// that, the naked overwrite below clobbers them and the file ends up
	// missing chunk references for data the volumes already store.
	var snapshotChunks, leftOut []*filer_pb.FileChunk
	var snapshotLen int
	var eof int64
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		// Do not stamp mtime/ctime here. Write/SetAttr already maintain
		// them on the entry; overwriting at periodic-flush time clobbered
		// user-set mtime (utimes/touch -m -d) once the timer fired.
		e.Name = name
		snapshotLen = len(e.Chunks)
		var from int64
		for _, c := range e.Chunks {
			if c.ModifiedTsNs <= fh.leftOutTsNs {
				from = max(from, c.Offset+int64(c.Size))
			}
		}
		eof = fh.storedEnd(unstored, e.Chunks, from)
		for _, c := range e.Chunks {
			if c.Offset < eof {
				snapshotChunks = append(snapshotChunks, c)
			} else {
				leftOut = append(leftOut, c)
			}
		}
	})
	fh.leftOutTsNs = filer.LatestModifiedTsNs(leftOut)

	if len(snapshotChunks) == 0 {
		return nil
	}

	// Separate manifest and non-manifest chunks
	manifestChunks, nonManifestChunks := filer.SeparateManifestChunks(snapshotChunks)

	// Compact chunks to remove fully overlapped ones
	compactedChunks, covered, err := filer.CompactFileChunks(context.Background(), wfs.LookupFn(), nonManifestChunks)
	if err != nil {
		return fmt.Errorf("compact chunks of %s: %w", fileFullPath, err)
	}

	// Try to create manifest chunks for large files
	// no chunk deleter here: a failed fold reports the blobs it saved
	unfolded := compactedChunks
	compactedChunks, manifestErr := wfs.maybeManifestize(fileFullPath, compactedChunks)
	if manifestErr != nil {
		glog.V(0).Infof("flushFileMetadata MaybeManifestize: %v", manifestErr)
	}
	fold := newChunkFold(unfolded, compactedChunks)

	processedPrefix := append(append(compactedChunks, manifestChunks...), leftOut...)

	// Splice the processed snapshot back in, preserving any chunks that
	// async uploaders appended after our snapshot, and clone the resulting
	// entry for the filer request while still holding the lock so the
	// request can't observe a half-merged state.
	var requestEntry *filer_pb.Entry
	fh.UpdateEntry(func(e *filer_pb.Entry) {
		// e.Chunks[snapshotLen:] is whatever async uploaders appended while
		// we processed the snapshot. processedPrefix is freshly built and not
		// referenced elsewhere, so we can append straight onto it.
		var tail []*filer_pb.FileChunk
		if len(e.Chunks) > snapshotLen {
			tail = e.Chunks[snapshotLen:]
		}
		e.Chunks = append(processedPrefix, tail...)
		requestEntry = proto.Clone(e).(*filer_pb.Entry)
	})
	fh.leftOutTsNs = filer.LatestModifiedTsNs(endEntryAt(requestEntry, eof))
	// Those bytes fill a hole where they were written, not where the filer
	// would append them. An upload may have attached its chunk since.
	hole := unstoredHole(requestEntry, unstored)
	request := &filer_pb.CreateEntryRequest{
		Directory:                string(dir),
		Entry:                    requestEntry,
		Signatures:               []int32{wfs.signature},
		SkipCheckParentDirectory: true,
	}

	// Snapshot with local ids before the request mapping mutates the clone:
	// on ack this becomes the handle's base, judged against future events.
	baseSnapshot := proto.Clone(requestEntry).(*filer_pb.Entry)
	requestEntry.Chunks = append(requestEntry.Chunks, slices.Concat(fh.unpublishedChunks(covered, requestEntry.Chunks), fh.hideUnused(requestEntry.Chunks))...)
	wfs.mapPbIdFromLocalToFiler(request.Entry)
	wfs.checkDirectoryOn(context.Background(), request)

	// The handle's locks are held, and a peer that keeps changing the file has
	// the request sent again and again: it all shares the time a close has.
	commit := &commitBudget{left: metadataFlushTimeout}
	ctx, end := commit.begin(context.Background())
	publication := &contentPublication{overlaid: wfs.mayHaveSame(fh), appends: appends}
	resp, merged, err := wfs.createContentEntry(ctx, fh, request, baseSnapshot, true, publication, fold)
	end()
	if hole && (err == nil || publication.mayStore) {
		fh.nonAppendWrite = true
	}
	if err != nil {
		fold.revert(fh)
		if !filerAppends && errors.Is(err, errFilerAppends) {
			return nil // as above
		}
		if publication.overlaid && publication.refused && !raced {
			return &flushAgainError{refused: err, raced: true}
		}
		return err
	}
	if merged != nil {
		// Install what the filer stored, which becomes the base: it may have
		// folded the merged chunks the request sent unfolded.
		merged = wfs.ackedBase(resp, merged)
		fh.rebaseEntry(merged, requestEntry)
		baseSnapshot = merged
	} else {
		acked := wfs.ackedBase(resp, baseSnapshot)
		fh.installStoredChunks(acked, baseSnapshot)
		fh.adoptIdentity(acked)
		fh.unusedChunks = nil
	}

	event := resp.GetMetadataEvent()
	if event == nil {
		event = metadataUpdateEvent(string(dir), request.Entry)
		if event != nil {
			event.TsNs = ackVersionTsNs(resp)
		}
	}
	fh.setAuthoritativeBase(wfs.ackedBase(resp, baseSnapshot))
	fh.advanceEntryVersion(ackVersionTsNs(resp), resp.GetLogSignature())
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("flushFileMetadata %s: best-effort metadata apply failed: %v", fileFullPath, applyErr)
		wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dir))
	}

	glog.V(3).Infof("flushed metadata for %s with %d chunks", fileFullPath, len(requestEntry.GetChunks()))

	// Note: We do NOT clear dirtyMetadata here because:
	// 1. There may still be dirty pages in the write buffer
	// 2. The file may receive more writes before close
	// 3. dirtyMetadata will be cleared on the final flush when the file is closed

	return nil
}
