package mount

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"slices"
	"syscall"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	request_id "github.com/seaweedfs/seaweedfs/weed/util/request_id"
)

type serverSideWholeFileCopyOutcome uint8

const (
	serverSideWholeFileCopyNotCommitted serverSideWholeFileCopyOutcome = iota
	serverSideWholeFileCopyCommitted
	serverSideWholeFileCopyAmbiguous
)

type wholeFileServerCopyRequest struct {
	srcPath       util.FullPath
	dstPath       util.FullPath
	sourceSize    int64
	srcInode      uint64
	srcMtime      int64
	dstInode      uint64
	dstMtime      int64
	dstSize       int64
	sourceMime    string
	sourceMd5     []byte
	copyRequestID string
}

// interruptedCopy is a copy that a signal ended while the filer made it: the
// request, and the source as it was then.
type interruptedCopy struct {
	request wholeFileServerCopyRequest
	source  *filer_pb.Entry
}

// performServerSideWholeFileCopy is a package-level seam so tests can override
// the filer call without standing up an HTTP endpoint.
var performServerSideWholeFileCopy = func(cancel <-chan struct{}, wfs *WFS, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
	return wfs.copyEntryViaFiler(cancel, copyRequest)
}

// filerCopyRequestTimeout bounds the mount->filer POST so a stalled copy does
// not block copy_file_range workers indefinitely.
const filerCopyRequestTimeout = 60 * time.Second

// filerCopyReadbackTimeout gives the follow-up metadata reload a fresh deadline
// after the filer already accepted the copy request.
const filerCopyReadbackTimeout = 15 * time.Second

// CopyFileRange copies data from one file to another from and to specified offsets.
//
// See https://man7.org/linux/man-pages/man2/copy_file_range.2.html
// See https://github.com/libfuse/libfuse/commit/fe4f9428fc403fa8b99051f52d84ea5bd13f3855
/**
 * Copy a range of data from one file to another
 *
 * Niels de Vos: • libfuse: add copy_file_range() support
 *
 * Performs an optimized copy between two file descriptors without the
 * additional cost of transferring data through the FUSE kernel module
 * to user space (glibc) and then back into the FUSE filesystem again.
 *
 * In case this method is not implemented, applications are expected to
 * fall back to a regular file copy.   (Some glibc versions did this
 * emulation automatically, but the emulation has been removed from all
 * glibc release branches.)
 */
func (wfs *WFS) CopyFileRange(cancel <-chan struct{}, in *fuse.CopyFileRangeIn) (written uint32, code fuse.Status) {
	if wfs.option.SSES3CSIWrite {
		return 0, fuse.Status(syscall.EXDEV)
	}
	// flags must equal 0 for this syscall as of now
	if in.Flags != 0 {
		return 0, fuse.EINVAL
	}

	// files must exist
	fhOut := wfs.GetHandle(FileHandleId(in.FhOut))
	if fhOut == nil {
		return 0, fuse.EBADF
	}
	fhIn := wfs.GetHandle(FileHandleId(in.FhIn))
	if fhIn == nil {
		return 0, fuse.EBADF
	}

	// lock source and target file handles
	unlockHandles := lockCopyFileRangeHandles(fhIn, fhOut)
	defer unlockHandles()
	if wfs.shuttingDown.Load() {
		return 0, fuse.EIO
	}

	if fhOut.entry == nil {
		return 0, fuse.ENOENT
	}

	// directories are not supported
	if fhIn.entry.GetEntry().IsDirectory || fhOut.entry.IsDirectory {
		return 0, fuse.EISDIR
	}
	// Neither decrypt the source nor mix plain bytes into the target's
	// ciphertext.
	if fhIn.entry.sseType() != filer_pb.SSEType_NONE || fhOut.entry.sseType() != filer_pb.SSEType_NONE {
		return 0, fuse.ENOTSUP
	}

	glog.V(4).Infof(
		"CopyFileRange %s fhIn %d -> %s fhOut %d, [%d,%d) -> [%d,%d)",
		fhIn.FullPath(), fhIn.fh,
		fhOut.FullPath(), fhOut.fh,
		in.OffIn, in.OffIn+in.Len,
		in.OffOut, in.OffOut+in.Len,
	)

	if written, handled, status := wfs.tryServerSideWholeFileCopy(cancel, in, fhIn, fhOut); handled {
		return written, status
	}

	// Concurrent copy operations could allocate too much memory, so we want to
	// throttle our concurrency, scaling with the number of writers the mount
	// was configured with.
	if wfs.concurrentCopiersSem != nil {
		wfs.concurrentCopiersSem <- struct{}{}
		defer func() { <-wfs.concurrentCopiersSem }()
	}

	// The reply has 32 bits for what is copied. A caller goes on after less.
	length := min(int64(in.Len), 1<<30)

	// We want to stream the copy operation to avoid allocating massive buffers.
	// The destination is readied for it before the first write, which a copy
	// from the source's end never makes.
	nowUnixNano := int64(0)
	totalCopied := int64(0)
	size := int64(0) // of the destination, as far as the quota has it
	buff := wfs.copyBufferPool.Get().([]byte)
	defer wfs.copyBufferPool.Put(buff)
	ctx, cancelFunc := ctxFromCancel(cancel)
	defer cancelFunc()
copying:
	for {
		// Comply with cancellation as best as we can, given that the underlying
		// IO functions aren't cancellation-aware. What is copied by then counts,
		// as with a write: a program that gets a signal every now and then goes
		// on from there, and not from the start each time.
		select {
		case <-cancel:
			glog.Warningf("canceled CopyFileRange for %s (copied %d)",
				fhIn.FullPath(), totalCopied)
			if totalCopied > 0 {
				break copying
			}
			return 0, fuse.EINTR
		default: // keep going
		}

		// We can save one IO by breaking early if we already know the next read
		// will result in zero bytes.
		remaining := length - totalCopied
		readLen := min(remaining, int64(len(buff)))
		if readLen == 0 {
			break
		}

		// Perform the read
		offsetIn := totalCopied + int64(in.OffIn)
		numBytesRead, err := readDataByFileHandleWithContext(
			ctx, buff[:readLen], fhIn, offsetIn)
		if err != nil {
			glog.Warningf("file handle read %s %d (total %d): %v",
				fhIn.FullPath(), numBytesRead, totalCopied, err)
			if totalCopied > 0 {
				break
			}
			if ctx.Err() != nil {
				return 0, fuse.EINTR
			}
			if err == errNativeSSERead {
				return 0, fuse.ENOTSUP
			}
			return 0, fuse.EIO
		}

		// Break if we're done copying (no more bytes to read)
		if numBytesRead == 0 {
			break
		}

		// As before each write.
		if wfs.IsOverQuotaWithUncommitted() {
			if totalCopied > 0 {
				break
			}
			return 0, fuse.Status(syscall.ENOSPC)
		}

		if nowUnixNano == 0 {
			if err := fhOut.cacheRemoteOnlyEntry(cancel); err != nil {
				glog.Errorf("copy into %s: %v", fhOut.FullPath(), err)
				return 0, fuse.EIO
			}
			// The cache may have installed a newer entry of the file, encrypted since.
			if fhOut.entry.sseType() != filer_pb.SSEType_NONE {
				return 0, fuse.ENOTSUP
			}
			nowUnixNano = fhOut.writeTsNs(time.Now().UnixNano())
			// The destination's bytes inside its entry, as a write before the copy.
			if err := fhOut.bufferInlineContent(fhOut.entry.Entry, nowUnixNano); err != nil {
				glog.Errorf("%v", err)
				return 0, writeErrorToFuseStatus(err)
			}
			size = int64(fhOut.entry.Attributes.FileSize)
		}

		offsetOut := int64(in.OffOut) + totalCopied

		// Detect mime type only during the beginning of our stream, since
		// DetectContentType is expecting some of the first 512 bytes of the
		// file. See [http.DetectContentType] for details.
		if offsetOut <= 512 {
			fhOut.contentType = http.DetectContentType(buff[:numBytesRead])
		}

		// Perform the write
		fhOut.dirtyPages.writerPattern.MonitorWriteAt(offsetOut, int(numBytesRead))
		buffered, err := fhOut.dirtyPages.AddPage(
			offsetOut,
			buff[:numBytesRead],
			fhOut.dirtyPages.writerPattern.IsSequentialMode(),
			nowUnixNano)
		if buffered > 0 {
			fhOut.pageWrites.Add(1)
			totalCopied += buffered
			if end := offsetOut + buffered; end > size {
				wfs.AddUncommittedBytes(end - size)
				size = end
			}
			fhOut.dirtyContent = true
			fhOut.changedHere()
			// Copied bytes land where they were copied, not at the stored
			// end, whichever exit the copy takes.
			fhOut.nonAppendWrite = true
			fhOut.entry.ClearContentDigest()
		}
		if err != nil {
			glog.Errorf("AddPage error: %v", err)
			if totalCopied == 0 {
				return 0, writeErrorToFuseStatus(err)
			}
			break
		}
	}

	if totalCopied == 0 {
		return 0, fuse.OK
	}

	fhOut.entry.Attributes.FileSize = uint64(max(
		totalCopied+int64(in.OffOut),
		int64(fhOut.entry.Attributes.FileSize),
	))
	// The kernel leaves the times to the mount, as it does for a write.
	now := time.Now()
	fhOut.entry.Attributes.Mtime, fhOut.entry.Attributes.MtimeNs = now.Unix(), int32(now.Nanosecond())
	fhOut.entry.Attributes.Ctime, fhOut.entry.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
	fhOut.dirtyMetadata.Store(true)
	wfs.invalidateOpenMtimeCache(fhOut.inode)

	written = uint32(totalCopied)
	return written, fuse.OK
}

// lockCopyFileRangeHandles takes the destination handle's lock exclusively and
// the source handle's lock shared, in ascending FileHandleId order whichever of
// the two is the destination. Two copies in opposite directions between the
// same pair of files would otherwise each hold their destination and wait for
// their source. It returns the function that releases both.
func lockCopyFileRangeHandles(fhIn, fhOut *FileHandle) (unlock func()) {
	lockTable := fhOut.wfs.fhLockTable
	if fhIn.fh == fhOut.fh {
		lock := lockTable.AcquireLock("CopyFileRange", fhOut.fh, util.ExclusiveLock)
		return func() { lockTable.ReleaseLock(fhOut.fh, lock) }
	}
	first, firstType, second, secondType := fhOut, util.ExclusiveLock, fhIn, util.SharedLock
	if fhIn.fh < fhOut.fh {
		first, firstType, second, secondType = fhIn, util.SharedLock, fhOut, util.ExclusiveLock
	}
	firstLock := lockTable.AcquireLock("CopyFileRange", first.fh, firstType)
	secondLock := lockTable.AcquireLock("CopyFileRange", second.fh, secondType)
	return func() {
		lockTable.ReleaseLock(second.fh, secondLock)
		lockTable.ReleaseLock(first.fh, firstLock)
	}
}

func (wfs *WFS) tryServerSideWholeFileCopy(cancel <-chan struct{}, in *fuse.CopyFileRangeIn, fhIn, fhOut *FileHandle) (written uint32, handled bool, code fuse.Status) {
	if !wfs.canSignFilerCopy() {
		glog.V(4).Infof("server-side copy: skipped (filer token file without a filer signing key)")
		return 0, false, fuse.OK
	}
	if err := wfs.checkContentPublication(fhOut, nil); err != nil {
		glog.V(4).Infof("server-side copy: skipped (%v)", err)
		return 0, false, fuse.OK
	}
	copyRequest, ok := wholeFileServerCopyCandidate(fhIn, fhOut, in)
	if !ok {
		return 0, false, fuse.OK
	}
	if wfs.isOverQuotaAfter(uint64(copyRequest.sourceSize)) {
		glog.V(4).Infof("server-side copy: skipped (over quota with it)")
		return 0, false, fuse.OK
	}

	glog.V(1).Infof("CopyFileRange server-side copy %s => %s (%d bytes)", copyRequest.srcPath, copyRequest.dstPath, copyRequest.sourceSize)

	// Counted before the filer stores it, as a write is: a usage read meanwhile
	// may have it already.
	wfs.AddUncommittedBytes(copyRequest.sourceSize)
	defer func() {
		if written == 0 {
			wfs.SubtractUncommittedBytes(copyRequest.sourceSize)
		}
	}()

	entry, entryVersionTsNs, outcome, err := performServerSideWholeFileCopy(cancel, wfs, copyRequest)
	switch outcome {
	case serverSideWholeFileCopyCommitted:
		if err != nil {
			glog.Warningf("CopyFileRange server-side copy %s => %s committed but local refresh failed: %v", copyRequest.srcPath, copyRequest.dstPath, err)
		} else {
			glog.V(1).Infof("CopyFileRange server-side copy %s => %s completed (%d bytes)", copyRequest.srcPath, copyRequest.dstPath, copyRequest.sourceSize)
		}
		wfs.applyServerSideWholeFileCopyResult(fhIn, fhOut, copyRequest.dstPath, entry, entryVersionTsNs, copyRequest.sourceSize)
		if err == nil && wfs.lostChunkOrder(copyRequest.dstPath, entry.GetChunks()) {
			glog.V(0).Infof("CopyFileRange server-side copy %s => %s: the filer keeps no order of overlapping chunks, copying them here", copyRequest.srcPath, copyRequest.dstPath)
			status := wfs.emptyCopy(fhOut, copyRequest.dstPath)
			return 0, status != fuse.OK, status
		}
		return uint32(copyRequest.sourceSize), true, fuse.OK
	case serverSideWholeFileCopyAmbiguous:
		glog.Warningf("CopyFileRange server-side copy %s => %s outcome ambiguous: %v", copyRequest.srcPath, copyRequest.dstPath, err)
		// A signal ended it, and the program calls again. The filer would start
		// over, up to the next signal; the mount gets on between them. A copy
		// of manifests cannot be told apart at the flush: it fails as before.
		source := proto.Clone(fhIn.GetEntry().GetEntry()).(*filer_pb.Entry)
		select {
		case <-cancel:
			if !filer.HasChunkManifest(source.GetChunks()) {
				fhOut.interruptedCopy = &interruptedCopy{copyRequest, source}
				return 0, true, fuse.EINTR
			}
		default:
		}
		return 0, true, fuse.EIO
	default:
		glog.V(0).Infof("CopyFileRange server-side copy %s => %s fallback to chunk copy: %v", copyRequest.srcPath, copyRequest.dstPath, err)
		return 0, false, fuse.OK
	}
}

func (wfs *WFS) applyServerSideWholeFileCopyResult(fhIn, fhOut *FileHandle, dstPath util.FullPath, entry *filer_pb.Entry, entryVersionTsNs entryVersion, sourceSize int64) {
	if entry == nil {
		entry = synthesizeLocalEntryForServerSideWholeFileCopy(fhIn, fhOut, sourceSize)
		entryVersionTsNs = entryVersion{}
	}
	if entry == nil {
		glog.Warningf("CopyFileRange server-side copy %s left no local entry to apply", dstPath)
		return
	}

	fhOut.changedHere()
	fhOut.SetEntry(entry)
	// Enroll the install in the versioned-base protocol: the copy's own
	// event must read as a no-op against this base, not as a foreign change
	// that destroys writes made to the destination after the copy.
	fhOut.baseEntry.Store(proto.Clone(entry).(*filer_pb.Entry))
	fhOut.advanceEntryVersion(entryVersionTsNs.tsNs, entryVersionTsNs.signature)
	fhOut.RememberPath(dstPath)
	if entry.Attributes != nil {
		fhOut.contentType = entry.Attributes.Mime
	}
	fhOut.dirtyMetadata.Store(false)
	fhOut.dirtyContent = false
	wfs.updateServerSideWholeFileCopyMetaCache(dstPath, entry)
	// Note: we intentionally skip fuseServer.InodeNotify/EntryNotify here.
	// This runs inside the CopyFileRange request handler; those notifies
	// would write onto the same /dev/fuse fd the kernel is still waiting
	// on for this request's reply, deadlocking the mount. The kernel will
	// re-read attrs once its attr-cache TTL expires.
}

// lostChunkOrder reports whether copied, the chunks of a copy the filer made,
// may read otherwise than the file it is of. Filers before 4.57 give them no
// time, which tells the newer of two that overlap.
func (wfs *WFS) lostChunkOrder(path util.FullPath, copied []*filer_pb.FileChunk) bool {
	if !mayOverlap(copied) || filer.LatestModifiedTsNs(copied) != 0 {
		return false
	}
	wfs.readAuth.Track(path, copied)
	ctx, cancel := context.WithTimeout(context.Background(), filerCopyReadbackTimeout)
	defer cancel()
	for _, chunk := range copied {
		if !chunk.IsChunkManifest {
			return true
		}
		// The filer gives a manifest no time, only what it holds.
		held, err := truncateManifestResolver(ctx, wfs, chunk)
		if err != nil {
			glog.Warningf("CopyFileRange server-side copy %s: manifest %s: %v", path, chunk.GetFileIdString(), err)
			return true
		}
		if filer.LatestModifiedTsNs(held) != 0 {
			return false
		}
	}
	return true
}

// mayOverlap reports whether two of chunks hold the same bytes of a file, or
// may: those a manifest holds are not known here.
func mayOverlap(chunks []*filer_pb.FileChunk) bool {
	if filer.HasChunkManifest(chunks) {
		return true
	}
	end := int64(0)
	for _, chunk := range slices.SortedFunc(slices.Values(chunks), func(a, b *filer_pb.FileChunk) int { return cmp.Compare(a.Offset, b.Offset) }) {
		if chunk.Offset < end {
			return true
		}
		end = chunk.Offset + int64(chunk.Size)
	}
	return false
}

// emptyCopy cuts the destination of a copy that the filer got wrong to
// nothing, for the mount to copy over: a program that ends before that is done
// leaves a shorter file, not one with other bytes.
func (wfs *WFS) emptyCopy(fhOut *FileHandle, path util.FullPath) fuse.Status {
	fhOut.entryLock.Lock()
	defer fhOut.entryLock.Unlock()
	fhOut.entry.Lock()
	defer fhOut.entry.Unlock()
	if _, status := wfs.resizeEntry(context.Background(), fhOut.inode, path, fhOut, fhOut.entry.Entry, 0); status != fuse.OK {
		return status
	}
	fhOut.dirtyMetadata.Store(true)
	fhOut.dirtyContent = true
	return fuse.OK
}

func (wfs *WFS) updateServerSideWholeFileCopyMetaCache(dstPath util.FullPath, entry *filer_pb.Entry) {
	if wfs.metaCache == nil || entry == nil {
		return
	}

	dir, _ := dstPath.DirAndName()
	event := metadataUpdateEvent(dir, entry)
	if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
		glog.Warningf("CopyFileRange metadata update %s: %v", dstPath, applyErr)
		wfs.purgeDirectoryCache(util.FullPath(dir))
	}
}

func synthesizeLocalEntryForServerSideWholeFileCopy(fhIn, fhOut *FileHandle, sourceSize int64) *filer_pb.Entry {
	dstEntry := fhOut.GetEntry().GetEntry()
	if dstEntry == nil {
		return nil
	}

	localEntry := proto.Clone(dstEntry).(*filer_pb.Entry)
	if localEntry.Attributes == nil {
		localEntry.Attributes = &filer_pb.FuseAttributes{}
	}

	if srcEntry := fhIn.GetEntry().GetEntry(); srcEntry != nil {
		srcEntryCopy := proto.Clone(srcEntry).(*filer_pb.Entry)
		localEntry.Content = srcEntryCopy.Content
		localEntry.Chunks = srcEntryCopy.Chunks
		if srcEntryCopy.Attributes != nil {
			localEntry.Attributes.Mime = srcEntryCopy.Attributes.Mime
			localEntry.Attributes.Md5 = srcEntryCopy.Attributes.Md5
		}
	}

	copyNow := time.Now()
	localEntry.Attributes.FileSize = uint64(sourceSize)
	localEntry.Attributes.Mtime = copyNow.Unix()
	localEntry.Attributes.MtimeNs = int32(copyNow.Nanosecond())
	localEntry.Attributes.Ctime = copyNow.Unix()
	localEntry.Attributes.CtimeNs = int32(copyNow.Nanosecond())
	return localEntry
}

func wholeFileServerCopyCandidate(fhIn, fhOut *FileHandle, in *fuse.CopyFileRangeIn) (copyRequest wholeFileServerCopyRequest, ok bool) {
	if fhIn == nil || fhOut == nil || in == nil {
		glog.V(4).Infof("server-side copy: skipped (nil handle or input)")
		return wholeFileServerCopyRequest{}, false
	}
	if fhIn.fh == fhOut.fh {
		glog.V(4).Infof("server-side copy: skipped (same file handle)")
		return wholeFileServerCopyRequest{}, false
	}
	if fhIn.sseStage != nil || fhOut.sseStage != nil || fhIn.dirtyMetadata.Load() || fhIn.dirtyContent || fhOut.dirtyMetadata.Load() || fhOut.dirtyContent {
		glog.V(4).Infof("server-side copy: skipped (dirty handle: in=%v/%v out=%v/%v)", fhIn.dirtyMetadata.Load(), fhIn.dirtyContent, fhOut.dirtyMetadata.Load(), fhOut.dirtyContent)
		return wholeFileServerCopyRequest{}, false
	}
	if in.OffIn != 0 || in.OffOut != 0 {
		glog.V(4).Infof("server-side copy: skipped (non-zero offsets: in=%d out=%d)", in.OffIn, in.OffOut)
		return wholeFileServerCopyRequest{}, false
	}
	if fhOut.interruptedCopy != nil {
		glog.V(4).Infof("server-side copy: skipped (interrupted before)")
		return wholeFileServerCopyRequest{}, false
	}

	srcEntry := fhIn.GetEntry()
	dstEntry := fhOut.GetEntry()
	if srcEntry == nil || dstEntry == nil {
		glog.V(4).Infof("server-side copy: skipped (nil entry: src=%v dst=%v)", srcEntry == nil, dstEntry == nil)
		return wholeFileServerCopyRequest{}, false
	}
	srcPbEntry := srcEntry.GetEntry()
	if srcPbEntry.GetIsDirectory() || dstEntry.IsDirectory {
		glog.V(4).Infof("server-side copy: skipped (directory)")
		return wholeFileServerCopyRequest{}, false
	}

	dstPbEntry := dstEntry.GetEntry()
	if srcPbEntry == nil || dstPbEntry == nil || srcPbEntry.Attributes == nil || dstPbEntry.Attributes == nil {
		glog.V(4).Infof("server-side copy: skipped (missing entry attributes)")
		return wholeFileServerCopyRequest{}, false
	}

	// The filer would fetch the whole object first, which can outlast the request.
	if srcPbEntry.IsInRemoteOnly() && len(srcPbEntry.Content) == 0 {
		glog.V(4).Infof("server-side copy: skipped (source is only on the remote)")
		return wholeFileServerCopyRequest{}, false
	}

	sourceSize := int64(filer.FileSize(srcPbEntry))
	// go-fuse exposes CopyFileRange's return value as uint32, so the fast path
	// should only claim copies that can be reported without truncation.
	if sourceSize <= 0 || sourceSize > math.MaxUint32 || int64(in.Len) < sourceSize {
		glog.V(4).Infof("server-side copy: skipped (size mismatch: sourceSize=%d len=%d)", sourceSize, in.Len)
		return wholeFileServerCopyRequest{}, false
	}

	dstSize := int64(filer.FileSize(dstPbEntry))
	if dstSize != 0 || len(dstPbEntry.GetChunks()) > 0 || len(dstPbEntry.Content) > 0 {
		glog.V(4).Infof("server-side copy: skipped (destination not empty)")
		return wholeFileServerCopyRequest{}, false
	}

	srcPath := fhIn.FullPath()
	dstPath := fhOut.FullPath()
	if srcPath == "" || dstPath == "" || srcPath == dstPath {
		glog.V(4).Infof("server-side copy: skipped (invalid paths: src=%q dst=%q)", srcPath, dstPath)
		return wholeFileServerCopyRequest{}, false
	}

	if srcPbEntry.Attributes.Inode == 0 || dstPbEntry.Attributes.Inode == 0 {
		glog.V(4).Infof("server-side copy: skipped (missing inode preconditions: src=%d dst=%d)", srcPbEntry.Attributes.Inode, dstPbEntry.Attributes.Inode)
		return wholeFileServerCopyRequest{}, false
	}

	return wholeFileServerCopyRequest{
		srcPath:       srcPath,
		dstPath:       dstPath,
		sourceSize:    sourceSize,
		srcInode:      srcPbEntry.Attributes.Inode,
		srcMtime:      srcPbEntry.Attributes.Mtime,
		dstInode:      dstPbEntry.Attributes.Inode,
		dstMtime:      dstPbEntry.Attributes.Mtime,
		dstSize:       dstSize,
		sourceMime:    srcPbEntry.Attributes.Mime,
		sourceMd5:     append([]byte(nil), srcPbEntry.Attributes.Md5...),
		copyRequestID: request_id.New(),
	}, true
}

func (wfs *WFS) copyEntryViaFiler(cancel <-chan struct{}, copyRequest wholeFileServerCopyRequest) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
	defer wfs.lookupAnswers.change(copyRequest.dstPath)()
	baseCtx, baseCancel := context.WithCancel(context.Background())
	defer baseCancel()

	if cancel != nil {
		go func() {
			select {
			case <-cancel:
				baseCancel()
			case <-baseCtx.Done():
			}
		}()
	}

	postCtx, postCancel := context.WithTimeout(baseCtx, filerCopyRequestTimeout)
	defer postCancel()

	httpClient := util_http.GetGlobalHttpClient()
	if httpClient == nil {
		var err error
		httpClient, err = util_http.NewGlobalHttpClient()
		if err != nil {
			return nil, entryVersion{}, serverSideWholeFileCopyNotCommitted, fmt.Errorf("create filer copy http client: %w", err)
		}
	}

	copyURL := &url.URL{
		Scheme: httpClient.GetHttpScheme(),
		Host:   wfs.getCurrentFiler().ToHttpAddress(),
		Path:   string(copyRequest.dstPath),
	}
	query := copyURL.Query()
	query.Set(filer.CopyQueryParamFrom, string(copyRequest.srcPath))
	query.Set(filer.CopyQueryParamOverwrite, "true")
	query.Set(filer.CopyQueryParamDataOnly, "true")
	query.Set(filer.CopyQueryParamRequestID, copyRequest.copyRequestID)
	query.Set(filer.CopyQueryParamSourceInode, fmt.Sprintf("%d", copyRequest.srcInode))
	query.Set(filer.CopyQueryParamSourceMtime, fmt.Sprintf("%d", copyRequest.srcMtime))
	query.Set(filer.CopyQueryParamSourceSize, fmt.Sprintf("%d", copyRequest.sourceSize))
	query.Set(filer.CopyQueryParamDestinationInode, fmt.Sprintf("%d", copyRequest.dstInode))
	query.Set(filer.CopyQueryParamDestinationMtime, fmt.Sprintf("%d", copyRequest.dstMtime))
	query.Set(filer.CopyQueryParamDestinationSize, fmt.Sprintf("%d", copyRequest.dstSize))
	copyURL.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(postCtx, http.MethodPost, copyURL.String(), nil)
	if err != nil {
		return nil, entryVersion{}, serverSideWholeFileCopyNotCommitted, fmt.Errorf("create filer copy request: %w", err)
	}
	if jwt := wfs.filerCopyJWT(); jwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+string(jwt))
	}

	resp, err := httpClient.Do(req)
	if err != nil {
		return wfs.confirmServerSideWholeFileCopyAfterAmbiguousRequest(baseCtx, copyRequest, fmt.Errorf("execute filer copy request: %w", err))
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, entryVersion{}, serverSideWholeFileCopyNotCommitted, fmt.Errorf("filer copy %s => %s failed: status %d: %s", copyRequest.srcPath, copyRequest.dstPath, resp.StatusCode, string(body))
	}

	readbackCtx, readbackCancel := context.WithTimeout(baseCtx, filerCopyReadbackTimeout)
	defer readbackCancel()

	entry, logTsNs, logSignature, err := filer_pb.GetEntry(readbackCtx, wfs, copyRequest.dstPath)
	entryVersionTsNs := entryVersion{tsNs: logTsNs, signature: logSignature}
	if err != nil {
		return nil, entryVersion{}, serverSideWholeFileCopyCommitted, fmt.Errorf("reload copied entry %s: %w", copyRequest.dstPath, err)
	}
	if entry == nil {
		return nil, entryVersion{}, serverSideWholeFileCopyCommitted, fmt.Errorf("reload copied entry %s: not found", copyRequest.dstPath)
	}
	if entry.Attributes != nil && wfs.option != nil && wfs.option.UidGidMapper != nil {
		entry.Attributes.Uid, entry.Attributes.Gid = wfs.option.UidGidMapper.FilerToLocal(entry.Attributes.Uid, entry.Attributes.Gid)
	}

	return entry, entryVersionTsNs, serverSideWholeFileCopyCommitted, nil
}

func (wfs *WFS) confirmServerSideWholeFileCopyAfterAmbiguousRequest(baseCtx context.Context, copyRequest wholeFileServerCopyRequest, requestErr error) (*filer_pb.Entry, entryVersion, serverSideWholeFileCopyOutcome, error) {
	readbackCtx, readbackCancel := context.WithTimeout(baseCtx, filerCopyReadbackTimeout)
	defer readbackCancel()

	entry, logTsNs, logSignature, err := filer_pb.GetEntry(readbackCtx, wfs, copyRequest.dstPath)
	entryVersionTsNs := entryVersion{tsNs: logTsNs, signature: logSignature}
	if err == nil && entry != nil && entryMatchesServerSideWholeFileCopy(copyRequest, entry) {
		if entry.Attributes != nil && wfs.option != nil && wfs.option.UidGidMapper != nil {
			entry.Attributes.Uid, entry.Attributes.Gid = wfs.option.UidGidMapper.FilerToLocal(entry.Attributes.Uid, entry.Attributes.Gid)
		}
		return entry, entryVersionTsNs, serverSideWholeFileCopyCommitted, nil
	}

	if err != nil {
		return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, fmt.Errorf("%w; post-copy readback failed: %v", requestErr, err)
	}
	if entry == nil {
		return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, fmt.Errorf("%w; destination %s was not readable after the ambiguous request", requestErr, copyRequest.dstPath)
	}
	return nil, entryVersion{}, serverSideWholeFileCopyAmbiguous, fmt.Errorf("%w; destination %s did not match the requested copy after the ambiguous request", requestErr, copyRequest.dstPath)
}

func entryMatchesServerSideWholeFileCopy(copyRequest wholeFileServerCopyRequest, entry *filer_pb.Entry) bool {
	if entry == nil || entry.Attributes == nil {
		return false
	}
	if copyRequest.dstInode != 0 && entry.Attributes.Inode != copyRequest.dstInode {
		return false
	}
	if entry.Attributes.FileSize != uint64(copyRequest.sourceSize) {
		return false
	}
	if copyRequest.sourceMime != "" && entry.Attributes.Mime != copyRequest.sourceMime {
		return false
	}
	if len(copyRequest.sourceMd5) > 0 && !bytes.Equal(entry.Attributes.Md5, copyRequest.sourceMd5) {
		return false
	}
	return true
}

// storedInterruptedCopy reports whether stored, which refused a flush of the
// handle over base (in filer ids), is the copy into its file that a signal had
// ended: the filer was storing it already. It copies only into an empty file,
// keeps the file's own metadata, and gives each chunk the time of the source's.
// A peer that wrote as much did so at another time, and one that changed the
// metadata since is merged as any other. A source with manifests is not told
// apart, as their copies have no time.
func (fh *FileHandle) storedInterruptedCopy(base, stored *filer_pb.Entry) bool {
	ended := fh.interruptedCopy
	a, b := base.GetAttributes(), stored.GetAttributes()
	return ended != nil && filer.FileSize(base) == 0 && entryMatchesServerSideWholeFileCopy(ended.request, stored) &&
		b.GetFileMode() == a.GetFileMode() && b.GetUid() == a.GetUid() && b.GetGid() == a.GetGid() && b.GetCrtime() == a.GetCrtime() &&
		maps.EqualFunc(stored.Extended, base.Extended, bytes.Equal) &&
		bytes.Equal(stored.HardLinkId, base.HardLinkId) && stored.HardLinkCounter == base.HardLinkCounter &&
		bytes.Equal(ended.source.GetContent(), stored.GetContent()) &&
		slices.EqualFunc(ended.source.GetChunks(), stored.GetChunks(), func(a, b *filer_pb.FileChunk) bool {
			return !a.IsChunkManifest && a.Offset == b.Offset && a.Size == b.Size && a.ETag == b.ETag && a.ModifiedTsNs == b.ModifiedTsNs
		})
}

// filerHTTPJwt signs a filer HTTP request with the process-wide filer HTTP
// key as security.toml holds it now.
var filerHTTPJwt = util_http.JwtForFilerServer

// canSignFilerCopy reports whether a server-side copy may be tried. A mount
// with a filer token file but no filer signing key would send the filer HTTP
// request unsigned: its token is a gRPC credential. That request is skipped, so
// the copy streams through the chunk path instead of failing as ambiguous. A
// mount without a token file keeps its behaviour, signed or not.
func (wfs *WFS) canSignFilerCopy() bool {
	return wfs.option == nil || wfs.option.FilerTokenSource == nil || wfs.filerCopyJWT() != ""
}

// filerCopyJWT signs the filer HTTP request of a server-side copy with the
// filer HTTP key as security.toml holds it now, so a key rotation reaches the
// mount without a restart. A mount with only a filer token file holds no such
// key, so it never tries a server-side copy; see canSignFilerCopy.
func (wfs *WFS) filerCopyJWT() security.EncodedJwt {
	return security.EncodedJwt(filerHTTPJwt(true))
}
