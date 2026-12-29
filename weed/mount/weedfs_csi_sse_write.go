package mount

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
	"syscall"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/google/uuid"
	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// The gateway publishes one conditional, single-part object.
const maxCSIEncryptedFileBytes = s3_constants.S3MaxPartSize

// Only Create can arm rollback. Keep the exact gateway acknowledgement in
// filer IDs, independent of subsequent changes to the handle or its path.
type sseEmptyCreate struct {
	path  util.FullPath
	entry *filer_pb.Entry
}

// An older Filer or a recovered rename may not identify the source
// revision. Disarm cleanup in that case, even for an identical empty file.
func (fh *FileHandle) moveSSECreateLocked(oldPath, newPath util.FullPath, event *filer_pb.EventNotification) {
	created := fh.sseCreate
	if created == nil || created.path != oldPath {
		return
	}
	fh.sseCreate = nil
	moved := event.GetNewEntry()
	if created.entry.CommitTsNs == 0 || event.GetOldEntry().GetCommitTsNs() != created.entry.CommitTsNs ||
		moved.GetCommitTsNs() == 0 || moved.CommitTsNs == created.entry.CommitTsNs {
		return
	}
	// A rename preserves the entry except for the name and commit stamp.
	// The eventual delete still compares the entire destination revision.
	expected := proto.Clone(created.entry).(*filer_pb.Entry)
	expected.Name, expected.CommitTsNs = moved.Name, moved.CommitTsNs
	if proto.Equal(expected, moved) {
		fh.sseCreate = &sseEmptyCreate{path: newPath, entry: expected}
	}
}

// sseCSIStage holds staged writes for one open SSE-S3 file handle
// until Flush/Fsync/Release publishes them in a single conditional S3 upload.
// Mutations are serialized under wfs.fhLockTable[fh.fh] (ExclusiveLock) and
// fh.entryLock (Lock) so concurrent Readers holding fh.entryLock.RLock() can
// safely serve read-your-own-writes.
type sseCSIStage struct {
	mtime        string // explicit publication timestamp, else the upload time
	resize       *pendingCSIResize
	base         *filer_pb.Entry
	baseETag     string
	uploadID     string
	acceptedETag string
	priorIDs     []string
	priorSize    uint64 // largest size an upload in priorIDs sent
	baseInode    uint64
	baseCrtime   int64
	baseSize     uint64
	data         sseStageFile
	partial      *sseStageRanges
	chargedQuota int64
	dirty        bool
	creating     bool // initial zero-byte POST, including a deferred acknowledgement
	// failedWrite is the [start, end) of a failed write that kept the stage.
	// Until a write covers it, other writes and publications that keep it fail.
	failedWrite [2]uint64
	// writeRevision is base.CommitTsNs when the last write was staged.
	writeRevision int64
	settled       bool            // published and subsequently unlinked, retained for reads only
	owner         *filer_pb.Entry // the conflicting revision a readback found
	ownerVersion  entryVersion
}

// Until the owner confirms a lost resize, reads keep the previous view.
// An unchanged revision cannot rule out a later commit.
type pendingCSIResize struct {
	size  uint64
	extra int64
}

func (s *sseCSIStage) publicationSize() uint64 {
	if s.resize != nil {
		return s.resize.size
	}
	return uint64(s.data.size)
}

func (fh *FileHandle) hasDirtySSEStage() bool {
	fh.entryLock.RLock()
	dirty := fh.hasDirtySSEStageLocked()
	fh.entryLock.RUnlock()
	return dirty
}

func (fh *FileHandle) hasDirtySSEStageLocked() bool {
	return fh.sseStage != nil && (fh.sseStage.dirty || fh.sseStage.resize != nil)
}

// A new open can share this handle before the failed writer's Release.
// Restore the last committed view while still holding the active lock.
// Keep the failure visible to Flush, Fsync and subsequent writes.
// A peer commit the stage kept off the handle replaces the superseded base.
// A published file a peer then removed stays readable on this descriptor.
func (wfs *WFS) abortCSIStageLocked(ctx context.Context, fh *FileHandle, status fuse.Status) {
	fh.sseWriteErr = status
	stage := fh.sseStage
	if stage == nil || fh.isDeleted {
		// An open unlinked file has no owner entry to restore. Keep the
		// previous bytes readable until the last descriptor closes.
		return
	}
	original := stage.base
	restored, version := original, entryVersion{}
	latest, v, err := stage.owner, stage.ownerVersion, error(nil)
	stage.owner = nil
	if latest == nil {
		latest, v, err = wfs.lookupFilerEntry(ctx, fh.FullPath())
	}
	if err == nil && latest.GetAttributes().GetInode() == stage.baseInode && latest.CommitTsNs > stage.base.CommitTsNs {
		restored, version = latest, v
		// A failed local edit can race a successful but unacknowledged
		// publication. Its committed growth still counts against quota.
		if len(stage.priorIDs) != 0 {
			wfs.rebaseOnPriorCSIPublication(fh, stage, latest)
		}
	} else if stage.acceptedETag != "" {
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			// The owner may hold a newer commit of this inode: the next flush asks again.
			return
		}
		var growth int64
		if uint64(stage.data.size) > stage.baseSize {
			growth = int64(uint64(stage.data.size) - stage.baseSize)
		}
		wfs.settleSSEQuota(stage.chargedQuota, growth)
		stage.chargedQuota = 0
		stage.settled = true
		return
	}
	fh.entryLock.Lock()
	fh.SetEntry(proto.Clone(restored).(*filer_pb.Entry))
	if restored != original {
		fh.setAuthoritativeBase(proto.Clone(restored).(*filer_pb.Entry))
		fh.advanceEntryVersion(version.tsNs, version.signature)
	}
	if len(stage.priorIDs) != 0 && wfs.lockClient == nil {
		// Dropping the stage must not lose the fact that a POST can still land.
		fh.sseCreate = nil
	}
	fh.sseStage = nil
	fh.entryLock.Unlock()
	// A previously sent POST can still win if the base is unchanged or
	// the lookup failed. Never charge the unsent suffix of the failed edit.
	if stage.acceptedETag == "" && stage.priorSize > stage.baseSize &&
		(err != nil && !errors.Is(err, filer_pb.ErrNotFound) ||
			latest.GetAttributes().GetInode() == stage.baseInode && latest.GetCommitTsNs() == stage.base.CommitTsNs) {
		wfs.settleSSEQuota(stage.chargedQuota, int64(stage.priorSize-stage.baseSize))
		stage.chargedQuota = 0
	}
	wfs.finishCSIStage(stage, stage.acceptedETag != "")
	if restored != original {
		path := fh.FullPath()
		dir, _ := path.DirAndName()
		wfs.cacheCSIRevision(path, dir, restored, version)
	}
	wfs.invalidateOpenMtimeCache(fh.inode)
}

// dropCSIStageLocked clears fh.sseStage and closes its staging file.
// Refund reservations for an unlinked, rejected or abandoned write.
// Caller must hold wfs.fhLockTable[fh.fh] ExclusiveLock.
func (wfs *WFS) dropCSIStageLocked(fh *FileHandle) {
	fh.entryLock.Lock()
	stage := fh.sseStage
	fh.sseStage = nil
	fh.entryLock.Unlock()
	// Release has exhausted retries and no other descriptor can still sync
	// this handle. A clean empty create is a legitimate file. A late commit
	// or a replacement changes the entry and fails the atomic comparison.
	created := fh.sseCreate
	fh.sseCreate = nil
	// A single address need not identify a single owner. A delete there
	// cannot fence a POST still in flight at a previous owner. Keep both
	// the entry and the charge when we cannot check ownership.
	unconfirmed := stage != nil && (stage.uploadID != "" || len(stage.priorIDs) != 0)
	if created != nil && !fh.isDeleted && (!unconfirmed || wfs.lockClient != nil) &&
		(fh.sseWriteErr != fuse.OK || stage != nil && stage.dirty) {
		if wfs.deleteSSEPlaceholder(created.path, fh.inode, created.entry) && stage != nil {
			// No outstanding conditional POST can now commit against this base.
			stage.settled = true
		}
	}
	if stage == nil {
		return
	}
	// A missing reply can hide a commit. Keep the largest size an unconfirmed
	// upload sent charged until the same statistics window as a confirmed
	// publication. Writes staged after the last upload were never sent.
	var sent uint64
	if !stage.settled {
		sent = stage.priorSize
		if stage.uploadID != "" && stage.publicationSize() > sent {
			sent = stage.publicationSize()
		}
	}
	var growth int64
	if sent > stage.baseSize {
		growth = int64(sent - stage.baseSize)
	}
	wfs.settleSSEQuota(stage.chargedQuota, growth)
	stage.data.close()
}

func (wfs *WFS) finishCSIStage(stage *sseCSIStage, published bool) {
	var growth int64
	if published && stage.publicationSize() > stage.baseSize {
		growth = int64(stage.publicationSize() - stage.baseSize)
	}
	wfs.settleSSEQuota(stage.chargedQuota, growth)
	stage.data.close()
}

func sseCSIBaseETag(base *filer_pb.Entry, oldSize uint64) string {
	if len(base.GetChunks()) == 0 && oldSize > uint64(len(base.Content)) && len(base.GetExtended()[s3_constants.ExtETagKey]) == 0 && len(base.GetAttributes().GetMd5()) == 0 {
		return `""`
	}
	etag := sseObjectETag(base)
	if len(base.GetExtended()[s3_constants.ExtETagKey]) == 0 &&
		len(base.GetAttributes().GetMd5()) == 0 &&
		len(base.GetChunks()) == 0 &&
		oldSize == uint64(len(base.Content)) {
		if inline, ok := filer.ETagOfInlineContent(base); ok {
			etag = `"` + inline + `"`
		}
	}
	return etag
}

func (wfs *WFS) validateCSIEncryptedBase(path util.FullPath, fh *FileHandle, base *filer_pb.Entry) (uint64, int64, fuse.Status) {
	inode, crtime, link := fh.fileIdentity()
	a := base.GetAttributes()
	if a == nil || !os.FileMode(a.GetFileMode()).IsRegular() || base.GetIsDirectory() || inode == 0 || a.GetInode() != inode || a.GetCrtime() != crtime ||
		len(link) != 0 || len(base.GetHardLinkId()) != 0 || a.GetSymlinkTarget() != "" || base.GetRemoteEntry() != nil ||
		(a.GetFileMode()&syscall.S_IFMT != 0 && a.GetFileMode()&syscall.S_IFMT != syscall.S_IFREG) {
		return 0, 0, fuse.ENOTSUP
	}
	if sse := base.SSEType(); sse != filer_pb.SSEType_NONE && sse != filer_pb.SSEType_SSE_S3 {
		return 0, 0, fuse.ENOTSUP
	}
	if worm, _ := wfs.wormEnforcedForEntry(path, base); worm {
		return 0, 0, fuse.EPERM
	}
	return inode, crtime, fuse.OK
}

// initCSIStageLocked initializes fh.sseStage from the authoritative Filer entry
// and either pins its clean chunks for lazy reads or fetches the old bytes
// once through the S3 gateway.
// Caller must hold wfs.fhLockTable[fh.fh] ExclusiveLock.
func (wfs *WFS) initCSIStageLocked(ctx context.Context, fh *FileHandle, offset, dataLen uint64, appendWrite bool, resize *uint64) (*sseCSIStage, fuse.Status) {
	path := fh.FullPath()
	base, _, err := wfs.lookupFilerEntry(ctx, path)
	if err != nil {
		return nil, csiEncryptedWriteError(err)
	}
	inode, crtime, status := wfs.validateCSIEncryptedBase(path, fh, base)
	if status != fuse.OK {
		return nil, status
	}
	reader := wfs.option.SSES3Reader
	if reader == nil {
		return nil, fuse.EIO
	}
	key, ok := reader.objectKey(string(path))
	if !ok {
		return nil, fuse.EACCES
	}
	oldSize := filer.FileSize(base)
	effectiveOffset := offset
	if resize == nil && appendWrite {
		effectiveOffset = oldSize
	}
	if resize == nil && (effectiveOffset > maxCSIEncryptedFileBytes || dataLen > maxCSIEncryptedFileBytes-effectiveOffset) {
		return nil, fuse.Status(syscall.EFBIG)
	}
	targetSize := oldSize
	if resize != nil {
		targetSize = *resize
	} else if end := effectiveOffset + dataLen; end > targetSize {
		targetSize = end
	}
	if targetSize > maxCSIEncryptedFileBytes {
		return nil, fuse.Status(syscall.EFBIG)
	}

	etag := sseCSIBaseETag(base, oldSize)
	keep := oldSize
	if resize != nil && *resize < keep {
		keep = *resize
	}
	stage := &sseCSIStage{
		base: base, baseETag: etag, baseInode: inode, baseCrtime: crtime, baseSize: oldSize,
		data: sseStageFile{dir: wfs.option.getUniqueCacheDirForWrite()},
	}
	// Reserve before fetching any existing bytes, including for resize.
	if targetSize > oldSize {
		growth := int64(targetSize - oldSize)
		if !wfs.reserveSSEQuota(growth) {
			return nil, fuse.Status(syscall.ENOSPC)
		}
		stage.chargedQuota = growth
	}
	ready := false
	defer func() {
		if !ready {
			wfs.finishCSIStage(stage, false)
		}
	}()
	if etag == `""` && len(base.Chunks) == 0 && len(base.Content) == 0 {
		// A native all-hole file has no object bytes to download.
		stage.data.size = int64(keep)
	} else if keep > 0 && !(resize == nil && effectiveOffset == 0 && dataLen >= keep) {
		if resize == nil && wfs.option.SSES3Incremental && mount_write.Eligible(base, wfs.option.Collection) {
			stage.startRanges(reader, string(path))
			ready = true
			return stage, fuse.OK
		}
		readCtx, cancel := sseTransferContext(ctx, keep)
		defer cancel()
		obj, err := reader.getObject(readCtx, &s3.GetObjectInput{
			Bucket: aws.String(reader.bucket), Key: aws.String(key), IfMatch: aws.String(etag),
		})
		if err != nil {
			return nil, csiEncryptedWriteError(err)
		}
		defer obj.Body.Close()
		if aws.ToInt64(obj.ContentLength) != int64(oldSize) || aws.ToString(obj.ETag) != etag {
			return nil, fuse.EIO
		}
		_, err = io.CopyN(io.NewOffsetWriter(&stage.data, 0), obj.Body, int64(keep))
		if err != nil {
			return nil, csiEncryptedWriteError(err)
		}
	}
	ready = true
	return stage, fuse.OK
}

// stageCSIEncryptedWrite buffers one FUSE Write in fh.sseStage without hitting
// the S3 gateway on every write call, keeping multi-write sequences O(N).
func (wfs *WFS) stageCSIEncryptedWrite(ctx context.Context, fh *FileHandle, offset uint64, data []byte, appendWrite bool) (result fuse.Status) {
	if len(data) == 0 {
		return fuse.OK
	}
	if wfs.shuttingDown.Load() {
		return fuse.EIO
	}
	// A write either joins the pre-move flush or sees the new name.
	release, st := wfs.lockCSIWritePath(fh)
	if st != fuse.OK {
		return st
	}
	defer release()
	if wfs.shuttingDown.Load() {
		return fuse.EIO
	}
	if fh.sseWriteErr != fuse.OK {
		return fh.sseWriteErr
	}
	if stage := fh.sseStage; stage != nil && stage.uploadID != "" {
		return fuse.EIO
	}
	// Never allow a later offset to turn a failed middle write into a hole.
	// An interrupted write or a failed owner lookup before writing any
	// bytes keeps earlier acknowledged writes, and must be retried first.
	span := func(s *sseCSIStage) [2]uint64 {
		start := offset
		if appendWrite {
			start = uint64(s.data.size)
		}
		return [2]uint64{start, start + uint64(len(data))}
	}
	if stage := fh.sseStage; stage != nil && stage.failedWrite[1] > 0 {
		if w := span(stage); w[0] > stage.failedWrite[0] || w[1] < stage.failedWrite[1] {
			return fuse.EIO
		}
	}
	var retryWrite bool
	defer func() {
		switch {
		case result == fuse.OK:
		case result != fuse.EINTR && !retryWrite:
			wfs.abortCSIStageLocked(ctx, fh, result)
		case fh.sseStage != nil:
			// A write past the size limit never lands, so it leaves no hole.
			if w := span(fh.sseStage); w[1] <= maxCSIEncryptedFileBytes {
				fh.sseStage.failedWrite = w
			}
		}
	}()
	if !appendWrite && (offset > maxCSIEncryptedFileBytes || uint64(len(data)) > maxCSIEncryptedFileBytes-offset) {
		return fuse.Status(syscall.EFBIG)
	}
	if ctx.Err() != nil {
		return fuse.EINTR
	}
	if fh.isDeleted || fh.dirtyMetadata.Load() {
		return fuse.Status(syscall.ESTALE)
	}

	stage := fh.sseStage
	createdStage := false
	if stage == nil {
		var status fuse.Status
		stage, status = wfs.initCSIStageLocked(ctx, fh, offset, uint64(len(data)), appendWrite, nil)
		if status != fuse.OK {
			return status
		}
		createdStage = true
	}
	if appendWrite {
		offset = uint64(stage.data.size)
	}
	if offset > maxCSIEncryptedFileBytes || uint64(len(data)) > maxCSIEncryptedFileBytes-offset {
		if createdStage {
			wfs.finishCSIStage(stage, false)
		}
		return fuse.Status(syscall.EFBIG)
	}
	newEnd := offset + uint64(len(data))
	newSize := uint64(stage.data.size)
	if newEnd > newSize {
		newSize = newEnd
	}

	var quotaDelta int64
	peakCharged := stage.baseSize + uint64(stage.chargedQuota)
	if newSize > peakCharged {
		growth := newSize - peakCharged
		if !wfs.reserveSSEQuota(int64(growth)) {
			if createdStage {
				wfs.finishCSIStage(stage, false)
			}
			return fuse.Status(syscall.ENOSPC)
		}
		stage.chargedQuota += int64(growth)
		quotaDelta = int64(growth)
	}

	fh.entryLock.Lock()
	err := stage.writeAt(ctx, data, int64(offset))
	// A previous sync whose reply was lost can win while we are still
	// editing. A partial write is the first operation to notice its ETag.
	// Only retry a rejected range read against our own committed upload.
	if len(stage.priorIDs) != 0 && csiEncryptedWriteError(err) == fuse.Status(syscall.ESTALE) {
		fh.entryLock.Unlock()
		ack, _, lookupErr := wfs.lookupFilerEntry(ctx, fh.FullPath())
		retry := lookupErr == nil && wfs.rebaseOnPriorCSIPublication(fh, stage, ack)
		if lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound) {
			retryWrite = true
			err = lookupErr
		}
		fh.entryLock.Lock()
		if retry {
			err = stage.writeAt(ctx, data, int64(offset))
		}
	}
	if err != nil {
		fh.entryLock.Unlock()
		var readErr sseRangeReadError
		if errors.As(err, &readErr) && csiEncryptedWriteError(err) == fuse.EIO && !isClientRejectedS3Error(err) {
			retryWrite = true
		}
		wfs.settleSSEQuota(quotaDelta, 0)
		stage.chargedQuota -= quotaDelta
		if createdStage {
			wfs.finishCSIStage(stage, false)
		}
		return csiEncryptedWriteError(err)
	}
	stage.dirty = true
	stage.writeRevision = stage.base.CommitTsNs
	stage.failedWrite = [2]uint64{}
	if createdStage {
		fh.sseStage = stage
	}
	stage.mtime = ""
	fh.changedHere()

	now := time.Now()
	fh.entry.Lock()
	if fh.entry.Entry != nil && fh.entry.Entry.Attributes != nil {
		clearSSEPublishedPrivileges(fh.entry.Entry)
		fh.entry.Entry.Attributes.FileSize = uint64(stage.data.size)
		fh.entry.Entry.Attributes.Mtime = now.Unix()
		fh.entry.Entry.Attributes.MtimeNs = int32(now.Nanosecond())
		fh.entry.Entry.Attributes.Ctime = now.Unix()
		fh.entry.Entry.Attributes.CtimeNs = int32(now.Nanosecond())
	}
	fh.entry.Unlock()
	fh.entryLock.Unlock()

	wfs.invalidateOpenMtimeCache(fh.inode)
	return fuse.OK
}

// Mirror the gateway, which publishes without set-ID bits or file capabilities.
func clearSSEPublishedPrivileges(entry *filer_pb.Entry) {
	entry.Attributes.FileMode &^= 06000 | uint32(os.ModeSetuid|os.ModeSetgid)
	delete(entry.Extended, "xattr-security.capability")
}

// Keep stalled requests bounded but allow a slow full-file transfer plus the
// checksum pass over the staging file. A caller's cancellation still wins.
func sseTransferContext(ctx context.Context, size uint64) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, 2*time.Minute+time.Duration(size>>20)*time.Second)
}

// keepAcknowledgedMtime publishes an acknowledged mtime the handle still
// shows, so the upload time does not replace it.
func (s *sseCSIStage) keepAcknowledgedMtime(live, acked *filer_pb.Entry) {
	l, a := live.GetAttributes(), acked.GetAttributes()
	if s != nil && l.GetMtime() == a.GetMtime() && l.GetMtimeNs() == a.GetMtimeNs() {
		s.mtime = time.Unix(a.GetMtime(), int64(a.GetMtimeNs())).UTC().Format(time.RFC3339Nano)
	}
}

// publishCSIStage sends a read-only view. The caller holds lockFlushTarget
// until the gateway result has been applied to the handle.
func (wfs *WFS) publishCSIStage(ctx context.Context, fh *FileHandle, path util.FullPath, stage *sseCSIStage) (string, error) {
	etag, err := wfs.sendCSIStage(ctx, fh, path, stage)
	var apiErr smithy.APIError
	var respErr *smithyhttp.ResponseError
	if stage.partial == nil || !errors.As(err, &respErr) || respErr.HTTPStatusCode() != http.StatusPreconditionFailed ||
		!errors.As(err, &apiErr) || apiErr.ErrorCode() != s3_constants.MountSSES3FullRequired {
		return etag, err
	}
	// A TTL now forbids reuse. This particular refusal rules out a commit.
	// Retry once, still conditional on the same inode, revision and ETag.
	stage.uploadID = ""
	fh.entryLock.Lock()
	err = stage.materialize(ctx)
	fh.entryLock.Unlock()
	if err != nil {
		return "", err
	}
	return wfs.sendCSIStage(ctx, fh, path, stage)
}

func (wfs *WFS) sendCSIStage(ctx context.Context, fh *FileHandle, path util.FullPath, stage *sseCSIStage) (string, error) {
	ranges, size := stage.planRanges()
	var source io.ReaderAt = &stage.data
	if stage.partial != nil {
		fh.entryLock.Lock()
		err := stage.prepareUpload(ctx, ranges)
		fh.entryLock.Unlock()
		if err != nil {
			return "", err
		}
	}
	if ranges != nil {
		source = packedSSEStage{&stage.data, ranges}
	}
	ctx, cancel := sseTransferContext(ctx, uint64(size))
	defer cancel()
	if stage.uploadID == "" {
		stage.uploadID = uuid.NewString()
	}
	publication := &mountPublication{mtime: stage.mtime, revision: stage.base.CommitTsNs, id: stage.uploadID}
	if ranges != nil {
		publication.ranges = ranges.String()
	} else if wfs.option.SSES3Incremental && size > 0 && stage.base.GetAttributes().GetTtlSec() == 0 {
		publication.ranges = s3_constants.MountSSES3Full
	}
	etag, err := wfs.option.SSES3Reader.putMountFile(ctx, wfs.option.FilerMountRootPath, string(path),
		stage.baseETag, wfs.option.Collection, stage.baseInode, io.NewSectionReader(source, 0, size), size, publication)
	if !publication.attempted {
		stage.uploadID = ""
	}
	return etag, err
}

// An accepted POST is never replayed. Keep the stage until the owner
// confirms this publication, including when the HTTP response was lost.
func (wfs *WFS) acceptCSIStageLocked(ctx context.Context, fh *FileHandle, path util.FullPath, dirPath string, stage *sseCSIStage, newETag string) fuse.Status {
	stage.acceptedETag = newETag
	if newETag != "" && stage.partial != nil {
		fh.entryLock.Lock()
		stage.partial.etag, stage.partial.remoteSize = newETag, stage.data.size
		fh.entryLock.Unlock()
	}
	ack, version, err := wfs.lookupFilerEntry(ctx, path)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return fuse.Status(syscall.ESTALE)
	}
	if err != nil {
		return fuse.EIO
	}
	if ack.GetAttributes().GetInode() != stage.baseInode || string(ack.Extended[s3_constants.MountSSES3UploadKey]) != stage.uploadID ||
		(newETag != "" && sseObjectETag(ack) != newETag) || !hasCSIUploadDigest(ack) || filer.FileSize(ack) != stage.publicationSize() {
		if newETag == "" && stage.base.CommitTsNs == ack.CommitTsNs && sameContentFile(ack, stage.base) && sameEntryContent(ack, stage.base) {
			if stage.resize != nil {
				return fuse.EIO
			}
			// No commit observed. A retry still has to match the original revision.
			stage.priorIDs = append(stage.priorIDs, stage.uploadID)
			if size := stage.publicationSize(); size > stage.priorSize {
				stage.priorSize = size
			}
			stage.uploadID = ""
			return fuse.EIO
		}
		if newETag == "" && wfs.rebaseOnPriorCSIPublication(fh, stage, ack) {
			// The prior publication won the revision. Only the resize's
			// extra reservation can be returned; the original pages survive.
			if pending := stage.resize; pending != nil {
				wfs.settleSSEQuota(pending.extra, 0)
				stage.chargedQuota -= pending.extra
				fh.entryLock.Lock()
				stage.resize = nil
				fh.entryLock.Unlock()
			}
			return fuse.EIO
		}
		stage.owner, stage.ownerVersion = ack, version
		return fuse.Status(syscall.ESTALE)
	}
	fh.sseCreate = nil
	if stage.creating {
		empty := proto.Clone(ack).(*filer_pb.Entry)
		wfs.mapPbIdFromLocalToFiler(empty)
		fh.sseCreate = &sseEmptyCreate{path: path, entry: empty}
	}
	fh.entryLock.Lock()
	fh.changedHere()
	fh.SetEntry(ack)
	fh.setAuthoritativeBase(proto.Clone(ack).(*filer_pb.Entry))
	fh.advanceEntryVersion(version.tsNs, version.signature)
	fh.sseStage = nil
	fh.entryLock.Unlock()
	wfs.finishCSIStage(stage, true)

	wfs.cacheCSIRevision(path, dirPath, ack, version)
	wfs.invalidateOpenMtimeCache(fh.inode)
	return fuse.OK
}

func (wfs *WFS) cacheCSIRevision(path util.FullPath, dirPath string, ack *filer_pb.Entry, version entryVersion) {
	if wfs.metaCache != nil {
		cachedAck := proto.Clone(ack).(*filer_pb.Entry)
		wfs.mapPbIdFromLocalToFiler(cachedAck)
		if event := metadataUpdateEvent(dirPath, cachedAck); event != nil {
			event.TsNs = version.tsNs
			if applyErr := wfs.applyLocalMetadataEvent(context.Background(), event); applyErr != nil {
				glog.Warningf("sseS3CSIWrite %s: best-effort metadata apply failed: %v", path, applyErr)
				wfs.inodeToPath.InvalidateChildrenCache(util.FullPath(dirPath))
			}
		}
	}
}

// flushCSIEncryptedFile commits any buffered SSE-S3 writes on fh in one S3
// gateway request. An error survives repeated Flush and Fsync calls.
func (wfs *WFS) flushCSIEncryptedFile(ctx context.Context, fh *FileHandle) fuse.Status {
	if fh == nil {
		return fuse.OK
	}
	dir, name := fh.FullPath().DirAndName()
	path, dirPath, _, unlock, err := wfs.lockFlushTarget(fh, "sseS3CSIFlush", dir, name)
	if err != nil {
		return fuse.EIO
	}
	defer unlock()

	if fh.sseWriteErr != fuse.OK {
		return fh.sseWriteErr
	}
	stage := fh.sseStage
	if stage == nil || (!stage.dirty && stage.resize == nil) || stage.settled {
		return fuse.OK
	}
	if fh.isDeleted {
		// Unlinked bytes still belong to open descriptors.
		return fuse.OK
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var st fuse.Status
	if stage.uploadID != "" {
		st = wfs.acceptCSIStageLocked(ctx, fh, path, dirPath, stage, stage.acceptedETag)
	} else {
		// A truncate discarding the failed range may have committed late.
		// Allow its readback above, but never start a new publication here.
		if stage.failedWrite[1] > 0 {
			return fuse.EIO
		}
		etag, err := wfs.publishCSIStage(ctx, fh, path, stage)
		if len(stage.priorIDs) > 0 && csiEncryptedWriteError(err) == fuse.Status(syscall.ESTALE) {
			ack, _, lookupErr := wfs.lookupFilerEntry(ctx, path)
			if lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound) {
				// This attempt was refused. A previous attempt may have won.
				// Keep later writes until the owner can identify the winner.
				stage.uploadID = ""
				return fuse.EIO
			}
			if lookupErr == nil && wfs.rebaseOnPriorCSIPublication(fh, stage, ack) {
				etag, err = wfs.publishCSIStage(ctx, fh, path, stage)
			}
		}
		if err != nil && stage.uploadID == "" {
			// A refused preparation GET is as definitive as a refused POST
			// once no earlier publication could still have won.
			status := csiEncryptedWriteError(err)
			if status == fuse.Status(syscall.ESTALE) && len(stage.priorIDs) == 0 {
				wfs.abortCSIStageLocked(ctx, fh, status)
			}
			return status
		}
		var respErr *smithyhttp.ResponseError
		switch {
		case err == nil:
			st = wfs.acceptCSIStageLocked(ctx, fh, path, dirPath, stage, etag)
		case isClientRejectedS3Error(err):
			wfs.abortCSIStageLocked(ctx, fh, csiEncryptedWriteError(err))
			return fh.sseWriteErr
		case errors.As(err, &respErr) && respErr.HTTPStatusCode() > 0 && respErr.HTTPStatusCode() < 500:
			// Refused before any commit, so the next flush sends it again.
			stage.uploadID = ""
			return csiEncryptedWriteError(err)
		default:
			// A transport error or 5xx can arrive after commit.
			if st = wfs.acceptCSIStageLocked(ctx, fh, path, dirPath, stage, ""); st == fuse.EIO {
				return csiEncryptedWriteError(err)
			}
		}
	}
	if st == fuse.Status(syscall.ESTALE) {
		// The owner holds another revision, so it can never confirm this
		// publication. One the gateway accepted was committed before it.
		if stage.acceptedETag != "" {
			st = fuse.OK
		}
		wfs.abortCSIStageLocked(ctx, fh, st)
	}
	return st
}

// recoverCSIReadLocked runs under the exclusive handle lock. A matching
// ETag alone cannot identify a writer. Use the same owner and upload ID
// checks as fsync without issuing another POST.
func (wfs *WFS) recoverCSIReadLocked(ctx context.Context, fh *FileHandle, stage *sseCSIStage) fuse.Status {
	if ctx.Err() != nil {
		return fuse.EINTR
	}
	if fh.isDeleted || (len(stage.priorIDs) == 0 && stage.uploadID == "") {
		return fuse.Status(syscall.ESTALE)
	}
	path := fh.FullPath()
	if stage.uploadID != "" {
		dir, _ := path.DirAndName()
		revision := stage.base.CommitTsNs
		st := wfs.acceptCSIStageLocked(ctx, fh, path, dir, stage, stage.acceptedETag)
		// A read never aborts the stage. A later flush needs a fresh owner
		// observation, even if its own lookup returns NotFound.
		stage.owner = nil
		if st == fuse.EIO && fh.sseStage == stage && stage.base.CommitTsNs != revision {
			// Rebased onto an earlier upload. Only the flush failed; the
			// read source is restored.
			return fuse.OK
		}
		return st
	}
	ack, _, err := wfs.lookupFilerEntry(ctx, path)
	if err != nil {
		return csiEncryptedWriteError(err)
	}
	if !wfs.rebaseOnPriorCSIPublication(fh, stage, ack) {
		return fuse.Status(syscall.ESTALE)
	}
	return fuse.OK
}

func hasCSIUploadDigest(ack *filer_pb.Entry) bool {
	return len(ack.GetAttributes().GetMd5()) != 0 || len(ack.Extended[s3_constants.ExtETagKey]) != 0
}

// A publication whose reply was lost can commit after the lookup that found
// none. The stage holds its bytes and every later write, so continue from it.
// A later content change keeps the marker but drops the gateway's digest.
func (wfs *WFS) rebaseOnPriorCSIPublication(fh *FileHandle, stage *sseCSIStage, ack *filer_pb.Entry) bool {
	if ack.GetAttributes().GetInode() != stage.baseInode || !slices.Contains(stage.priorIDs, string(ack.Extended[s3_constants.MountSSES3UploadKey])) ||
		!hasCSIUploadDigest(ack) {
		return false
	}
	// Its growth is stored, so an abort of the next publication keeps it charged.
	if size := filer.FileSize(ack); size > stage.baseSize {
		growth := min(int64(size-stage.baseSize), stage.chargedQuota)
		wfs.settleSSEQuota(growth, growth)
		stage.chargedQuota -= growth
		stage.baseSize = size
	}
	stage.base, stage.baseETag = ack, sseCSIBaseETag(ack, filer.FileSize(ack))
	if stage.partial != nil {
		// A delayed publication may have changed the chunk boundaries.
		// Its unchanged bytes are still the source for the original gaps.
		fh.entryLock.Lock()
		stage.partial.etag, stage.partial.remoteSize, stage.partial.rebased = stage.baseETag, int64(stage.baseSize), true
		fh.entryLock.Unlock()
	}
	stage.priorIDs, stage.priorSize, stage.uploadID, stage.acceptedETag = nil, 0, "", ""
	return true
}

// flushOpenCSIHandle flushes any dirty staged SSE-S3 writes on inode before
// non-size metadata mutations (chmod, chown, utimens, setxattr, removexattr)
// snapshot the entry.
func (wfs *WFS) flushOpenCSIHandle(ctx context.Context, inode uint64) fuse.Status {
	if !wfs.option.SSES3CSIWrite {
		return fuse.OK
	}
	if fh, found := wfs.fhMap.FindFileHandle(inode); found && fh.hasDirtySSEStage() {
		return wfs.flushCSIEncryptedFile(ctx, fh)
	}
	return fuse.OK
}

// resizeCSIEncryptedFile resizes fh (incorporating any staged writes) and
// publishes the new encrypted file synchronously to the S3 gateway.
func (wfs *WFS) resizeCSIEncryptedFile(ctx context.Context, fh *FileHandle, size uint64) fuse.Status {
	return wfs.resizeCSIAtRevision(ctx, fh, size, nil, "")
}
func (wfs *WFS) resizeCSIAtRevision(ctx context.Context, fh *FileHandle, size uint64, created *filer_pb.Entry, mtime string) fuse.Status {
	if size > maxCSIEncryptedFileBytes {
		return fuse.Status(syscall.EFBIG)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	dir, name := fh.FullPath().DirAndName()
	path, dirPath, _, unlock, err := wfs.lockFlushTarget(fh, "sseS3CSIResize", dir, name)
	if err != nil {
		return fuse.EIO
	}
	defer unlock()
	if only := flushNameFrom(ctx).path; only != "" && (fh.isDeleted || path != only) {
		return nameLost
	}
	if fh.sseWriteErr != fuse.OK {
		return fh.sseWriteErr
	}
	if fh.sseStage != nil && (created != nil || fh.sseStage.uploadID != "") {
		return fuse.Status(syscall.ESTALE)
	}
	if fh.sseStage != nil && fh.sseStage.failedWrite[1] > 0 && size > fh.sseStage.failedWrite[0] {
		return fuse.EIO
	}
	if fh.isDeleted || fh.dirtyMetadata.Load() || wfs.shuttingDown.Load() {
		return fuse.Status(syscall.ESTALE)
	}

	stage := fh.sseStage
	createdStage := false
	if stage == nil {
		var status fuse.Status
		stage, status = wfs.initCSIStageLocked(ctx, fh, 0, 0, false, &size)
		if status != fuse.OK {
			return status
		}
		createdStage = true
	}

	// A peer can recreate the same path with the same inode in one second.
	// Require the revision acknowledged by the exclusive create, then send it
	// to the gateway so a later replacement is also rejected at commit.
	if created != nil && (created.CommitTsNs == 0 || stage.base.CommitTsNs != created.CommitTsNs) {
		wfs.finishCSIStage(stage, false)
		return fuse.Status(syscall.ESTALE)
	}

	// A truncate may discard a failed edit before any read has reconciled
	// a delayed upload. Only our own publication can replace the base.
	if len(stage.priorIDs) != 0 && stage.failedWrite[1] != 0 {
		ack, _, err := wfs.lookupFilerEntry(ctx, path)
		if err != nil {
			return csiEncryptedWriteError(err)
		}
		if ack.CommitTsNs != stage.base.CommitTsNs && !wfs.rebaseOnPriorCSIPublication(fh, stage, ack) {
			return fuse.Status(syscall.ESTALE)
		}
	}

	// The stage's pages are immutable while we hold the handle lock. Change
	// only the length of a private view: reads past its last page yield zeros.
	// Never truncate the backing file or attach a failed resize to the handle.
	candidate := *stage
	candidate.creating = created != nil
	candidate.mtime = mtime
	candidate.failedWrite = [2]uint64{} // cut off by the new size
	candidate.data.size = int64(size)
	var extra int64
	if reserved := stage.baseSize + uint64(stage.chargedQuota); size > reserved {
		extra = int64(size - reserved)
		if !wfs.reserveSSEQuota(extra) {
			if createdStage {
				wfs.finishCSIStage(stage, false)
			}
			return fuse.Status(syscall.ENOSPC)
		}
		candidate.chargedQuota += extra
	}
	if stage.partial != nil {
		// Fetch only retained bytes. A failed resize must leave the
		// previous partial view (including its unmodified tail) readable.
		if size > 0 {
			fh.entryLock.Lock()
			err := stage.loadPrefix(ctx, int64(size))
			fh.entryLock.Unlock()
			if err != nil {
				wfs.settleSSEQuota(extra, 0)
				return csiEncryptedWriteError(err)
			}
		}
		candidate.partial = nil
		candidate.data = stage.data
		candidate.data.size = int64(size)
	}
	etag, err := wfs.publishCSIStage(ctx, fh, path, &candidate)
	// Only an accepted publication replaces the readable view. For a
	// transport failure retain its ID on the live stage so readback, quota
	// settlement and any rebase on a prior write all affect the same owner.
	var respErr *smithyhttp.ResponseError
	if err == nil {
		candidate.dirty = true
		fh.entryLock.Lock()
		fh.sseStage = &candidate
		fh.entry.Lock()
		fh.entry.Entry.Attributes.FileSize = size
		fh.entry.Unlock()
		fh.entryLock.Unlock()
		st := wfs.acceptCSIStageLocked(ctx, fh, path, dirPath, &candidate, etag)
		if created != nil && st == fuse.EIO {
			// The exclusive create committed. Give the caller its descriptor
			// so fsync can finish the refresh rather than rolling it back.
			return fuse.OK
		}
		if created == nil && st == fuse.Status(syscall.ESTALE) {
			// The resize committed before the owner's newer revision.
			st = fuse.OK
			wfs.abortCSIStageLocked(ctx, fh, st)
		}
		return st
	}
	// The SDK reports a transport error as a response with no status.
	if candidate.uploadID != "" && (!errors.As(err, &respErr) || respErr.HTTPStatusCode() == 0 || respErr.HTTPStatusCode() >= 500) {
		fh.entryLock.Lock()
		stage.uploadID = candidate.uploadID
		stage.creating = candidate.creating
		stage.chargedQuota = candidate.chargedQuota
		stage.resize = &pendingCSIResize{size: size, extra: extra}
		fh.sseStage = stage
		fh.entryLock.Unlock()
		st := wfs.acceptCSIStageLocked(ctx, fh, path, dirPath, stage, "")
		if st == fuse.Status(syscall.ESTALE) {
			wfs.abortCSIStageLocked(ctx, fh, st)
		}
		if st == fuse.EIO {
			return csiEncryptedWriteError(err)
		}
		return st
	}
	// A pre-send error or a rejection did not change the object.
	wfs.settleSSEQuota(extra, 0)
	if createdStage {
		wfs.finishCSIStage(stage, false)
	}
	return csiEncryptedWriteError(err)
}

// A timeout, a conflicting operation in progress or throttling asks the client
// to try again, and credential or clock errors clear once the credentials
// refresh or the clock is fixed, so the staged bytes stay for the next flush.
func isClientRejectedS3Error(err error) bool {
	var respErr *smithyhttp.ResponseError
	if !errors.As(err, &respErr) {
		return false
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "ExpiredToken", "InvalidAccessKeyId", "InvalidToken", "RequestExpired",
			"RequestTimeTooSkewed", "RequestTimeout", "SignatureDoesNotMatch":
			return false
		}
	}
	switch code := respErr.HTTPStatusCode(); code {
	case http.StatusRequestTimeout, http.StatusConflict, http.StatusTooManyRequests:
		return false
	default:
		return code >= 400 && code < 500
	}
}

func csiEncryptedWriteError(err error) fuse.Status {
	if err == nil {
		return fuse.OK
	}
	if errors.Is(err, errSSES3Permission) {
		return fuse.EACCES
	}
	if errors.Is(err, syscall.ENOSPC) {
		return fuse.Status(syscall.ENOSPC)
	}
	if errors.Is(err, context.Canceled) {
		return fuse.EINTR
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		switch apiErr.ErrorCode() {
		case "AccessDenied":
			return fuse.EACCES
		case "PreconditionFailed", "NoSuchKey":
			return fuse.Status(syscall.ESTALE)
		}
	}
	if errors.Is(err, filer_pb.ErrNotFound) {
		return fuse.Status(syscall.ESTALE)
	}
	return fuse.EIO
}

// A peer replaced or removed the revision, so its bytes are already gone.
func sseRevisionGone(err error) bool {
	var respErr *smithyhttp.ResponseError
	return err != nil && (csiEncryptedWriteError(err) == fuse.Status(syscall.ESTALE) || errors.As(err, &respErr) &&
		(respErr.HTTPStatusCode() == http.StatusNotFound || respErr.HTTPStatusCode() == http.StatusPreconditionFailed))
}

// The staged size is set before setAttrByPbEntry records the reply.
func (wfs *WFS) setCSIHandleAttrLocked(attr *fuse.Attr, inode uint64, fh *FileHandle) {
	size, staged := fh.stagedSizeLocked()
	attr.Size = size
	wfs.setAttrByPbEntry(attr, inode, fh.entry.Entry, !staged)
}

func (fh *FileHandle) stagedSizeLocked() (uint64, bool) {
	if stage := fh.sseStage; stage != nil && stage.dirty {
		return uint64(stage.data.size), true
	}
	return 0, false
}

func (wfs *WFS) setHandleAttr(attr *fuse.Attr, inode uint64, fh *FileHandle) {
	fhActiveLock := wfs.fhLockTable.AcquireLock("setHandleAttr", fh.fh, util.SharedLock)
	fh.entry.RLock()
	wfs.setCSIHandleAttrLocked(attr, inode, fh)
	fh.entry.RUnlock()
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
}

func (wfs *WFS) outputHandleEntry(out *fuse.EntryOut, inode uint64, fh *FileHandle) {
	fhActiveLock := wfs.fhLockTable.AcquireLock("outputHandleEntry", fh.fh, util.SharedLock)
	fh.entry.RLock()
	wfs.outputPbEntry(out, inode, fh.entry.Entry)
	fh.entry.RUnlock()
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
}

func (wfs *WFS) handleModeMatches(fh *FileHandle, mode uint32) bool {
	fhActiveLock := wfs.fhLockTable.AcquireLock("handleModeMatches", fh.fh, util.SharedLock)
	fh.entry.RLock()
	entryMode := fh.entry.Entry.GetAttributes().GetFileMode()
	fh.entry.RUnlock()
	wfs.fhLockTable.ReleaseLock(fh.fh, fhActiveLock)
	return entryMode&0o7777 == mode&0o7777
}
