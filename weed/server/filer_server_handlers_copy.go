package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const recentCopyRequestTTL = 2 * time.Minute

type copyRequestPreconditions struct {
	requestID string
	srcInode  *uint64
	srcMtime  *int64
	srcSize   *int64
	dstInode  *uint64
	dstMtime  *int64
	dstSize   *int64
}

type recentCopyRequest struct {
	fingerprint string
	expiresAt   time.Time
}

func (fs *FilerServer) copy(ctx context.Context, w http.ResponseWriter, r *http.Request, so *operation.StorageOption) {
	src := r.URL.Query().Get(filer.CopyQueryParamFrom)
	dst := r.URL.Path
	overwrite := r.URL.Query().Get(filer.CopyQueryParamOverwrite) == "true"
	dataOnly := r.URL.Query().Get(filer.CopyQueryParamDataOnly) == "true"

	glog.V(2).InfofCtx(ctx, "FilerServer.copy %v to %v", src, dst)

	var err error
	if src, err = clearName(src); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	if dst, err = clearName(dst); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	src = strings.TrimRight(src, "/")
	if src == "" {
		err = fmt.Errorf("invalid source '/'")
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	srcPath := util.FullPath(src)
	dstPath := util.FullPath(dst)
	if dstPath.IsLongerFileName(so.MaxFileNameLength) {
		err = fmt.Errorf("dst name too long")
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	srcEntry, err := fs.findEntryAtOwner(ctx, srcPath)
	if err != nil {
		err = fmt.Errorf("failed to get src entry '%s': %w", src, err)
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	glog.V(1).InfofCtx(ctx, "FilerServer.copy source entry: content_len=%d, chunks_len=%d", len(srcEntry.Content), len(srcEntry.GetChunks()))

	// Check if source is a directory - currently not supported for recursive copying
	if srcEntry.IsDirectory() {
		err = fmt.Errorf("copy: directory copying not yet supported for '%s'", src)
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	_, oldName := srcPath.DirAndName()
	finalDstPath := dstPath

	// Check if destination is a directory
	dstPathEntry, findErr := fs.filer.FindEntry(ctx, dstPath)
	if findErr != nil && findErr != filer_pb.ErrNotFound {
		err = fmt.Errorf("failed to check destination path %s: %w", dstPath, findErr)
		writeJsonError(w, r, http.StatusInternalServerError, err)
		return
	}

	if findErr == nil && dstPathEntry.IsDirectory() {
		finalDstPath = dstPath.Child(oldName)
	} else {
		newDir, newName := dstPath.DirAndName()
		newName = util.Nvl(newName, oldName)
		finalDstPath = util.FullPath(newDir).Child(newName)
	}
	if fs.filer.FilerConf.MatchStorageRule(string(finalDstPath)).ReadOnly {
		writeJsonError(w, r, http.StatusInsufficientStorage, fmt.Errorf("%w: %s", ErrReadOnly, finalDstPath))
		return
	}

	if srcPath == finalDstPath {
		glog.V(2).InfofCtx(ctx, "FilerServer.copy rejected self-copy for %s", finalDstPath)
		err = fmt.Errorf("source and destination are the same path: %s; choose a different destination file name or directory", finalDstPath)
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	preconditions, err := parseCopyRequestPreconditions(r.URL.Query())
	if err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}
	copyFingerprint := preconditions.fingerprint(srcPath, finalDstPath)
	if handled, recentErr := fs.handleRecentCopyRequest(preconditions.requestID, copyFingerprint); handled || recentErr != nil {
		if recentErr != nil {
			writeJsonError(w, r, http.StatusConflict, recentErr)
			return
		}
		setCopyResponseHeaders(w, preconditions.requestID)
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err = validateCopySourcePreconditions(preconditions, srcEntry); err != nil {
		writeJsonError(w, r, http.StatusPreconditionFailed, err)
		return
	}

	// Check if destination file already exists
	existingDstEntry, code, err := fs.checkCopyDestination(ctx, finalDstPath, overwrite, preconditions)
	if err != nil {
		writeJsonError(w, r, code, err)
		return
	}

	// A file that is only on the remote has no chunks to copy yet.
	if srcEntry.IsInRemoteOnly() && len(srcEntry.Content) == 0 {
		if srcEntry, err = fs.cacheCopySource(ctx, srcPath); err != nil {
			code := http.StatusServiceUnavailable
			if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound {
				code = http.StatusNotFound
			}
			writeJsonError(w, r, code, err)
			return
		}
		if err = validateCopySourcePreconditions(preconditions, srcEntry); err != nil {
			writeJsonError(w, r, http.StatusPreconditionFailed, err)
			return
		}
	}

	// The copy is remote-backed when a data-only copy restores the destination's
	// remote pointer, otherwise when the source carries one. Such an entry never
	// expires locally, so its cached chunks must not land on a TTL volume either:
	// the entry keeps listing them once they are gone, which reads as cached
	// rather than remote-only, and nothing re-fetches.
	remoteBacked := srcEntry.Remote != nil
	if dataOnly && existingDstEntry != nil {
		remoteBacked = existingDstEntry.Remote != nil
	}
	if remoteBacked && so.TtlSeconds != 0 {
		withoutTtl := *so
		withoutTtl.TtlSeconds = 0
		so = &withoutTtl
	}

	// Copy the file content and chunks
	newEntry, err := fs.copyEntry(ctx, srcEntry, finalDstPath, so)
	if err != nil {
		err = fmt.Errorf("failed to copy entry from '%s' to '%s': %w", src, dst, err)
		writeJsonError(w, r, http.StatusInternalServerError, err)
		return
	}

	code, stored, err := fs.commitCopiedEntry(ctx, newEntry, existingDstEntry, overwrite, dataOnly, preconditions, so.TtlSeconds)
	if err != nil && !stored {
		// No entry holds the copied chunks. They are deleted with the lock
		// released: resolving a manifest chunk reads it from a volume server.
		fs.deleteCopiedChunks(ctx, newEntry.GetChunks())
		writeJsonError(w, r, code, err)
		return
	}
	if err != nil {
		// The copied chunks are kept: CreateEntry can fail after it stored the
		// entry (when only its parent folders could not be made), and a lookup
		// now cannot tell an entry never stored from one stored and renamed since.
		err = fmt.Errorf("failed to create copied entry from '%s' to '%s': %w", src, dst, err)
		writeJsonError(w, r, code, err)
		return
	}

	glog.V(1).InfofCtx(ctx, "FilerServer.copy completed successfully: src='%s' -> dst='%s' (final_path='%s')", src, dst, finalDstPath)

	fs.rememberRecentCopyRequest(preconditions.requestID, copyFingerprint)
	setCopyResponseHeaders(w, preconditions.requestID)
	w.WriteHeader(http.StatusNoContent)
}

func (fs *FilerServer) cacheCopySource(ctx context.Context, srcPath util.FullPath) (*filer.Entry, error) {
	dir, name := srcPath.DirAndName()
	resp, err := fs.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: dir, Name: name})
	if err != nil {
		return nil, fmt.Errorf("cache %s: %w", srcPath, err)
	}
	if resp.Entry == nil || resp.Entry.IsDirectory || resp.Entry.IsInRemoteOnly() {
		return nil, fmt.Errorf("%s changed while it was cached: %w", srcPath, ErrCacheNotReady)
	}
	return filer.FromPbEntry(dir, resp.Entry), nil
}

// checkCopyDestination reads the destination and reports, with the status to
// answer, why the copy may not store its entry there. The copy asks before it
// copies the chunks, and again under the destination's lock.
func (fs *FilerServer) checkCopyDestination(ctx context.Context, dstPath util.FullPath, overwrite bool, preconditions copyRequestPreconditions) (*filer.Entry, int, error) {
	dstEntry, err := fs.filer.FindEntry(ctx, dstPath)
	if err != nil && err != filer_pb.ErrNotFound {
		return nil, http.StatusInternalServerError, fmt.Errorf("failed to check destination entry %s: %w", dstPath, err)
	}
	if dstEntry != nil {
		if dstEntry.IsDirectory() {
			return nil, http.StatusConflict, fmt.Errorf("destination file %s is a directory", dstPath)
		}
		if !overwrite {
			return nil, http.StatusConflict, fmt.Errorf("destination file %s already exists", dstPath)
		}
		if fs.filer.FilerConf.WormEnforced(string(dstPath), dstEntry.WORMEnforcedAtTsNs) {
			return nil, http.StatusForbidden, fmt.Errorf("cannot copy over write-once entry '%s': %s", dstPath, constants.ErrMsgOperationNotPermitted)
		}
	}
	if err = validateCopyDestinationPreconditions(preconditions, dstEntry); err != nil {
		return nil, http.StatusPreconditionFailed, err
	}
	return dstEntry, 0, nil
}

// commitCopiedEntry stores the copy under the destination's entry lock: as a
// create, it lands before a rename or delete of a directory above, or after.
// stored is false when it failed before it could store the entry. The check of
// the destination runs again if the filer that the copy was sent on to finds
// another entry there. Each attempt starts from newEntry as it was copied.
func (fs *FilerServer) commitCopiedEntry(ctx context.Context, newEntry, readDstEntry *filer.Entry, overwrite, dataOnly bool, preconditions copyRequestPreconditions, ttlSeconds int32) (code int, stored bool, err error) {
	for range entryUpdateAttempts {
		code, stored, err = fs.tryCommitCopiedEntry(ctx, newEntry.ShallowClone(), readDstEntry, overwrite, dataOnly, preconditions, ttlSeconds)
		if !stored || !errors.Is(err, filer_pb.ErrPreconditionFailed) {
			return code, stored, err
		}
	}
	return http.StatusPreconditionFailed, false, err
}

func (fs *FilerServer) tryCommitCopiedEntry(ctx context.Context, newEntry, readDstEntry *filer.Entry, overwrite, dataOnly bool, preconditions copyRequestPreconditions, ttlSeconds int32) (code int, stored bool, err error) {
	// The path is not resolved again: the lock covers the request's path, and
	// the check refuses a destination that became a directory since.
	unlock, _, err := fs.lockEntryCreate(ctx, "copy", newEntry.FullPath)
	if errors.Is(err, filer_pb.ErrBucketDeleted) {
		return http.StatusNotFound, false, err
	}
	if err != nil {
		return http.StatusServiceUnavailable, false, err
	}
	unlockPath := sync.OnceFunc(unlock)
	defer unlockPath()

	// The destination may have changed while the chunks were copied.
	dstEntry, code, err := fs.checkCopyDestination(ctx, newEntry.FullPath, overwrite, preconditions)
	if err != nil {
		return code, false, err
	}
	if readDstEntry != nil && dstEntry == nil {
		// Its bucket can be gone too, without a wait for the lock above.
		if err = fs.checkBucketStillThere(ctx, newEntry.FullPath); errors.Is(err, filer_pb.ErrBucketDeleted) {
			return http.StatusNotFound, false, err
		} else if err != nil {
			return http.StatusServiceUnavailable, false, err
		}
	}
	if dataOnly && dstEntry != nil {
		preserveDestinationMetadataForDataCopy(dstEntry, newEntry)
		if err = checkScopeHardLinkWrite(ctx, dstEntry, newEntry.ToProtoEntry()); err != nil {
			return http.StatusForbidden, false, err
		}
	} else if dataOnly && readDstEntry != nil {
		// A data-only copy fills the file it read. A rename took that file away
		// with its directory: a new file here would be one nobody has open.
		return http.StatusPreconditionFailed, false, fmt.Errorf("destination entry disappeared")
	}
	if isPathScoped(ctx) && dstEntry != nil {
		newEntry.Extended = maps.Clone(newEntry.Extended)
		maps.DeleteFunc(newEntry.Extended, func(key string, _ []byte) bool { return s3_constants.IsGatewayAttribute(key) })
		if err = fs.keepGatewayAttributes(ctx, dstEntry, newEntry); err != nil {
			return http.StatusForbidden, false, err
		}
	}
	// Chunks placed with a TTL would expire under a remote pointer the
	// destination gained since, which keeps the entry from expiring with them.
	if newEntry.Remote != nil && ttlSeconds != 0 {
		return http.StatusPreconditionFailed, false, fmt.Errorf("destination %s became remote-backed during the copy", newEntry.FullPath)
	}

	// The chunks were placed under the destination's storage option, so the
	// entry has to carry its TTL and not the source's (or, for a data-only copy,
	// the destination's older one) - otherwise the entry and its data expire apart.
	newEntry.ApplyStorageTtl(ttlSeconds)

	// Pass o_excl = !overwrite so the default copy refuses to replace an
	// existing destination, while overwrite=true updates the pre-created target.
	if unlocked, err := fs.createEntryOverLinkable(ctx, unlockPath, newEntry, dstEntry, !overwrite, false, fs.filer.MaxFilenameLength); err != nil {
		if errors.Is(err, filer_pb.ErrBucketDeleted) {
			// refused here, nothing was stored; an earlier try at the owner can have
			return http.StatusNotFound, unlocked, err
		}
		if filer_pb.IsLockUnsettled(err) {
			return http.StatusServiceUnavailable, true, err
		}
		return http.StatusInternalServerError, true, err
	}
	return 0, true, nil
}

// copyEntry creates a new entry with copied content and chunks
func (fs *FilerServer) copyEntry(ctx context.Context, srcEntry *filer.Entry, dstPath util.FullPath, so *operation.StorageOption) (*filer.Entry, error) {
	now := time.Now()

	// Create the base entry structure
	// Note: For hard links, we copy the actual content but NOT the HardLinkId/HardLinkCounter
	// This creates an independent copy rather than another hard link to the same content
	newEntry := &filer.Entry{
		FullPath: dstPath,
		// Deep copy Attr field to ensure slice independence (GroupNames, Md5)
		Attr: func(a filer.Attr) filer.Attr {
			a.GroupNames = append([]string(nil), a.GroupNames...)
			a.Md5 = append([]byte(nil), a.Md5...)
			a.Crtime = now
			a.Mtime = now
			a.Inode = 0
			return a
		}(srcEntry.Attr),
		Quota: srcEntry.Quota,
		// Intentionally NOT copying HardLinkId and HardLinkCounter to create independent copy
	}

	// Deep copy Extended fields to ensure independence
	if srcEntry.Extended != nil {
		newEntry.Extended = make(map[string][]byte, len(srcEntry.Extended))
		for k, v := range srcEntry.Extended {
			newEntry.Extended[k] = append([]byte(nil), v...)
		}
	}

	// Deep copy Remote field to ensure independence
	if srcEntry.Remote != nil {
		newEntry.Remote = &filer_pb.RemoteEntry{
			StorageName:       srcEntry.Remote.StorageName,
			LastLocalSyncTsNs: srcEntry.Remote.LastLocalSyncTsNs,
			RemoteETag:        srcEntry.Remote.RemoteETag,
			RemoteMtime:       srcEntry.Remote.RemoteMtime,
			RemoteSize:        srcEntry.Remote.RemoteSize,
		}
	}

	// Log if we're copying a hard link so we can track this behavior
	if len(srcEntry.HardLinkId) > 0 {
		glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: copying hard link %s (nlink=%d) as independent file", srcEntry.FullPath, srcEntry.HardLinkCounter)
	}

	// Handle small files stored in Content field
	if len(srcEntry.Content) > 0 {
		// For small files, just copy the content directly
		newEntry.Content = make([]byte, len(srcEntry.Content))
		copy(newEntry.Content, srcEntry.Content)
		glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: copied content directly, size=%d", len(newEntry.Content))
		return newEntry, nil
	}

	// Handle files stored as chunks (including resolved hard link content)
	if len(srcEntry.GetChunks()) > 0 {
		srcChunks := srcEntry.GetChunks()

		// Create HTTP client once for reuse across all chunk operations
		globalClient := util_http.GetGlobalHttpClient()
		client := &http.Client{
			Timeout:       60 * time.Second,
			Transport:     globalClient.GetClientTransport(),
			CheckRedirect: globalClient.Client.CheckRedirect,
		}

		// Check if any chunks are manifest chunks - these require special handling
		if filer.HasChunkManifest(srcChunks) {
			glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: handling manifest chunks")
			newChunks, err := fs.copyChunksWithManifest(ctx, srcChunks, so, client)
			if err != nil {
				return nil, fmt.Errorf("failed to copy chunks with manifest: %w", err)
			}
			newEntry.Chunks = newChunks
			glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: copied manifest chunks, count=%d", len(newChunks))
		} else {
			// Regular chunks without manifest - copy directly
			newChunks, err := fs.copyChunks(ctx, srcChunks, so, client)
			if err != nil {
				return nil, fmt.Errorf("failed to copy chunks: %w", err)
			}
			newEntry.Chunks = newChunks
			glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: copied regular chunks, count=%d", len(newChunks))
		}
		return newEntry, nil
	}

	// Empty file case (or hard link with no content - should not happen if hard link was properly resolved)
	if len(srcEntry.HardLinkId) > 0 {
		glog.WarningfCtx(ctx, "FilerServer.copyEntry: hard link %s appears to have no content - this may indicate an issue with hard link resolution", srcEntry.FullPath)
	}
	glog.V(2).InfofCtx(ctx, "FilerServer.copyEntry: empty file, no content or chunks to copy")
	return newEntry, nil
}

func preserveDestinationMetadataForDataCopy(dstEntry, copiedEntry *filer.Entry) {
	if dstEntry == nil || copiedEntry == nil {
		return
	}

	copiedEntry.Mode = dstEntry.Mode
	copiedEntry.Uid = dstEntry.Uid
	copiedEntry.Gid = dstEntry.Gid
	copiedEntry.TtlSec = dstEntry.TtlSec
	copiedEntry.UserName = dstEntry.UserName
	copiedEntry.GroupNames = append([]string(nil), dstEntry.GroupNames...)
	copiedEntry.SymlinkTarget = dstEntry.SymlinkTarget
	copiedEntry.Rdev = dstEntry.Rdev
	copiedEntry.Crtime = dstEntry.Crtime
	copiedEntry.Inode = dstEntry.Inode
	copiedEntry.Mtime = time.Now()
	copiedEntry.Extended = cloneEntryExtended(dstEntry.Extended)
	copiedEntry.Remote = cloneRemoteEntry(dstEntry.Remote)
	copiedEntry.Quota = dstEntry.Quota
	copiedEntry.WORMEnforcedAtTsNs = dstEntry.WORMEnforcedAtTsNs
	copiedEntry.HardLinkId = append(filer.HardLinkId(nil), dstEntry.HardLinkId...)
	copiedEntry.HardLinkCounter = dstEntry.HardLinkCounter
}

func cloneEntryExtended(extended map[string][]byte) map[string][]byte {
	if extended == nil {
		return nil
	}
	cloned := make(map[string][]byte, len(extended))
	for k, v := range extended {
		cloned[k] = append([]byte(nil), v...)
	}
	return cloned
}

func cloneRemoteEntry(remote *filer_pb.RemoteEntry) *filer_pb.RemoteEntry {
	if remote == nil {
		return nil
	}
	return proto.Clone(remote).(*filer_pb.RemoteEntry)
}

func parseCopyRequestPreconditions(values url.Values) (copyRequestPreconditions, error) {
	var preconditions copyRequestPreconditions
	var err error

	preconditions.requestID = values.Get(filer.CopyQueryParamRequestID)
	if preconditions.srcInode, err = parseOptionalUint64(values, filer.CopyQueryParamSourceInode); err != nil {
		return copyRequestPreconditions{}, err
	}
	if preconditions.srcMtime, err = parseOptionalInt64(values, filer.CopyQueryParamSourceMtime); err != nil {
		return copyRequestPreconditions{}, err
	}
	if preconditions.srcSize, err = parseOptionalInt64(values, filer.CopyQueryParamSourceSize); err != nil {
		return copyRequestPreconditions{}, err
	}
	if preconditions.dstInode, err = parseOptionalUint64(values, filer.CopyQueryParamDestinationInode); err != nil {
		return copyRequestPreconditions{}, err
	}
	if preconditions.dstMtime, err = parseOptionalInt64(values, filer.CopyQueryParamDestinationMtime); err != nil {
		return copyRequestPreconditions{}, err
	}
	if preconditions.dstSize, err = parseOptionalInt64(values, filer.CopyQueryParamDestinationSize); err != nil {
		return copyRequestPreconditions{}, err
	}

	return preconditions, nil
}

func parseOptionalUint64(values url.Values, key string) (*uint64, error) {
	raw := values.Get(key)
	if raw == "" {
		return nil, nil
	}
	value, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", key, err)
	}
	return &value, nil
}

func parseOptionalInt64(values url.Values, key string) (*int64, error) {
	raw := values.Get(key)
	if raw == "" {
		return nil, nil
	}
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid %s: %w", key, err)
	}
	return &value, nil
}

func validateCopySourcePreconditions(preconditions copyRequestPreconditions, srcEntry *filer.Entry) error {
	if srcEntry == nil {
		return fmt.Errorf("source entry disappeared")
	}
	if preconditions.srcInode != nil && srcEntry.Inode != *preconditions.srcInode {
		return fmt.Errorf("source inode changed from %d to %d", *preconditions.srcInode, srcEntry.Inode)
	}
	if preconditions.srcMtime != nil && srcEntry.Mtime.Unix() != *preconditions.srcMtime {
		return fmt.Errorf("source mtime changed from %d to %d", *preconditions.srcMtime, srcEntry.Mtime.Unix())
	}
	if preconditions.srcSize != nil && int64(srcEntry.Size()) != *preconditions.srcSize {
		return fmt.Errorf("source size changed from %d to %d", *preconditions.srcSize, srcEntry.Size())
	}
	return nil
}

func validateCopyDestinationPreconditions(preconditions copyRequestPreconditions, dstEntry *filer.Entry) error {
	if preconditions.dstInode == nil && preconditions.dstMtime == nil && preconditions.dstSize == nil {
		return nil
	}
	if dstEntry == nil {
		return fmt.Errorf("destination entry disappeared")
	}
	if preconditions.dstInode != nil && dstEntry.Inode != *preconditions.dstInode {
		return fmt.Errorf("destination inode changed from %d to %d", *preconditions.dstInode, dstEntry.Inode)
	}
	if preconditions.dstMtime != nil && dstEntry.Mtime.Unix() != *preconditions.dstMtime {
		return fmt.Errorf("destination mtime changed from %d to %d", *preconditions.dstMtime, dstEntry.Mtime.Unix())
	}
	if preconditions.dstSize != nil && int64(dstEntry.Size()) != *preconditions.dstSize {
		return fmt.Errorf("destination size changed from %d to %d", *preconditions.dstSize, dstEntry.Size())
	}
	return nil
}

func (preconditions copyRequestPreconditions) fingerprint(srcPath, dstPath util.FullPath) string {
	return fmt.Sprintf(
		"%s|%s|%s|%s|%s|%s|%s|%s|%s",
		srcPath,
		dstPath,
		formatOptionalUint64(preconditions.srcInode),
		formatOptionalInt64(preconditions.srcMtime),
		formatOptionalInt64(preconditions.srcSize),
		formatOptionalUint64(preconditions.dstInode),
		formatOptionalInt64(preconditions.dstMtime),
		formatOptionalInt64(preconditions.dstSize),
		preconditions.requestID,
	)
}

func formatOptionalUint64(value *uint64) string {
	if value == nil {
		return ""
	}
	return strconv.FormatUint(*value, 10)
}

func formatOptionalInt64(value *int64) string {
	if value == nil {
		return ""
	}
	return strconv.FormatInt(*value, 10)
}

func (fs *FilerServer) handleRecentCopyRequest(requestID, fingerprint string) (bool, error) {
	if requestID == "" {
		return false, nil
	}

	fs.recentCopyRequestsMu.Lock()
	defer fs.recentCopyRequestsMu.Unlock()

	now := time.Now()
	for id, request := range fs.recentCopyRequests {
		if now.After(request.expiresAt) {
			delete(fs.recentCopyRequests, id)
		}
	}

	request, found := fs.recentCopyRequests[requestID]
	if !found {
		return false, nil
	}
	if request.fingerprint != fingerprint {
		return false, fmt.Errorf("copy request id %q was already used for a different copy", requestID)
	}
	return true, nil
}

func (fs *FilerServer) rememberRecentCopyRequest(requestID, fingerprint string) {
	if requestID == "" {
		return
	}

	fs.recentCopyRequestsMu.Lock()
	defer fs.recentCopyRequestsMu.Unlock()
	fs.recentCopyRequests[requestID] = recentCopyRequest{
		fingerprint: fingerprint,
		expiresAt:   time.Now().Add(recentCopyRequestTTL),
	}
}

func setCopyResponseHeaders(w http.ResponseWriter, requestID string) {
	w.Header().Set(filer.CopyResponseHeaderCommitted, "true")
	if requestID != "" {
		w.Header().Set(filer.CopyResponseHeaderRequestID, requestID)
	}
}

// copyChunks creates new chunks by copying data from source chunks using parallel streaming approach
func (fs *FilerServer) copyChunks(ctx context.Context, srcChunks []*filer_pb.FileChunk, so *operation.StorageOption, client *http.Client) ([]*filer_pb.FileChunk, error) {
	if len(srcChunks) == 0 {
		return nil, nil
	}

	// Optimize: Batch volume lookup for all chunks to reduce RPC calls
	volumeLocationsMap, err := fs.batchLookupVolumeLocations(ctx, srcChunks)
	if err != nil {
		return nil, fmt.Errorf("failed to lookup volume locations: %w", err)
	}

	// Validate that all chunk locations are available before starting any concurrent work
	for _, chunk := range srcChunks {
		volumeId := chunk.Fid.VolumeId
		locations, ok := volumeLocationsMap[volumeId]
		if !ok || len(locations) == 0 {
			return nil, fmt.Errorf("no locations found for volume %d", volumeId)
		}
	}

	glog.V(2).InfofCtx(ctx, "FilerServer.copyChunks: starting parallel copy of %d chunks with max concurrency %d", len(srcChunks), maxConcurrentChunkCopies)

	newChunks, err := fs.copyChunksInParallel(ctx, len(srcChunks), func(ctx context.Context, chunkIndex int) (*filer_pb.FileChunk, error) {
		chunk := srcChunks[chunkIndex]
		glog.V(3).InfofCtx(ctx, "FilerServer.copyChunks: copying chunk %d/%d, size=%d", chunkIndex+1, len(srcChunks), chunk.Size)

		// Use streaming copy to avoid loading entire chunk into memory
		newChunk, err := fs.streamCopyChunk(ctx, chunk, so, client, volumeLocationsMap[chunk.Fid.VolumeId])
		if err != nil {
			return nil, fmt.Errorf("failed to copy chunk %d (%s): %w", chunkIndex+1, chunk.GetFileIdString(), err)
		}

		glog.V(4).InfofCtx(ctx, "FilerServer.copyChunks: successfully copied chunk %d/%d", chunkIndex+1, len(srcChunks))
		return newChunk, nil
	})
	if err != nil {
		return nil, err
	}

	glog.V(2).InfofCtx(ctx, "FilerServer.copyChunks: successfully completed parallel copy of %d chunks", len(srcChunks))
	return newChunks, nil
}

// maxConcurrentChunkCopies bounds the chunk copies one request runs at once.
const maxConcurrentChunkCopies = 8

// copyChunksInParallel runs copyOne for chunk indexes 0..n-1, at most
// maxConcurrentChunkCopies at a time, and returns the copied chunks in index
// order.
//
// The first failure cancels the copies still running and starts no further
// one, and so does the end of the request, which fails the copy even when it
// comes after the last chunk. Once the copies have all returned, the chunks
// they wrote are deleted, since the failed request leaves no entry that holds
// them.
func (fs *FilerServer) copyChunksInParallel(ctx context.Context, n int, copyOne func(ctx context.Context, chunkIndex int) (*filer_pb.FileChunk, error)) ([]*filer_pb.FileChunk, error) {
	// Pre-allocate result slice to maintain order
	newChunks := make([]*filer_pb.FileChunk, n)

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(maxConcurrentChunkCopies)

	started := 0
	for ; started < n && gCtx.Err() == nil; started++ {
		chunkIndex := started
		g.Go(func() error {
			// g.Go may have waited for a free slot until after the failure
			if gCtx.Err() != nil {
				return context.Cause(gCtx)
			}
			newChunk, err := copyOne(gCtx, chunkIndex)
			if err != nil {
				return err
			}
			if newChunk == nil {
				return fmt.Errorf("chunk %d was not copied (internal error)", chunkIndex)
			}
			// Store result at correct index to maintain order
			newChunks[chunkIndex] = newChunk
			return nil
		})
	}

	// Wait for every started copy and return the first error (if any)
	err := g.Wait()
	if err == nil && (started < n || ctx.Err() != nil) {
		// The request ended: some copies were never started, or every copy is
		// done and no entry will be written for them
		err = fmt.Errorf("copied %d of %d chunks: %w", started, n, context.Cause(ctx))
	}
	if err != nil {
		fs.deleteCopiedChunks(ctx, newChunks)
		return nil, err
	}
	return newChunks, nil
}

// deleteCopiedChunks removes chunks a copy wrote for an entry that was never
// written. It is best-effort: the deletions are queued like those of any
// replaced chunk, and never change the error the client is answered with.
func (fs *FilerServer) deleteCopiedChunks(ctx context.Context, chunks []*filer_pb.FileChunk) {
	written := make([]*filer_pb.FileChunk, 0, len(chunks))
	for _, chunk := range chunks {
		if chunk != nil {
			written = append(written, chunk)
		}
	}
	if len(written) == 0 {
		return
	}
	glog.V(1).InfofCtx(ctx, "copy failed, deleting %d chunks it wrote", len(written))
	// A client that gave up is the usual reason a copy fails, and resolving a
	// manifest chunk must not fail along with its request.
	fs.filer.DeleteUncommittedChunks(context.WithoutCancel(ctx), written)
}

// copyChunksWithManifest handles copying chunks that include manifest chunks
func (fs *FilerServer) copyChunksWithManifest(ctx context.Context, srcChunks []*filer_pb.FileChunk, so *operation.StorageOption, client *http.Client) (_ []*filer_pb.FileChunk, err error) {
	if len(srcChunks) == 0 {
		return nil, nil
	}

	glog.V(2).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: processing %d chunks (some are manifests)", len(srcChunks))

	// Separate manifest chunks from regular data chunks
	manifestChunks, nonManifestChunks := filer.SeparateManifestChunks(srcChunks)

	var newChunks []*filer_pb.FileChunk
	// A step that fails leaves the chunks of the steps before it with no entry
	// to hold them.
	defer func() {
		if err != nil {
			fs.deleteCopiedChunks(ctx, newChunks)
		}
	}()

	// First, copy all non-manifest chunks directly
	if len(nonManifestChunks) > 0 {
		glog.V(3).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: copying %d non-manifest chunks", len(nonManifestChunks))
		newNonManifestChunks, err := fs.copyChunks(ctx, nonManifestChunks, so, client)
		if err != nil {
			return nil, fmt.Errorf("failed to copy non-manifest chunks: %w", err)
		}
		newChunks = append(newChunks, newNonManifestChunks...)
	}

	// Process each manifest chunk separately
	for i, manifestChunk := range manifestChunks {
		glog.V(3).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: processing manifest chunk %d/%d", i+1, len(manifestChunks))

		// Resolve the manifest chunk to get the actual data chunks it references
		lookupFileIdFn := func(ctx context.Context, fileId string) (urls []string, err error) {
			return fs.filer.MasterClient.GetLookupFileIdFunction()(ctx, fileId)
		}

		resolvedChunks, err := filer.ResolveOneChunkManifest(ctx, lookupFileIdFn, manifestChunk, fs.filer.MasterClient)
		if err != nil {
			return nil, fmt.Errorf("failed to resolve manifest chunk %s: %w", manifestChunk.GetFileIdString(), err)
		}

		glog.V(4).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: resolved manifest chunk %s to %d data chunks",
			manifestChunk.GetFileIdString(), len(resolvedChunks))

		// Copy all the resolved data chunks (use recursive copyChunksWithManifest to handle nested manifests)
		newResolvedChunks, err := fs.copyChunksWithManifest(ctx, resolvedChunks, so, client)
		if err != nil {
			return nil, fmt.Errorf("failed to copy resolved chunks from manifest %s: %w", manifestChunk.GetFileIdString(), err)
		}

		// Create a new manifest chunk that references the copied data chunks
		newManifestChunk, err := fs.createManifestChunk(ctx, newResolvedChunks, manifestChunk, so)
		if err != nil {
			// No manifest lists these yet, so they are deleted on their own.
			fs.deleteCopiedChunks(ctx, newResolvedChunks)
			return nil, fmt.Errorf("failed to create new manifest chunk: %w", err)
		}

		newChunks = append(newChunks, newManifestChunk)

		glog.V(4).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: created new manifest chunk %s for %d resolved chunks",
			newManifestChunk.GetFileIdString(), len(newResolvedChunks))
	}

	glog.V(2).InfofCtx(ctx, "FilerServer.copyChunksWithManifest: completed copying %d total chunks (%d manifest, %d regular)",
		len(newChunks), len(manifestChunks), len(nonManifestChunks))

	return newChunks, nil
}

// createManifestChunk creates a new manifest chunk that references the provided data chunks
func (fs *FilerServer) createManifestChunk(ctx context.Context, dataChunks []*filer_pb.FileChunk, originalManifest *filer_pb.FileChunk, so *operation.StorageOption) (*filer_pb.FileChunk, error) {
	// Create the manifest data structure
	filer_pb.BeforeEntrySerialization(dataChunks)

	manifestData := &filer_pb.FileChunkManifest{
		Chunks: dataChunks,
	}

	// Serialize the manifest
	data, err := proto.Marshal(manifestData)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal manifest: %w", err)
	}

	// The manifest carries the cipher key of every chunk it lists, so it must
	// not reach a volume server in the clear when any of them has one.
	cipher := fs.option.Cipher || len(originalManifest.CipherKey) > 0 || filer.HasCipherKey(dataChunks)

	uploader, err := operation.NewUploader()
	if err != nil {
		return nil, fmt.Errorf("failed to create uploader for manifest: %w", err)
	}

	// Assign a new file ID
	fileId, urlLocation, auth, err := fs.assignNewFileInfo(ctx, so, uint64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("failed to assign file ID for manifest: %w", err)
	}

	// Upload the manifest data
	uploadResult, err := uploader.UploadData(ctx, data, &operation.UploadOption{
		UploadUrl: urlLocation,
		Cipher:    cipher,
		Jwt:       auth,
	})
	if err != nil {
		fs.deleteCopiedChunks(ctx, []*filer_pb.FileChunk{{FileId: fileId}})
		return nil, fmt.Errorf("failed to upload manifest data: %w", err)
	}

	// Set manifest-specific properties
	manifestChunk := uploadResult.ToPbFileChunk(fileId, originalManifest.Offset, 0)
	manifestChunk.IsChunkManifest = true
	manifestChunk.Size = originalManifest.Size

	return manifestChunk, nil
}

// batchLookupVolumeLocations performs a single batched lookup for all unique volume IDs in the chunks
func (fs *FilerServer) batchLookupVolumeLocations(ctx context.Context, chunks []*filer_pb.FileChunk) (map[uint32][]operation.Location, error) {
	// Collect unique volume IDs and their string representations to avoid repeated conversions
	volumeIdMap := make(map[uint32]string)
	for _, chunk := range chunks {
		vid := chunk.Fid.VolumeId
		if _, found := volumeIdMap[vid]; !found {
			volumeIdMap[vid] = fmt.Sprintf("%d", vid)
		}
	}

	if len(volumeIdMap) == 0 {
		return make(map[uint32][]operation.Location), nil
	}

	// Convert to slice of strings for the lookup call
	volumeIdStrs := make([]string, 0, len(volumeIdMap))
	for _, vidStr := range volumeIdMap {
		volumeIdStrs = append(volumeIdStrs, vidStr)
	}

	// Perform single batched lookup
	lookupResult, err := operation.LookupVolumeIds(fs.filer.GetMaster, fs.masterGrpcDialOption(), volumeIdStrs)
	if err != nil {
		return nil, fmt.Errorf("failed to lookup volumes: %w", err)
	}

	// Convert result to map of volumeId -> locations
	volumeLocationsMap := make(map[uint32][]operation.Location)
	for volumeId, volumeIdStr := range volumeIdMap {
		if volumeLocations, ok := lookupResult[volumeIdStr]; ok && len(volumeLocations.Locations) > 0 {
			volumeLocationsMap[volumeId] = volumeLocations.Locations
		}
	}

	return volumeLocationsMap, nil
}

// streamCopyChunk copies a chunk using streaming to minimize memory usage
func (fs *FilerServer) streamCopyChunk(ctx context.Context, srcChunk *filer_pb.FileChunk, so *operation.StorageOption, client *http.Client, locations []operation.Location) (*filer_pb.FileChunk, error) {
	// Assign a new file ID for destination
	fileId, urlLocation, auth, err := fs.assignNewFileInfo(ctx, so, srcChunk.Size)
	if err != nil {
		return nil, fmt.Errorf("failed to assign new file ID: %w", err)
	}

	// Try all available locations for source chunk until one succeeds
	fileIdString := srcChunk.GetFileIdString()
	var lastErr error

	for i, location := range locations {
		srcUrl := fmt.Sprintf("http://%s/%s", location.Url, fileIdString)
		glog.V(4).InfofCtx(ctx, "FilerServer.streamCopyChunk: attempting streaming copy from %s to %s (attempt %d/%d)", srcUrl, urlLocation, i+1, len(locations))

		// Perform streaming copy using HTTP client
		err := fs.performStreamCopy(ctx, srcUrl, filer.JwtForVolumeServer(fileIdString), urlLocation, string(auth), srcChunk.Size, client)
		if err != nil {
			lastErr = err
			glog.V(2).InfofCtx(ctx, "FilerServer.streamCopyChunk: failed streaming copy from %s: %v", srcUrl, err)
			continue
		}

		// Success - create chunk metadata
		newChunk := &filer_pb.FileChunk{
			FileId:       fileId,
			Offset:       srcChunk.Offset,
			Size:         srcChunk.Size,
			ETag:         srcChunk.ETag,
			ModifiedTsNs: srcChunk.ModifiedTsNs,
			CipherKey:    srcChunk.CipherKey,
			// a plain gzip needle arrives decompressed; ciphertext is copied as stored
			IsCompressed: srcChunk.IsCompressed && len(srcChunk.CipherKey) > 0,
			SseType:      srcChunk.SseType,
			SseMetadata:  srcChunk.SseMetadata,
		}

		glog.V(4).InfofCtx(ctx, "FilerServer.streamCopyChunk: successfully streamed %d bytes", srcChunk.Size)
		return newChunk, nil
	}

	// All locations failed. A write that failed can still have stored the needle:
	// a volume server answers 5xx after its local write when a replica fails, and
	// a cancelled request loses the answer. Nothing will reference this file id.
	fs.deleteCopiedChunks(ctx, []*filer_pb.FileChunk{{FileId: fileId}})
	return nil, fmt.Errorf("failed to stream copy chunk from any location: %w", lastErr)
}

// performStreamCopy performs the actual streaming copy from source URL to destination URL
func (fs *FilerServer) performStreamCopy(ctx context.Context, srcUrl, srcAuth, dstUrl, auth string, expectedSize uint64, client *http.Client) error {
	srcUrl, err := util_http.NormalizeUrl(srcUrl)
	if err != nil {
		return fmt.Errorf("invalid source url: %v", err)
	}
	if dstUrl, err = util_http.NormalizeUrl(dstUrl); err != nil {
		return fmt.Errorf("invalid destination url: %v", err)
	}

	// Create HTTP request to read from source
	req, err := http.NewRequestWithContext(ctx, "GET", srcUrl, nil)
	if err != nil {
		return fmt.Errorf("failed to create source request: %v", err)
	}
	if srcAuth != "" {
		req.Header.Set("Authorization", security.BearerPrefix+srcAuth)
	}

	// Perform source request
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("failed to read from source: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("source returned status %d", resp.StatusCode)
	}

	// Create HTTP request to write to destination
	dstReq, err := http.NewRequestWithContext(ctx, "PUT", dstUrl, resp.Body)
	if err != nil {
		return fmt.Errorf("failed to create destination request: %v", err)
	}
	// A ciphertext needle is longer than the chunk's clear size.
	dstReq.ContentLength = int64(expectedSize)
	if resp.ContentLength >= 0 {
		dstReq.ContentLength = resp.ContentLength
	}

	// Set authorization header if provided
	if auth != "" {
		dstReq.Header.Set("Authorization", security.BearerPrefix+auth)
	}
	dstReq.Header.Set("Content-Type", "application/octet-stream")

	// Perform destination request
	dstResp, err := client.Do(dstReq)
	if err != nil {
		return fmt.Errorf("failed to write to destination: %v", err)
	}
	defer dstResp.Body.Close()

	if dstResp.StatusCode != http.StatusCreated && dstResp.StatusCode != http.StatusOK {
		// Read error response body for more details
		body, readErr := io.ReadAll(dstResp.Body)
		if readErr != nil {
			return fmt.Errorf("destination returned status %d, and failed to read body: %w", dstResp.StatusCode, readErr)
		}
		return fmt.Errorf("destination returned status %d: %s", dstResp.StatusCode, string(body))
	}

	glog.V(4).InfofCtx(ctx, "FilerServer.performStreamCopy: successfully streamed data from %s to %s", srcUrl, dstUrl)
	return nil
}
