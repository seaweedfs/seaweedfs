package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func (fs *FilerServer) autoChunk(ctx context.Context, w http.ResponseWriter, r *http.Request, contentLength int64, so *operation.StorageOption) {

	// autoChunking can be set at the command-line level or as a query param. Query param overrides command-line
	query := r.URL.Query()

	chunkSize := fs.requestChunkSize(query)

	var reply *FilerPostResult
	var err error
	var md5bytes []byte
	if r.Method == http.MethodPost {
		if r.Header.Get("Content-Type") == "" && strings.HasSuffix(r.URL.Path, "/") {
			reply, err = fs.mkdir(ctx, w, r, so)
		} else {
			reply, md5bytes, err = fs.doPostAutoChunk(ctx, w, r, chunkSize, contentLength, so)
		}
	} else {
		reply, md5bytes, err = fs.doPutAutoChunk(ctx, w, r, chunkSize, contentLength, so)
	}
	if err != nil {
		errStr := err.Error()
		switch {
		case errors.Is(err, errScopePathNotCanonical):
			writeJsonError(w, r, http.StatusBadRequest, err)
		case errors.Is(err, ErrReadOnly):
			writeJsonError(w, r, http.StatusInsufficientStorage, err)
		case filer_pb.IsLockUnsettled(err):
			writeJsonError(w, r, http.StatusServiceUnavailable, err)
		case errors.Is(err, filer_pb.ErrBucketDeleted):
			writeJsonError(w, r, http.StatusNotFound, err)
		case errStr == constants.ErrMsgOperationNotPermitted, status.Code(err) == codes.PermissionDenied:
			writeJsonError(w, r, http.StatusForbidden, err)
		case strings.HasPrefix(errStr, "read input:") || errStr == io.ErrUnexpectedEOF.Error():
			writeJsonError(w, r, util.HttpStatusCancelled, err)
		case strings.HasSuffix(errStr, "is a file") || strings.HasSuffix(errStr, "already exists") || errors.Is(err, filer_pb.ErrBucketNameTaken):
			writeJsonError(w, r, http.StatusConflict, err)
		case strings.HasPrefix(errStr, constants.ErrMsgSaveInsideTooLarge):
			writeJsonError(w, r, http.StatusRequestEntityTooLarge, err)
		case errors.Is(err, filer_pb.ErrEntryNameTooLong):
			writeJsonError(w, r, http.StatusRequestURITooLong, err)
		case strings.HasPrefix(errStr, constants.ErrMsgInvalidOffset),
			errStr == constants.ErrMsgBadDigest,
			errStr == constants.ErrMsgAppendSaveInsideChunked,
			errStr == constants.ErrMsgAppendInlineMode,
			errStr == constants.ErrMsgOffsetWriteInline,
			errStr == constants.ErrMsgPartialWriteRemoteOnly,
			errStr == constants.ErrMsgPartialWriteEncrypted:
			writeJsonError(w, r, http.StatusBadRequest, err)
		default:
			writeJsonError(w, r, http.StatusInternalServerError, err)
		}
	} else if reply != nil {
		if len(md5bytes) > 0 && !util.DigestIsSha256() {
			md5InBase64 := util.Base64Encode(md5bytes)
			w.Header().Set("Content-MD5", md5InBase64)
		}
		writeJsonQuiet(w, r, http.StatusCreated, reply)
	}
}

func (fs *FilerServer) doPostAutoChunk(ctx context.Context, w http.ResponseWriter, r *http.Request, chunkSize int32, contentLength int64, so *operation.StorageOption) (filerResult *FilerPostResult, md5bytes []byte, replyerr error) {
	multipartReader, multipartReaderErr := r.MultipartReader()
	if multipartReaderErr != nil {
		return nil, nil, multipartReaderErr
	}

	part, content, partErr := formFile(multipartReader)
	if partErr != nil {
		return nil, nil, partErr
	}

	fileName := part.FileName()
	if fileName != "" {
		fileName = path.Base(fileName)
	}
	contentType := part.Header.Get("Content-Type")
	if contentType == "application/octet-stream" {
		contentType = ""
	}

	if err := fs.checkPermissions(ctx, r, fileName); err != nil {
		return nil, nil, err
	}

	if so.SaveInside {
		return fs.saveInsideEntry(ctx, r, content, fileName, contentType, so, chunkSize)
	}

	fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(ctx, w, r, content, chunkSize, fileName, contentType, contentLength, so)
	if err != nil {
		return nil, nil, err
	}

	md5bytes = md5Hash.Sum(nil)
	if contentMd5Mismatch(uploadBodyMd5(md5bytes, md5Hash), r.Header.Get("Content-Md5")) {
		fs.filer.DeleteUncommittedChunks(ctx, fileChunks)
		return nil, nil, errors.New(constants.ErrMsgBadDigest)
	}
	var uncommittedChunks []*filer_pb.FileChunk
	filerResult, replyerr, uncommittedChunks = fs.saveMetaData(ctx, r, fileName, contentType, so, chunkSize, md5bytes, fileChunks, chunkOffset, smallContent)
	if replyerr != nil {
		fs.filer.DeleteUncommittedChunks(ctx, uncommittedChunks)
	}

	return
}

// formFieldMaxBytes bounds a form field held in memory while the file is looked
// for after it. A longer one is the content.
const formFieldMaxBytes = 1 << 20

// formFile returns the first part of a form that has a file name, and its
// content, or the first part of a form without one.
func formFile(form *multipart.Reader) (*multipart.Part, io.Reader, error) {
	first, err := form.NextPart()
	if err != nil || first.FileName() != "" {
		return first, first, err
	}
	field, err := io.ReadAll(io.LimitReader(first, formFieldMaxBytes))
	if err != nil {
		return nil, nil, fmt.Errorf("read input: %w", err)
	}
	if len(field) == formFieldMaxBytes {
		return first, io.MultiReader(bytes.NewReader(field), first), nil
	}
	for {
		part, err := form.NextPart()
		if err == io.EOF {
			return first, bytes.NewReader(field), nil
		}
		if err != nil {
			return nil, nil, fmt.Errorf("read input: %w", err)
		}
		if part.FileName() != "" {
			return part, part, nil
		}
	}
}

func (fs *FilerServer) doPutAutoChunk(ctx context.Context, w http.ResponseWriter, r *http.Request, chunkSize int32, contentLength int64, so *operation.StorageOption) (filerResult *FilerPostResult, md5bytes []byte, replyerr error) {

	fileName := path.Base(r.URL.Path)
	contentType := r.Header.Get("Content-Type")
	if contentType == "application/octet-stream" {
		contentType = ""
	}

	if err := fs.checkPermissions(ctx, r, fileName); err != nil {
		return nil, nil, err
	}

	if so.SaveInside {
		return fs.saveInsideEntry(ctx, r, r.Body, fileName, contentType, so, chunkSize)
	}

	fileChunks, md5Hash, chunkOffset, err, smallContent := fs.uploadRequestToChunks(ctx, w, r, r.Body, chunkSize, fileName, contentType, contentLength, so)

	if err != nil {
		return nil, nil, err
	}

	md5bytes = md5Hash.Sum(nil)
	if contentMd5Mismatch(uploadBodyMd5(md5bytes, md5Hash), r.Header.Get("Content-Md5")) {
		fs.filer.DeleteUncommittedChunks(ctx, fileChunks)
		return nil, nil, errors.New(constants.ErrMsgBadDigest)
	}
	var uncommittedChunks []*filer_pb.FileChunk
	filerResult, replyerr, uncommittedChunks = fs.saveMetaData(ctx, r, fileName, contentType, so, chunkSize, md5bytes, fileChunks, chunkOffset, smallContent)
	if replyerr != nil {
		fs.filer.DeleteUncommittedChunks(ctx, uncommittedChunks)
	}

	return
}

// saveInsideMaxBytes bounds a body stored as inline content, which is held in
// memory whole; config files are far smaller.
const saveInsideMaxBytes = 16 << 20

// saveInsideEntry stores the whole body as the entry's inline content, as
// /etc files and saveInside=true uploads are kept, with no chunks.
func (fs *FilerServer) saveInsideEntry(ctx context.Context, r *http.Request, body io.Reader, fileName, contentType string, so *operation.StorageOption, chunkSize int32) (filerResult *FilerPostResult, md5bytes []byte, replyerr error) {
	// Inline content is always written whole, so an offset into it cannot be honoured.
	if offset, err := requestOffset(r); err != nil {
		return nil, nil, err
	} else if offset > 0 {
		return nil, nil, errors.New(constants.ErrMsgOffsetWriteInline)
	}
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer bufPool.Put(buf)
	if _, err := buf.ReadFrom(io.LimitReader(body, saveInsideMaxBytes+1)); err != nil {
		return nil, nil, fmt.Errorf("read input: %w", err)
	}
	if buf.Len() > saveInsideMaxBytes {
		return nil, nil, fmt.Errorf("%s: over %d bytes", constants.ErrMsgSaveInsideTooLarge, saveInsideMaxBytes)
	}
	md5bytes = util.Md5(buf.Bytes())
	if contentMd5Mismatch(util.BodyMd5Of(md5bytes, buf.Bytes()), r.Header.Get("Content-Md5")) {
		return nil, nil, errors.New(constants.ErrMsgBadDigest)
	}
	filerResult, replyerr, _ = fs.saveMetaData(ctx, r, fileName, contentType, so, chunkSize, md5bytes, nil, int64(buf.Len()), buf.Bytes())
	return
}

// requestOffset parses ?offset, which when present must be a non-negative integer.
func requestOffset(r *http.Request) (int64, error) {
	query := r.URL.Query()
	if !query.Has("offset") {
		return 0, nil
	}
	offset := query.Get("offset")
	n, err := strconv.ParseInt(offset, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%s: '%s'", constants.ErrMsgInvalidOffset, offset)
	}
	return n, nil
}

func isAppend(r *http.Request) bool {
	return r.URL.Query().Get("op") == "append"
}

func skipCheckParentDirEntry(r *http.Request) bool {
	return r.URL.Query().Get("skipCheckParentDir") == "true"
}

// refusesObjectLocked reports whether the upload must not change an entry that
// is under Object Lock by the time it is stored.
func refusesObjectLocked(r *http.Request) bool {
	return r.URL.Query().Get("refuseObjectLocked") == "true"
}

// requestChunkSize resolves the auto-chunking size from the maxMB query param,
// up to requestMaxChunkSizeMB or a larger -maxMB, or the server default. It is
// never below 1 MiB nor overflows the int32: a non-positive chunk size would drop
// the upload's contents.
func (fs *FilerServer) requestChunkSize(query url.Values) int32 {
	parsedMaxMB, _ := strconv.ParseInt(query.Get("maxMB"), 10, 32)
	maxMB := min(parsedMaxMB, max(int64(fs.option.MaxMB), requestMaxChunkSizeMB))
	if maxMB <= 0 {
		maxMB = int64(fs.option.MaxMB)
	}
	if maxMB <= 0 {
		maxMB = filerDefaultChunkSizeMB
	}
	return int32(min(maxMB, filerMaxChunkSizeMB)) * 1024 * 1024
}

// extractChunkSize is requestChunkSize for the members of an archive, where
// maxMB can only ask for less than the server default: they inflate to more than
// the client has to send.
func (fs *FilerServer) extractChunkSize(query url.Values) int32 {
	return min(fs.requestChunkSize(query), fs.requestChunkSize(nil))
}

// maxChunkBuffers is how many chunks of chunkSize one upload holds at most:
// fewer of those that are larger than the server's own, so that the size a
// client asks for does not decide how much memory it takes.
func (fs *FilerServer) maxChunkBuffers(chunkSize int64) int64 {
	held := max(util.MaxChunkBuffers*int64(fs.requestChunkSize(nil)), requestMaxChunkSizeMB<<20)
	return min(max(held/max(chunkSize, 1), 1), util.MaxChunkBuffers)
}

func (fs *FilerServer) checkPermissions(ctx context.Context, r *http.Request, fileName string) error {
	fullPath := fs.fixFilePath(ctx, r, fileName)
	// a form without a usable file name
	if fullPath == "/" || !util.FullPath(fullPath).IsClean() || !utf8.ValidString(fullPath) {
		return fmt.Errorf("%w: %q", errScopePathNotCanonical, fullPath)
	}
	if fs.filer.FilerConf.MatchStorageRule(fullPath).ReadOnly {
		return fmt.Errorf("%w: %s", ErrReadOnly, fullPath)
	}
	return fs.checkNotWriteOnce(ctx, util.FullPath(fullPath), false)
}

// wormEnforcedForEntry reports whether a change at fullPath changes a write-once
// entry: the one there or, as an entry stored below a file turns that file into
// a directory, a file above it. Each goes by the rule of its own path.
func (fs *FilerServer) wormEnforcedForEntry(ctx context.Context, fullPath string, kept keptEntry) (bool, error) {
	conf := fs.filer.FilerConf.Snapshot()
	from, found := conf.WormFrom(util.Join(fullPath))
	if !found {
		return false, nil
	}
	for p := fullPath; p != "/" && p != ""; p, _ = util.FullPath(p).DirAndName() {
		// Rules match by prefix, and go by the one spelling of a path.
		rulePath := util.Join(p)
		if len(rulePath) < from {
			break
		}
		if !conf.MatchStorageRule(rulePath).GetWorm() {
			continue
		}
		entry, err := fs.findEntryAtOwner(ctx, util.FullPath(p))
		if err == nil {
			return (p == fullPath || !entry.IsDirectory()) && kept(conf, entry), nil
		}
		if !errors.Is(err, filer_pb.ErrNotFound) {
			return false, err
		}
	}
	return false, nil
}

// checkNotWriteOnce returns ErrWormEnforced if the entry at path is write-once
// or, with subtree, holds one that is. A caller that changes the entry has path
// locked: an entry can become write-once while an upload is read.
func (fs *FilerServer) checkNotWriteOnce(ctx context.Context, path util.FullPath, subtree bool) error {
	return fs.checkNotKept(ctx, path, subtree, keptWriteOnce)
}

// checkNotKept looks at the entry that the store has at path, as it is spelled.
func (fs *FilerServer) checkNotKept(ctx context.Context, path util.FullPath, subtree bool, kept keptEntry) error {
	enforced, err := fs.wormEnforcedForEntry(ctx, string(path), kept)
	if err == nil && !enforced && subtree {
		enforced, err = fs.wormEnforcedUnder(ctx, path, kept)
	}
	if err != nil {
		return fmt.Errorf("check worm: %w", err)
	}
	if enforced {
		return ErrWormEnforced
	}
	return nil
}

// checkEventNotKept is checkNotKept for a change that is announced: the store may
// have another entry where path is not clean, but the event is taken for one of the
// entry with the clean path.
func (fs *FilerServer) checkEventNotKept(ctx context.Context, path util.FullPath, subtree bool, kept keptEntry) error {
	err := fs.checkNotKept(ctx, path, subtree, kept)
	if err == nil && !path.IsClean() {
		err = fs.checkNotKept(ctx, util.JoinPath(string(path)), subtree, kept)
	}
	return err
}

// checkRenameWriteOnce is checkNotWriteOnce for what a rename of source moves
// and for what it replaces.
func (fs *FilerServer) checkRenameWriteOnce(ctx context.Context, source *filer.Entry, target util.FullPath, kept keptEntry) error {
	if err := fs.checkEventNotKept(ctx, source.FullPath, source.IsDirectory(), kept); err != nil {
		return err
	}
	return fs.checkEventNotKept(ctx, target, false, kept)
}

// wormEnforcedUnder reports whether any entry below dir is write-once. Only
// directories a WORM rule can reach are listed.
func (fs *FilerServer) wormEnforcedUnder(ctx context.Context, dir util.FullPath, kept keptEntry) (bool, error) {
	conf := fs.filer.FilerConf.Snapshot()
	return fs.anyEntryUnder(ctx, dir, func(dir util.FullPath) bool {
		return conf.IntersectsWorm(util.Join(string(dir)))
	}, func(entry *filer.Entry) bool {
		return kept(conf, entry)
	})
}

// anyEntryUnder reports whether match holds for an entry below dir, looking
// only into the directories that enter accepts. It lists from the store itself:
// the filer's listing deletes expired entries and the directories they leave empty.
func (fs *FilerServer) anyEntryUnder(ctx context.Context, dir util.FullPath, enter func(util.FullPath) bool, match func(*filer.Entry) bool) (bool, error) {
	if !enter(dir) {
		return false, nil
	}

	startFileName := ""
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		var entries []*filer.Entry
		lastFileName, err := fs.filer.Store.ListDirectoryEntries(ctx, dir, startFileName, false, filer.PaginationSize, func(entry *filer.Entry) (bool, error) {
			if expiresAt, ok := entry.ExpiresAt(); !ok || expiresAt.After(time.Now()) {
				entries = append(entries, entry)
			}
			return true, ctx.Err()
		})
		if err != nil {
			return false, err
		}
		for _, entry := range entries {
			if match(entry) {
				return true, nil
			}
			if entry.IsDirectory() {
				if found, err := fs.anyEntryUnder(ctx, entry.FullPath, enter, match); err != nil || found {
					return found, err
				}
			}
		}
		if lastFileName == "" {
			return false, nil
		}
		startFileName = lastFileName
	}
}

func (fs *FilerServer) fixFilePath(ctx context.Context, r *http.Request, fileName string) string {
	// fix the path
	fullPath := r.URL.Path
	if strings.HasSuffix(fullPath, "/") {
		if fileName != "" {
			fullPath += fileName
		}
	} else {
		if fileName != "" {
			if possibleDirEntry, findDirErr := fs.filer.FindEntry(ctx, util.FullPath(fullPath)); findDirErr == nil {
				if possibleDirEntry.IsDirectory() {
					fullPath += "/" + fileName
				}
			}
		}
	}

	return fullPath
}

func (fs *FilerServer) saveMetaData(ctx context.Context, r *http.Request, fileName string, contentType string, so *operation.StorageOption, chunkSize int32, md5bytes []byte, fileChunks []*filer_pb.FileChunk, chunkOffset int64, content []byte) (filerResult *FilerPostResult, replyerr error, uncommittedChunks []*filer_pb.FileChunk) {
	uncommittedChunks = fileChunks

	// detect file mode
	modeStr := r.URL.Query().Get("mode")
	if modeStr == "" {
		modeStr = "0660"
	}
	mode, err := strconv.ParseUint(modeStr, 8, 32)
	if err != nil {
		glog.ErrorfCtx(ctx, "Invalid mode format: %s, use 0660 by default", modeStr)
		mode = 0660
	}

	// fix the path
	path := fs.fixFilePath(ctx, r, fileName)
	if fs.filer.FilerConf.MatchStorageRule(path).ReadOnly {
		replyerr = fmt.Errorf("%w: %s", ErrReadOnly, path)
		return
	}

	var entry *filer.Entry
	var newChunks []*filer_pb.FileChunk
	var mergedChunks []*filer_pb.FileChunk

	isAppend := isAppend(r)
	isOffsetWrite := len(fileChunks) > 0 && fileChunks[0].Offset > 0
	if len(fileChunks) == 0 {
		// An empty body has no chunk that tells.
		offset, _ := requestOffset(r)
		isOffsetWrite = offset > 0
	}
	var existingEntry *filer.Entry
	var existingSnapshot *filer_pb.Entry
	var distributedLock *cluster.LiveLock
	// As in the gRPC create, a write that waited for a write of an ancestor
	// makes its parents even when asked to skip them.
	skipParents := skipCheckParentDirEntry(r)
	// when it is an append
	if isAppend || isOffsetWrite {
		if fs.filer.Dlm != nil && len(fs.filer.Dlm.LockRing.GetSnapshot()) > 1 {
			lockClient := fs.newLockClient()
			distributedLock = lockClient.NewBlockingLongLivedLock(path, string(fs.option.Host), 0)
			if distributedLock == nil {
				replyerr = fmt.Errorf("failed to acquire lock for %s; retry the request", path)
				return
			}
			defer distributedLock.Stop()
		}
		unlock, waited, lockErr := fs.lockEntryCreate(ctx, "appendEntry", util.FullPath(path))
		if lockErr != nil {
			replyerr = lockErr
			return
		}
		defer unlock()
		skipParents = skipParents && !waited
		if replyerr = fs.checkNotWriteOnce(ctx, util.FullPath(path), false); replyerr != nil {
			return
		}
		var findErr error
		existingEntry, findErr = fs.filer.FindEntry(ctx, util.FullPath(path))
		if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
			glog.V(0).InfofCtx(ctx, "failing to find %s: %v", path, findErr)
			replyerr = fmt.Errorf("find entry %q: %w", path, findErr)
			return
		}
		if refusesObjectLocked(r) && !writeConditionSatisfied(notLockedCondition(), existingEntry) {
			replyerr = errors.New(constants.ErrMsgOperationNotPermitted)
			return
		}
		if existingEntry != nil {
			if existingEntry.IsInRemoteOnly() && (len(fileChunks) > 0 || len(content) > 0) {
				replyerr = errors.New(constants.ErrMsgPartialWriteRemoteOnly)
				return
			}
			existingSnapshot = existingEntry.ToProtoEntry()
			if (len(fileChunks) > 0 || len(content) > 0) && existingSnapshot.SSEType() != filer_pb.SSEType_NONE {
				replyerr = errors.New(constants.ErrMsgPartialWriteEncrypted)
				return
			}
			if replyerr = checkScopeHardLinkWrite(ctx, existingEntry, existingSnapshot); replyerr != nil {
				return
			}
			if isOffsetWrite && len(fileChunks) == 0 && len(content) == 0 {
				// Nothing to write: the file stays as it is.
				filerResult = &FilerPostResult{Name: fileName, Size: int64(existingEntry.Size())}
				return
			}
			entry = cloneEntryForAppend(existingEntry)
		}
	}

	inlineAppendHandled := false
	if entry != nil {
		inlineCandidate := len(entry.Content) > 0 ||
			(isAppend && entry.FileSize == 0 && entry.Remote == nil && len(entry.HardLinkId) == 0 && len(entry.GetChunks()) == 0)
		if isAppend && content != nil && !inlineCandidate {
			if so.SaveInside {
				replyerr = errors.New(constants.ErrMsgAppendSaveInsideChunked)
				return
			}
			replyerr = fmt.Errorf("inline file changed while preparing append; retry the request")
			return
		}

		if inlineCandidate {
			if isOffsetWrite {
				// TODO: support inline offset writes separately from append semantics.
				replyerr = errors.New(constants.ErrMsgOffsetWriteInline)
				return
			}
			if !isAppend || so.SaveInside || entry.Remote != nil || len(entry.HardLinkId) != 0 || len(entry.GetChunks()) != 0 {
				replyerr = errors.New(constants.ErrMsgAppendInlineMode)
				return
			}
			entry.Mtime = time.Now()
			// An empty append changes no content and keeps its digests.
			if chunkOffset > 0 {
				entry.ClearContentDigest()
			}
			// The append starts at the file's size. A truncate or setstat may
			// have changed it without rewriting the content: content past the
			// size is cut off, and a gap after the content reads as zeros.
			if entry.FileSize > math.MaxInt64 || chunkOffset > math.MaxInt64-int64(entry.FileSize) {
				replyerr = fmt.Errorf("inline file %q is too large to append to: size=%d append=%d", path, entry.FileSize, chunkOffset)
				return
			}
			fileSize := int64(entry.FileSize)
			fileContent := entry.Content
			if int64(len(fileContent)) > fileSize {
				fileContent = fileContent[:fileSize]
			}

			switch {
			case content != nil && (int64(len(content)) != chunkOffset || len(fileChunks) != 0):
				replyerr = fmt.Errorf("invalid buffered inline append: size=%d offset=%d chunks=%d", len(content), chunkOffset, len(fileChunks))
				return
			case chunkOffset == 0 && len(fileChunks) == 0:
				// An empty append must not migrate an inline file, even if the
				// current threshold is disabled or lower than the file's size.
				if int64(len(entry.Content)) == fileSize {
					entry.Md5 = util.Md5(entry.Content)
				}
				newChunks = nil
				inlineAppendHandled = true
			case content != nil && fs.option.SaveToFilerLimit > 0 && chunkOffset < fs.option.SaveToFilerLimit-fileSize:
				combinedContent := make([]byte, fileSize+chunkOffset)
				copy(combinedContent, fileContent)
				copy(combinedContent[fileSize:], content)
				entry.Content = combinedContent
				entry.Chunks = nil
				entry.FileSize = uint64(len(combinedContent))
				entry.Md5 = util.Md5(combinedContent)
				newChunks = nil
				inlineAppendHandled = true
			case content != nil:
				// The file grew after the upload path chose inline buffering.
				// Store this append as chunks, then convert the file as below.
				if chunkSize <= 0 {
					replyerr = fmt.Errorf("invalid chunk size %d for inline append promotion", chunkSize)
					return
				}
				var uploadErr error
				fileChunks, _, chunkOffset, uploadErr, _ = fs.uploadReaderToChunks(ctx, r, bytes.NewReader(content), 0, chunkSize, fileName, contentType, true, so)
				if uploadErr != nil {
					replyerr = uploadErr
					return
				}
				uncommittedChunks = fileChunks
				if chunkOffset != int64(len(content)) {
					replyerr = fmt.Errorf("promoted inline append size mismatch: uploaded=%d expected=%d", chunkOffset, len(content))
					return
				}
				fallthrough
			case len(fileChunks) > 0:
				prefixChunks, _, prefixOffset, uploadErr, _ := fs.uploadReaderToChunks(ctx, r, bytes.NewReader(fileContent), 0, chunkSize, fileName, contentType, true, so)
				if uploadErr != nil {
					replyerr = uploadErr
					return
				}
				uncommittedChunks = append(append([]*filer_pb.FileChunk(nil), fileChunks...), prefixChunks...)
				if prefixOffset != int64(len(fileContent)) {
					replyerr = fmt.Errorf("converted inline content size mismatch: uploaded=%d expected=%d", prefixOffset, len(fileContent))
					return
				}
				for _, chunk := range fileChunks {
					chunk.Offset += fileSize
				}
				newChunks = append(append([]*filer_pb.FileChunk(nil), prefixChunks...), fileChunks...)
				entry.Content = nil
				entry.FileSize = uint64(fileSize) + uint64(chunkOffset)
				inlineAppendHandled = true
				uncommittedChunks = newChunks
			default:
				replyerr = fmt.Errorf("inline append has no content or uploaded chunks")
				return
			}
		}

		if !inlineAppendHandled {
			entry.Mtime = time.Now()
			if chunkOffset > 0 {
				entry.ClearContentDigest()
			}
			// New request chunks start at offset zero; append them after the
			// existing chunk-backed file.
			if isAppend {
				entry.FileSize = entry.Size()
				for _, chunk := range fileChunks {
					chunk.Offset += int64(entry.FileSize)
				}
				entry.FileSize += uint64(chunkOffset)
			}
			newChunks = append(append([]*filer_pb.FileChunk(nil), entry.GetChunks()...), fileChunks...)
		}
		// the new chunks are on volumes with this TTL, so the file gets it too
		if entry.TtlSec == 0 && len(fileChunks) > 0 {
			entry.ApplyStorageTtl(so.TtlSeconds)
		}

	} else {
		if isAppend && !so.SaveInside && content != nil {
			replyerr = fmt.Errorf("inline append target disappeared while uploading; retry the request")
			return
		}
		glog.V(4).InfolnCtx(ctx, "saving", path)
		newChunks = fileChunks
		entry = &filer.Entry{
			FullPath: util.FullPath(path),
			Attr: filer.Attr{
				Mtime:    time.Now(),
				Crtime:   time.Now(),
				Mode:     os.FileMode(mode) &^ os.ModeDir,
				Uid:      OS_UID,
				Gid:      OS_GID,
				TtlSec:   so.TtlSeconds,
				Mime:     contentType,
				Md5:      md5bytes,
				FileSize: uint64(chunkOffset),
			},
			Content: content,
		}
	}

	// maybe concatenate small chunks into one whole chunk
	mergedChunks, replyerr = fs.maybeMergeChunks(ctx, so, newChunks)
	if replyerr != nil {
		glog.V(0).InfofCtx(ctx, "merge chunks %s: %v", r.RequestURI, replyerr)
		mergedChunks = newChunks
	}
	// Only chunks created by this request may be rolled back. A merge can
	// retain committed chunks as well as upload new ones.
	uncommittedChunks = append(uncommittedChunks, filer.DoMinusChunks(mergedChunks, newChunks)...)

	// maybe compact entry chunks
	unmanifested := mergedChunks
	var manifestChunks []*filer_pb.FileChunk
	saveChunk := fs.saveAsChunk(ctx, so, filer.HasCipherKey(mergedChunks))
	mergedChunks, replyerr = filer.MaybeManifestize(func(reader io.Reader, name string, offset int64, tsNs int64, size uint64) (*filer_pb.FileChunk, error) {
		chunk, err := saveChunk(reader, name, offset, tsNs, size)
		if err == nil {
			manifestChunks = append(manifestChunks, chunk)
		}
		return chunk, err
	}, fs.filer.DeleteChunksNotRecursive, mergedChunks)
	if replyerr != nil {
		glog.V(0).InfofCtx(ctx, "manifestize %s: %v", r.RequestURI, replyerr)
		return
	}
	defer func() {
		if replyerr != nil {
			// A new manifest can reference committed data. Delete its blob only.
			fs.filer.DeleteChunksNotRecursive(manifestChunks)
		}
	}()
	entry.Chunks = mergedChunks
	if isOffsetWrite {
		entry.ClearContentDigest()
		entry.FileSize = entry.Size()
	}

	filerResult = &FilerPostResult{
		Name: fileName,
		Size: int64(entry.FileSize),
	}

	// Save standard HTTP headers as extended attributes
	// Note: S3 API now writes directly to volume servers and saves metadata via gRPC
	// This handler is for non-S3 clients (WebDAV, SFTP, mount, curl, etc.)
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}
	for k, v := range r.Header {
		if len(v) > 0 && len(v[0]) > 0 {
			if k == filer.ExtRemoteRenameSourceKey {
				continue // set by the filer only: it picks the remote key reads serve
			}
			if strings.HasPrefix(k, needle.PairNamePrefix) || k == "Cache-Control" || k == "Expires" || k == "Content-Disposition" {
				entry.Extended[k] = []byte(v[0])
			}
			if k == "Response-Content-Disposition" {
				entry.Extended["Content-Disposition"] = []byte(v[0])
			}
		}
	}

	// The recheck below reads the path; handing it to the create saves that a
	// third lookup of the same entry follows.
	var existingForWrite *filer.Entry
	unlockPath := func() {}
	// A write under a condition goes to the write owner, whose path lock orders
	// it with the other changes of the entry.
	var condition *filer_pb.WriteCondition
	replaces := !isAppend && !isOffsetWrite
	if isAppend || isOffsetWrite {
		if distributedLock != nil && !distributedLock.IsLocked() {
			replyerr = fmt.Errorf("lost distributed lock for %s; retry the request", path)
			return
		}
		freshEntry, freshErr := fs.filer.FindEntry(ctx, util.FullPath(path))
		if freshErr != nil && !errors.Is(freshErr, filer_pb.ErrNotFound) {
			replyerr = fmt.Errorf("failed to recheck entry %q before write: %w", path, freshErr)
			return
		}
		sameEntry := freshEntry == nil && existingSnapshot == nil ||
			freshEntry != nil && existingSnapshot != nil &&
				proto.Equal(existingSnapshot, freshEntry.ToProtoEntry())
		if !sameEntry {
			replyerr = fmt.Errorf("entry %s changed during append; retry the request", path)
			return
		}
		if replyerr = fs.keepGatewayAttributes(ctx, freshEntry, entry); replyerr != nil {
			return
		}
		existingForWrite = freshEntry
		condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: existingSnapshot,
		}}}
	} else {
		// CreateEntry deletes the chunks of the entry it replaces, so concurrent
		// overwrites must not both replace the same entry.
		unlock, waited, lockErr := fs.lockEntryCreate(ctx, "CreateEntry", util.FullPath(path))
		if lockErr != nil {
			replyerr = lockErr
			return
		}
		if replyerr = fs.checkNotWriteOnce(ctx, util.FullPath(path), false); replyerr != nil {
			unlock()
			return
		}
		unlockPath = sync.OnceFunc(unlock)
		defer unlockPath()
		skipParents = skipParents && !waited
		if refusesObjectLocked(r) {
			condition = notLockedCondition()
			if existingForWrite, replyerr = fs.findEntryUnderCondition(ctx, util.FullPath(path), condition); errors.Is(replyerr, filer_pb.ErrPreconditionFailed) {
				replyerr = errors.New(constants.ErrMsgOperationNotPermitted)
			}
			if replyerr != nil {
				return
			}
		}
		if replyerr = fs.keepStoredGatewayAttributes(ctx, entry); replyerr != nil {
			return
		}
	}

	var dbErr error
	routed, unsent := false, false
	createRequest := func() *filer_pb.CreateEntryRequest {
		dir, _ := entry.FullPath.DirAndName()
		return &filer_pb.CreateEntryRequest{
			Directory:                dir,
			Entry:                    entry.ToProtoEntry(),
			SkipCheckParentDirectory: skipParents,
			Fsync:                    filer.SyncWrite(ctx),
			Condition:                condition,
		}
	}
	if condition != nil {
		unsent = true
		key := entryRouteKey(util.FullPath(path))
		routed, dbErr = fs.forwardToWriteOwner(ctx, key, func(owner pb.ServerAddress) error {
			return fs.callWriteOwner(ctx, false, key, owner, func(client filer_pb.SeaweedFilerClient) error {
				forwardCtx := fs.withHTTPForwardAuthContext(context.WithoutCancel(ctx), r)
				if replaces {
					forwardCtx = fs.peerContext(context.WithoutCancel(ctx)) // as createEntryOverLinkable
				}
				req := createRequest()
				fs.moveCreate(req, owner)
				unsent = false
				resp, err := filer_pb.CreateEntryWithResponse(forwardCtx, client, req)
				if err == nil && replaces {
					unlockPath()
					fs.awaitOwnerEvents(ctx, owner, forwardedWriteTsNs(resp.GetMetadataEvent(), resp.GetLogTsNs()))
				}
				return err
			})
		})
	}
	if !routed {
		if condition != nil {
			dbErr = fs.filer.CreateEntry(withConditionKept(context.WithoutCancel(ctx), condition), entry, existingForWrite, false, false, nil, skipParents, so.MaxFileNameLength)
		} else {
			routed, dbErr = fs.createEntryOverLinkable(context.WithoutCancel(ctx), unlockPath, entry, nil, false, skipParents, so.MaxFileNameLength)
		}
		if errors.Is(dbErr, filer.ErrFollowsLog) && replaces {
			// the bucket was handed over during the upload
			routed, unsent = true, false
			unlockPath()
			ownerCtx := context.WithValue(context.WithoutCancel(ctx), servedBucketKey{}, nil)
			skipParents = false // as createEntryAtOwner
			if condition == nil {
				dbErr = fs.createEntryAtOwner(ownerCtx, entry, so.MaxFileNameLength)
			} else if resp, err := callAtBucketOwner(fs, fs.peerContext(ownerCtx), "CreateEntry", createRequest(), fs.CreateEntry); err != nil {
				dbErr = err
			} else {
				dir, name := entry.FullPath.DirAndName()
				dbErr = filer_pb.CreateEntryResponseError(resp, dir, name)
			}
		}
	}
	if dbErr != nil {
		replyerr = dbErr
		filerResult.Error = dbErr.Error()
		glog.V(0).InfofCtx(ctx, "failing to write %s to filer server : %v", path, dbErr)
		switch {
		case routed && errors.Is(dbErr, filer_pb.ErrPreconditionFailed) && replaces:
			replyerr = errors.New(constants.ErrMsgOperationNotPermitted)
		case routed && errors.Is(dbErr, filer_pb.ErrPreconditionFailed):
			replyerr = fmt.Errorf("entry %s changed during append; retry the request", path)
		case routed && (status.Code(dbErr) == codes.Unauthenticated || unsent):
			// The owner refused the call before running it, or no owner was sent
			// it. NOT_WRITE_OWNER does not tell: an earlier try can have committed.
		case routed:
			// The owner may have committed before the reply was lost, and a
			// separate local store may not hold that commit yet.
			uncommittedChunks = nil
			manifestChunks = nil
		default:
			// A local store can return an error after committing. Keep any
			// newly uploaded data or manifests that the stored entry references.
			unreferenced := fs.uploadedChunksNotReferenced(ctx, util.FullPath(path), append(uncommittedChunks, manifestChunks...))
			manifestChunks, uncommittedChunks = filer.SeparateManifestChunks(unreferenced)
		}
	} else {
		// Merging also supersedes uploads made by this request; the old entry's
		// post-commit cleanup does not know about these chunks.
		fs.filer.DeleteUncommittedChunks(ctx, filer.DoMinusChunks(uncommittedChunks, unmanifested))
		uncommittedChunks = nil
	}
	return
}

func cloneEntryForAppend(entry *filer.Entry) *filer.Entry {
	cloned := entry.ShallowClone()
	cloned.Attr.Md5 = append([]byte(nil), entry.Md5...)
	cloned.Attr.GroupNames = append([]string(nil), entry.GroupNames...)
	cloned.Chunks = append([]*filer_pb.FileChunk(nil), entry.GetChunks()...)
	cloned.Content = append([]byte(nil), entry.Content...)
	cloned.WORMEnforcedAtTsNs = entry.WORMEnforcedAtTsNs
	if entry.Extended != nil {
		cloned.Extended = make(map[string][]byte, len(entry.Extended))
		for key, value := range entry.Extended {
			cloned.Extended[key] = append([]byte(nil), value...)
		}
	}
	return cloned
}

// uploadVerifications caps the lookups that a stalled store can hold on to.
var uploadVerifications = make(chan struct{}, 32)

func (fs *FilerServer) uploadedChunksNotReferenced(ctx context.Context, path util.FullPath, chunks []*filer_pb.FileChunk) []*filer_pb.FileChunk {
	if len(chunks) == 0 {
		return nil
	}
	verifyCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()

	type lookupResult struct {
		entry *filer.Entry
		err   error
	}
	// The store lookup ignores cancellation, so the deadline is kept here.
	found := make(chan lookupResult, 1)
	var lookup lookupResult
	select {
	case uploadVerifications <- struct{}{}:
		go func() {
			defer func() { <-uploadVerifications }()
			entry, err := fs.filer.FindEntryWithoutRemoteFetch(verifyCtx, path)
			found <- lookupResult{entry, err}
		}()
		select {
		case lookup = <-found:
		case <-verifyCtx.Done():
			lookup.err = verifyCtx.Err()
		}
	case <-verifyCtx.Done():
		lookup.err = verifyCtx.Err()
	}
	entry, err := lookup.entry, lookup.err
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		glog.V(0).InfofCtx(verifyCtx, "cannot verify uploaded chunks for %s after metadata write failure: %v; retaining them", path, err)
		return nil
	}

	referenced := make(map[string]struct{})
	if entry != nil {
		data, manifests, resolveErr := filer.ResolveChunkManifest(verifyCtx, fs.lookupFileId, entry.GetChunks(), 0, math.MaxInt64, fs.filer.MasterClient, false)
		if resolveErr != nil {
			glog.V(0).InfofCtx(verifyCtx, "cannot resolve chunks for %s after metadata write failure: %v; retaining them", path, resolveErr)
			return nil
		}
		for _, chunk := range append(data, manifests...) {
			referenced[filer.ChunkIdentity(chunk.GetFileIdString())] = struct{}{}
		}
	}

	var unreferenced []*filer_pb.FileChunk
	for _, chunk := range chunks {
		if _, found := referenced[filer.ChunkIdentity(chunk.GetFileIdString())]; !found {
			unreferenced = append(unreferenced, chunk)
		}
	}
	return unreferenced
}

// saveAsChunk encrypts what it stores when cipher is set or the filer encrypts all.
func (fs *FilerServer) saveAsChunk(ctx context.Context, so *operation.StorageOption, cipher bool) filer.SaveDataAsChunkFunctionType {

	return func(reader io.Reader, name string, offset int64, tsNs int64, expectedDataSize uint64) (*filer_pb.FileChunk, error) {
		// A retry sends the data again, and the reader can be read only once.
		data, err := io.ReadAll(reader)
		if err != nil {
			return nil, fmt.Errorf("read input: %w", err)
		}

		var fileId string
		var uploadResult *operation.UploadResult

		err = util.Retry("saveAsChunk", func() error {
			// assign one file id for one chunk
			assignedFileId, urlLocation, auth, assignErr := fs.assignNewFileInfo(ctx, so, expectedDataSize)
			if assignErr != nil {
				return assignErr
			}

			fileId = assignedFileId

			// upload the chunk to the volume server
			uploadOption := &operation.UploadOption{
				UploadUrl:         urlLocation,
				Filename:          name,
				Cipher:            cipher || fs.option.Cipher,
				IsInputCompressed: false,
				MimeType:          "",
				PairMap:           nil,
				Jwt:               auth,
			}

			uploader, uploaderErr := operation.NewUploader()
			if uploaderErr != nil {
				return uploaderErr
			}

			var uploadErr error
			uploadCtx := context.WithoutCancel(ctx)
			uploadResult, uploadErr = uploader.UploadData(uploadCtx, data, uploadOption)
			if uploadErr != nil {
				return uploadErr
			}
			return nil
		})
		if err != nil {
			return nil, err
		}

		return uploadResult.ToPbFileChunk(fileId, offset, tsNs), nil
	}
}

func (fs *FilerServer) mkdir(ctx context.Context, w http.ResponseWriter, r *http.Request, so *operation.StorageOption) (filerResult *FilerPostResult, replyerr error) {

	// detect file mode
	modeStr := r.URL.Query().Get("mode")
	if modeStr == "" {
		modeStr = "0660"
	}
	mode, err := strconv.ParseUint(modeStr, 8, 32)
	if err != nil {
		glog.ErrorfCtx(ctx, "Invalid mode format: %s, use 0660 by default", modeStr)
		mode = 0660
	}

	// fix the path
	path := r.URL.Path
	if strings.HasSuffix(path, "/") {
		path = path[:len(path)-1]
	}

	unlock, _, err := fs.lockEntryCreate(ctx, "mkdir", util.FullPath(path))
	if err != nil {
		return nil, err
	}
	defer unlock()
	existingEntry, err := fs.filer.FindEntry(ctx, util.FullPath(path))
	if err == nil && existingEntry != nil {
		replyerr = fmt.Errorf("dir %s already exists", path)
		return
	}
	if replyerr = fs.checkNotWriteOnce(ctx, util.FullPath(path), false); replyerr != nil {
		return
	}

	glog.V(4).InfolnCtx(ctx, "mkdir", path)
	entry := &filer.Entry{
		FullPath: util.FullPath(path),
		Attr: filer.Attr{
			Mtime:  time.Now(),
			Crtime: time.Now(),
			Mode:   os.FileMode(mode) | os.ModeDir,
			Uid:    OS_UID,
			Gid:    OS_GID,
			TtlSec: so.TtlSeconds,
		},
	}

	filerResult = &FilerPostResult{
		Name: util.FullPath(path).Name(),
	}

	if dbErr := fs.filer.CreateEntry(context.WithoutCancel(ctx), entry, nil, false, false, nil, false, so.MaxFileNameLength); dbErr != nil {
		replyerr = dbErr
		filerResult.Error = dbErr.Error()
		glog.V(0).InfofCtx(ctx, "failing to create dir %s on filer server : %v", path, dbErr)
	}
	return filerResult, replyerr
}

// contentMd5Mismatch compares the body's MD5, from util.BodyMd5, with the
// client's Content-MD5, base64 or hex. bodyMd5 is nil only under fips140=only
// with digest sha256, where no MD5 can be computed, and Content-MD5 then goes
// unchecked.
func contentMd5Mismatch(bodyMd5 []byte, headerMd5 string) bool {
	if headerMd5 == "" || bodyMd5 == nil {
		return false
	}
	return util.Base64Encode(bodyMd5) != headerMd5 && fmt.Sprintf("%x", bodyMd5) != headerMd5
}

// uploadHash is the content digest of an upload, which also feeds a separate
// MD5 of the body for the client's Content-MD5.
type uploadHash struct {
	hash.Hash
	contentMd5 hash.Hash
}

// newUploadHash returns the content digest hash for an upload of r's body. It
// is an uploadHash when r carries Content-MD5 and the content digest is not
// itself an MD5 (see util.NewContentMd5), else the plain digest; r may be nil.
// The MD5 rides on the digest hash rather than on the body reader, so the
// body's path through the upload stays as it is in every digest mode.
func newUploadHash(r *http.Request) hash.Hash {
	digest := util.NewMd5()
	if r == nil || r.Header.Get("Content-Md5") == "" {
		return digest
	}
	contentMd5 := util.NewContentMd5()
	if contentMd5 == nil {
		return digest
	}
	return &uploadHash{Hash: digest, contentMd5: contentMd5}
}

func (h *uploadHash) Write(p []byte) (int, error) {
	h.contentMd5.Write(p)
	return h.Hash.Write(p)
}

func (h *uploadHash) Reset() {
	h.Hash.Reset()
	h.contentMd5.Reset()
}

// uploadBodyMd5 returns the body's MD5 for a Content-MD5 check, as
// util.BodyMd5 does, given the content digest and the hash from newUploadHash.
func uploadBodyMd5(contentDigest []byte, md5Hash hash.Hash) []byte {
	var contentMd5 hash.Hash
	if h, ok := md5Hash.(*uploadHash); ok {
		contentMd5 = h.contentMd5
	}
	return util.BodyMd5(contentDigest, contentMd5)
}
