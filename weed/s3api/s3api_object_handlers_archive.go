package s3api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/hashicorp/golang-lru/v2/simplelru"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// archiveCacheBytes bounds the memory of the cached archive indexes.
	archiveCacheBytes = int64(64) << 20
	// archiveIndexTimeout bounds one indexing, which goes on without the
	// request that started it.
	archiveIndexTimeout = 5 * time.Minute
)

// errArchiveStorage: the archive is stored in a way only a whole read supports.
var errArchiveStorage = errors.New("reading inside an encrypted or remote-only archive is not supported")

// splitArchiveKey splits a key behind its first segment that is named like an
// archive: "a/b.zip/c/d.png" is "c/d.png" in "a/b.zip".
func splitArchiveKey(key string) (archive, member string, found bool) {
	for i := 0; i < len(key); i++ {
		if key[i] == '/' && filer.ArchiveFormatOf(path.Base(key[:i])) != filer.ArchiveNone {
			return key[:i], key[i+1:], true
		}
	}
	return "", "", false
}

// openedArchive is an indexed archive and what it takes to read it again.
type openedArchive struct {
	index       *filer.ArchiveIndex // nil if err is set
	err         error               // why the archive cannot be read, ever
	readerCache *filer.ReaderCache
	content     []byte // of an archive stored inline
	visible     *filer.IntervalList[*filer.VisibleInterval]
	size        int64
}

// reader reads size bytes at offset of the archive. Outside of them it must not
// be used: only what is asked for is fetched of a chunk, not all of it, which
// for a small member would be megabytes.
func (a *openedArchive) reader(ctx context.Context, offset, size int64) (ra io.ReaderAt, release func()) {
	if a.visible == nil {
		return bytes.NewReader(a.content), func() {}
	}
	views := filer.ViewFromVisibleIntervals(a.visible, offset, size)
	reader := filer.NewChunkReaderAtFromClient(ctx, a.readerCache, views, a.size, filer.DefaultPrefetchCount)
	return reader, reader.ReleaseStream
}

func (a *openedArchive) memoryBytes() int64 {
	n := int64(1024 + len(a.content))
	if a.index != nil {
		n += a.index.MemoryBytes()
	}
	if a.visible != nil {
		n += int64(a.visible.Len()) * 200
	}
	return n
}

// archiveCache keeps recently read archives, up to a total size. The key names
// the stored bytes, so an overwritten archive is a different one.
type archiveCache struct {
	opening singleflight.Group

	mu    sync.Mutex
	lru   *simplelru.LRU[string, *openedArchive]
	bytes int64
	limit int64
}

func newArchiveCache(limit int64) *archiveCache {
	c := &archiveCache{limit: limit}
	// The size is what bounds it; the count only has to be out of the way.
	c.lru, _ = simplelru.NewLRU(1<<20, func(_ string, a *openedArchive) { c.bytes -= a.memoryBytes() })
	return c
}

func (c *archiveCache) get(key string) *openedArchive {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, _ := c.lru.Get(key)
	return a
}

func (c *archiveCache) put(key string, a *openedArchive) {
	size := a.memoryBytes()
	if size > c.limit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.lru.Contains(key) {
		return
	}
	c.lru.Add(key, a)
	c.bytes += size
	for c.bytes > c.limit {
		c.lru.RemoveOldest()
	}
}

func archiveCacheKey(format filer.ArchiveFormat, entry *filer_pb.Entry) string {
	h := sha256.New()
	fmt.Fprintf(h, "%d %d %d\n", format, filer.FileSize(entry), len(entry.Content))
	h.Write(entry.Content)
	for _, chunk := range entry.GetChunks() {
		// Timestamps decide which overlapping chunk wins. The remaining
		// flags and key determine how its stored bytes are decoded.
		fmt.Fprintf(h, "%s %d %d %d %t %t %x\n", chunk.GetFileIdString(), chunk.Offset, chunk.Size,
			chunk.ModifiedTsNs, chunk.IsCompressed, chunk.IsChunkManifest, chunk.CipherKey)
	}
	return string(h.Sum(nil))
}

// openArchive returns the indexed archive, from the cache if it was read before.
// Requests that need the same one share the indexing.
func (s3a *S3ApiServer) openArchive(ctx context.Context, name string, entry *filer_pb.Entry) (*openedArchive, error) {
	if entry.IsInRemoteOnly() || s3a.detectPrimarySSEType(entry) != "None" {
		return nil, errArchiveStorage
	}
	format := filer.ArchiveFormatOf(name)
	key := archiveCacheKey(format, entry)
	if a := s3a.archives.get(key); a != nil {
		return a, a.err
	}
	opened := s3a.archives.opening.DoChan(key, func() (_ any, err error) {
		// A panic here would end the process, not only the request.
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("indexing %s: panic: %v\n%s", name, p, debug.Stack())
			}
		}()
		// Another flight may have finished between the cache lookup and DoChan.
		if a := s3a.archives.get(key); a != nil {
			return a, nil
		}
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), archiveIndexTimeout)
		defer cancel()
		a, err := s3a.indexArchive(ctx, format, entry)
		if err != nil {
			return nil, err
		}
		if a.err != nil {
			glog.Warningf("cannot read inside %s: %v", name, a.err)
		}
		s3a.archives.put(key, a)
		return a, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case result := <-opened:
		if result.Err != nil {
			return nil, result.Err
		}
		a := result.Val.(*openedArchive)
		return a, a.err
	}
}

func (s3a *S3ApiServer) indexArchive(ctx context.Context, format filer.ArchiveFormat, entry *filer_pb.Entry) (*openedArchive, error) {
	a := &openedArchive{readerCache: s3a.readerCache, size: int64(filer.FileSize(entry))}
	// Match the inline fast path in GetObjectHandler. Partial inline
	// content must not hide a larger file backed by chunks.
	if len(entry.Content) > 0 && (a.size == int64(len(entry.Content)) || entry.IsInlineFile()) {
		a.content = entry.Content
	} else {
		var err error
		a.visible, err = filer.NonOverlappingVisibleIntervals(ctx, s3a.createLookupFileIdFunction(), entry.GetChunks(), 0, a.size)
		if err != nil {
			return nil, err
		}
	}
	reader, release := a.reader(ctx, 0, a.size)
	defer release()
	index, err := filer.NewArchiveIndex(ctx, format, reader, a.size)
	switch {
	case errors.Is(err, filer.ErrBadArchive):
		a.err = err
	case err != nil:
		return nil, err
	default:
		a.index = index
	}
	return a, nil
}

// readableArchive returns the entry of an archive the request may read, or nil
// if there is none: the key is then answered as if archives were not looked into.
// The route authorized the key the request names, which is not the archive's.
func (s3a *S3ApiServer) readableArchive(r *http.Request, bucket, archive, versionId string) (*filer_pb.Entry, error) {
	entry, err := s3a.resolveObjectEntry(bucket, archive, versionId)
	if err != nil {
		if isObjectEntryMiss(err) || errors.Is(err, ErrDeleteMarker) || errors.Is(err, ErrBucketNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if normalizeConditionalTargetEntry(entry) == nil || filer.FileSize(entry) == 0 {
		return nil, nil
	}
	if code := s3a.authorizeArchiveRead(r, bucket, archive, versionId, entry); code != s3err.ErrNone {
		glog.V(1).Infof("%s %s: not reading inside %s/%s: %v", r.Method, r.URL.Path, bucket, archive, code)
		return nil, nil
	}
	return entry, nil
}

func (s3a *S3ApiServer) authorizeArchiveRead(r *http.Request, bucket, archive, versionId string, entry *filer_pb.Entry) s3err.ErrorCode {
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return s3err.ErrNone
	}
	if isAnonymousObjectRead(r) || s3a.iam.isAnonymousRequest(r) {
		return s3a.authorizeAnonymousObjectRead(r, bucket, archive, entry.Extended)
	}
	// Tag conditions are decided on the entry that is served, not on one looked
	// up again, and a Deny on tags only by the second check.
	keyReq := objectKeyPolicyRequest(r, http.MethodGet, bucket, archive, versionId)
	keyReq = keyReq.WithContext(context.WithValue(r.Context(), servedObjectEntriesKey{}, &sync.Map{}))
	recordServedObjectEntry(keyReq, bucket, archive, entry.Extended)
	if code := s3a.authorizeCopySource(keyReq, bucket, archive, versionId); code != s3err.ErrNone {
		return code
	}
	return s3a.recheckPolicyWithObjectEntry(keyReq, bucket, archive, string(s3_constants.ACTION_READ), entry.Extended, "authorizeArchiveRead")
}

// objectEntryForPolicy returns the attributes that conditions on the tags of a
// key are decided on before the key is read. A member has those of its archive,
// and a part that GetPart reads those of the upload, or of what it became.
func (s3a *S3ApiServer) objectEntryForPolicy(r *http.Request, bucket, object string) (map[string][]byte, bool) {
	if query := r.URL.Query(); r.Method == http.MethodGet && query.Has("part") && query.Has("uploadId") &&
		s3a.checkUploadId(object, query.Get("uploadId")) == nil {
		upload, err := s3a.uploadFiler(bucket, object).getEntry(s3a.genUploadsFolder(bucket), query.Get("uploadId"))
		if err != nil && !isFilerNotFound(err) {
			return nil, false
		}
		if isMultipartUploadEntry(upload) {
			return upload.Extended, true
		}
		completed, err := s3a.uploadCompleted(bucket, query.Get("uploadId"), object)
		if err != nil {
			return nil, false
		}
		if completed != nil {
			return completed.Extended, true
		}
	}
	versionId := policy_engine.RequestVersionId(r)
	entry, err := s3a.resolveObjectEntry(bucket, object, versionId)
	if namesZipExtract(r) && (r.Method == http.MethodGet || r.Method == http.MethodHead) &&
		(err == nil && isBareDirectory(entry) || err != nil && isObjectEntryMiss(err)) {
		if archiveKey, name, found := splitArchiveKey(object); found && !strings.HasSuffix(name, "/") && name != "" {
			entry, err = s3a.resolveObjectEntry(bucket, archiveKey, versionId)
		}
	}
	if err != nil {
		return nil, errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound
	}
	return entry.GetExtended(), true
}

// archiveMemberEntry describes a member as an object. All but its name and size
// is the archive's: a member replaced with the archive has to look modified,
// whatever time it was given in there.
func archiveMemberEntry(archive *filer_pb.Entry, archiveETag string, member *filer.ArchiveMember) *filer_pb.Entry {
	sum := sha256.Sum256([]byte(archiveETag + "/" + member.Name))
	entry := &filer_pb.Entry{
		Name:       path.Base(member.Name),
		Attributes: &filer_pb.FuseAttributes{Mtime: archive.GetAttributes().GetMtime(), FileSize: uint64(member.Size)},
		// The suffix of a multipart ETag, which clients do not take for an MD5.
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(hex.EncodeToString(sum[:16]) + "-1")},
	}
	if owner, found := archive.Extended[s3_constants.ExtAmzOwnerKey]; found {
		entry.Extended[s3_constants.ExtAmzOwnerKey] = owner
	}
	return entry
}

// serveArchiveMember answers GET and HEAD of a key below a stored archive from
// inside the archive. It returns false, with nothing written, if the request
// does not ask for that, an object is stored under the key, or no readable
// archive has such a member.
func (s3a *S3ApiServer) serveArchiveMember(w http.ResponseWriter, r *http.Request, bucket, object string) bool {
	if !namesZipExtract(r) {
		return false
	}
	archiveKey, name, found := splitArchiveKey(object)
	// A key that ends in a slash names a stored directory, never a member.
	if !found || name == "" || strings.HasSuffix(name, "/") {
		return false
	}
	versionId := r.URL.Query().Get("versionId")
	// An object stored under the key comes first, whatever the state of the
	// archive. A directory is none: it only holds objects further below.
	stored, err := s3a.resolveObjectEntry(bucket, object, versionId)
	if err == nil && !isBareDirectory(stored) || err != nil && (errors.Is(err, ErrDeleteMarker) || !isObjectEntryMiss(err)) {
		return false
	}
	archiveEntry, err := s3a.readableArchive(r, bucket, archiveKey, versionId)
	if err != nil {
		writeArchiveError(w, r, bucket, object, err)
		return true
	}
	if archiveEntry == nil {
		return false
	}
	// The route leaves an anonymous read, and conditions on tags, to the
	// handler. A member has the tags and the ACL of its archive.
	if code := s3a.recheckPolicyWithObjectEntry(r, bucket, object, string(s3_constants.ACTION_READ), archiveEntry.Extended, "serveArchiveMember"); code != s3err.ErrNone {
		return false
	}
	archive, err := s3a.openArchive(r.Context(), archiveKey, archiveEntry)
	if errors.Is(err, filer.ErrBadArchive) {
		return false
	}
	var member *filer.ArchiveMember
	if err == nil {
		if member = archive.index.Find(name); member == nil {
			return false
		}
		err = member.Supported()
	}
	if err != nil {
		writeArchiveError(w, r, bucket, object, err)
		return true
	}

	entry := archiveMemberEntry(archiveEntry, s3a.getObjectETag(archiveEntry), member)
	condition := s3a.validateConditionalHeadersForReads(r, parseConditionalHeadersForReads(r), entry, bucket, object)
	if condition.ErrorCode != s3err.ErrNone {
		if condition.ErrorCode == s3err.ErrNotModified {
			w.Header().Set("ETag", condition.ETag)
		}
		s3err.WriteErrorResponse(w, r, condition.ErrorCode)
		return true
	}
	if partNumber := requestedPartNumber(r); partNumber > 0 {
		start, end, code := s3a.partByteRange(w, entry, partNumber)
		if code != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, code)
			return true
		}
		if member.Size > 0 {
			r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		}
	}
	offset, size, isRange, rangeErr := s3a.parseAndValidateRange(w, r, entry, member.Size, bucket, object)
	if rangeErr != nil {
		return true
	}

	t0 := time.Now()
	body := &commitOnFirstWrite{w: w, commit: func() {
		s3a.setResponseHeaders(w, r, entry, size)
		if version := string(archiveEntry.Extended[s3_constants.ExtVersionIdKey]); version != "" {
			w.Header().Set("x-amz-version-id", version)
		}
		if isRange {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%s", offset, offset+size-1, strconv.FormatInt(member.Size, 10)))
			w.WriteHeader(http.StatusPartialContent)
		} else {
			w.WriteHeader(http.StatusOK)
		}
		TimeToFirstByte(r.Method, t0, r)
	}}
	if r.Method == http.MethodHead {
		body.Commit()
		return true
	}

	var releases []func()
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	section := func(offset, size int64) io.Reader {
		reader, release := archive.reader(r.Context(), offset, size)
		releases = append(releases, release)
		return io.NewSectionReader(reader, offset, size)
	}
	var written int64
	data, err := archive.index.Open(r.Context(), member, section, offset, size)
	if err == nil {
		if written, err = io.CopyN(body, data, size); err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
	}
	if written > 0 {
		BucketTrafficSent(written, r)
	}
	switch {
	case err == nil:
		body.Commit()
	case body.committed:
		// The client sees fewer bytes than the Content-Length.
		BucketReadAborted(err, r)
		logArchiveError(r, bucket, object, fmt.Errorf("after %d of %d bytes: %w", written, size, err))
	default:
		writeArchiveError(w, r, bucket, object, err)
	}
	return true
}

func writeArchiveError(w http.ResponseWriter, r *http.Request, bucket, object string, err error) {
	if errors.Is(err, errArchiveStorage) || errors.Is(err, filer.ErrArchiveMemberUnsupported) {
		glog.V(1).Infof("%s %s/%s: %v", r.Method, bucket, object, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}
	logArchiveError(r, bucket, object, err)
	writeStreamErrorResponse(w, r, err)
}

func logArchiveError(r *http.Request, bucket, object string, err error) {
	if streamCanceled(r.Context(), err) {
		logCanceledStream(r, "serveArchiveMember", bucket, object, err)
		return
	}
	glog.Errorf("%s %s/%s: %v", r.Method, bucket, object, err)
}

// listInsideArchive lists the members of an archive if the request asks for
// that, the prefix leads into one and no object is stored below it. Otherwise it
// returns the listing it is given.
func (s3a *S3ApiServer) listInsideArchive(r *http.Request, req listObjectsRequest, stored ListBucketResult) (ListBucketResult, error) {
	if !namesZipExtract(r) || req.maxKeys == 0 || len(stored.Contents) > 0 || len(stored.CommonPrefixes) > 0 {
		return stored, nil
	}
	archiveKey, _, found := splitArchiveKey(req.prefix)
	if !found {
		return stored, nil
	}
	entry, err := s3a.readableArchive(r, req.bucket, archiveKey, "")
	if err != nil || entry == nil {
		return stored, err
	}
	// The stored listing can be empty because the marker is past its end.
	found, err = s3a.probeChildren(r.Context(), req.bucket, archiveKey)
	if err == nil && found {
		// What only has a delete marker left is not an object.
		err = s3a.withFilerClient(r.Context(), false, func(client filer_pb.SeaweedFilerClient) error {
			hidden, scanErr := s3a.dirHoldsOnlyHiddenEntries(r.Context(), client, req.bucket, s3a.bucketDir(req.bucket)+"/"+archiveKey, &ListingCursor{hideDeletedPrefixes: true})
			found = !hidden
			return scanErr
		})
	}
	if err != nil || found {
		return stored, err
	}
	archive, err := s3a.openArchive(r.Context(), archiveKey, entry)
	if errors.Is(err, filer.ErrBadArchive) || errors.Is(err, errArchiveStorage) {
		return stored, nil
	}
	if err != nil {
		return stored, err
	}

	marker := req.requestMarker
	root := archiveKey + "/"
	namePrefix := req.prefix[len(root):]
	from := namePrefix
	if after, below := strings.CutPrefix(marker, root); below {
		from = max(from, after)
	} else if marker > root {
		return stored, nil
	}
	members := archive.index.Members
	members = members[sort.Search(len(members), func(i int) bool { return members[i].Name >= from }):]

	encode := func(key string) string {
		if req.encodingTypeUrl {
			return urlPathEscape(key)
		}
		return key
	}
	listing := ListBucketResult{
		Name:      req.bucket,
		Prefix:    req.prefix,
		Marker:    marker,
		MaxKeys:   int(req.maxKeys),
		Delimiter: req.delimiter,
	}
	if req.encodingTypeUrl {
		listing.EncodingType = s3.EncodingTypeUrl
	}
	// Calculating the ETag can require hashing all the inline content.
	archiveETag := s3a.getObjectETag(entry)
	last := marker // the key or common prefix listed last
	for _, member := range members {
		if !strings.HasPrefix(member.Name, namePrefix) {
			break
		}
		key, isPrefix := root+member.Name, false
		if req.delimiter != "" {
			if i := strings.Index(key[len(req.prefix):], req.delimiter); i >= 0 {
				key, isPrefix = key[:len(req.prefix)+i+len(req.delimiter)], true
			}
		}
		// A marker inside a common prefix is past it.
		if key == last || (isPrefix && strings.HasPrefix(marker, key)) {
			continue
		}
		if len(listing.Contents)+len(listing.CommonPrefixes) == int(req.maxKeys) {
			listing.IsTruncated, listing.NextMarker = true, last
			break
		}
		last = key
		if isPrefix {
			listing.CommonPrefixes = append(listing.CommonPrefixes, PrefixEntry{Prefix: encode(key)})
		} else {
			memberEntry := archiveMemberEntry(entry, archiveETag, member)
			item := newListEntry(s3a, memberEntry, key, "", "", "", req.fetchOwner, false, req.encodingTypeUrl)
			if req.userMetadata != nil {
				// Whether the caller may see it can depend on the tags.
				for name, value := range entry.Extended {
					if strings.HasPrefix(name, s3_constants.AmzObjectTaggingPrefix) {
						memberEntry.Extended[name] = value
					}
				}
				item.UserMetadata = req.userMetadata(key, memberEntry)
			}
			listing.Contents = append(listing.Contents, item)
		}
	}
	return listing, nil
}
