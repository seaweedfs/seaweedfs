package s3api

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"os"
	"path"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

type mountSSES3CollectionKey struct{}
type mountSSES3InodeKey struct{}
type mountSSES3NeedsReadGrant struct{}
type mountSSES3MtimeKey struct{}

var errMountSSES3Placement = errors.New("filer did not assign the mount's collection")

func mountSSES3Collection(ctx context.Context) string {
	v, _ := ctx.Value(mountSSES3CollectionKey{}).(string)
	return v
}

func verifyMountSSES3Collection(want, assigned string) error {
	if want != "" && assigned != want {
		return errMountSSES3Placement
	}
	return nil
}

func (s3a *S3ApiServer) putMountSSES3Object(w http.ResponseWriter, r *http.Request) {
	bucket, object := s3_constants.GetBucketAndObject(r)
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity == nil || isAnonymousIdentity(identity) {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}
	// The generic S3 path normalizer can silently change a POSIX filename.
	if strings.TrimPrefix(mux.Vars(r)["object"], "/") != object {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	query := r.URL.Query()
	values := query[s3_constants.MountSSES3CollectionQuery]
	expectedQueries := 1
	var inode uint64
	// A replacement names the inode and revision it was staged from: an
	// all-hole file keeps its ETag at any size.
	if r.Header.Get("If-Match") != "" {
		expectedQueries += 2
		inodes, revisions := query[s3_constants.MountSSES3InodeQuery], query[s3_constants.MountSSES3RevisionQuery]
		if len(inodes) != 1 || len(revisions) != 1 {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
		var err error
		inode, err = strconv.ParseUint(inodes[0], 10, 64)
		revision, revisionErr := strconv.ParseInt(revisions[0], 10, 64)
		if err != nil || inode == 0 || revisionErr != nil || strconv.FormatInt(revision, 10) != revisions[0] {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
	}
	if mtimes, ok := query[s3_constants.MountSSES3MtimeQuery]; ok {
		expectedQueries++
		if inode == 0 || len(mtimes) != 1 {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
		stamp, err := time.Parse(time.RFC3339Nano, mtimes[0])
		if err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
		r = r.WithContext(context.WithValue(r.Context(), mountSSES3MtimeKey{}, stamp))
	}
	if ids, ok := query[s3_constants.MountSSES3UploadQuery]; ok {
		expectedQueries++
		if inode == 0 || len(ids) != 1 || uuid.Validate(ids[0]) != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
	}
	if ranges, ok := query[s3_constants.MountSSES3RangesQuery]; ok {
		expectedQueries++
		if inode == 0 || len(ranges) != 1 || ranges[0] == "" || query.Get(s3_constants.MountSSES3UploadQuery) == "" ||
			r.ContentLength <= 0 || r.Header.Get(s3_constants.AmzChecksumSHA256) == "" {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
		// Reusing old data is a read as well as a write, even for a pure append.
		if ranges[0] != s3_constants.MountSSES3Full {
			if code := s3a.authorizeCopySource(r, bucket, object, ""); code != s3err.ErrNone {
				recheck := s3a.recheckPolicyForKeyWithLookup(r, http.MethodGet, bucket, object, "", string(s3_constants.ACTION_READ), "putMountSSES3Object")
				if code = recheckedErrorCode(code, recheck); code != s3err.ErrNone {
					s3err.WriteErrorResponse(w, r, code)
					return
				}
				// The preliminary lookup may have seen a different revision.
				r = r.WithContext(context.WithValue(r.Context(), mountSSES3NeedsReadGrant{}, true))
			}
		}
	}
	if len(query) != expectedQueries || len(values) != 1 || !validMountSSES3Object(object) ||
		r.Header.Get(s3_constants.AmzServerSideEncryption) != s3_constants.SSEAlgorithmAES256 ||
		!validMountSSES3Condition(r.Header) || isExtractZip(r) || mountAwsChunked(r) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	collection := values[0]
	// An asserted bucket-default collection would not protect a user quota.
	if collection == "" || collection == bucket || collection == s3a.getCollectionName(bucket) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	ctx := context.WithValue(r.Context(), mountSSES3CollectionKey{}, collection)
	ctx = context.WithValue(ctx, mountSSES3InodeKey{}, inode)
	s3a.PutObjectHandler(w, r.WithContext(ctx))
}

func (s3a *S3ApiServer) recheckMountRead(r *http.Request, bucket, object string, entry map[string][]byte) s3err.ErrorCode {
	if needsGrant, _ := r.Context().Value(mountSSES3NeedsReadGrant{}).(bool); !needsGrant {
		return s3a.recheckCopySourcePolicy(r, bucket, object, "", entry, "putMountSSES3Object")
	}
	// Without an independent Read grant, a non-matching policy is a denial.
	if s3a.isVersionFileKey(object, entry) {
		return s3err.ErrAccessDenied
	}
	get := objectKeyPolicyRequest(r, http.MethodGet, bucket, object, "")
	code, checked := s3a.checkPolicyWithEntry(get, bucket, object, string(s3_constants.ACTION_READ), "", readObjectEntry(entry))
	if !checked {
		return s3err.ErrAccessDenied
	}
	return code
}

// mountAwsChunked reports an aws-chunked body. The mount sends a fixed-length
// body, and only a PUT has its aws-chunked body decoded.
func mountAwsChunked(r *http.Request) bool {
	for _, v := range r.Header.Values("X-Amz-Content-Sha256") {
		switch v {
		case streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
			return true
		}
	}
	for _, v := range r.Header.Values("Content-Encoding") {
		for part := range strings.SplitSeq(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "aws-chunked") {
				return true
			}
		}
	}
	return false
}

func validMountSSES3Object(object string) bool {
	key := strings.TrimPrefix(object, "/")
	return strings.Contains(key, "/") && !path.IsAbs(key) && !strings.HasPrefix(key, "../") && path.Clean(key) == key
}

func validMountSSES3Condition(header http.Header) bool {
	match, absent := header.Values("If-Match"), header.Values("If-None-Match")
	if len(match) == 0 {
		return len(absent) == 1 && absent[0] == "*"
	}
	if len(match) != 1 || len(absent) != 0 {
		return false
	}
	value := match[0]
	return len(value) >= 2 && value[0] == '"' && value[len(value)-1] == '"' &&
		!strings.ContainsAny(value[1:len(value)-1], "\\\"\r\n")
}

// Capture the complete entry, not just its byte ETag, so a concurrent POSIX
// change (chmod, chown, replacement, etc.) cannot be overwritten by the upload.
func withMountSSES3Precondition(cond *filer_pb.WriteCondition, base *filer_pb.Entry) *filer_pb.WriteCondition {
	if base == nil {
		return cond
	}
	if cond == nil {
		cond = &filer_pb.WriteCondition{}
	}
	cond.Clauses = append(cond.Clauses, &filer_pb.WriteCondition_Clause{
		Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: base,
	})
	return cond
}

func regularMountSSES3Base(entry *filer_pb.Entry) bool {
	if entry == nil || entry.GetAttributes() == nil || entry.GetIsDirectory() || entry.GetAttributes().GetSymlinkTarget() != "" ||
		len(entry.GetHardLinkId()) != 0 || entry.GetRemoteEntry() != nil {
		return false
	}
	if sse := entry.SSEType(); sse != filer_pb.SSEType_NONE && sse != filer_pb.SSEType_SSE_S3 {
		return false
	}
	kind := entry.GetAttributes().GetFileMode() & syscall.S_IFMT
	return os.FileMode(entry.Attributes.FileMode).IsRegular() && (kind == 0 || kind == syscall.S_IFREG)
}

func preserveMountSSES3Attributes(header http.Header, entry, base *filer_pb.Entry) {
	old, attr := base.GetAttributes(), entry.GetAttributes()
	attr.Uid, attr.Gid = old.Uid, old.Gid
	attr.FileMode = old.FileMode &^ (0o6000 | uint32(os.ModeSetuid|os.ModeSetgid))
	attr.Inode = old.Inode
	attr.Crtime, attr.CrtimeNs = old.Crtime, old.CrtimeNs
	attr.Atime, attr.AtimeNs = old.Atime, old.AtimeNs
	attr.UserName = old.UserName
	attr.GroupName = append([]string(nil), old.GroupName...)
	attr.Ctime, attr.CtimeNs = attr.Mtime, attr.MtimeNs
	var kept []string
	if _, tagged := header[s3_constants.AmzObjectTagging]; !tagged && !hasExtendedPrefix(entry, s3_constants.AmzObjectTaggingPrefix) {
		kept = append(kept, s3_constants.AmzObjectTaggingPrefix)
	}
	if !hasExtendedPrefix(entry, s3_constants.AmzUserMetaPrefix) {
		kept = append(kept, s3_constants.AmzUserMetaPrefix)
	}
	for k, v := range base.GetExtended() {
		keep := strings.HasPrefix(k, "xattr-") && k != "xattr-security.capability"
		for _, prefix := range kept {
			keep = keep || hasPrefixFold(k, prefix)
		}
		if keep {
			entry.Extended[k] = bytes.Clone(v)
		}
	}
}

func hasExtendedPrefix(entry *filer_pb.Entry, prefix string) bool {
	for k := range entry.Extended {
		if hasPrefixFold(k, prefix) {
			return true
		}
	}
	return false
}

// These verdicts precede the entry write. A transport failure or an
// uncoded error can hide a successful commit and must not reclaim data.
func mountCreateRefused(err error) bool {
	return errors.Is(err, filer_pb.ErrEntryNameTooLong) || errors.Is(err, filer_pb.ErrReadOnly) || errors.Is(err, filer_pb.ErrTtlNotAllowed) ||
		errors.Is(err, filer_pb.ErrExistingIsDirectory)
}

// An ordinary mount edit changes bytes, not grants or response metadata.
// Explicit ACLs have already passed the normal upload authorization path.
func preserveMountResponseMetadata(r *http.Request, entry, base *filer_pb.Entry) {
	if base.Attributes.Mime != "" && r.Header.Get("Content-Type") == "" {
		entry.Attributes.Mime = base.Attributes.Mime
	}
	for _, k := range []string{"Content-Type", "Cache-Control", "Expires", "Content-Disposition", "Content-Language", "Content-Encoding"} {
		if v, ok := base.Extended[k]; ok && r.Header.Get(k) == "" && entry.Extended[k] == nil {
			entry.Extended[k] = bytes.Clone(v)
		}
	}
	var keys []string
	if r.Header.Get(s3_constants.AmzStorageClass) == "" {
		keys = append(keys, s3_constants.AmzStorageClass)
	}
	// Another account's grants would publish this writer's bytes under them.
	baseOwner, owned := base.Extended[s3_constants.ExtAmzOwnerKey]
	if acl, ok := r.Context().Value(putObjectACLContextKey{}).(putObjectACLMetadata); ok && acl.preserveMountACL &&
		(!owned || bytes.Equal(baseOwner, entry.Extended[s3_constants.ExtAmzOwnerKey])) {
		keys = append(keys, s3_constants.ExtAmzOwnerKey, s3_constants.ExtAmzAclKey)
	}
	for _, k := range keys {
		if v, ok := base.Extended[k]; ok {
			entry.Extended[k] = bytes.Clone(v)
		} else {
			delete(entry.Extended, k)
		}
	}
}

func mountCommitTime(resp *filer_pb.CreateEntryResponse) int64 {
	if ts := resp.GetMetadataEvent().GetMutationTsNs(); ts > 0 {
		return ts
	}
	return resp.GetLogTsNs()
}
