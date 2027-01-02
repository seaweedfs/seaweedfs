package s3api

import (
	"bytes"
	"cmp"
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	DirectiveCopy    = "COPY"
	DirectiveReplace = "REPLACE"
)

// AWS default when REPLACE is requested without a Content-Type.
const defaultCopyContentType = "binary/octet-stream"

// System-metadata headers that REPLACE must rewrite on the destination.
// Content-Type lives on Attributes.Mime, tagging/storage-class have their
// own handling, so they're not in this list.
var copyReplaceSystemHeaders = []string{
	"Cache-Control",
	"Content-Encoding",
	"Content-Disposition",
	"Content-Language",
	"Expires",
}

// copySourceContentType is the type that readers get for the source of a copy, which its
// copy has as well. A symlink is one in the copy, too, and needs no type of its own.
func copySourceContentType(entry *filer_pb.Entry) string {
	if isSymlinkEntry(entry) {
		return storedContentType(entry)
	}
	return objectContentType(entry)
}

func resolveDestinationMime(reqHeader http.Header, sourceMime string, replaceMeta bool) string {
	if replaceMeta {
		if ct := reqHeader.Get("Content-Type"); ct != "" {
			return ct
		}
		return defaultCopyContentType
	}
	return sourceMime
}

// Empty means default (COPY). Anything else outside {COPY, REPLACE} must be
// rejected, not silently downgraded.
func isValidDirective(value string) bool {
	return value == "" || value == DirectiveCopy || value == DirectiveReplace
}

// copyChangesStorageClass reports whether a copy request asks for a storage
// class other than the source object's. That makes copying an object onto
// itself a change AWS accepts, even with the COPY directive.
func (s3a *S3ApiServer) copyChangesStorageClass(h http.Header, src *filer_pb.Entry) bool {
	sc := h.Get(s3_constants.AmzStorageClass)
	return sc != "" && sc != s3a.getStorageClassFromExtended(src.Extended)
}

// hasPrefixFold reports whether s starts with prefix, ignoring case.
func hasPrefixFold(s, prefix string) bool {
	return len(s) >= len(prefix) && strings.EqualFold(s[:len(prefix)], prefix)
}

// prefixObjectSource presents the object stored on a key that other keys are nested
// under as the plain object that key names. The entry itself stays a directory - it
// is where those keys live - so a caller that copies or moves the object works off
// this view and leaves the directory, and everything under it, alone. The "dir/"
// key names the directory itself, not that object.
func prefixObjectSource(entry *filer_pb.Entry, object string) *filer_pb.Entry {
	if entry == nil || !entry.IsPrefixObject() || strings.HasSuffix(object, "/") {
		return entry
	}
	flattened := proto.Clone(entry).(*filer_pb.Entry)
	flattened.IsDirectory = false
	if flattened.Attributes != nil {
		flattened.Attributes.FileMode &^= uint32(os.ModeDir)
	}
	delete(flattened.Extended, s3_constants.SeaweedFSPrefixObject)
	return flattened
}

// PrefixObjectSource exposes prefixObjectSource to callers outside this package
// (e.g. filer.backup's flattener).
func PrefixObjectSource(entry *filer_pb.Entry) *filer_pb.Entry {
	return prefixObjectSource(entry, "")
}

// classifyCopySourceError maps a copy-source lookup to an S3 error: a missing
// or directory source is NoSuchKey like AWS, but a transient store error
// becomes a retryable 5xx so a resumable copy/commit survives a blip.
func classifyCopySourceError(entry *filer_pb.Entry, err error) s3err.ErrorCode {
	if err == nil {
		if entry == nil || entry.IsDirectory {
			return s3err.ErrNoSuchKey
		}
		if deleteMarker, ok := entry.Extended[s3_constants.ExtDeleteMarkerKey]; ok && string(deleteMarker) == "true" {
			return s3err.ErrNoSuchKey
		}
		return s3err.ErrNone
	}
	if errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound ||
		errors.Is(err, errInvalidVersionID) || errors.Is(err, ErrDeleteMarker) {
		return s3err.ErrNoSuchKey
	}
	return failedLookupCode(err)
}

// failedLookupCode answers a lookup that did not tell whether the entry is there.
func failedLookupCode(err error) s3err.ErrorCode {
	if isTransientFilerError(err) {
		return s3err.ErrServiceUnavailable
	}
	return s3err.ErrInternalError
}

// copySourceErrorCode is classifyCopySourceError for a source that may name a
// version.
func (s3a *S3ApiServer) copySourceErrorCode(bucket, object, versionId string, entry *filer_pb.Entry, err error) s3err.ErrorCode {
	code := classifyCopySourceError(entry, err)
	if code == s3err.ErrNoSuchKey && err != nil {
		return s3a.versionMissCode(bucket, object, versionId, err)
	}
	return code
}

func (s3a *S3ApiServer) CopyObjectHandler(w http.ResponseWriter, r *http.Request) {
	t := time.Now().UTC().Truncate(time.Millisecond)

	dstBucket, dstObject := s3_constants.GetBucketAndObject(r)

	// As in PutObjectHandler, a partNumber/uploadId pair that did not satisfy
	// the UploadPartCopy route must not replace the object.
	if r.URL.Query().Has("partNumber") || r.URL.Query().Has("uploadId") {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}

	// Copy source path.
	rawCopySource := r.Header.Get("X-Amz-Copy-Source")
	if _, sourceQuery, _ := strings.Cut(rawCopySource, "?"); sourceQuery != "" {
		if query, _ := url.ParseQuery(sourceQuery); namesEmptyVersion(query) {
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, emptyVersionMessage)
			return
		}
	}
	srcBucket, srcObject, srcVersionId := s3_constants.ParseCopySource(rawCopySource)

	glog.V(3).Infof("CopyObjectHandler %s %s (version: %s) => %s %s", srcBucket, srcObject, srcVersionId, dstBucket, dstObject)
	if len(dstObject) > s3_constants.MaxS3ObjectKeyLength {
		s3err.WriteErrorResponse(w, r, s3err.ErrKeyTooLongError)
		return
	}
	if err := s3a.validateTableBucketObjectPath(dstBucket, dstObject); err != nil {
		s3a.writeTableLayoutDenied(w, r, dstBucket, dstObject)
		return
	}
	if errCode := s3a.checkVersionFileWrite(dstBucket, dstObject, "CopyObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Validate copy source and destination
	if err := validateCopySource(rawCopySource, srcBucket, srcObject, srcVersionId); err != nil {
		glog.V(2).Infof("CopyObjectHandler validation error: %v", err)
		errCode := MapCopyValidationError(err)
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if err := ValidateCopyDestination(dstBucket, dstObject); err != nil {
		glog.V(2).Infof("CopyObjectHandler validation error: %v", err)
		errCode := MapCopyValidationError(err)
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Validate the client's encryption headers as sent: synthesizing bucket
	// defaults first would launder a malformed request (a KMS option without
	// aws:kms, or a repeated header) into an accepted one.
	if errCode := ValidateRequestEncryption(r.Header); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if !isValidDirective(r.Header.Get(s3_constants.AmzUserMetaDirective)) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidMetadataDirective)
		return
	}
	if !isValidDirective(r.Header.Get(s3_constants.AmzObjectTaggingDirective)) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidTagDirective)
		return
	}

	if sc := r.Header.Get(s3_constants.AmzStorageClass); sc != "" && !validateStorageClass(sc) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidStorageClass)
		return
	}

	checksum, errCode := requestedCopyChecksum(r)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// CopyObject copies the whole object: S3 refuses a range rather than
	// ignore it. A part of an object is copied with UploadPartCopy.
	if strings.Join(r.Header.Values("Range"), "") != "" {
		s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, "RANGE is not supported in Copy!")
		return
	}
	if strings.Join(r.Header.Values("x-amz-copy-source-range"), "") != "" {
		s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, "Illegal copy header")
		return
	}

	replaceMeta, replaceTagging := replaceDirective(r.Header)

	// If source object is empty or bucket is empty, reply back invalid copy source.
	if srcObject == "" || srcBucket == "" {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidCopySource)
		return
	}

	// CopyObject requires s3:GetObject on the source in addition to s3:PutObject
	// on the destination. The Auth middleware only checked the destination, so
	// verify the source explicitly here. A first-phase deny decided without
	// object tags can still flip on a tag-conditioned Allow, so when a bucket
	// policy exists the tag-aware recheck gets the last word.
	if errCode := s3a.authorizeCopySource(r, srcBucket, srcObject, srcVersionId); errCode != s3err.ErrNone {
		recheck := s3a.recheckPolicyForKeyWithLookup(r, http.MethodGet, srcBucket, srcObject, srcVersionId, string(s3_constants.ACTION_READ), "CopyObjectHandler")
		if errCode = recheckedErrorCode(errCode, recheck); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}
	// After the authorization, as the answer tells what kind of bucket the source is.
	if srcBucket != dstBucket {
		if err := s3a.validateTableBucketObjectPath(srcBucket, srcObject); err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
			return
		}
	}

	// A copy creates destination ownership and grants independently of the
	// source ACL. Validate explicit grants before caching or writing any data.
	var aclCode s3err.ErrorCode
	r, aclCode = s3a.preparePutObjectACL(r, dstBucket)
	if aclCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, aclCode)
		return
	}

	// Policy rechecks see the headers the caller sent, not the bucket defaults below.
	dstPolicyReq := r.Clone(r.Context())
	if errCode := s3a.recheckTagConditionedPolicyWithLookup(dstPolicyReq, dstBucket, dstObject, "", string(s3_constants.ACTION_WRITE), "CopyObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// A copy request without SSE headers takes the destination bucket's
	// default encryption, including its configured KMS key and bucket-key
	// setting. Surface them as headers so every downstream parse sees them.
	// This runs after the ACL check above: it re-authenticates the request, and
	// these headers are not in the client's SignedHeaders.
	requestsEncryption := IsSSECRequest(r) || r.Header.Get(s3_constants.AmzServerSideEncryption) != ""
	if !requestsEncryption {
		encryptionConfig, encErr := s3a.GetBucketEncryptionConfig(dstBucket)
		switch {
		case encErr == nil:
			applyCopyBucketDefaultEncryptionHeaders(r, encryptionConfig)
		case errors.Is(encErr, ErrNoEncryptionConfig):
		default:
			glog.Errorf("CopyObjectHandler: read encryption config for bucket %s: %v", dstBucket, encErr)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}

	// Get detailed versioning state for source bucket
	srcVersioningState, err := s3a.getVersioningState(srcBucket)
	if err != nil {
		glog.Errorf("Error checking versioning state for source bucket %s: %v", srcBucket, err)
		// A missing source bucket is NoSuchBucket like AWS; a store error must
		// stay retryable, matching the destination-bucket lookup.
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// A "dir/" key names the marker kept on the directory's own entry; a copy
	// onto itself updates that marker in place.
	if isDirectoryMarkerSelfCopy(srcBucket, srcObject, srcVersionId, dstBucket, dstObject) {
		s3a.copyDirectoryMarkerOntoItself(w, r, dstPolicyReq, dstBucket, dstObject, srcVersionId, srcVersioningState, replaceMeta, replaceTagging, requestsEncryption, checksum, t)
		return
	}

	entry, err := s3a.resolveCopySourceEntry(srcBucket, srcObject, srcVersionId, srcVersioningState)
	storedSource := cloneProtoEntry(entry) // the copy changes entry, for one to read a manifest
	entry = prefixObjectSource(entry, srcObject)
	sameDestination := srcBucket == dstBucket && srcObject == dstObject
	if srcVersionId == "" || srcVersionId == "null" {
		if marker, markerErr := s3a.directoryMarkerSource(srcBucket, srcObject, srcVersionId); marker != nil || markerErr != nil {
			entry, err = marker, markerErr
		}
	}
	if errCode := s3a.copySourceErrorCode(srcBucket, srcObject, srcVersionId, entry, err); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	copySourceVersionId := resolveCopySourceVersionId(srcVersionId, srcVersioningState, entry)

	if errCode := s3a.recheckCopySourcePolicy(r, srcBucket, srcObject, srcVersionId, entry.Extended, "CopyObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// A "dir/" key is kept as the directory's own entry, which holds a marker's
	// inline body but not an object's data: only what fits a marker is copied
	// onto one.
	if strings.HasSuffix(dstObject, "/") && (sameDestination || inReservedDirectory(strings.Trim(dstObject, "/")) ||
		entry.IsInRemoteOnly() || filer.FileSize(entry) > maxDirectoryMarkerContentSize) {
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}

	changesStorageClass := s3a.copyChangesStorageClass(r.Header, entry)
	// A self-copy into a versioned bucket writes a new version instead of overwriting in
	// place, so it is not the no-op AWS rejects. It is how an earlier version is restored;
	// in a suspended bucket the copy source has to name that version.
	// A self-copy that asks for encryption is how an object is re-encrypted in place;
	// the bucket's default encryption doesn't count as asking.
	restoresVersion := srcVersioningState == s3_constants.VersioningSuspended && srcVersionId != ""
	if sameDestination && !(replaceMeta || replaceTagging || changesStorageClass || requestsEncryption || restoresVersion) && srcVersioningState != s3_constants.VersioningEnabled {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidCopyDest)
		return
	}

	// A remote-only source is filled only after every check that refuses with
	// its own status, right before the data moves, under the keep-alive: on a
	// cell whose disk is a cache that fill is the slow part of the copy. Only
	// its source conditions wait for the fill, as they read the filled entry's
	// ETag and times (as they always did).
	remoteOnly := entry.IsInRemoteOnly()

	// Validate conditional copy headers
	if !remoteOnly {
		if err := s3a.validateConditionalCopyHeaders(r, entry); err != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, err)
			return
		}
	}
	if errCode := s3a.checkConditionalHeaders(r, dstBucket, dstObject); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Validate encryption parameters
	if err := ValidateCopyEncryption(entry.Extended, r.Header); err != nil {
		glog.V(2).Infof("CopyObjectHandler encryption validation error: %v", err)
		errCode := MapCopyValidationError(err)
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	dstVersioningState, err := s3a.getVersioningState(dstBucket)
	if err != nil {
		glog.Errorf("Error checking versioning state for destination bucket %s: %v", dstBucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	replacesSource := copyReplacesSourceEntry(sameDestination, dstVersioningState, srcVersionId)
	// A self-copy that only changes the storage class is refused below unless
	// the object keeps its encryption.
	storageClassOnlySelfCopy := replacesSource && changesStorageClass && !(replaceMeta || replaceTagging || requestsEncryption)

	// The metadata-only self-copy moves no data and is never kept alive; it
	// decides on the filled entry, so a remote-only source it may take is
	// filled first, as it always was. So is one with source conditions, whose
	// 412 or 400 reads the filled entry and keeps its own status. The fill
	// changes no encryption state, so the unfilled entry tells which
	// self-copies can stay metadata-only; the rest fill under the keep-alive.
	metadataOnlySelfCopy := replacesSource && (replaceMeta || replaceTagging || changesStorageClass) &&
		s3a.canUseMetadataOnlySelfCopy(entry, r, dstBucket, dstObject)
	if remoteOnly && (hasCopySourceConditions(r.Header) || metadataOnlySelfCopy) {
		cachedEntry, errCode := s3a.fillCopySource(r, entry, srcBucket, srcObject, srcVersionId, "CopyObjectHandler")
		if errCode != s3err.ErrNone {
			w.Header().Set("Retry-After", "5")
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		entry, storedSource, remoteOnly = cachedEntry, cloneProtoEntry(cachedEntry), false
		if err := s3a.validateConditionalCopyHeaders(r, entry); err != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, err)
			return
		}
	}

	if storageClassOnlySelfCopy && !s3a.selfCopyKeepsEncryption(entry, r, dstBucket, dstObject) {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidCopyDest)
		return
	}

	if replacesSource && (replaceMeta || replaceTagging || changesStorageClass) && s3a.canUseMetadataOnlySelfCopy(entry, r, dstBucket, dstObject) {
		// No data moves here, but a new checksum has to read all of it, which
		// takes as long. It is read before the lock that the update can take.
		keepAlive := startCopyKeepAlive(w, r, checksum.algorithm != ChecksumAlgorithmNone, copySourceVersionHeader(copySourceVersionId), requestedEncryptionHeaders(r, deserializeEntrySSEKMSKey(entry.Extended)))
		defer keepAlive.halt()
		if err := checksum.compute(s3a, r, entry); err != nil {
			glog.Errorf("CopyObjectHandler: checksum of %s/%s: %v", srcBucket, srcObject, err)
			keepAlive.writeError(s3a.mapCopyErrorToS3Error(err))
			return
		}
		var dstVersionId string
		var etag string
		var copied *filer_pb.Entry
		var logTsNs, size int64
		// Bind the entire self-copy update to the snapshot read on each attempt.
		// ACLs and their file mode must commit together, even when another writer
		// changes the mode between the gateway's read and the owner's commit.
		owner := s3a.objectWriteOwner(dstBucket, dstObject)
		fileMode := s3a.resolveFileMode(r)
		selfCopyBody := func() s3err.ErrorCode {
			var rawEntry *filer_pb.Entry
			var currentErr error
			if owner != "" {
				// Read the same owner that will check the snapshot, so a lagging
				// replica does not make every retry conflict with a completed PUT.
				rawEntry, currentErr = s3a.getObjectEntryRoutedByKey(srcBucket, srcObject)
			} else {
				rawEntry, currentErr = s3a.resolveCopySourceEntry(srcBucket, srcObject, srcVersionId, srcVersioningState)
			}
			currentEntry := prefixObjectSource(rawEntry, srcObject)
			if errCode := s3a.copySourceErrorCode(srcBucket, srcObject, srcVersionId, currentEntry, currentErr); errCode != s3err.ErrNone {
				return errCode
			}
			if errCode := s3a.checkInPlaceWrite(dstBucket); errCode != s3err.ErrNone {
				return errCode
			}
			// Report the snapshot this attempt actually read, not the first
			// resolution — a retry may observe a different source entry.
			copySourceVersionId = resolveCopySourceVersionId(srcVersionId, srcVersioningState, currentEntry)
			if errCode := s3a.validateConditionalCopyHeaders(r, currentEntry); errCode != s3err.ErrNone {
				return errCode
			}
			// Source and destination name the same unversioned entry. Evaluate
			// destination conditions against the exact snapshot guarded at commit.
			headers, errCode := parseConditionalHeaders(r)
			if errCode != s3err.ErrNone {
				return errCode
			}
			if errCode = s3a.validateConditionalHeaders(r, headers, currentEntry, dstBucket, dstObject); errCode != s3err.ErrNone {
				return errCode
			}
			if errCode = s3a.recheckPolicyWithObjectEntry(dstPolicyReq, dstBucket, dstObject, string(s3_constants.ACTION_WRITE), currentEntry.Extended, "CopyObjectHandler"); errCode != s3err.ErrNone {
				return errCode
			}
			if err := ValidateCopyEncryption(currentEntry.Extended, r.Header); err != nil {
				return MapCopyValidationError(err)
			}
			if !s3a.canUseMetadataOnlySelfCopy(currentEntry, r, dstBucket, dstObject) {
				// A new encryption/storage state needs the ordinary copy path on a
				// fresh request; never reuse chunks from an incompatible snapshot.
				return s3err.ErrConditionalRequestConflict
			}
			updatedMetadata, metadataErr := processMetadataBytes(r.Header, currentEntry.Extended, replaceMeta, replaceTagging)
			if metadataErr != nil {
				glog.Errorf("CopyObjectHandler ValidateTags error %s: %v", r.URL, metadataErr)
				return s3err.ErrInvalidTag
			}
			if scCode := s3a.applyBucketDefaultStorageClass(r.Header, dstBucket, updatedMetadata); scCode != s3err.ErrNone {
				return scCode
			}
			// Both ACL keys replace the source's grants on every fresh attempt.
			applyPutObjectACL(r, &filer_pb.Entry{Extended: updatedMetadata})
			updatedEntry := cloneProtoEntry(currentEntry)
			if owner != "" {
				// Prefix objects remain directories containing child keys. Use
				// their raw form both for the condition and for the update.
				updatedEntry = cloneProtoEntry(rawEntry)
			}
			updatedEntry.Extended = mergeCopyMetadata(updatedEntry.Extended, updatedMetadata)
			// The update keeps the object's existing lock state, but request
			// lock headers still need validating so a disallowed combination
			// is rejected rather than silently ignored.
			if errCode := s3a.applyCopyObjectLockHeaders(r, dstBucket, dstObject, updatedEntry); errCode != s3err.ErrNone {
				return errCode
			}
			// Reads the data again only if it is not what was read above.
			if err := checksum.compute(s3a, r, currentEntry); err != nil {
				glog.Errorf("CopyObjectHandler: checksum of %s/%s: %v", srcBucket, srcObject, err)
				return s3a.mapCopyErrorToS3Error(err)
			}
			if errCode = s3a.mayStoreGrants(dstBucket, uploadGrants(r)); errCode != s3err.ErrNone {
				return errCode
			}
			checksum.apply(updatedEntry)
			if updatedEntry.Attributes == nil {
				updatedEntry.Attributes = &filer_pb.FuseAttributes{}
			}
			updatedEntry.Attributes.FileMode = fileMode
			if updatedEntry.IsDirectory {
				updatedEntry.Attributes.FileMode |= uint32(os.ModeDir)
			}
			keepSymlink(updatedEntry.Attributes, currentEntry.Attributes)
			setContentType(updatedEntry, dstObject, resolveDestinationMime(r.Header, copySourceContentType(currentEntry), replaceMeta))
			updatedEntry.Attributes.Mtime = t.Unix()
			copied = updatedEntry
			size = int64(filer.FileSize(currentEntry))
			if owner != "" {
				var err error
				if logTsNs, err = s3a.routedSelfCopy(r.Context(), owner, dstBucket, dstObject, rawEntry, updatedEntry); err != nil {
					switch status.Code(err) {
					case codes.FailedPrecondition:
						return s3err.ErrConditionalRequestConflict
					case codes.NotFound:
						return s3err.ErrNoSuchKey
					default:
						return filerErrorToS3Error(err)
					}
				}
				etag = getEtagFromEntry(currentEntry)
				return s3err.ErrNone
			}
			var finErr error
			dstVersionId, etag, logTsNs, finErr = s3a.finalizeCopyDestination(context.WithoutCancel(r.Context()), "", dstBucket, dstObject, dstVersioningState, updatedEntry, nil, replaceGuard{replaced: entryUnchanged(rawEntry)})
			if errors.Is(finErr, errReplacedEntryChanged) {
				return s3err.ErrConditionalRequestConflict
			}
			if finErr != nil {
				return filerErrorToS3Error(finErr)
			}
			return s3err.ErrNone
		}
		var updateCode s3err.ErrorCode
		// A rejected snapshot has not mutated the object. Re-read and
		// revalidate on bounded conflicts, without an unconditional fallback.
		for attempt := 0; attempt < 3; attempt++ {
			if owner != "" {
				updateCode = selfCopyBody()
			} else {
				updateCode = s3a.withObjectWriteLock(dstBucket, dstObject, func() s3err.ErrorCode {
					return s3a.checkConditionalHeaders(r, dstBucket, dstObject)
				}, selfCopyBody)
			}
			if updateCode != s3err.ErrConditionalRequestConflict {
				break
			}
		}
		if updateCode != s3err.ErrNone {
			keepAlive.writeError(updateCode)
			return
		}
		s3a.publishObjectEvent(r, s3notification.Event{
			Name: s3notification.EventObjectCreatedCopy, Bucket: dstBucket, Key: dstObject,
			Size: size, ETag: etag, VersionID: dstVersionId, LogTsNs: logTsNs,
		})

		keepAlive.writeSuccess(func() {
			if dstVersionId != "" {
				w.Header().Set("x-amz-version-id", dstVersionId)
			}
			setCopySourceVersionId(w, copySourceVersionId)
			setEtag(w, etag)
			s3a.addSSEResponseHeadersFromEntry(w, r, copied, s3a.detectPrimarySSEType(copied))
		}, copyObjectResult(etag, t, copied))
		return
	}

	// Copy extended attributes from source, filtering out conflicting encryption metadata
	// Pre-compute encryption state once for efficiency
	srcHasSSEC := IsSSECEncrypted(entry.Extended)
	srcHasSSEKMS := IsSSEKMSEncrypted(entry.Extended)
	srcHasSSES3 := IsSSES3EncryptedInternal(entry.Extended)
	dstWantsSSEC := IsSSECRequest(r)
	dstWantsSSEKMS := IsSSEKMSRequest(r)
	dstWantsSSES3 := IsSSES3RequestInternal(r)
	// The ETag of an SSE-C object is about its ciphertext, and that of any other
	// about its data, so a copy from or to SSE-C has one of its own.
	newETag := srcHasSSEC || dstWantsSSEC

	// dstMeta carries the destination's metadata, tags and lock fields; they
	// come from the source's metadata and the request, which a remote fill
	// does not change, so they are settled (and refused) before it.
	dstMeta := &filer_pb.Entry{Extended: make(map[string][]byte)}
	for k, v := range entry.Extended {
		// Object ACLs and ownership are not copied, regardless of the metadata directive.
		if k == s3_constants.ExtAmzOwnerKey || k == s3_constants.ExtAmzAclKey {
			continue
		}
		// Retention and legal hold are destination settings, not object
		// metadata: the copy takes its own lock headers or the destination
		// bucket's default instead.
		if isCopyLockKey(k) {
			continue
		}
		if newETag && k == s3_constants.ExtETagKey {
			continue
		}
		// Skip encryption-specific headers that might conflict with destination encryption type
		skipHeader := false

		// Skip orphaned SSE-S3 headers (header exists but key is missing)
		// This prevents confusion about the object's actual encryption state
		if isOrphanedSSES3Header(k, entry.Extended) {
			skipHeader = true
		}

		// Filter conflicting headers for cross-encryption or encrypted→unencrypted copies
		// This applies to both inline files (no chunks) and chunked files - fixes GitHub #7562
		if !skipHeader {
			skipHeader = shouldSkipEncryptionHeader(k,
				srcHasSSEC, srcHasSSEKMS, srcHasSSES3,
				dstWantsSSEC, dstWantsSSEKMS, dstWantsSSES3)
		}

		if !skipHeader {
			dstMeta.Extended[k] = v
		}
	}

	// Process metadata and tags and apply to destination
	// Use dstMeta.Extended (already filtered) as the source, not entry.Extended,
	// to preserve the encryption header filtering. Fixes GitHub #7562.
	processedMetadata, tagErr := processMetadataBytes(r.Header, dstMeta.Extended, replaceMeta, replaceTagging)
	if tagErr != nil {
		glog.Errorf("CopyObjectHandler ValidateTags error %s: %v", r.URL, tagErr)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidTag)
		return
	}
	if dstPolicyReq, errCode = s3a.authorizeCopiedSettings(dstPolicyReq, dstBucket, dstObject, processedMetadata, replaceMeta, replaceTagging); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if errCode := s3a.applyBucketDefaultStorageClass(r.Header, dstBucket, processedMetadata); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// mergeCopyMetadata drops stale managed keys before applying the new set,
	// so REPLACE doesn't leak source values through the merge, as on self-copies.
	dstMeta.Extended = mergeCopyMetadata(dstMeta.Extended, processedMetadata)

	if errCode := s3a.applyCopyObjectLockHeaders(r, dstBucket, dstObject, dstMeta); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if strings.HasSuffix(dstObject, "/") {
		dstMime := resolveDestinationMime(r.Header, copySourceContentType(entry), replaceMeta)
		setCopySourceVersionId(w, copySourceVersionId)
		s3a.copyToDirectoryMarker(w, r, dstPolicyReq, entry, dstMeta.Extended, dstMime, dstBucket, dstObject, t)
		return
	}

	// Every check that refuses with its own status has run; from here the copy
	// fills and moves data, which on a slow volume outlasts a client's
	// patience for a silent response (#2705), so a long copy commits to 200
	// and keeps the connection alive. x-amz-version-id is minted only when the
	// copy is finalized, so a versioning destination keeps the single answer
	// sent at the end rather than lose that header.
	var keptKey *SSEKMSKey
	if len(entry.GetChunks()) > 0 && s3a.isDirectCopy(entry, r, srcBucket, srcObject, dstBucket, dstObject) {
		keptKey = deserializeEntrySSEKMSKey(entry.Extended)
	}
	keepAlive := startCopyKeepAlive(w, r, dstVersioningState != s3_constants.VersioningEnabled, copySourceVersionHeader(copySourceVersionId), requestedEncryptionHeaders(r, keptKey))
	defer keepAlive.halt()

	// Cache remote-only sources before copying; otherwise the copy path below
	// writes a destination with FileSize > 0 but no chunks/content. Its source
	// conditions read the filled entry's ETag and times, as they always did.
	if remoteOnly {
		cachedEntry, errCode := s3a.fillCopySource(r, entry, srcBucket, srcObject, srcVersionId, "CopyObjectHandler")
		if errCode != s3err.ErrNone {
			keepAlive.writeErrorHeaders(errCode, func(h http.Header) { h.Set("Retry-After", "5") })
			return
		}
		entry, storedSource = cachedEntry, cloneProtoEntry(cachedEntry)
		if err := s3a.validateConditionalCopyHeaders(r, entry); err != s3err.ErrNone {
			keepAlive.writeError(err)
			return
		}
	}

	if err := checksum.compute(s3a, r, entry); err != nil {
		glog.Errorf("CopyObjectHandler: checksum of %s/%s: %v", srcBucket, srcObject, err)
		keepAlive.writeError(s3a.mapCopyErrorToS3Error(err))
		return
	}

	// Determine whether we can reuse the source MD5 (direct copy without encryption changes).
	var copiedChunks []*filer_pb.FileChunk
	canReuseSourceMd5 := false
	var sourceMd5 []byte
	if entry.Attributes != nil && len(entry.Attributes.Md5) > 0 {
		sourceMd5 = append([]byte(nil), entry.Attributes.Md5...)
		canReuseSourceMd5 = s3a.isDirectCopy(entry, r, srcBucket, srcObject, dstBucket, dstObject)
	}

	// Create new entry for destination
	dstEntry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{
			FileSize: entry.Attributes.FileSize,
			Mtime:    t.Unix(),
			Crtime:   entry.Attributes.Crtime,
			FileMode: s3a.resolveFileMode(r),
			Uid:      filer_pb.OS_UID,
			Gid:      filer_pb.OS_GID,
		},
		Extended: dstMeta.Extended,
	}
	keepSymlink(dstEntry.Attributes, entry.Attributes)
	setContentType(dstEntry, dstObject, resolveDestinationMime(r.Header, copySourceContentType(entry), replaceMeta))

	// For zero-size files or files without chunks, handle inline content
	// This includes encrypted inline files that need decryption/re-encryption
	if entry.Attributes.FileSize == 0 || len(entry.GetChunks()) == 0 {
		dstEntry.Chunks = nil

		// Handle inline encrypted content - fixes GitHub #7562.
		// Also run when the destination requests encryption with no content so
		// empty objects get real key metadata, not just a bare algorithm header.
		if len(entry.Content) > 0 || dstWantsSSEC || dstWantsSSEKMS || dstWantsSSES3 {
			inlineContent, inlineMetadata, inlineErr := s3a.processInlineContentForCopy(
				entry, r, dstBucket, dstObject,
				srcHasSSEC, srcHasSSEKMS, srcHasSSES3,
				dstWantsSSEC, dstWantsSSEKMS, dstWantsSSES3)
			if inlineErr != nil {
				glog.Errorf("CopyObjectHandler inline content error: %v", inlineErr)
				keepAlive.writeError(s3a.mapCopyErrorToS3Error(inlineErr))
				return
			}
			dstEntry.Content = inlineContent

			// Apply inline destination metadata
			if inlineMetadata != nil {
				for k, v := range inlineMetadata {
					dstEntry.Extended[k] = v
				}
			}
		}

		if dstEntry.Attributes != nil {
			if len(dstEntry.Attributes.Md5) == 0 && canReuseSourceMd5 {
				dstEntry.Attributes.Md5 = append([]byte(nil), sourceMd5...)
			} else if uint64(len(dstEntry.Content)) == dstEntry.Attributes.FileSize {
				dstEntry.Attributes.Md5 = util.Md5(dstEntry.Content)
			}
		}
	} else {
		// Use unified copy strategy approach
		dstChunks, dstMetadata, copyErr := copyObjectData(s3a, entry, r, srcBucket, dstBucket, srcObject, dstObject)
		if copyErr != nil {
			if errors.Is(copyErr, errCopyAbandoned) {
				glog.V(1).Infof("CopyObjectHandler: copy stopped, client gone: %v", copyErr)
			} else {
				glog.Errorf("CopyObjectHandler unified copy error: %v", copyErr)
			}
			// Map errors to appropriate S3 errors
			errCode := s3a.mapCopyErrorToS3Error(copyErr)
			keepAlive.writeError(errCode)
			return
		}

		if newETag {
			dstEntry.Extended[s3_constants.ExtETagKey] = []byte(filer.ETagChunks(dstChunks))
		}

		// re-fold a large copied chunk list, mirroring the PutObject path
		dstEntry.Chunks = s3a.manifestizeChunks(fmt.Sprintf("%s/%s", s3a.bucketDir(dstBucket), dstObject), dstBucket, 0, dstChunks)
		// What this copy wrote, to delete if no entry ends up holding it.
		copiedChunks = copyOwnedChunks(entry.GetChunks(), dstChunks, dstEntry.Chunks)

		// Apply destination-specific metadata (e.g., SSE-C IV and headers)
		if dstMetadata != nil {
			for k, v := range dstMetadata {
				dstEntry.Extended[k] = v
			}
			glog.V(2).Infof("Applied %d destination metadata entries for copy: %s", len(dstMetadata), r.URL.Path)
		}

		if dstEntry.Attributes != nil && len(dstEntry.Attributes.Md5) == 0 && canReuseSourceMd5 {
			dstEntry.Attributes.Md5 = append([]byte(nil), sourceMd5...)
		}
	}

	var dstVersionId string
	var etag string
	var logTsNs int64
	applyPutObjectACL(r, dstEntry)
	checksum.apply(dstEntry)

	writeAttempted := false
	owner := s3a.objectWriteOwner(dstBucket, dstObject)
	replacedPath := ""
	if dstVersioningState != s3_constants.VersioningEnabled {
		replacedPath = s3a.toFilerPath(dstBucket, dstObject)
	}
	replace, finalizeCode := s3a.newReplaceCheck(dstPolicyReq, dstBucket, dstObject, replacedPath)
	if finalizeCode != s3err.ErrNone {
		s3a.deleteCopiedChunks(copiedChunks)
		keepAlive.writeError(finalizeCode)
		return
	}
	var guard replaceGuard
	checkAgain, replacedChanged := false, false
	checkDestination := func() (errCode s3err.ErrorCode) {
		if errCode := s3a.recheckTagConditionedPolicyWithLookup(dstPolicyReq, dstBucket, dstObject, "", string(s3_constants.ACTION_WRITE), "CopyObjectHandler"); errCode != s3err.ErrNone {
			return errCode
		}
		if guard, errCode = s3a.mayReplace(replace, checkAgain); errCode != s3err.ErrNone {
			return errCode
		}
		if replacesSource {
			// What was written since the source was read stays.
			guard.replaced = entryUnchanged(storedSource)
		}
		return s3a.checkConditionalHeaders(r, dstBucket, dstObject)
	}
	commit := func() s3err.ErrorCode {
		// Headers that do not parse are refused by checkDestination.
		cond, _ := buildWriteCondition(r)
		// The default may have changed while the data was copied.
		if !hasExplicitRetention(r) {
			delete(dstEntry.Extended, s3_constants.ExtObjectLockModeKey)
			delete(dstEntry.Extended, s3_constants.ExtRetentionUntilDateKey)
			if err := s3a.applyBucketDefaultRetention(dstBucket, dstEntry); err != nil {
				glog.Errorf("CopyObjectHandler: default retention for %s/%s: %v", dstBucket, dstObject, err)
				if errors.Is(err, filer_pb.ErrBucketDeleted) {
					return s3err.ErrNoSuchBucket
				}
				return s3err.ErrInternalError
			}
		}
		var finalizeErr error
		dstVersionId, etag, logTsNs, finalizeErr = s3a.finalizeCopyDestination(context.WithoutCancel(r.Context()), owner, dstBucket, dstObject, dstVersioningState, dstEntry, cond, guard)
		if errors.Is(finalizeErr, errReplacedEntryChanged) || guard.isSet() && errors.Is(finalizeErr, errObjectPrecondition) {
			// Either the request's condition failed or the guard.
			if errCode := s3a.checkConditionalHeaders(r, dstBucket, dstObject); errCode != s3err.ErrNone {
				return errCode
			}
			if replacesSource {
				return s3err.ErrConditionalRequestConflict
			}
			replacedChanged = true
			return s3err.ErrServiceUnavailable
		}
		if errors.Is(finalizeErr, errObjectPrecondition) {
			return s3err.ErrPreconditionFailed
		}
		if errors.Is(finalizeErr, errLatestVersionChanged) {
			return s3err.ErrConditionalRequestConflict
		}
		writeAttempted = !errors.Is(finalizeErr, errCopyVersionLookup) && !errors.Is(finalizeErr, filer_pb.ErrExistingIsDirectory) && !errors.Is(finalizeErr, filer_pb.ErrBucketDeleted)
		if finalizeErr != nil {
			return filerErrorToS3Error(finalizeErr)
		}
		return s3err.ErrNone
	}
	// The owner checks the condition again and commits under its lock of the key.
	// In a suspended bucket the condition is checked here only, so copies take
	// turns there.
	for attempt := 0; attempt == 0 || replacedChanged && attempt < replaceAttempts; attempt++ {
		checkAgain, replacedChanged = attempt > 0, false
		if owner == "" || dstVersioningState == s3_constants.VersioningSuspended {
			finalizeCode = s3a.withObjectWriteLock(dstBucket, dstObject, checkDestination, commit)
		} else if finalizeCode = checkDestination(); finalizeCode == s3err.ErrNone {
			finalizeCode = commit()
		}
	}
	if finalizeCode != s3err.ErrNone {
		// A lock, precondition or format lookup failure precedes any entry
		// write, so nothing holds the copied chunks. A failed write keeps
		// them: it can have committed with its answer lost, or still commit.
		if !writeAttempted {
			s3a.deleteCopiedChunks(copiedChunks)
		}
		keepAlive.writeError(finalizeCode)
		return
	}
	s3a.publishObjectEvent(r, s3notification.Event{
		Name: s3notification.EventObjectCreatedCopy, Bucket: dstBucket, Key: dstObject,
		Size: int64(filer.FileSize(dstEntry)), ETag: etag, VersionID: dstVersionId, LogTsNs: logTsNs,
	})

	keepAlive.writeSuccess(func() {
		if dstVersionId != "" {
			w.Header().Set("x-amz-version-id", dstVersionId)
		}
		setEtag(w, etag)
		s3a.addSSEResponseHeadersFromEntry(w, r, dstEntry, s3a.detectPrimarySSEType(dstEntry))
	}, copyObjectResult(etag, t, dstEntry))
}

// copyObjectResult answers a copy, with the checksum that copied has.
func copyObjectResult(etag string, lastModified time.Time, copied *filer_pb.Entry) CopyObjectResult {
	result := CopyObjectResult{ETag: quoteETag(etag), LastModified: lastModified}
	if checksum := objectAttributesChecksum(copied); checksum != nil {
		result.ChecksumType, result.ChecksumResult = checksum.ChecksumType, checksum.ChecksumResult
	}
	return result
}

// fillCopySource caches a remote-only copy source on the cluster, the way a
// copy has to read it; ErrServiceUnavailable (answer with Retry-After) when
// it cannot.
func (s3a *S3ApiServer) fillCopySource(r *http.Request, entry *filer_pb.Entry, srcBucket, srcObject, srcVersionId, handler string) (*filer_pb.Entry, s3err.ErrorCode) {
	cacheVersionId := resolvedSourceVersionId(srcVersionId, entry)
	cachedEntry := copyRemoteFill(s3a, r.Context(), entry, srcBucket, srcObject, cacheVersionId)
	if cachedEntry == nil {
		glog.Errorf("%s: failed to cache remote-only source %s/%s (version %q)", handler, srcBucket, srcObject, cacheVersionId)
		return nil, s3err.ErrServiceUnavailable
	}
	return cachedEntry, s3err.ErrNone
}

// copyReplacesSourceEntry reports whether a copy writes back to the very entry it
// read, which is what lets a strategy hand the source's chunk fids to the
// destination instead of copying the data. Nothing refcounts a plain shared chunk
// list, so a second live entry on the same chunks loses its data as soon as either
// side is deleted. A versioned destination writes a new version file, a suspended
// one writes the null version next to a .versions/ entry that stays live, and a
// source pinned to a versionId reads a version file that outlives the copy — those
// all need the chunks copied for real, as does any copy to a different key.
func copyReplacesSourceEntry(sameDestination bool, dstVersioningState, srcVersionId string) bool {
	return sameDestination && dstVersioningState == "" && srcVersionId == ""
}

// isCopyLockKey marks the extended attributes that carry object lock state; a
// copy never inherits them from the source.
func isCopyLockKey(key string) bool {
	switch key {
	case s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey, s3_constants.ExtLegalHoldKey:
		return true
	}
	return false
}

// applyCopyObjectLockHeaders resolves the copied object's retention: explicit
// copy-request lock headers win, then the destination bucket's default, and
// the source's own retention never carries over.
func (s3a *S3ApiServer) applyCopyObjectLockHeaders(r *http.Request, dstBucket, dstObject string, dstEntry *filer_pb.Entry) s3err.ErrorCode {
	objectLockEnabled, lockErr := s3a.isObjectLockEnabled(dstBucket)
	if lockErr != nil && !errors.Is(lockErr, filer_pb.ErrNotFound) {
		glog.Errorf("CopyObjectHandler: failed to check object lock for bucket %s: %v", dstBucket, lockErr)
		return s3err.ErrInternalError
	}
	if validationErr := s3a.validateObjectLockHeaders(r, dstBucket, dstObject, objectLockEnabled); validationErr != nil {
		glog.V(2).Infof("CopyObjectHandler: object lock header validation failed for %s/%s: %v", dstBucket, dstObject, validationErr)
		return mapValidationErrorToS3Error(validationErr)
	}
	if !objectLockEnabled {
		return s3err.ErrNone
	}
	if err := s3a.extractObjectLockMetadataFromRequest(r, dstEntry); err != nil {
		glog.Errorf("CopyObjectHandler: failed to extract object lock metadata for %s/%s: %v", dstBucket, dstObject, err)
		return mapValidationErrorToS3Error(err)
	}
	return s3err.ErrNone
}

// keepSymlink keeps the copy of a symlink a symlink to the same target. A copy
// takes its permission bits from the request, and a symlink made through a
// mount has no data, so without its type and target the copy would be an
// empty regular file. A directory, such as a prefix object promoted from a
// symlink, stays a directory.
func keepSymlink(dst, src *filer_pb.FuseAttributes) {
	if dst == nil || os.FileMode(dst.FileMode)&os.ModeDir != 0 || os.FileMode(src.GetFileMode())&os.ModeSymlink == 0 {
		return
	}
	dst.FileMode |= uint32(os.ModeSymlink)
	dst.SymlinkTarget = src.GetSymlinkTarget()
}

func cloneProtoEntry(entry *filer_pb.Entry) *filer_pb.Entry {
	if entry == nil {
		return nil
	}
	return proto.Clone(entry).(*filer_pb.Entry)
}

func copyEntryETag(entry *filer_pb.Entry) string {
	if entry == nil {
		return ""
	}
	return strings.Trim(objectETag(entry), `"`)
}

func copyEntryToTarget(dst, src *filer_pb.Entry) {
	dst.IsDirectory = src.IsDirectory
	dst.Attributes = src.Attributes
	dst.Extended = src.Extended
	dst.Chunks = src.Chunks
	dst.Content = src.Content
	dst.RemoteEntry = src.RemoteEntry
	dst.HardLinkId = src.HardLinkId
	dst.HardLinkCounter = src.HardLinkCounter
	dst.Quota = src.Quota
	dst.WormEnforcedAtTsNs = src.WormEnforcedAtTsNs
}

// errReplacedEntryChanged is a copy refused because the guard on the entry that it
// replaces no longer held.
var errReplacedEntryChanged = errors.New("replaced entry changed before the copy commit")

var errCopyVersionLookup = errors.New("look up destination version format before copy commit")

// finalizeCopyDestination commits the copy's destination entry on the key's
// write owner, or without an owner under the caller's object write lock. Unless
// versioning is suspended, cond must hold on the current object there, and so must
// guard. It returns the filer's stamp of the commit, 0 when the write path does not
// return one.
func (s3a *S3ApiServer) finalizeCopyDestination(ctx context.Context, owner pb.ServerAddress, dstBucket, dstObject, dstVersioningState string, dstEntry *filer_pb.Entry, cond *filer_pb.WriteCondition, guard replaceGuard) (versionId string, etag string, logTsNs int64, err error) {
	normalizedObject := s3_constants.NormalizeObjectKey(dstObject)
	dstPath := util.FullPath(fmt.Sprintf("%s/%s", s3a.bucketDir(dstBucket), normalizedObject))
	dstDir, dstName := dstPath.DirAndName()

	if dstEntry.Attributes == nil {
		dstEntry.Attributes = &filer_pb.FuseAttributes{}
	}
	if dstEntry.Extended == nil {
		dstEntry.Extended = make(map[string][]byte)
	}

	etag = copyEntryETag(dstEntry)

	switch dstVersioningState {
	case s3_constants.VersioningEnabled:
		useInvertedFormat, versionsEntry, err := s3a.lookupVersionIdFormat(dstBucket, normalizedObject)
		if err != nil {
			return "", "", 0, fmt.Errorf("%w: %w", errCopyVersionLookup, err)
		}
		versionId = generateVersionId(useInvertedFormat)
		glog.V(2).Infof("CopyObjectHandler: creating version %s for destination %s/%s", versionId, dstBucket, normalizedObject)

		dstEntry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
		dstEntry.Extended[s3_constants.ExtETagKey] = []byte(etag)

		versionFileName := s3a.getVersionFileName(versionId)
		versionObjectPath := normalizedObject + s3_constants.VersionsFolder + "/" + versionFileName

		// Only a transaction can check the version that is the latest, so a guard on it
		// needs one without an owner too, where a filer forwards it.
		if owner != "" || guard.current != nil {
			// One transaction writes the version file and makes it the latest. A
			// version committed since versionsEntry was read may order after this
			// one: the commit is refused then, and repeated with a new id. A
			// conditional copy never commits without that guard.
			versionsDir := string(dstPath) + s3_constants.VersionsFolder
			request, conditionKey, altKey := guard.inRequest(cond, versionsDir)
			for attempt := 1; ; attempt++ {
				versionEntry := &filer_pb.Entry{Name: s3a.getVersionFileName(versionId)}
				copyEntryToTarget(versionEntry, dstEntry)
				var latestGuard *filer_pb.WriteCondition
				if attempt <= maxLatestGuardAttempts {
					latestGuard = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
						Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: versionsEntry,
					}}}
				}
				resp, err := s3a.routedPut(ctx, owner, s3a.objectRouteKey(dstBucket, normalizedObject), string(dstPath), versionsDir+"/"+versionEntry.Name, versionEntry, request, conditionKey, altKey, altKey != "", latestGuard, versionsDir, []*filer_pb.ObjectMutation{
					s3a.latestPointerRecompute(dstBucket, normalizedObject, useInvertedFormat, "", true),
				})
				if owner == "" && status.Code(err) == codes.Unimplemented {
					break
				}
				if err != nil {
					return "", "", 0, err
				}
				if latestGuard != nil && resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && resp.FailedMutation != nil && *resp.FailedMutation == 0 {
					if cond != nil && attempt == maxLatestGuardAttempts {
						return "", "", 0, errLatestVersionChanged
					}
					if useInvertedFormat, versionsEntry, err = s3a.lookupVersionIdFormat(dstBucket, normalizedObject); err != nil {
						return "", "", 0, fmt.Errorf("%w: %w", errCopyVersionLookup, err)
					}
					versionId = generateVersionId(useInvertedFormat)
					dstEntry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
					continue
				}
				if err = routedPutError(resp); err != nil {
					if resp.FailedMutation != nil {
						// The version may be stored, and even be the latest one already.
						if _, code := s3a.routedDeleteSpecificVersion(owner, dstBucket, normalizedObject, versionId, false, false, false, nil); code != s3err.ErrNone {
							glog.Errorf("CopyObjectHandler: failed to rollback version %s for %s/%s after routed commit error: code %d", versionId, dstBucket, normalizedObject, code)
						}
					}
					return "", "", 0, fmt.Errorf("commit version %s of %s/%s: %w", versionId, dstBucket, normalizedObject, err)
				}
				return versionId, etag, resp.LogTsNs, nil
			}
		}

		if err = s3a.mkFile(ctx, s3a.bucketDir(dstBucket), versionObjectPath, dstEntry.Chunks, func(entry *filer_pb.Entry) {
			copyEntryToTarget(entry, dstEntry)
		}); err != nil {
			return "", "", 0, err
		}
		if err = s3a.updateLatestVersionInDirectory(ctx, dstBucket, normalizedObject, versionId, versionFileName, dstEntry); err != nil {
			if rollbackErr := s3a.rollbackCopyVersion(dstBucket, versionObjectPath); rollbackErr != nil {
				glog.Errorf("CopyObjectHandler: failed to rollback version %s for %s/%s after latest pointer update error: %v", versionId, dstBucket, normalizedObject, rollbackErr)
			}
			glog.Errorf("CopyObjectHandler: failed to update latest version in directory: %v", err)
			return "", "", 0, fmt.Errorf("update latest version metadata: %w", err)
		}

		return versionId, etag, logTsNs, nil

	case s3_constants.VersioningSuspended:
		cleanupVersioningMetadata(dstEntry.Extended)
		dstEntry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
		dstEntry.Extended[s3_constants.ExtETagKey] = []byte(etag)

		var finalize []*filer_pb.ObjectMutation
		if owner != "" {
			finalize = s3a.suspendedNullFinalize(dstBucket, normalizedObject)
		}
		// Without cond, which the gateway has checked on the current version.
		request, conditionKey, altKey := guard.inRequest(nil, "")
		if logTsNs, err = s3a.writeMultipartObject(ctx, owner, s3a.objectRouteKey(dstBucket, normalizedObject), dstDir, dstName, dstEntry.Chunks, func(entry *filer_pb.Entry) {
			copyEntryToTarget(entry, dstEntry)
		}, &uploadRemovalTxn{conditionKey: conditionKey, putCondition: guard.replaced}, request, altKey, finalize); err != nil {
			return "", "", 0, replacedEntryError(err)
		}

		// A routed write finalized in its transaction.
		if owner == "" {
			if err = s3a.finalizeSuspendedNullWrite(ctx, "", dstBucket, normalizedObject, s3_constants.ExtETagKey, etag); err != nil {
				glog.Warningf("CopyObjectHandler: failed to retire the null delete marker for %s/%s: %v", dstBucket, normalizedObject, err)
			}
		}

		return "", etag, logTsNs, nil

	default:
		cleanupVersioningMetadata(dstEntry.Extended)
		dstEntry.Extended[s3_constants.ExtETagKey] = []byte(etag)
		s3a.markNotVersion(normalizedObject, dstEntry)

		// Copy source reads resolve on the key's write owner, so a copy
		// destination must commit there too — a destination written to the
		// default filer is invisible to the next copy until replication.
		request, replaced := joinGuard(cond, guard.replaced)
		if logTsNs, err = s3a.writeMultipartObject(ctx, owner, s3a.objectRouteKey(dstBucket, normalizedObject), dstDir, dstName, dstEntry.Chunks, func(entry *filer_pb.Entry) {
			copyEntryToTarget(entry, dstEntry)
		}, &uploadRemovalTxn{putCondition: replaced}, request, "", nil); err != nil {
			return "", "", 0, replacedEntryError(err)
		}

		return "", etag, logTsNs, nil
	}
}

// replacedEntryError names the refused precondition of a PUT or a create for a copy,
// which has no upload directory.
func replacedEntryError(err error) error {
	if errors.Is(err, errUploadRemoved) || errors.Is(err, filer_pb.ErrPreconditionFailed) {
		return errReplacedEntryChanged
	}
	return err
}

func (s3a *S3ApiServer) rollbackCopyVersion(bucket, versionObjectPath string) error {
	versionDir, versionName := util.FullPath(fmt.Sprintf("%s/%s", s3a.bucketDir(bucket), versionObjectPath)).DirAndName()
	return s3a.rmObject(context.Background(), versionDir, versionName, true, false)
}

func (s3a *S3ApiServer) resolveCopySourceEntry(bucket, object, versionId, versioningState string) (*filer_pb.Entry, error) {
	normalizedObject := s3_constants.NormalizeObjectKey(object)

	if versionId != "" {
		return s3a.getSpecificObjectVersion(bucket, normalizedObject, versionId)
	}

	if versioningState == "" {
		// PUT commits on the key's owner, which can differ from this gateway's
		// current filer. Read there before peer metadata replication catches up.
		return s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
	}
	// In a suspended bucket too the object at the key's own path is the current one
	// only if it was written last: an earlier version can be newer than it.
	return s3a.getLatestObjectVersion(bucket, normalizedObject)
}

func mergeCopyMetadata(existing, updated map[string][]byte) map[string][]byte {
	merged := make(map[string][]byte, len(existing)+len(updated))
	for k, v := range existing {
		merged[k] = v
	}
	for k := range merged {
		if isManagedCopyMetadataKey(k) {
			delete(merged, k)
		}
	}
	for k, v := range updated {
		merged[k] = v
	}
	return merged
}

func isManagedCopyMetadataKey(key string) bool {
	switch key {
	case s3_constants.AmzStorageClass,
		s3_constants.AmzServerSideEncryption,
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
		s3_constants.AmzServerSideEncryptionContext,
		s3_constants.AmzServerSideEncryptionBucketKeyEnabled,
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
		s3_constants.AmzTagCount:
		return true
	}
	for _, h := range copyReplaceSystemHeaders {
		if strings.EqualFold(key, h) {
			return true
		}
	}
	// Match X-Amz-Meta-* / X-Amz-Tagging case-insensitively so legacy
	// non-canonical keys (written by non-S3 paths or older versions) are
	// still recognized as managed.
	return hasPrefixFold(key, s3_constants.AmzUserMetaPrefix) ||
		hasPrefixFold(key, s3_constants.AmzObjectTagging)
}

// authorizeCopySource enforces s3:GetObject on the CopyObject / UploadPartCopy
// source. The route's Auth middleware only verifies destination permissions
// because the request URL points at the destination; the source from the
// X-Amz-Copy-Source header must be authorized separately.
func (s3a *S3ApiServer) authorizeCopySource(r *http.Request, srcBucket, srcObject, srcVersionId string) s3err.ErrorCode {
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return s3err.ErrNone
	}
	var identity *Identity
	if id, ok := s3_constants.GetIdentityFromContext(r).(*Identity); ok {
		identity = id
	}
	return s3a.iam.AuthorizeCopySource(r, identity, srcBucket, srcObject, srcVersionId)
}

// authorizeCopiedSettings decides on a copy again with the tags, the metadata and the
// storage class that it takes from its source, which the Auth middleware does not know
// yet. It returns the request that policies see them in.
func (s3a *S3ApiServer) authorizeCopiedSettings(r *http.Request, bucket, object string, metadata map[string][]byte, replaceMeta, replaceTagging bool) (*http.Request, s3err.ErrorCode) {
	storageClass, errCode := s3a.objectStorageClass(r.Header, bucket)
	if errCode != s3err.ErrNone {
		return r, errCode
	}
	tags, copied := map[string]string{}, http.Header{}
	for k, v := range metadata {
		if key, ok := strings.CutPrefix(k, S3TAG_PREFIX); ok {
			if !replaceTagging {
				tags[key] = string(v)
			}
		} else if strings.HasPrefix(k, s3_constants.AmzUserMetaPrefix) && !replaceMeta || k == s3_constants.AmzStorageClass && storageClass == "" {
			copied[k] = []string{string(v)}
		}
	}
	if len(tags) == 0 && len(copied) == 0 {
		return r, s3err.ErrNone
	}
	ctx := policy_engine.WithCopiedHeaders(r.Context(), copied)
	if len(tags) > 0 {
		ctx = policy_engine.WithRequestObjectTags(ctx, tags)
	}
	r = r.WithContext(ctx)
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return r, s3err.ErrNone
	}
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity == nil {
		return r, s3err.ErrAccessDenied
	}
	return r, s3a.iam.authorizeRequest(r, identity, s3_constants.ACTION_WRITE)
}

func (s3a *S3ApiServer) canUseMetadataOnlySelfCopy(entry *filer_pb.Entry, r *http.Request, bucket, object string) bool {
	// The age of an object starts again with a copy, but that of its chunks does
	// not: with a TTL they would be gone before the object is.
	if entry.GetAttributes().GetTtlSec() > 0 && len(entry.GetChunks()) > 0 {
		return false
	}
	state := s3a.selfCopyEncryptionState(entry, r, bucket, object)
	strategy, err := determineEntryCopyStrategy(state, entry, r)
	if err != nil || strategy != CopyStrategyDirect {
		return false
	}
	if !state.IsTargetEncrypted() || !filer.HasChunkManifest(entry.GetChunks()) {
		return true
	}
	// Only the chunks in the manifests tell whether all are encrypted alike.
	// The copy that moves the data reports a manifest that cannot be read.
	flat := &filer_pb.Entry{Chunks: entry.Chunks}
	if _, err := s3a.flattenManifestChunks(r.Context(), flat); err != nil {
		glog.Warningf("self-copy of %s/%s: resolve chunk manifests: %v", bucket, object, err)
		return false
	}
	return !hasMixedSSEChunks(flat)
}

// selfCopyKeepsEncryption reports whether the object is encrypted after a copy
// onto itself as it is before. Its plain chunks may still have to be encrypted.
func (s3a *S3ApiServer) selfCopyKeepsEncryption(entry *filer_pb.Entry, r *http.Request, bucket, object string) bool {
	strategy, err := DetermineUnifiedCopyStrategy(s3a.selfCopyEncryptionState(entry, r, bucket, object), entry.Extended, r)
	return err == nil && strategy == CopyStrategyDirect
}

func (s3a *S3ApiServer) selfCopyEncryptionState(entry *filer_pb.Entry, r *http.Request, bucket, object string) *EncryptionState {
	path := fmt.Sprintf("%s/%s", s3a.bucketDir(bucket), s3_constants.NormalizeObjectKey(object))
	state := DetectEncryptionStateWithEntry(entry, r, path, path)
	s3a.applyCopyBucketDefaultEncryption(state, bucket)
	return state
}

type CopyPartResult struct {
	LastModified time.Time `xml:"LastModified"`
	ETag         string    `xml:"ETag"`
	ChecksumResult
}

// MarshalXML writes LastModified in the S3 timestamp format (see xsdDateTime)
// instead of encoding/xml's RFC 3339 with trimmed fractional seconds.
func (r CopyPartResult) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	type T CopyPartResult
	var layout struct {
		*T
		LastModified xsdDateTime `xml:"LastModified"`
	}
	layout.T = (*T)(&r)
	layout.LastModified = xsdDateTime(r.LastModified)
	return e.EncodeElement(layout, start)
}

func buildCopyPartResult(etag string, lastModified time.Time, metadata SSEResponseMetadata) CopyPartResult {
	result := CopyPartResult{
		ETag:         quoteETag(etag),
		LastModified: lastModified,
	}
	result.SetChecksum(metadata.ChecksumHeaderName, metadata.ChecksumValue)
	return result
}

// copyPartLocation returns the destination directory and filename for a
// server-side copy part. Each copy is a new attempt of the part, named like an
// UploadPart; completion and abort free the attempts they do not use.
func (s3a *S3ApiServer) copyPartLocation(dstBucket, uploadID string, partID int) (uploadDir, partName string) {
	uploadDir = s3a.genUploadsFolder(dstBucket) + "/" + uploadID
	partName = path.Base(s3a.genPartUploadPath(dstBucket, uploadID, partID))
	return
}

func (s3a *S3ApiServer) CopyObjectPartHandler(w http.ResponseWriter, r *http.Request) {
	t := time.Now().UTC().Truncate(time.Millisecond)
	// https://docs.aws.amazon.com/AmazonS3/latest/dev/CopyingObjctsUsingRESTMPUapi.html
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html
	if writeOffsetRequested(r) {
		s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
		return
	}
	dstBucket, dstObject := s3_constants.GetBucketAndObject(r)

	// Copy source path.
	rawCopySource := r.Header.Get("X-Amz-Copy-Source")

	glog.V(4).Infof("CopyObjectPart: Raw copy source header=%q", rawCopySource)

	if _, sourceQuery, _ := strings.Cut(rawCopySource, "?"); sourceQuery != "" {
		if query, _ := url.ParseQuery(sourceQuery); namesEmptyVersion(query) {
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidArgument, emptyVersionMessage)
			return
		}
	}
	srcBucket, srcObject, srcVersionId := s3_constants.ParseCopySource(rawCopySource)

	glog.V(4).Infof("CopyObjectPart: Parsed srcBucket=%q, srcObject=%q, srcVersionId=%q",
		srcBucket, srcObject, srcVersionId)

	if err := s3a.validateTableBucketObjectPath(dstBucket, dstObject); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	// Validate the copy source as CopyObject does.
	if err := validateCopySource(rawCopySource, srcBucket, srcObject, srcVersionId); err != nil {
		glog.V(2).Infof("CopyObjectPartHandler validation error: %v", err)
		s3err.WriteErrorResponse(w, r, MapCopyValidationError(err))
		return
	}

	// UploadPartCopy requires s3:GetObject on the source. The Auth middleware
	// only verified s3:PutObject (s3:UploadPart) on the destination.
	if errCode := s3a.authorizeCopySource(r, srcBucket, srcObject, srcVersionId); errCode != s3err.ErrNone {
		recheck := s3a.recheckPolicyForKeyWithLookup(r, http.MethodGet, srcBucket, srcObject, srcVersionId, string(s3_constants.ACTION_READ), "CopyObjectPartHandler")
		if errCode = recheckedErrorCode(errCode, recheck); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}
	// After the authorization, as the answer tells what kind of bucket the source is.
	if srcBucket != dstBucket {
		if err := s3a.validateTableBucketObjectPath(srcBucket, srcObject); err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
			return
		}
	}

	partIDString := r.URL.Query().Get("partNumber")
	uploadID := r.URL.Query().Get("uploadId")

	partID, err := strconv.Atoi(partIDString)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPart)
		return
	}

	// Check if the upload ID is valid
	err = s3a.checkUploadId(dstObject, uploadID)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchUpload)
		return
	}

	glog.V(3).Infof("CopyObjectPartHandler %s %s => %s part %d upload %s", srcBucket, srcObject, dstBucket, partID, uploadID)

	// check partID with maximum part ID for multipart objects
	if partID > s3_constants.MaxS3MultipartParts {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPart)
		return
	}
	if partID < 1 {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidPart)
		return
	}

	// Get detailed versioning state for source bucket
	srcVersioningState, err := s3a.getVersioningState(srcBucket)
	if err != nil {
		glog.Errorf("Error checking versioning state for source bucket %s: %v", srcBucket, err)
		// A missing source bucket is NoSuchBucket like AWS; a store error must
		// stay retryable, matching the destination-bucket lookup.
		if errors.Is(err, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	// Share CopyObject's source routing and version resolution.
	entry, err := s3a.resolveCopySourceEntry(srcBucket, srcObject, srcVersionId, srcVersioningState)
	entry = prefixObjectSource(entry, srcObject)
	if errCode := s3a.copySourceErrorCode(srcBucket, srcObject, srcVersionId, entry, err); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if errCode := s3a.recheckCopySourcePolicy(r, srcBucket, srcObject, srcVersionId, entry.Extended, "CopyObjectPartHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	copySourceVersionId := resolveCopySourceVersionId(srcVersionId, srcVersioningState, entry)

	// A remote-only source is filled after the keep-alive is armed: on a cell
	// whose disk is a cache that fill is the slow part of the copy. Its
	// manifests and source conditions are resolved on the filled entry, as
	// they always were; everything else is checked first. Source conditions
	// keep their own status, so with them the fill comes first.
	remoteOnly := entry.IsInRemoteOnly()
	if remoteOnly && hasCopySourceConditions(r.Header) {
		cachedEntry, errCode := s3a.fillCopySource(r, entry, srcBucket, srcObject, srcVersionId, "CopyObjectPartHandler")
		if errCode != s3err.ErrNone {
			w.Header().Set("Retry-After", "5")
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		entry, remoteOnly = cachedEntry, false
	}
	if !remoteOnly {
		// per-chunk part-copy needs a flat source; resolved manifests stay with the source
		if _, err := s3a.flattenManifestChunks(r.Context(), entry); err != nil {
			glog.Errorf("CopyObjectPartHandler: resolve source manifest chunks %s/%s: %v", srcBucket, srcObject, err)
			s3err.WriteErrorResponse(w, r, manifestResolveErrorCode(err))
			return
		}

		// Validate conditional copy headers
		if err := s3a.validateConditionalCopyHeaders(r, entry); err != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, err)
			return
		}
	}

	// Handle range header if present. An unfilled remote-only source's local
	// attributes can be stale; its size is the remote object's, the bytes the
	// fill brings in.
	rangeHeader := r.Header.Get("x-amz-copy-source-range")
	var startOffset, endOffset int64
	copySize := int64(filer.FileSize(entry))
	if remoteOnly {
		copySize = entry.GetRemoteEntry().GetRemoteSize()
	}
	if rangeHeader != "" {
		startOffset, endOffset, err = parseRangeHeader(rangeHeader, copySize)
		if err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRange)
			return
		}
		copySize = endOffset - startOffset + 1
	}
	if copySize > s3_constants.S3MaxPartSize {
		s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
		return
	}

	// Fetch the destination upload entry to determine whether the multipart
	// upload was created with SSE configured. If either side has SSE, the
	// fast raw-byte chunk copy below would leave destination chunks tagged
	// inconsistently with the bytes on disk and trigger #8908's deterministic
	// byte corruption on GET. Re-encrypt the source bytes in that case so
	// destination chunks come out properly tagged.
	//
	// checkUploadId above only verifies that the uploadID's hash prefix
	// matches dstObject; it does NOT prove the upload directory exists.
	// Treat a missing upload entry as NoSuchUpload — falling through with
	// uploadEntry=nil would silently skip the SSE check on the destination
	// side and could send a plain-source copy through the raw-byte fast
	// path even though the destination's encryption state is unknown.
	uploadEntry, uploadEntryErr := s3a.uploadFiler(dstBucket, dstObject).getEntry(s3a.genUploadsFolder(dstBucket), uploadID)
	if uploadEntryErr != nil {
		if errors.Is(uploadEntryErr, filer_pb.ErrNotFound) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchUpload)
			return
		}
		glog.Errorf("CopyObjectPartHandler: failed to fetch upload entry for %s/%s uploadID=%s: %v",
			dstBucket, dstObject, uploadID, uploadEntryErr)
		// Distinguish transient from permanent errors: gRPC Unavailable
		// (filer briefly unreachable, leader election in flight, etc.) and
		// DeadlineExceeded both indicate the client should retry rather than
		// give up. Map them to 503 ServiceUnavailable; everything else stays
		// as 500 InternalError.
		if isTransientFilerError(uploadEntryErr) {
			s3err.WriteErrorResponse(w, r, s3err.ErrServiceUnavailable)
			return
		}
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if errCode := checkPartEncryption(r, uploadEntry); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	// An SSE-C source needs its own key, as for CopyObject.
	if IsSSECEncrypted(entry.Extended) {
		if err := validateSSECCopyRequirements(entry.Extended, r.Header); err != nil {
			s3err.WriteErrorResponse(w, r, MapCopyValidationError(err))
			return
		}
	}

	// Everything the request alone decides is validated; a long copy keeps
	// the connection alive from here, as CopyObject does (#2705). A part
	// copy that answers x-amz-server-side-encryption* headers learns them
	// only once the part is written, so it keeps the single answer sent at
	// the end rather than lose them. A checksum needs no such care: it is in
	// the CopyPartResult body too, which is where AWS puts it.
	keepAlive := startCopyKeepAlive(w, r, !partCopyAnswersSSEHeaders(r, uploadEntry), copySourceVersionHeader(copySourceVersionId), nil)
	defer keepAlive.halt()

	// Cache remote-only sources before copying; the part-copy paths below
	// iterate entry.GetChunks() and would otherwise produce an empty part.
	if remoteOnly {
		cachedEntry, errCode := s3a.fillCopySource(r, entry, srcBucket, srcObject, srcVersionId, "CopyObjectPartHandler")
		if errCode != s3err.ErrNone {
			keepAlive.writeErrorHeaders(errCode, func(h http.Header) { h.Set("Retry-After", "5") })
			return
		}
		entry = cachedEntry
		if _, err := s3a.flattenManifestChunks(r.Context(), entry); err != nil {
			glog.Errorf("CopyObjectPartHandler: resolve source manifest chunks %s/%s: %v", srcBucket, srcObject, err)
			keepAlive.writeError(manifestResolveErrorCode(err))
			return
		}
		if err := s3a.validateConditionalCopyHeaders(r, entry); err != s3err.ErrNone {
			keepAlive.writeError(err)
			return
		}
	}

	if rangeHeader == "" {
		startOffset = 0
		if entry.Attributes.FileSize == 0 {
			endOffset = -1 // For zero-size files, use -1 as endOffset
		} else {
			endOffset = int64(entry.Attributes.FileSize) - 1
		}
		// The fill above can have brought in a larger object.
		if endOffset >= s3_constants.S3MaxPartSize {
			keepAlive.writeError(s3err.ErrEntityTooLarge)
			return
		}
	}

	publishPartCopied := func(etag string, size, logTsNs int64) {
		s3a.publishObjectEvent(r, s3notification.Event{
			Name: s3notification.EventMultipartUploadPartCopied, Bucket: dstBucket, Key: dstObject, LogTsNs: logTsNs,
			UploadID: uploadID, PartNumber: int32(partID), PartSize: size, PartETag: etag,
		})
	}
	// Inline-Content sources have no chunks for the raw-byte path to copy;
	// the plaintext stream serves their range instead.
	if uploadEntryHasSSE(uploadEntry) || sourceEntryIsEncrypted(entry) || uploadEntryHasChecksum(uploadEntry) || len(entry.Content) > 0 {
		r, commit := withObjectCommit(r)
		etag, sseMetadata, errCode := copyPartReencrypt(s3a, r, entry, startOffset, endOffset, dstBucket, dstObject, uploadID, partID, uploadEntry)
		if errCode != s3err.ErrNone {
			keepAlive.writeError(errCode)
			return
		}
		// the copy above re-creates a directory an abort removed mid-copy
		if code := s3a.uploadStillOpen(dstBucket, dstObject, uploadID); code != s3err.ErrNone {
			keepAlive.writeError(code)
			return
		}
		logTsNs, size := commit.noted()
		publishPartCopied(etag, size, logTsNs)
		keepAlive.writeSuccess(func() {
			setEtag(w, etag)
			// Mirror PutObjectPartHandler: write x-amz-server-side-encryption /
			// x-amz-server-side-encryption-aws-kms-key-id headers on the response
			// so clients can see the destination's encryption state.
			s3a.setSSEResponseHeaders(w, r, sseMetadata)
		}, buildCopyPartResult(etag, t, sseMetadata))
		return
	}

	// Fast path: neither source nor destination has SSE. Raw byte copy is
	// safe, since the bytes on disk are plaintext on both sides.

	// Create new entry for the part
	// Calculate part size, avoiding underflow for invalid ranges
	partSize := uint64(0)
	if endOffset >= startOffset {
		partSize = uint64(endOffset - startOffset + 1)
	}

	dstEntry := &filer_pb.Entry{
		Attributes: &filer_pb.FuseAttributes{
			FileSize: partSize,
			Mtime:    t.Unix(),
			Crtime:   t.Unix(),
			Mime:     entry.Attributes.Mime,
			FileMode: s3a.resolveFileMode(r),
			Uid:      filer_pb.OS_UID,
			Gid:      filer_pb.OS_GID,
		},
		Extended: make(map[string][]byte),
	}

	uploadDir, partName := s3a.copyPartLocation(dstBucket, uploadID, partID)

	// The copied part entry lives under the destination bucket's .uploads
	// folder, but its bytes become the object, so assign destination volumes
	// against the destination object's filer path: that is the path filer.conf
	// storage rules and the bucket-to-collection mapping are written for.
	// r.URL.Path is the S3 request URI (e.g. /bucket/key), not a filer path, so
	// passing it would skip the mapping and route the copied bytes to the
	// default collection.
	dstAssignPath := s3a.toFilerPath(dstBucket, dstObject)

	// Handle zero-size files or empty ranges
	if entry.Attributes.FileSize == 0 || endOffset < startOffset {
		// For zero-size files or invalid ranges, create an empty part with size 0
		dstEntry.Attributes.FileSize = 0
		dstEntry.Chunks = nil
		dstEntry.Attributes.Md5 = util.Md5(nil)
	} else {
		// Copy chunks that overlap with the range
		dstChunks, partMd5, err := copyPartData(s3a, r.Context(), entry, startOffset, endOffset, dstAssignPath)
		if err != nil {
			if errors.Is(err, errCopyAbandoned) {
				glog.V(1).Infof("CopyObjectPartHandler: copy stopped, client gone: %v", err)
			} else {
				glog.Errorf("CopyObjectPartHandler copy chunks error: %v", err)
			}
			keepAlive.writeError(s3a.mapCopyErrorToS3Error(err))
			return
		}
		dstEntry.Chunks = dstChunks
		dstEntry.Attributes.Md5 = partMd5
	}

	// Mirror putToFiler: the part entry carries the MD5 of its bytes so
	// CopyPartResult, ListParts and complete's composite ETag all describe
	// the copied range rather than the source chunks.
	if len(dstEntry.Attributes.Md5) > 0 {
		dstEntry.Extended[s3_constants.ExtETagKey] = []byte(fmt.Sprintf("%x", dstEntry.Attributes.Md5))
	}

	upload := s3a.uploadFiler(dstBucket, dstObject)
	if err := upload.mkFile(context.WithoutCancel(r.Context()), uploadDir, partName, dstEntry.Chunks, func(entry *filer_pb.Entry) {
		entry.Attributes = dstEntry.Attributes
		entry.Extended = dstEntry.Extended
	}); errors.Is(err, filer_pb.ErrBucketDeleted) {
		s3a.deleteCopiedChunks(dstEntry.Chunks)
		keepAlive.writeError(s3err.ErrNoSuchBucket)
		return
	} else if err != nil {
		keepAlive.writeError(s3err.ErrInternalError)
		return
	}

	// the copy above re-creates a directory an abort removed mid-copy
	if code := s3a.uploadStillOpen(dstBucket, dstObject, uploadID); code != s3err.ErrNone {
		keepAlive.writeError(code)
		return
	}

	// Calculate ETag for the part
	etag := copyEntryETag(dstEntry)
	// mkFile returns no filer stamp, so the event takes the gateway's clock
	publishPartCopied(etag, int64(dstEntry.Attributes.FileSize), 0)
	keepAlive.writeSuccess(func() { setEtag(w, etag) }, buildCopyPartResult(etag, t, SSEResponseMetadata{}))
}

// resolveCopySourceVersionId reports which source version a copy read: an
// explicit versionId or the entry's recorded id, defaulting to "null" when the
// source bucket is versioning-configured — a regular-path object there is the
// null version, mirroring the GET path. Unversioned sources report no version.
func resolveCopySourceVersionId(requested, versioningState string, entry *filer_pb.Entry) string {
	if v := resolvedSourceVersionId(requested, entry); v != "" {
		return v
	}
	if versioningState != "" {
		return "null"
	}
	return ""
}

// setCopySourceVersionId reports which source version a copy read, as AWS does —
// the null version is a real version id and is echoed like any other.
func setCopySourceVersionId(w http.ResponseWriter, versionId string) {
	copySourceVersionHeader(versionId)(w.Header())
}

func replaceDirective(reqHeader http.Header) (replaceMeta, replaceTagging bool) {
	return reqHeader.Get(s3_constants.AmzUserMetaDirective) == DirectiveReplace, reqHeader.Get(s3_constants.AmzObjectTaggingDirective) == DirectiveReplace
}

func processMetadataBytes(reqHeader http.Header, existing map[string][]byte, replaceMeta, replaceTagging bool) (metadata map[string][]byte, err error) {
	metadata = make(map[string][]byte)

	if sc := existing[s3_constants.AmzStorageClass]; len(sc) > 0 {
		metadata[s3_constants.AmzStorageClass] = sc
	}
	if sc := reqHeader.Get(s3_constants.AmzStorageClass); len(sc) > 0 {
		metadata[s3_constants.AmzStorageClass] = []byte(sc)
	}

	// Handle destination SSE headers from the request when present.
	if sseAlgorithm := reqHeader.Get(s3_constants.AmzServerSideEncryption); sseAlgorithm != "" {
		metadata[s3_constants.AmzServerSideEncryption] = []byte(sseAlgorithm)

		if sseAlgorithm == s3_constants.SSEAlgorithmKMS {
			// KMS Key ID (optional - can use default key)
			if kmsKeyID := reqHeader.Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId); kmsKeyID != "" {
				metadata[s3_constants.AmzServerSideEncryptionAwsKmsKeyId] = []byte(kmsKeyID)
			}

			// Encryption Context (optional)
			if encryptionContext := reqHeader.Get(s3_constants.AmzServerSideEncryptionContext); encryptionContext != "" {
				metadata[s3_constants.AmzServerSideEncryptionContext] = []byte(encryptionContext)
			}

			// Bucket Key Enabled (optional)
			if bucketKeyEnabled := reqHeader.Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled); bucketKeyEnabled != "" {
				metadata[s3_constants.AmzServerSideEncryptionBucketKeyEnabled] = []byte(bucketKeyEnabled)
			}
		}
	} else {
		// If not explicitly setting SSE, preserve existing SSE headers from source
		for _, sseHeader := range []string{
			s3_constants.AmzServerSideEncryption,
			s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
			s3_constants.AmzServerSideEncryptionContext,
			s3_constants.AmzServerSideEncryptionBucketKeyEnabled,
		} {
			if existingValue, exists := existing[sseHeader]; exists {
				metadata[sseHeader] = existingValue
			}
		}
	}

	// Handle SSE-C headers - these are always processed from request headers if present
	if sseCustomerAlgorithm := reqHeader.Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm); sseCustomerAlgorithm != "" {
		metadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte(sseCustomerAlgorithm)

		if sseCustomerKeyMD5 := reqHeader.Get(s3_constants.AmzServerSideEncryptionCustomerKeyMD5); sseCustomerKeyMD5 != "" {
			metadata[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(sseCustomerKeyMD5)
		}
	} else {
		// If not explicitly setting SSE-C, preserve existing SSE-C headers from source
		for _, ssecHeader := range []string{
			s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
			s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
		} {
			if existingValue, exists := existing[ssecHeader]; exists {
				metadata[ssecHeader] = existingValue
			}
		}
	}

	if replaceMeta {
		for header, values := range reqHeader {
			if strings.HasPrefix(header, s3_constants.AmzUserMetaPrefix) {
				// Go's HTTP server canonicalizes headers (e.g., x-amz-meta-foo → X-Amz-Meta-Foo)
				// We store them as they come in (after canonicalization) to preserve the user's intent
				for _, value := range values {
					metadata[header] = []byte(value)
				}
			}
		}
		for _, h := range copyReplaceSystemHeaders {
			v := reqHeader.Get(h)
			if h == "Content-Encoding" {
				v = storedContentEncoding(reqHeader.Values(h))
			}
			if v != "" {
				metadata[h] = []byte(v)
			}
		}
	} else {
		// Two-pass copy keeps the result deterministic when both the
		// canonical and a legacy-cased variant of the same header live on
		// the source: canonical always wins, legacy only fills holes.
		for _, h := range copyReplaceSystemHeaders {
			if v, ok := existing[h]; ok {
				metadata[h] = v
			}
		}
		for k, v := range existing {
			for _, h := range copyReplaceSystemHeaders {
				if k == h {
					continue
				}
				if !strings.EqualFold(k, h) {
					continue
				}
				if _, present := metadata[h]; present {
					continue
				}
				metadata[h] = v
			}
		}
		// Copy existing metadata as-is
		// Note: Metadata should already be normalized during storage (X-Amz-Meta-*),
		// but we handle legacy non-canonical formats for backward compatibility
		for k, v := range existing {
			if strings.HasPrefix(k, s3_constants.AmzUserMetaPrefix) {
				// Already in canonical format
				metadata[k] = v
			} else if len(k) >= 11 && strings.EqualFold(k[:11], "x-amz-meta-") {
				// Backward compatibility: migrate old non-canonical format to canonical format
				// This ensures gradual migration of metadata to consistent format
				suffix := k[11:] // Extract suffix after "x-amz-meta-"
				canonicalKey := s3_constants.AmzUserMetaPrefix + suffix

				if glog.V(3) {
					glog.Infof("Migrating legacy user metadata key %q to canonical format %q during copy", k, canonicalKey)
				}

				// Check for collision with canonical key
				if _, exists := metadata[canonicalKey]; exists {
					glog.Warningf("User metadata key collision during copy migration: canonical key %q already exists, skipping legacy key %q", canonicalKey, k)
				} else {
					metadata[canonicalKey] = v
				}
			}
		}
	}
	if replaceTagging {
		if tags := reqHeader.Get(s3_constants.AmzObjectTagging); tags != "" {
			parsedTags, err := parseTagsHeader(tags)
			if err != nil {
				return nil, err
			}
			err = ValidateTags(parsedTags)
			if err != nil {
				return nil, err
			}
			for k, v := range parsedTags {
				metadata[s3_constants.AmzObjectTagging+"-"+k] = []byte(v)
			}
		}
	} else {
		// Two passes: canonical exact-prefix wins; legacy variants only
		// fill in keys that no canonical entry already provided. Keeps
		// the result deterministic when both variants coexist on the
		// source.
		prefixLen := len(s3_constants.AmzObjectTagging)
		for k, v := range existing {
			if strings.HasPrefix(k, s3_constants.AmzObjectTagging) {
				metadata[k] = v
			}
		}
		for k, v := range existing {
			if strings.HasPrefix(k, s3_constants.AmzObjectTagging) {
				continue
			}
			if !hasPrefixFold(k, s3_constants.AmzObjectTagging) {
				continue
			}
			canonicalKey := s3_constants.AmzObjectTagging + k[prefixLen:]
			if _, present := metadata[canonicalKey]; present {
				continue
			}
			metadata[canonicalKey] = v
		}
		delete(metadata, s3_constants.AmzTagCount)
	}

	return
}

// copyChunks replicates chunks from source entry to destination entry
func (s3a *S3ApiServer) copyChunks(ctx context.Context, entry *filer_pb.Entry, dstPath string) ([]*filer_pb.FileChunk, error) {
	chunks := entry.GetChunks()
	return s3a.copyChunksConcurrently(ctx, len(chunks), func(i int) (*filer_pb.FileChunk, error) {
		if !canStreamCopyChunk(chunks[i]) {
			release, err := s3a.holdCopyBuffer(ctx, int64(chunks[i].Size))
			defer release()
			if err != nil {
				return nil, err
			}
		}
		return s3a.copySingleChunk(chunks[i], dstPath)
	})
}

// keepChunkPrecedence makes dstChunks, the copies of srcChunks in the same
// order, resolve overlaps the way the source does. Reads resolve them by
// ModifiedTsNs, and the copies were stamped as they were made, in any order.
// They keep times of now, by which volume.fsck spares a chunk that no entry
// holds yet.
func keepChunkPrecedence(dstChunks, srcChunks []*filer_pb.FileChunk) {
	order := make([]int, len(dstChunks))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return cmp.Compare(srcChunks[a].ModifiedTsNs, srcChunks[b].ModifiedTsNs)
	})
	now := time.Now().UnixNano()
	for rank, i := range order {
		dstChunks[i].ModifiedTsNs = now + int64(rank)
	}
}

// copySingleChunk copies a single chunk from source to destination, preserving
// the source's SSE tagging (the same-key copy fast path reuses the source
// ciphertext as-is, so the destination chunk must keep the source's SSE_C /
// SSE_KMS / SSE_S3 metadata or the read path will not decrypt — see #9281).
func (s3a *S3ApiServer) copySingleChunk(chunk *filer_pb.FileChunk, dstPath string) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunkPreservingSSE(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, err
	}

	// Stream the chunk through io.Pipe when no in-transit transformation is
	// required; this holds only ~32 KiB per copy in flight, vs. the
	// chunk-sized buffers the buffered path needs. isFullChunk=true asks
	// the source volume for compressed bytes, so a gzipped chunk is
	// forwarded to the destination without anyone having to decompress.
	if canStreamCopyChunk(chunk) {
		// The stream cannot be replayed: another volume gets the source read again.
		if err := s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, chunk.Size, func(target *filer_pb.AssignVolumeResponse) error {
			return s3a.streamCopyChunkRange(context.Background(), srcUrls, fileId, 0, int64(chunk.Size), true /*isFullChunk*/, target, nil, dstPath)
		}); err != nil {
			return nil, fmt.Errorf("stream chunk: %w", err)
		}
		return dstChunk, nil
	}

	// SSE / per-chunk-cipher: bytes need to be transformed in transit, so
	// download into a buffer first.
	chunkData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download chunk data: %w", err)
	}

	if err := s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, chunk.Size, func(target *filer_pb.AssignVolumeResponse) error {
		return s3a.uploadChunkData(chunkData, target, chunk.IsCompressed, copiedChunkContentLocation(chunk, dstPath))
	}); err != nil {
		return nil, fmt.Errorf("upload chunk data: %w", err)
	}

	return dstChunk, nil
}

// copySingleChunkForRange copies a portion of a chunk for range operations
func (s3a *S3ApiServer) copySingleChunkForRange(originalChunk, rangeChunk *filer_pb.FileChunk, rangeStart, rangeEnd int64, dstPath string) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(rangeChunk, rangeChunk.Offset, rangeChunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := originalChunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, rangeChunk.Size)
	if err != nil {
		return nil, err
	}

	// Calculate the portion of the original chunk that we need to copy
	chunkStart := originalChunk.Offset
	overlapStart := max(rangeStart, chunkStart)
	offsetInChunk := overlapStart - chunkStart

	// Stream the byte range through io.Pipe when there's no in-transit
	// transformation required (see canStreamCopyChunk for the eligibility
	// rules); this is the dominant path for Harbor-style multipart
	// assemble loads, which use UploadPartCopy with a CopySourceRange.
	//
	// When the requested range happens to cover the entire source chunk
	// exactly, switch to the full-chunk fetch mode: that asks the source
	// volume for compressed bytes (Accept-Encoding: gzip) and forwards
	// them as-is, avoiding the volume-side decompression that a Range
	// fetch on a gzipped chunk would otherwise pay. Harbor's typical
	// part-size = chunk-size assemble pattern hits this branch.
	if canStreamCopyChunk(originalChunk) {
		isFullChunk := offsetInChunk == 0 && rangeChunk.Size == originalChunk.Size
		// A partial range stores different bytes than the source chunk, so
		// its ETag has to be recomputed; a whole-chunk copy reuses it.
		var digest hash.Hash
		if err := s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, rangeChunk.Size, func(target *filer_pb.AssignVolumeResponse) error {
			// another volume gets the range read again, into a fresh digest
			if !isFullChunk {
				digest = util.NewMd5()
			}
			return s3a.streamCopyChunkRange(context.Background(), srcUrls, fileId, offsetInChunk, int64(rangeChunk.Size), isFullChunk, target, digest, dstPath)
		}); err != nil {
			return nil, fmt.Errorf("stream chunk range: %w", err)
		}
		if digest != nil {
			dstChunk.ETag = base64.StdEncoding.EncodeToString(digest.Sum(nil))
			// The range fetch returns raw bytes and the destination stores
			// them uncompressed, so the source chunk's gzip flag must not
			// carry over onto a partial copy.
			dstChunk.IsCompressed = false
		}
		return dstChunk, nil
	}

	// Download and upload the chunk portion
	chunkData, err := s3a.downloadChunkData(srcUrls, fileId, offsetInChunk, int64(rangeChunk.Size), originalChunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download chunk range data: %w", err)
	}

	if err := s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, rangeChunk.Size, func(target *filer_pb.AssignVolumeResponse) error {
		return s3a.uploadChunkData(chunkData, target, originalChunk.IsCompressed, copiedChunkContentLocation(originalChunk, dstPath))
	}); err != nil {
		return nil, fmt.Errorf("upload chunk range data: %w", err)
	}

	return dstChunk, nil
}

// assignNewVolume assigns a new volume for the chunk. The collection is passed
// explicitly, like PutObject, so a copy does not depend on the filer's rule
// precedence to resolve the destination bucket's collection.
func (s3a *S3ApiServer) assignNewVolume(dstPath string, expectedDataSize uint64) (*filer_pb.AssignVolumeResponse, error) {
	collection := s3a.collectionForCopyPath(dstPath)
	var assignResult *filer_pb.AssignVolumeResponse
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.AssignVolume(context.Background(), &filer_pb.AssignVolumeRequest{
			Count:            1,
			Replication:      "",
			Collection:       collection,
			DiskType:         "",
			DataCenter:       s3a.option.DataCenter,
			Path:             dstPath,
			ExpectedDataSize: expectedDataSize,
		})
		if err != nil {
			return assignVolumeError(err)
		}
		if err := filer_pb.AssignVolumeResponseError(resp); err != nil {
			return assignVolumeError(err)
		}
		assignResult = resp
		return nil
	})
	if err != nil {
		return nil, err
	}
	return assignResult, nil
}

// parseRangeHeader parses the x-amz-copy-source-range header against a source of
// fileSize bytes. Unlike a GET, a part copy does not clamp: a range reaching past
// the source is unsatisfiable, and copying it would pad the part with zeros.
func parseRangeHeader(rangeHeader string, fileSize int64) (startOffset, endOffset int64, err error) {
	// Remove "bytes=" prefix if present
	rangeStr := strings.TrimPrefix(rangeHeader, "bytes=")
	parts := strings.Split(rangeStr, "-")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("invalid range format")
	}

	startOffset, err = strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid start offset: %w", err)
	}

	endOffset, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid end offset: %w", err)
	}

	if startOffset < 0 || endOffset < startOffset || endOffset >= fileSize {
		return 0, 0, fmt.Errorf("range %s is not satisfiable for a %d byte source", rangeHeader, fileSize)
	}

	return startOffset, endOffset, nil
}

// partMd5Result carries the whole-part MD5 the copiedRangeMd5 goroutine
// computes beside the per-chunk copies.
type partMd5Result struct {
	sum []byte
	err error
}

// copyChunksForRange copies chunks that overlap with the specified range and
// returns the MD5 of the copied bytes for the part entry's Attributes.Md5.
func (s3a *S3ApiServer) copyChunksForRange(ctx context.Context, entry *filer_pb.Entry, startOffset, endOffset int64, dstPath string) ([]*filer_pb.FileChunk, []byte, error) {
	var relevantChunks []*filer_pb.FileChunk
	var originalChunks []*filer_pb.FileChunk

	// Find chunks that overlap with the range
	for _, chunk := range entry.GetChunks() {
		chunkStart := chunk.Offset
		chunkEnd := chunk.Offset + int64(chunk.Size)

		// Check if chunk overlaps with the range
		if chunkStart < endOffset+1 && chunkEnd > startOffset {
			// Calculate the overlap
			overlapStart := max(startOffset, chunkStart)
			overlapEnd := min(endOffset+1, chunkEnd)

			// Create a new chunk with adjusted offset and size relative to the range
			newChunk := &filer_pb.FileChunk{
				FileId:       chunk.FileId,
				Offset:       overlapStart - startOffset, // Offset relative to the range start
				Size:         uint64(overlapEnd - overlapStart),
				ModifiedTsNs: time.Now().UnixNano(),
				ETag:         chunk.ETag,
				IsCompressed: chunk.IsCompressed,
				CipherKey:    chunk.CipherKey,
				Fid:          chunk.Fid,
			}
			relevantChunks = append(relevantChunks, newChunk)
			originalChunks = append(originalChunks, chunk)
		}
	}

	// The part's Attributes.Md5 must cover the copied range in byte order,
	// and md5 cannot combine per-chunk digests. A single chunk's own digest
	// is the answer only when it supplies the whole range; anything else —
	// several chunks, or gaps a sparse source zero-fills — needs an ordered
	// pass the concurrent copies cannot feed, so a second stream of the
	// source range hashes beside them.
	partSize := endOffset - startOffset + 1
	singleChunkCovers := len(relevantChunks) == 1 &&
		relevantChunks[0].Offset == 0 && int64(relevantChunks[0].Size) == partSize

	// Hashing stored data is done about when its copy is, which is kept once
	// every chunk is copied. A hole adds work of its own, which ends with the
	// client.
	var stored int64
	for _, chunk := range relevantChunks {
		stored += int64(chunk.Size)
	}
	md5Parent := ctx
	if stored >= partSize {
		md5Parent = context.WithoutCancel(ctx)
	}
	md5Ctx, cancelMd5 := context.WithCancel(md5Parent)
	defer cancelMd5()

	var partMd5 []byte
	var partMd5Ch chan partMd5Result
	switch {
	case singleChunkCovers:
		// resolved below from the copied chunk's own digest
	case len(entry.GetChunks()) == 0:
		// no chunks to read at all: the part is partSize zero bytes (the
		// stream helper returns empty for a chunkless entry, not zero-fill)
		h := util.NewMd5()
		if err := writeZeroBytes(ctx, h, partSize); err != nil {
			return nil, nil, cmp.Or(copyAbandoned(ctx), err)
		}
		partMd5 = h.Sum(nil)
	default:
		partMd5Ch = make(chan partMd5Result, 1)
		go func() {
			sum, err := s3a.copiedRangeMd5(md5Ctx, entry, startOffset, endOffset)
			partMd5Ch <- partMd5Result{sum, err}
		}()
	}

	// Copy the relevant chunks using a specialized method for range copies
	dstChunks, err := s3a.copyChunksConcurrently(ctx, len(relevantChunks), func(i int) (*filer_pb.FileChunk, error) {
		if !canStreamCopyChunk(originalChunks[i]) {
			release, err := s3a.holdCopyBuffer(ctx, int64(relevantChunks[i].Size))
			defer release()
			if err != nil {
				return nil, err
			}
		}
		return s3a.copySingleChunkForRange(originalChunks[i], relevantChunks[i], startOffset, endOffset, dstPath)
	})
	if err != nil {
		return nil, nil, err
	}

	// The part resolves overlaps the way copiedRangeMd5 hashed them.
	keepChunkPrecedence(dstChunks, originalChunks)

	if partMd5Ch != nil {
		if res := <-partMd5Ch; res.err != nil {
			s3a.deleteCopiedChunks(dstChunks)
			return nil, nil, cmp.Or(copyAbandoned(ctx), fmt.Errorf("md5 of copied range: %w", res.err))
		} else {
			partMd5 = res.sum
		}
	} else if singleChunkCovers {
		if partMd5 = util.Base64Md5ToBytes(dstChunks[0].ETag); len(partMd5) != md5.Size {
			// TUS and mount writes leave chunks without an ETag; hash the
			// copied range when the inherited digest is missing or malformed.
			sum, err := s3a.copiedRangeMd5(md5Ctx, entry, startOffset, endOffset)
			if err != nil {
				s3a.deleteCopiedChunks(dstChunks)
				return nil, nil, cmp.Or(copyAbandoned(ctx), fmt.Errorf("md5 of copied range: %w", err))
			}
			partMd5 = sum
		}
	}

	return dstChunks, partMd5, nil
}

// copiedRangeMd5 streams the source range once and hashes its plaintext —
// exactly the bytes the non-SSE part copy assembles on the destination.
func (s3a *S3ApiServer) copiedRangeMd5(ctx context.Context, entry *filer_pb.Entry, startOffset, endOffset int64) ([]byte, error) {
	size := endOffset - startOffset + 1
	// The copy walks the chunks, so the hash must too: on an entry that also
	// carries inline Content the stream helper would prefer Content instead.
	chunked := &filer_pb.Entry{Chunks: entry.GetChunks()}
	reader, err := s3a.getEncryptedStreamFromVolumes(ctx, chunked, startOffset, size)
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	h := util.NewMd5()
	if _, err := io.Copy(h, reader); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// Helper methods for copy operations to avoid code duplication

// sourceConditionalHeaderNames names the four headers an operation uses to make
// itself conditional on the state of its source object. CopyObject spells them
// x-amz-copy-source-if-*, RenameObject x-amz-rename-source-if-*.
type sourceConditionalHeaderNames struct {
	ifMatch           string
	ifNoneMatch       string
	ifModifiedSince   string
	ifUnmodifiedSince string
}

var copySourceConditionalHeaders = sourceConditionalHeaderNames{
	ifMatch:           s3_constants.AmzCopySourceIfMatch,
	ifNoneMatch:       s3_constants.AmzCopySourceIfNoneMatch,
	ifModifiedSince:   s3_constants.AmzCopySourceIfModifiedSince,
	ifUnmodifiedSince: s3_constants.AmzCopySourceIfUnmodifiedSince,
}

func hasCopySourceConditions(h http.Header) bool {
	names := copySourceConditionalHeaders
	return h.Get(names.ifMatch) != "" || h.Get(names.ifNoneMatch) != "" ||
		h.Get(names.ifModifiedSince) != "" || h.Get(names.ifUnmodifiedSince) != ""
}

// validateConditionalCopyHeaders validates the conditional copy headers against the source entry
func (s3a *S3ApiServer) validateConditionalCopyHeaders(r *http.Request, entry *filer_pb.Entry) s3err.ErrorCode {
	return validateSourceConditionalHeaders(r, entry, copySourceConditionalHeaders)
}

// validateSourceConditionalHeaders evaluates the conditional headers against an
// already-resolved source entry, so the source is known to exist here.
//
// The evaluation order is RFC 7232's, the same one validateConditionalHeadersForReads
// applies: an ETag precondition wins over the date precondition on its own side, so a
// matched If-Match makes If-Unmodified-Since moot and a passed If-None-Match makes
// If-Modified-Since moot. AWS documents that precedence for CopyObject too — a
// matching x-amz-copy-source-if-match with a failing x-amz-copy-source-if-unmodified-since
// copies rather than returning 412.
func validateSourceConditionalHeaders(r *http.Request, entry *filer_pb.Entry, names sourceConditionalHeaderNames) s3err.ErrorCode {
	sourceETag := copyEntryETag(entry)
	ifMatch := r.Header.Get(names.ifMatch)
	ifNoneMatch := r.Header.Get(names.ifNoneMatch)

	if ifMatch != "" && !util.ETagListMatches(ifMatch, sourceETag, false) {
		glog.V(3).Infof("%s failed - expected %s, got %s", names.ifMatch, ifMatch, sourceETag)
		return s3err.ErrPreconditionFailed
	}

	if ifNoneMatch != "" && util.ETagListMatches(ifNoneMatch, sourceETag, true) {
		glog.V(3).Infof("%s failed - matched %s", names.ifNoneMatch, sourceETag)
		return s3err.ErrPreconditionFailed
	}

	if ifModifiedSince := r.Header.Get(names.ifModifiedSince); ifModifiedSince != "" && ifNoneMatch == "" {
		t, err := parseHTTPDate(ifModifiedSince)
		if err != nil {
			glog.V(3).Infof("invalid %s header: %v", names.ifModifiedSince, err)
			return s3err.ErrInvalidRequest
		}
		if !time.Unix(entry.Attributes.Mtime, 0).After(t) {
			glog.V(3).Infof("%s failed", names.ifModifiedSince)
			return s3err.ErrPreconditionFailed
		}
	}

	if ifUnmodifiedSince := r.Header.Get(names.ifUnmodifiedSince); ifUnmodifiedSince != "" && ifMatch == "" {
		t, err := parseHTTPDate(ifUnmodifiedSince)
		if err != nil {
			glog.V(3).Infof("invalid %s header: %v", names.ifUnmodifiedSince, err)
			return s3err.ErrInvalidRequest
		}
		if time.Unix(entry.Attributes.Mtime, 0).After(t) {
			glog.V(3).Infof("%s failed", names.ifUnmodifiedSince)
			return s3err.ErrPreconditionFailed
		}
	}

	return s3err.ErrNone
}

// createDestinationChunk creates a new chunk based on the source chunk with modified properties.
//
// SseType and SseMetadata are NOT copied here because most call sites
// re-encrypt the chunk with the destination's keys and then set those fields
// to match the new encryption. The same-key fast path (where the bytes are
// copied as-is and the destination should keep the source's SSE tagging) calls
// createDestinationChunkPreservingSSE instead.
func (s3a *S3ApiServer) createDestinationChunk(sourceChunk *filer_pb.FileChunk, offset int64, size uint64) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{
		Offset:       offset,
		Size:         size,
		ModifiedTsNs: time.Now().UnixNano(),
		ETag:         sourceChunk.ETag,
		IsCompressed: sourceChunk.IsCompressed,
		CipherKey:    sourceChunk.CipherKey,
	}
}

// createDestinationChunkPreservingSSE returns a destination chunk that mirrors
// the source's SSE tagging in addition to the usual fields. This is used by the
// same-key copy fast paths where the on-disk bytes are reused as-is and the
// destination must therefore declare the same per-chunk SSE encryption as the
// source (otherwise detectPrimarySSEType returns "None" on read and
// GetObjectHandler serves the still-encrypted bytes raw — issue #9281).
func (s3a *S3ApiServer) createDestinationChunkPreservingSSE(sourceChunk *filer_pb.FileChunk, offset int64, size uint64) *filer_pb.FileChunk {
	dst := s3a.createDestinationChunk(sourceChunk, offset, size)
	dst.SseType = sourceChunk.SseType
	if len(sourceChunk.SseMetadata) > 0 {
		dst.SseMetadata = append([]byte(nil), sourceChunk.SseMetadata...)
	}
	return dst
}

// lookupVolumeUrls looks up the URLs of every replica holding a file ID, using
// the filer's LookupVolume method. A copy reads from the first one that can
// serve the chunk, as the GET path does.
func (s3a *S3ApiServer) lookupVolumeUrls(fileId string) ([]string, error) {
	var srcUrls []string
	err := s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		vid, _, err := operation.ParseFileId(fileId)
		if err != nil {
			return fmt.Errorf("parse file ID: %w", err)
		}

		resp, err := client.LookupVolume(context.Background(), &filer_pb.LookupVolumeRequest{
			VolumeIds: []string{vid},
		})
		if err != nil {
			return fmt.Errorf("lookup volume: %w", err)
		}

		if locations, found := resp.LocationsMap[vid]; found {
			srcUrls = volumeLocationUrls(locations.Locations, fileId)
		}
		if len(srcUrls) == 0 {
			return fmt.Errorf("no location found for volume %s", vid)
		}

		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("lookup volume URL: %w", err)
	}
	return srcUrls, nil
}

// volumeLocationUrls builds one chunk URL per replica location, in the order
// the lookup returned them.
func volumeLocationUrls(locations []*filer_pb.Location, fileId string) []string {
	urls := make([]string, 0, len(locations))
	for _, location := range locations {
		if location.GetUrl() == "" {
			continue
		}
		urls = append(urls, "http://"+location.Url+"/"+fileId)
	}
	return urls
}

// setChunkFileId sets the file ID on the destination chunk
func (s3a *S3ApiServer) setChunkFileId(chunk *filer_pb.FileChunk, assignResult *filer_pb.AssignVolumeResponse) error {
	chunk.FileId = assignResult.FileId
	fid, err := filer_pb.ToFileIdObject(assignResult.FileId)
	if err != nil {
		return fmt.Errorf("parse file ID: %w", err)
	}
	chunk.Fid = fid
	return nil
}

// prepareChunkCopy prepares a chunk for copying by assigning a new volume and
// looking up the source URLs, one per replica of the source volume.
func (s3a *S3ApiServer) prepareChunkCopy(sourceFileId, dstPath string, expectedDataSize uint64) (*filer_pb.AssignVolumeResponse, []string, error) {
	// Assign new volume
	assignResult, err := s3a.assignNewVolume(dstPath, expectedDataSize)
	if err != nil {
		return nil, nil, fmt.Errorf("assign volume: %w", err)
	}

	// Look up source URLs
	srcUrls, err := s3a.lookupVolumeUrls(sourceFileId)
	if err != nil {
		return nil, nil, fmt.Errorf("lookup source URL: %w", err)
	}

	return assignResult, srcUrls, nil
}

// uploadChunkData uploads chunk data to the destination using common upload logic
// isCompressed indicates if the data is already compressed and should not be compressed again
func (s3a *S3ApiServer) uploadChunkData(chunkData []byte, assignResult *filer_pb.AssignVolumeResponse, isCompressed bool, objectPath string) error {
	uploadOption := newChunkUploadOption(chunkData, assignResult, isCompressed, objectPath)
	uploader, err := operation.NewUploader()
	if err != nil {
		return fmt.Errorf("create uploader: %w", err)
	}
	_, err = uploader.UploadData(context.Background(), chunkData, uploadOption)
	if err != nil {
		return &copyUploadError{fromUploader: true, err: fmt.Errorf("upload chunk: %w", err)}
	}

	return nil
}

func (s3a *S3ApiServer) uploadTransformedChunkData(chunkData []byte, assignResult *filer_pb.AssignVolumeResponse, objectPath string) (*operation.UploadResult, error) {
	dstUrl := fmt.Sprintf("http://%s/%s", assignResult.Location.Url, assignResult.FileId)
	if assignResult.Fsync {
		dstUrl += "?fsync=true"
	}
	uploadOption := &operation.UploadOption{
		UploadUrl:         dstUrl,
		Cipher:            s3a.cipher,
		IsInputCompressed: false,
		MimeType:          "",
		PairMap:           contentLocationPairMap(objectPath),
		Jwt:               security.EncodedJwt(assignResult.Auth),
		Reassigns:         true,
	}
	uploader, err := operation.NewUploader()
	if err != nil {
		return nil, fmt.Errorf("create uploader: %w", err)
	}
	uploadResult, err := uploader.UploadData(context.Background(), chunkData, uploadOption)
	if err != nil {
		return nil, &copyUploadError{fromUploader: true, err: fmt.Errorf("upload transformed chunk: %w", err)}
	}
	return uploadResult, nil
}

func (s3a *S3ApiServer) decryptChunkVolumeCipher(data []byte, chunk *filer_pb.FileChunk) ([]byte, error) {
	if len(chunk.CipherKey) == 0 {
		return data, nil
	}
	decrypted, err := util.Decrypt(data, util.CipherKey(chunk.CipherKey))
	if err != nil {
		return nil, fmt.Errorf("decrypt volume cipher: %w", err)
	}
	if chunk.IsCompressed {
		gz, err := util.NewGzipReader(bytes.NewReader(decrypted), math.MaxUint32)
		if err != nil {
			return nil, fmt.Errorf("decompress chunk: %w", err)
		}
		defer gz.Close()
		// a truncated chunk's needle can hold more than the chunk's recorded size
		if decrypted, err = io.ReadAll(io.LimitReader(gz, int64(min(chunk.Size, math.MaxUint32)))); err != nil {
			return nil, fmt.Errorf("decompress chunk: %w", err)
		}
	}
	return decrypted, nil
}

// newChunkUploadOption builds the operation.UploadOption used by every
// chunk-copy upload.
func newChunkUploadOption(chunkData []byte, assignResult *filer_pb.AssignVolumeResponse, isCompressed bool, objectPath string) *operation.UploadOption {
	dstUrl := fmt.Sprintf("http://%s/%s", assignResult.Location.Url, assignResult.FileId)
	if assignResult.Fsync {
		dstUrl += "?fsync=true"
	}
	return &operation.UploadOption{
		UploadUrl:         dstUrl,
		Cipher:            false, // Data is already encrypted if source had CipherKey; don't re-encrypt
		IsInputCompressed: isCompressed,
		MimeType:          "",
		PairMap:           contentLocationPairMap(objectPath),
		Jwt:               security.EncodedJwt(assignResult.Auth),
		Reassigns:         true,
	}
}

// downloadChunkData downloads size bytes of a chunk from offset on, or the whole
// ciphertext of a chunk with a cipherKey, from the first source replica that serves
// them. Replicas can differ: one may be down, or may be missing a needle the others
// hold, and a copy must not fail while a readable copy exists.
func (s3a *S3ApiServer) downloadChunkData(srcUrls []string, fileId string, offset, size int64, cipherKey []byte) ([]byte, error) {
	if len(srcUrls) == 0 {
		return nil, fmt.Errorf("download chunk %s: no source location", fileId)
	}
	if len(cipherKey) > 0 {
		// an encrypted chunk is one needle, never a list of others
		needleUrls := make([]string, len(srcUrls))
		for i, srcUrl := range srcUrls {
			needleUrls[i] = util_http.AppendQueryParameter(srcUrl, "cm", "false")
		}
		srcUrls = needleUrls
	}
	var errs []error
	for len(srcUrls) > 0 {
		chunkData, srcUrl, err := downloadChunkDataFrom(srcUrls, fileId, offset, size, cipherKey)
		if err == nil {
			return chunkData, nil
		}
		errs = append(errs, err)
		if srcUrl == "" {
			break // no replica is left that would answer
		}
		srcUrls = slices.DeleteFunc(slices.Clone(srcUrls), func(url string) bool { return url == srcUrl })
	}
	return nil, errors.Join(errs...)
}

// downloadChunkDataFrom downloads chunk data from the first of srcUrls that opens
// it, and returns that one as well once it has.
func downloadChunkDataFrom(srcUrls []string, fileId string, offset, size int64, cipherKey []byte) ([]byte, string, error) {
	header, wanted := copySourceRange(offset, size), size
	if len(cipherKey) > 0 {
		// Only the replica knows how long the ciphertext is.
		header, wanted = http.Header{"Accept-Encoding": {"gzip"}}, 0
	}
	resp, srcUrl, err := openCopySource(context.Background(), srcUrls, filer.JwtForVolumeServer(fileId), header, wanted)
	if err != nil {
		return nil, "", fmt.Errorf("download chunk: %w", err)
	}
	defer util_http.CloseResponse(resp)
	expected := max(size, resp.ContentLength)
	if expected > math.MaxInt32 {
		return nil, srcUrl, fmt.Errorf("chunk size %d exceeds maximum int32 size", expected)
	}
	// The entry's size can be wrong, so without the length of the answer it gets
	// only a first buffer.
	known := resp.ContentLength
	if known < 0 {
		known = min(size, util_http.ChunkBufferAhead)
	}
	// Pre-size the receive buffer to the known chunk size, and the room that a
	// Buffer wants before it sees the end, so that it does not grow: growing it
	// allocates ~2x the chunk size, and with concurrent UploadPartCopy requests
	// (Harbor-style assemble loops) this caused the runaway-RSS pattern in
	// https://github.com/seaweedfs/seaweedfs/issues/6541.
	received := bytes.NewBuffer(make([]byte, 0, known+bytes.MinRead))
	if _, err := received.ReadFrom(resp.Body); err != nil {
		return nil, srcUrl, fmt.Errorf("download chunk %s: %w", srcUrl, err)
	}
	chunkData := received.Bytes()
	if len(cipherKey) == 0 && int64(len(chunkData)) != size {
		return nil, srcUrl, fmt.Errorf("download chunk %s: got %d of %d bytes", srcUrl, len(chunkData), size)
	}
	// A compressed ciphertext has no expected length; the GCM tag catches a
	// truncated or diverged needle instead.
	if len(cipherKey) > 0 {
		if resp.Header.Get("Content-Encoding") == "gzip" {
			if chunkData, err = util_http.GunzipCiphertext(chunkData); err != nil {
				return nil, srcUrl, fmt.Errorf("download chunk %s: %w", srcUrl, err)
			}
		}
		if _, err := util.Decrypt(chunkData, util.CipherKey(cipherKey)); err != nil {
			return nil, srcUrl, fmt.Errorf("download chunk %s: %d encrypted bytes do not decrypt: %w", srcUrl, len(chunkData), err)
		}
	}
	return chunkData, srcUrl, nil
}

// copyMultipartSSECChunks handles copying multipart SSE-C objects
// Returns chunks and destination metadata that should be applied to the destination entry
func (s3a *S3ApiServer) copyMultipartSSECChunks(ctx context.Context, entry *filer_pb.Entry, copySourceKey *SSECustomerKey, destKey *SSECustomerKey, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {

	// For multipart SSE-C, always use decrypt/reencrypt path to ensure proper metadata handling
	// The standard copyChunks() doesn't preserve SSE metadata, so we need per-chunk processing

	// Different keys or key changes: decrypt and re-encrypt each chunk individually
	glog.V(2).Infof("Multipart SSE-C reencrypt copy (different keys): %s", dstPath)

	var dstChunks []*filer_pb.FileChunk
	var destIV []byte

	// A failure part-way leaves the chunks already copied unreferenced.
	rollback := s3a.newChunkCopyRollback()
	defer rollback.release()

	release, err := s3a.holdLargestChunk(ctx, entry.GetChunks())
	defer release()
	if err != nil {
		return nil, nil, err
	}

	for _, chunk := range entry.GetChunks() {
		if err := copyAbandoned(ctx); err != nil {
			return nil, nil, err
		}
		if chunk.GetSseType() != filer_pb.SSEType_SSE_C {
			// Non-SSE-C chunk, copy directly
			copiedChunk, err := s3a.copySingleChunk(chunk, dstPath)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to copy non-SSE-C chunk: %w", err)
			}
			rollback.add(copiedChunk)
			dstChunks = append(dstChunks, copiedChunk)
			continue
		}

		// SSE-C chunk: decrypt with stored per-chunk metadata, re-encrypt with dest key
		copiedChunk, chunkDestIV, err := s3a.copyMultipartSSECChunk(chunk, copySourceKey, destKey, dstPath)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to copy SSE-C chunk %s: %w", chunk.GetFileIdString(), err)
		}

		rollback.add(copiedChunk)
		dstChunks = append(dstChunks, copiedChunk)

		// Store the first chunk's IV as the object's IV (for single-part compatibility)
		if len(destIV) == 0 {
			destIV = chunkDestIV
		}
	}

	// Create destination metadata
	dstMetadata := make(map[string][]byte)
	if destKey != nil && len(destIV) > 0 {
		// Store the IV and SSE-C headers for single-part compatibility
		StoreSSECIVInMetadata(dstMetadata, destIV)
		dstMetadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte("AES256")
		dstMetadata[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(destKey.KeyMD5)
		glog.V(2).Infof("Prepared multipart SSE-C destination metadata: %s", dstPath)
	}

	rollback.commit()
	return dstChunks, dstMetadata, nil
}

// copyMultipartSSEKMSChunks handles copying multipart SSE-KMS objects (unified with SSE-C approach)
// Returns chunks and destination metadata that should be applied to the destination entry
func (s3a *S3ApiServer) copyMultipartSSEKMSChunks(ctx context.Context, entry *filer_pb.Entry, destKeyID string, encryptionContext map[string]string, bucketKeyEnabled bool, dstPath, bucket string) ([]*filer_pb.FileChunk, map[string][]byte, error) {

	// For multipart SSE-KMS, always use decrypt/reencrypt path to ensure proper metadata handling
	// The standard copyChunks() doesn't preserve SSE metadata, so we need per-chunk processing

	// Deserialize the source's entry-level SSE-KMS key once so it can be used
	// as a fallback for legacy multipart chunks that lack per-chunk metadata.
	// New multipart SSE-KMS uploads always populate per-chunk metadata, but
	// objects written by earlier code may have only the entry-level key.
	sourceEntrySSEKey := deserializeEntrySSEKMSKey(entry.Extended)

	var dstChunks []*filer_pb.FileChunk

	// A failure part-way leaves the chunks already copied unreferenced.
	rollback := s3a.newChunkCopyRollback()
	defer rollback.release()

	release, err := s3a.holdLargestChunk(ctx, entry.GetChunks())
	defer release()
	if err != nil {
		return nil, nil, err
	}

	for _, chunk := range entry.GetChunks() {
		if err := copyAbandoned(ctx); err != nil {
			return nil, nil, err
		}
		if chunk.GetSseType() != filer_pb.SSEType_SSE_KMS {
			// Non-SSE-KMS chunk, copy directly
			copiedChunk, err := s3a.copySingleChunk(chunk, dstPath)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to copy non-SSE-KMS chunk: %w", err)
			}
			rollback.add(copiedChunk)
			dstChunks = append(dstChunks, copiedChunk)
			continue
		}

		// SSE-KMS chunk: decrypt with stored per-chunk metadata (or entry-level
		// fallback for legacy data), re-encrypt with dest key.
		copiedChunk, err := s3a.copyMultipartSSEKMSChunk(chunk, sourceEntrySSEKey, destKeyID, encryptionContext, bucketKeyEnabled, dstPath, bucket)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to copy SSE-KMS chunk %s: %w", chunk.GetFileIdString(), err)
		}

		rollback.add(copiedChunk)
		dstChunks = append(dstChunks, copiedChunk)
	}

	// Create destination metadata for SSE-KMS.
	//
	// Prefer the first dst chunk's full per-chunk key (which carries a real
	// EDK + IV minted by copyMultipartSSEKMSChunk's
	// CreateSSEKMSEncryptedReaderWithBucketKey call) so single-chunk reads on
	// the destination can unwrap the EDK on the GET path. Fall back to a stub
	// key (KeyID + context + bucket-key only) for 0-byte objects so they're
	// still recognised as SSE-KMS encrypted.
	dstMetadata := make(map[string][]byte)
	if destKeyID != "" {
		if len(dstChunks) > 0 && len(dstChunks[0].GetSseMetadata()) > 0 {
			dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = dstChunks[0].GetSseMetadata()
		} else {
			if encryptionContext == nil {
				encryptionContext = BuildEncryptionContext(bucket, dstPath, bucketKeyEnabled)
			}
			sseKey := &SSEKMSKey{
				KeyID:             destKeyID,
				EncryptionContext: encryptionContext,
				BucketKeyEnabled:  bucketKeyEnabled,
			}
			if kmsMetadata, serErr := SerializeSSEKMSMetadata(sseKey); serErr == nil {
				dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = kmsMetadata
			} else {
				glog.Errorf("Failed to serialize SSE-KMS metadata: %v", serErr)
			}
		}
	}

	rollback.commit()
	return dstChunks, dstMetadata, nil
}

// copyMultipartSSEKMSChunk copies a single SSE-KMS chunk from a multipart object (unified with SSE-C approach).
//
// sourceEntrySSEKey is the source object's entry-level SSE-KMS key (deserialized
// from entry.Extended[SeaweedFSSSEKMSKey] by the caller). It's used as a
// fallback when this chunk has no per-chunk SSE-KMS metadata of its own —
// legacy multipart SSE-KMS objects may have only the entry-level key. Newer
// uploads populate per-chunk metadata, in which case this fallback is unused.
func (s3a *S3ApiServer) copyMultipartSSEKMSChunk(chunk *filer_pb.FileChunk, sourceEntrySSEKey *SSEKMSKey, destKeyID string, encryptionContext map[string]string, bucketKeyEnabled bool, dstPath, bucket string) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, err
	}

	// Download encrypted chunk data
	encryptedData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download encrypted chunk data: %w", err)
	}
	encryptedData, err = s3a.decryptChunkVolumeCipher(encryptedData, chunk)
	if err != nil {
		return nil, err
	}

	var finalData []byte

	// Prefer the chunk's own per-chunk SSE-KMS metadata; fall back to the
	// source's entry-level key for legacy multipart objects that don't have
	// per-chunk metadata. resolveChunkSSEKMSKey centralizes that selection
	// so the same logic is used everywhere a chunk needs decryption.
	sourceSSEKey, err := resolveChunkSSEKMSKey(chunk, sourceEntrySSEKey)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve SSE-KMS metadata: %w", err)
	}

	// Decrypt the chunk data using the source metadata
	decryptedReader, decErr := CreateSSEKMSDecryptedReader(context.Background(), bytes.NewReader(encryptedData), sourceSSEKey)
	if decErr != nil {
		return nil, fmt.Errorf("create SSE-KMS decrypted reader: %w", decErr)
	}

	decryptedData, readErr := io.ReadAll(decryptedReader)
	if readErr != nil {
		return nil, fmt.Errorf("decrypt chunk data: %w", readErr)
	}
	finalData = decryptedData
	glog.V(4).Infof("Decrypted multipart SSE-KMS chunk: %d bytes → %d bytes", len(encryptedData), len(finalData))

	// Re-encrypt with destination key if specified
	if destKeyID != "" {
		// Build encryption context if not provided
		if encryptionContext == nil {
			encryptionContext = BuildEncryptionContext(bucket, dstPath, bucketKeyEnabled)
		}

		// Encrypt with destination key
		originalSize := len(finalData)
		encryptedReader, destSSEKey, encErr := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(finalData), destKeyID, encryptionContext, bucketKeyEnabled)
		if encErr != nil {
			return nil, fmt.Errorf("create SSE-KMS encrypted reader: %w", encErr)
		}

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("re-encrypt chunk data: %w", readErr)
		}
		finalData = reencryptedData

		// Create per-chunk SSE-KMS metadata for the destination chunk
		// For copy operations, reset chunk offset to 0 (similar to SSE-C approach)
		// The copied chunks form a new object structure independent of original part boundaries
		destSSEKey.ChunkOffset = 0
		if err := s3_sse.StampChunkSSEKMS(dstChunk, destSSEKey); err != nil {
			return nil, fmt.Errorf("serialize SSE-KMS metadata: %w", err)
		}

		glog.V(4).Infof("Re-encrypted multipart SSE-KMS chunk: %d bytes → %d bytes", originalSize, len(finalData))
	}

	// Upload the final data
	var uploadResult *operation.UploadResult
	err = s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, uint64(len(finalData)), func(target *filer_pb.AssignVolumeResponse) (uploadErr error) {
		uploadResult, uploadErr = s3a.uploadTransformedChunkData(finalData, target, dstPath)
		return uploadErr
	})
	if err != nil {
		return nil, fmt.Errorf("upload chunk data: %w", err)
	}
	if uploadResult != nil {
		dstChunk.CipherKey = uploadResult.CipherKey
		dstChunk.IsCompressed = uploadResult.Gzip > 0
	}

	// Update chunk size
	dstChunk.Size = uint64(len(finalData))

	glog.V(3).Infof("Successfully copied multipart SSE-KMS chunk %s → %s",
		chunk.GetFileIdString(), dstChunk.GetFileIdString())

	return dstChunk, nil
}

// copyMultipartSSECChunk copies a single SSE-C chunk from a multipart object
func (s3a *S3ApiServer) copyMultipartSSECChunk(chunk *filer_pb.FileChunk, copySourceKey *SSECustomerKey, destKey *SSECustomerKey, dstPath string) (*filer_pb.FileChunk, []byte, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, nil, err
	}

	// Download encrypted chunk data
	encryptedData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, nil, fmt.Errorf("download encrypted chunk data: %w", err)
	}
	encryptedData, err = s3a.decryptChunkVolumeCipher(encryptedData, chunk)
	if err != nil {
		return nil, nil, err
	}

	var finalData []byte
	var destIV []byte

	// Decrypt if source is encrypted
	if copySourceKey != nil {
		// Get the per-chunk SSE-C metadata
		if len(chunk.GetSseMetadata()) == 0 {
			return nil, nil, fmt.Errorf("SSE-C chunk missing per-chunk metadata")
		}

		// Deserialize the SSE-C metadata
		ssecMetadata, err := DeserializeSSECMetadata(chunk.GetSseMetadata())
		if err != nil {
			return nil, nil, fmt.Errorf("failed to deserialize SSE-C metadata: %w", err)
		}

		// Decode the IV from the metadata
		chunkBaseIV, err := base64.StdEncoding.DecodeString(ssecMetadata.IV)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to decode chunk IV: %w", err)
		}

		decryptedReader, decErr := CreateSSECDecryptedReaderWithOffset(bytes.NewReader(encryptedData), copySourceKey, chunkBaseIV, uint64(ssecMetadata.PartOffset))
		if decErr != nil {
			return nil, nil, fmt.Errorf("create decrypted reader: %w", decErr)
		}

		decryptedData, readErr := io.ReadAll(decryptedReader)
		if readErr != nil {
			return nil, nil, fmt.Errorf("decrypt chunk data: %w", readErr)
		}
		finalData = decryptedData
		glog.V(4).Infof("Decrypted multipart SSE-C chunk: %d bytes → %d bytes", len(encryptedData), len(finalData))
	} else {
		// Source is unencrypted
		finalData = encryptedData
	}

	// Re-encrypt if destination should be encrypted
	if destKey != nil {
		// Generate new IV for this chunk
		newIV := make([]byte, s3_constants.AESBlockSize)
		if _, err := rand.Read(newIV); err != nil {
			return nil, nil, fmt.Errorf("generate IV: %w", err)
		}
		destIV = newIV

		// Encrypt with new key and IV
		originalSize := len(finalData)
		encryptedReader, iv, encErr := CreateSSECEncryptedReader(bytes.NewReader(finalData), destKey)
		if encErr != nil {
			return nil, nil, fmt.Errorf("create encrypted reader: %w", encErr)
		}
		destIV = iv

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, nil, fmt.Errorf("re-encrypt chunk data: %w", readErr)
		}
		finalData = reencryptedData

		// Create per-chunk SSE-C metadata for the destination chunk
		ssecMetadata, err := SerializeSSECMetadata(destIV, destKey.KeyMD5, 0) // partOffset=0 for copied chunks
		if err != nil {
			return nil, nil, fmt.Errorf("serialize SSE-C metadata: %w", err)
		}

		// Set the SSE type and metadata on destination chunk
		dstChunk.SseType = filer_pb.SSEType_SSE_C
		dstChunk.SseMetadata = ssecMetadata // Use unified metadata field

		glog.V(4).Infof("Re-encrypted multipart SSE-C chunk: %d bytes → %d bytes", originalSize, len(finalData))
	}

	dstChunk.ETag = util.Base64Encode(util.Md5(finalData))

	// Upload the final data
	var uploadResult *operation.UploadResult
	err = s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, uint64(len(finalData)), func(target *filer_pb.AssignVolumeResponse) (uploadErr error) {
		uploadResult, uploadErr = s3a.uploadTransformedChunkData(finalData, target, dstPath)
		return uploadErr
	})
	if err != nil {
		return nil, nil, fmt.Errorf("upload chunk data: %w", err)
	}
	if uploadResult != nil {
		dstChunk.CipherKey = uploadResult.CipherKey
		dstChunk.IsCompressed = uploadResult.Gzip > 0
	}

	// Update chunk size
	dstChunk.Size = uint64(len(finalData))

	glog.V(3).Infof("Successfully copied multipart SSE-C chunk %s → %s",
		chunk.GetFileIdString(), dstChunk.GetFileIdString())

	return dstChunk, destIV, nil
}

// copyMultipartCrossEncryption handles all cross-encryption and decrypt-only copy scenarios
// This unified function supports: SSE-C↔SSE-KMS↔SSE-S3, and any→Plain
func (s3a *S3ApiServer) copyMultipartCrossEncryption(entry *filer_pb.Entry, r *http.Request, state *EncryptionState, dstBucket, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	var dstChunks []*filer_pb.FileChunk

	// A failure part-way, or while building the destination metadata after the
	// chunks are copied, leaves them unreferenced.
	rollback := s3a.newChunkCopyRollback()
	defer rollback.release()

	// Parse destination encryption parameters
	var destSSECKey *SSECustomerKey
	var destKMSKeyID string
	var destKMSEncryptionContext map[string]string
	var destKMSBucketKeyEnabled bool
	var destSSES3Key *SSES3Key

	if state.DstSSEC {
		var err error
		destSSECKey, err = ParseSSECHeaders(r)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse destination SSE-C headers: %w", err)
		}
	} else if state.DstSSEKMS {
		var err error
		destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled, err = ParseSSEKMSCopyHeaders(r)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse destination SSE-KMS headers: %w", err)
		}
	} else if state.DstSSES3 {
		// Generate SSE-S3 key for destination
		var err error
		destSSES3Key, err = GenerateSSES3Key()
		if err != nil {
			return nil, nil, fmt.Errorf("failed to generate SSE-S3 key: %w", err)
		}
	}

	// Parse source encryption parameters
	var sourceSSECKey *SSECustomerKey
	if state.SrcSSEC {
		var err error
		sourceSSECKey, err = ParseSSECCopySourceHeaders(r)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse source SSE-C headers: %w", err)
		}
	}

	release, err := s3a.holdLargestChunk(r.Context(), entry.GetChunks())
	defer release()
	if err != nil {
		return nil, nil, err
	}

	// Process each chunk with unified cross-encryption logic
	for _, chunk := range entry.GetChunks() {
		if err := copyAbandoned(r.Context()); err != nil {
			return nil, nil, err
		}
		var copiedChunk *filer_pb.FileChunk
		var err error

		if chunk.GetSseType() == filer_pb.SSEType_SSE_C {
			copiedChunk, err = s3a.copyCrossEncryptionChunk(chunk, sourceSSECKey, nil, destSSECKey, destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled, destSSES3Key, dstPath, dstBucket, state)
		} else if chunk.GetSseType() == filer_pb.SSEType_SSE_KMS {
			copiedChunk, err = s3a.copyCrossEncryptionChunk(chunk, nil, deserializeEntrySSEKMSKey(entry.Extended), destSSECKey, destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled, destSSES3Key, dstPath, dstBucket, state)
		} else if chunk.GetSseType() == filer_pb.SSEType_SSE_S3 {
			copiedChunk, err = s3a.copyCrossEncryptionChunk(chunk, nil, nil, destSSECKey, destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled, destSSES3Key, dstPath, dstBucket, state)
		} else {
			// Unencrypted chunk - may need encryption if destination requires it
			if state.DstSSEC || state.DstSSEKMS || state.DstSSES3 {
				copiedChunk, err = s3a.copyCrossEncryptionChunk(chunk, nil, nil, destSSECKey, destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled, destSSES3Key, dstPath, dstBucket, state)
			} else {
				copiedChunk, err = s3a.copySingleChunk(chunk, dstPath)
			}
		}

		if err != nil {
			return nil, nil, fmt.Errorf("failed to copy chunk %s: %w", chunk.GetFileIdString(), err)
		}

		rollback.add(copiedChunk)
		dstChunks = append(dstChunks, copiedChunk)
	}

	// Create destination metadata based on destination encryption type
	dstMetadata := make(map[string][]byte)

	// Clear any previous encryption metadata to avoid routing conflicts
	if state.SrcSSEKMS && state.DstSSEC {
		// SSE-KMS → SSE-C: Remove SSE-KMS headers
		// These will be excluded from dstMetadata, effectively removing them
	} else if state.SrcSSEC && state.DstSSEKMS {
		// SSE-C → SSE-KMS: Remove SSE-C headers
		// These will be excluded from dstMetadata, effectively removing them
	} else if !state.DstSSEC && !state.DstSSEKMS {
		// Encrypted → Unencrypted: Remove all encryption metadata
		// These will be excluded from dstMetadata, effectively removing them
	}

	if state.DstSSEC && destSSECKey != nil {
		// For SSE-C destination, use first chunk's IV for compatibility
		if len(dstChunks) > 0 && dstChunks[0].GetSseType() == filer_pb.SSEType_SSE_C && len(dstChunks[0].GetSseMetadata()) > 0 {
			if ssecMetadata, err := DeserializeSSECMetadata(dstChunks[0].GetSseMetadata()); err == nil {
				if iv, ivErr := base64.StdEncoding.DecodeString(ssecMetadata.IV); ivErr == nil {
					StoreSSECIVInMetadata(dstMetadata, iv)
					dstMetadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte("AES256")
					dstMetadata[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(destSSECKey.KeyMD5)
				}
			}
		}
	} else if state.DstSSEKMS && destKMSKeyID != "" {
		// For SSE-KMS destination, create object-level metadata
		if destKMSEncryptionContext == nil {
			destKMSEncryptionContext = BuildEncryptionContext(dstBucket, dstPath, destKMSBucketKeyEnabled)
		}
		// Take the first dst chunk's full per-chunk metadata as the canonical
		// entry-level key — it includes a real EDK + IV minted by
		// copyCrossEncryptionChunk's CreateSSEKMSEncryptedReaderWithBucketKey
		// call. Earlier this stored only KeyID/context/bucketKey, leaving the
		// EncryptedDataKey empty; single-chunk reads then failed with
		// "Invalid ciphertext format" when KMS was asked to unwrap an empty
		// EDK (#9281).
		if len(dstChunks) > 0 && len(dstChunks[0].GetSseMetadata()) > 0 {
			dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = dstChunks[0].GetSseMetadata()
		} else {
			// 0-byte object or no SSE-KMS chunk: fall back to a stub key
			// (sufficient for the entry to be recognised as SSE-KMS).
			sseKey := &SSEKMSKey{
				KeyID:             destKMSKeyID,
				EncryptionContext: destKMSEncryptionContext,
				BucketKeyEnabled:  destKMSBucketKeyEnabled,
			}
			if kmsMetadata, serErr := SerializeSSEKMSMetadata(sseKey); serErr == nil {
				dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = kmsMetadata
			} else {
				glog.Errorf("Failed to serialize SSE-KMS metadata: %v", serErr)
			}
		}
	} else if state.DstSSES3 && destSSES3Key != nil {
		// For SSE-S3 destination, create object-level metadata
		var sses3Metadata *SSES3Key
		if len(dstChunks) == 0 {
			// Handle 0-byte files - generate IV for metadata even though there's no content to encrypt
			if entry.Attributes.FileSize != 0 {
				return nil, nil, fmt.Errorf("internal error: no chunks created for non-empty SSE-S3 destination object")
			}
			// Generate IV for 0-byte object metadata
			iv := make([]byte, s3_constants.AESBlockSize)
			if _, err := io.ReadFull(rand.Reader, iv); err != nil {
				return nil, nil, fmt.Errorf("generate IV for 0-byte object: %w", err)
			}
			destSSES3Key.IV = iv
			sses3Metadata = destSSES3Key
		} else {
			// For non-empty objects, use the first chunk's metadata
			if dstChunks[0].GetSseType() != filer_pb.SSEType_SSE_S3 || len(dstChunks[0].GetSseMetadata()) == 0 {
				return nil, nil, fmt.Errorf("internal error: first chunk is missing expected SSE-S3 metadata for destination object")
			}
			keyManager := GetSSES3KeyManager()
			var err error
			sses3Metadata, err = DeserializeSSES3Metadata(dstChunks[0].GetSseMetadata(), keyManager)
			if err != nil {
				return nil, nil, fmt.Errorf("failed to deserialize SSE-S3 metadata from first chunk: %w", err)
			}
		}
		// Use the derived key with its IV for object-level metadata
		keyData, serErr := SerializeSSES3Metadata(sses3Metadata)
		if serErr != nil {
			return nil, nil, fmt.Errorf("failed to serialize SSE-S3 metadata: %w", serErr)
		}
		dstMetadata[s3_constants.SeaweedFSSSES3Key] = keyData
		dstMetadata[s3_constants.AmzServerSideEncryption] = []byte("AES256")
	}
	// For unencrypted destination, no metadata needed (dstMetadata remains empty)

	rollback.commit()
	return dstChunks, dstMetadata, nil
}

// copyCrossEncryptionChunk handles copying a single chunk with cross-encryption support
func (s3a *S3ApiServer) copyCrossEncryptionChunk(chunk *filer_pb.FileChunk, sourceSSECKey *SSECustomerKey, sourceEntrySSEKey *SSEKMSKey, destSSECKey *SSECustomerKey, destKMSKeyID string, destKMSEncryptionContext map[string]string, destKMSBucketKeyEnabled bool, destSSES3Key *SSES3Key, dstPath, dstBucket string, state *EncryptionState) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, err
	}

	// Download encrypted chunk data
	encryptedData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download encrypted chunk data: %w", err)
	}
	encryptedData, err = s3a.decryptChunkVolumeCipher(encryptedData, chunk)
	if err != nil {
		return nil, err
	}

	var finalData []byte

	// Step 1: Decrypt source data
	if chunk.GetSseType() == filer_pb.SSEType_SSE_C {
		// Decrypt SSE-C source
		if len(chunk.GetSseMetadata()) == 0 {
			return nil, fmt.Errorf("SSE-C chunk missing per-chunk metadata")
		}

		ssecMetadata, err := DeserializeSSECMetadata(chunk.GetSseMetadata())
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize SSE-C metadata: %w", err)
		}

		chunkBaseIV, err := base64.StdEncoding.DecodeString(ssecMetadata.IV)
		if err != nil {
			return nil, fmt.Errorf("failed to decode chunk IV: %w", err)
		}

		decryptedReader, decErr := CreateSSECDecryptedReaderWithOffset(bytes.NewReader(encryptedData), sourceSSECKey, chunkBaseIV, uint64(ssecMetadata.PartOffset))
		if decErr != nil {
			return nil, fmt.Errorf("create SSE-C decrypted reader: %w", decErr)
		}

		decryptedData, readErr := io.ReadAll(decryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("decrypt SSE-C chunk data: %w", readErr)
		}
		finalData = decryptedData
		dstChunk.ETag = util.Base64Encode(util.Md5(finalData))

	} else if chunk.GetSseType() == filer_pb.SSEType_SSE_KMS {
		// Decrypt SSE-KMS source
		sourceSSEKey, err := resolveChunkSSEKMSKey(chunk, sourceEntrySSEKey)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize SSE-KMS metadata: %w", err)
		}

		decryptedReader, decErr := CreateSSEKMSDecryptedReader(context.Background(), bytes.NewReader(encryptedData), sourceSSEKey)
		if decErr != nil {
			return nil, fmt.Errorf("create SSE-KMS decrypted reader: %w", decErr)
		}

		decryptedData, readErr := io.ReadAll(decryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("decrypt SSE-KMS chunk data: %w", readErr)
		}
		finalData = decryptedData

	} else if chunk.GetSseType() == filer_pb.SSEType_SSE_S3 {
		// Decrypt SSE-S3 source
		if len(chunk.GetSseMetadata()) == 0 {
			return nil, fmt.Errorf("SSE-S3 chunk missing per-chunk metadata")
		}

		keyManager := GetSSES3KeyManager()
		sourceSSEKey, err := DeserializeSSES3Metadata(chunk.GetSseMetadata(), keyManager)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize SSE-S3 metadata: %w", err)
		}

		decryptedReader, decErr := CreateSSES3DecryptedReader(bytes.NewReader(encryptedData), sourceSSEKey, sourceSSEKey.IV)
		if decErr != nil {
			return nil, fmt.Errorf("create SSE-S3 decrypted reader: %w", decErr)
		}

		decryptedData, readErr := io.ReadAll(decryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("decrypt SSE-S3 chunk data: %w", readErr)
		}
		finalData = decryptedData
		glog.V(4).Infof("Decrypted SSE-S3 chunk, size: %d", len(finalData))

	} else {
		// Source is unencrypted
		finalData = encryptedData
	}

	// Step 2: Re-encrypt with destination encryption (if any)
	if state.DstSSEC && destSSECKey != nil {
		// Encrypt with SSE-C
		encryptedReader, iv, encErr := CreateSSECEncryptedReader(bytes.NewReader(finalData), destSSECKey)
		if encErr != nil {
			return nil, fmt.Errorf("create SSE-C encrypted reader: %w", encErr)
		}

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("re-encrypt with SSE-C: %w", readErr)
		}
		finalData = reencryptedData
		dstChunk.ETag = util.Base64Encode(util.Md5(finalData))

		// Create per-chunk SSE-C metadata (offset=0 for cross-encryption copies)
		ssecMetadata, err := SerializeSSECMetadata(iv, destSSECKey.KeyMD5, 0)
		if err != nil {
			return nil, fmt.Errorf("serialize SSE-C metadata: %w", err)
		}

		dstChunk.SseType = filer_pb.SSEType_SSE_C
		dstChunk.SseMetadata = ssecMetadata

		previewLen := 16
		if len(finalData) < previewLen {
			previewLen = len(finalData)
		}

	} else if state.DstSSEKMS && destKMSKeyID != "" {
		// Encrypt with SSE-KMS
		if destKMSEncryptionContext == nil {
			destKMSEncryptionContext = BuildEncryptionContext(dstBucket, dstPath, destKMSBucketKeyEnabled)
		}

		encryptedReader, destSSEKey, encErr := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(finalData), destKMSKeyID, destKMSEncryptionContext, destKMSBucketKeyEnabled)
		if encErr != nil {
			return nil, fmt.Errorf("create SSE-KMS encrypted reader: %w", encErr)
		}

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("re-encrypt with SSE-KMS: %w", readErr)
		}
		finalData = reencryptedData

		// Create per-chunk SSE-KMS metadata (offset=0 for cross-encryption copies)
		destSSEKey.ChunkOffset = 0
		if err := s3_sse.StampChunkSSEKMS(dstChunk, destSSEKey); err != nil {
			return nil, fmt.Errorf("serialize SSE-KMS metadata: %w", err)
		}

		glog.V(4).Infof("Re-encrypted chunk with SSE-KMS")

	} else if state.DstSSES3 && destSSES3Key != nil {
		// Encrypt with SSE-S3
		encryptedReader, iv, encErr := CreateSSES3EncryptedReader(bytes.NewReader(finalData), destSSES3Key)
		if encErr != nil {
			return nil, fmt.Errorf("create SSE-S3 encrypted reader: %w", encErr)
		}

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("re-encrypt with SSE-S3: %w", readErr)
		}
		finalData = reencryptedData

		// Create per-chunk SSE-S3 metadata with chunk-specific IV
		chunkSSEKey := &SSES3Key{
			Key:       destSSES3Key.Key,
			KeyID:     destSSES3Key.KeyID,
			Algorithm: destSSES3Key.Algorithm,
			IV:        iv,
		}
		if err := s3_sse.StampChunkSSES3(dstChunk, chunkSSEKey); err != nil {
			return nil, fmt.Errorf("serialize SSE-S3 metadata: %w", err)
		}

		glog.V(4).Infof("Re-encrypted chunk with SSE-S3")
	}
	// For unencrypted destination, finalData remains as decrypted plaintext

	// Upload the final data
	var uploadResult *operation.UploadResult
	err = s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, uint64(len(finalData)), func(target *filer_pb.AssignVolumeResponse) (uploadErr error) {
		uploadResult, uploadErr = s3a.uploadTransformedChunkData(finalData, target, dstPath)
		return uploadErr
	})
	if err != nil {
		return nil, fmt.Errorf("upload chunk data: %w", err)
	}
	if uploadResult != nil {
		dstChunk.CipherKey = uploadResult.CipherKey
		dstChunk.IsCompressed = uploadResult.Gzip > 0
	}

	// Update chunk size
	dstChunk.Size = uint64(len(finalData))

	glog.V(3).Infof("Successfully copied cross-encryption chunk %s → %s",
		chunk.GetFileIdString(), dstChunk.GetFileIdString())

	return dstChunk, nil
}

// copyChunksWithSSEC handles SSE-C aware copying with smart fast/slow path selection
// Returns chunks and destination metadata that should be applied to the destination entry
// dstPath is the destination object's filer path, so volume assignment targets
// the destination bucket's collection. The caller must not pass r.URL.Path (the
// S3 request URI), which would route copied chunks to the default collection.
func (s3a *S3ApiServer) copyChunksWithSSEC(entry *filer_pb.Entry, r *http.Request, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {

	// Parse SSE-C headers
	copySourceKey, err := ParseSSECCopySourceHeaders(r)
	if err != nil {
		glog.Errorf("Failed to parse SSE-C copy source headers: %v", err)
		return nil, nil, err
	}

	destKey, err := ParseSSECHeaders(r)
	if err != nil {
		glog.Errorf("Failed to parse SSE-C headers: %v", err)
		return nil, nil, err
	}

	// Check if this is a multipart SSE-C object
	isMultipartSSEC := false
	sseCChunks := 0
	for i, chunk := range entry.GetChunks() {
		glog.V(4).Infof("Chunk %d: sseType=%d, hasMetadata=%t", i, chunk.GetSseType(), len(chunk.GetSseMetadata()) > 0)
		if chunk.GetSseType() == filer_pb.SSEType_SSE_C {
			sseCChunks++
		}
	}
	isMultipartSSEC = sseCChunks > 1

	if isMultipartSSEC {
		glog.V(2).Infof("Detected multipart SSE-C object with %d encrypted chunks for copy", sseCChunks)
		return s3a.copyMultipartSSECChunks(r.Context(), entry, copySourceKey, destKey, dstPath)
	}

	// Single-part SSE-C object: use original logic
	// Determine copy strategy
	strategy, err := DetermineSSECCopyStrategy(entry.Extended, copySourceKey, destKey)
	if err != nil {
		return nil, nil, err
	}

	glog.V(2).Infof("SSE-C copy strategy for single-part %s: %v", r.URL.Path, strategy)

	switch strategy {
	case SSECCopyStrategyDirect:
		// FAST PATH: Direct chunk copy
		glog.V(2).Infof("Using fast path: direct chunk copy for %s", r.URL.Path)
		chunks, err := s3a.copyChunks(r.Context(), entry, dstPath)
		return chunks, nil, err

	case SSECCopyStrategyDecryptEncrypt:
		// SLOW PATH: Decrypt and re-encrypt
		glog.V(2).Infof("Using slow path: decrypt/re-encrypt for %s", r.URL.Path)
		chunks, destIV, err := s3a.copyChunksWithReencryption(r.Context(), entry, copySourceKey, destKey, dstPath)
		if err != nil {
			return nil, nil, err
		}

		// Create destination metadata with IV and SSE-C headers
		dstMetadata := make(map[string][]byte)
		if destKey != nil && len(destIV) > 0 {
			// Store the IV
			StoreSSECIVInMetadata(dstMetadata, destIV)

			// Store SSE-C algorithm and key MD5 for proper metadata
			dstMetadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte("AES256")
			dstMetadata[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(destKey.KeyMD5)

			glog.V(2).Infof("Prepared IV and SSE-C metadata for destination copy: %s", r.URL.Path)
		}

		return chunks, dstMetadata, nil

	default:
		return nil, nil, fmt.Errorf("unknown SSE-C copy strategy: %v", strategy)
	}
}

// copyChunksWithReencryption handles the slow path: decrypt source and re-encrypt for destination
// Returns the destination chunks and the IV used for encryption (if any)
func (s3a *S3ApiServer) copyChunksWithReencryption(ctx context.Context, entry *filer_pb.Entry, copySourceKey *SSECustomerKey, destKey *SSECustomerKey, dstPath string) ([]*filer_pb.FileChunk, []byte, error) {
	chunks := entry.GetChunks()
	// Chunks can overlap, so each gets an IV of its own. The object records the
	// first one, with which a single chunk is read.
	destIVs := make([][]byte, max(len(chunks), 1))
	if destKey != nil {
		for i := range destIVs {
			destIVs[i] = make([]byte, s3_constants.AESBlockSize)
			if _, err := io.ReadFull(rand.Reader, destIVs[i]); err != nil {
				return nil, nil, fmt.Errorf("failed to generate destination IV: %w", err)
			}
		}
	}

	dstChunks, err := s3a.copyChunksConcurrently(ctx, len(chunks), func(i int) (*filer_pb.FileChunk, error) {
		release, err := s3a.holdCopyBuffer(ctx, int64(chunks[i].Size))
		defer release()
		if err != nil {
			return nil, err
		}
		return s3a.copyChunkWithReencryption(chunks[i], copySourceKey, destKey, dstPath, entry.Extended, destIVs[i])
	})
	if err != nil {
		return nil, nil, err
	}
	return dstChunks, destIVs[0], nil
}

// copyChunkWithReencryption copies a single chunk with decrypt/re-encrypt
func (s3a *S3ApiServer) copyChunkWithReencryption(chunk *filer_pb.FileChunk, copySourceKey *SSECustomerKey, destKey *SSECustomerKey, dstPath string, srcMetadata map[string][]byte, destIV []byte) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, err
	}

	// Download encrypted chunk data
	encryptedData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download encrypted chunk data: %w", err)
	}
	encryptedData, err = s3a.decryptChunkVolumeCipher(encryptedData, chunk)
	if err != nil {
		return nil, err
	}

	var finalData []byte

	// Decrypt if source is encrypted
	if copySourceKey != nil {
		// Get IV from source metadata
		srcIV, err := GetSSECIVFromMetadata(srcMetadata)
		if err != nil {
			return nil, fmt.Errorf("failed to get IV from metadata: %w", err)
		}

		// Use counter offset based on chunk position in the original object
		decryptedReader, decErr := CreateSSECDecryptedReaderWithOffset(bytes.NewReader(encryptedData), copySourceKey, srcIV, uint64(chunk.Offset))
		if decErr != nil {
			return nil, fmt.Errorf("create decrypted reader: %w", decErr)
		}

		decryptedData, readErr := io.ReadAll(decryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("decrypt chunk data: %w", readErr)
		}
		finalData = decryptedData
	} else {
		// Source is unencrypted
		finalData = encryptedData
	}

	// Re-encrypt if destination should be encrypted
	if destKey != nil {
		// The counter starts at the chunk's position, as the read of a single chunk expects.
		encryptedReader, encErr := CreateSSECEncryptedReaderWithOffset(bytes.NewReader(finalData), destKey, destIV, uint64(chunk.Offset))
		if encErr != nil {
			return nil, fmt.Errorf("create encrypted reader: %w", encErr)
		}

		reencryptedData, readErr := io.ReadAll(encryptedReader)
		if readErr != nil {
			return nil, fmt.Errorf("re-encrypt chunk data: %w", readErr)
		}
		finalData = reencryptedData
		dstChunk.Size = uint64(len(finalData))

		// Tag the destination chunk as SSE-C with per-chunk metadata. Without
		// this the chunk's SseType stays NONE, detectPrimarySSEType returns
		// "None" on read (it counts SSE-C chunks; an entry whose only chunk
		// is NONE shows zero), and GetObjectHandler serves the still-encrypted
		// volume bytes raw without decryption — yielding deterministic byte
		// corruption on the SSE-C copy path (issue #9281).
		ssecMetadata, metaErr := SerializeSSECMetadata(destIV, destKey.KeyMD5, chunk.Offset)
		if metaErr != nil {
			return nil, fmt.Errorf("serialize SSE-C chunk metadata: %w", metaErr)
		}
		dstChunk.SseType = filer_pb.SSEType_SSE_C
		dstChunk.SseMetadata = ssecMetadata
	}

	dstChunk.ETag = util.Base64Encode(util.Md5(finalData))

	// Upload the processed data
	var uploadResult *operation.UploadResult
	err = s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, uint64(len(finalData)), func(target *filer_pb.AssignVolumeResponse) (uploadErr error) {
		uploadResult, uploadErr = s3a.uploadTransformedChunkData(finalData, target, dstPath)
		return uploadErr
	})
	if err != nil {
		return nil, fmt.Errorf("upload processed chunk data: %w", err)
	}
	if uploadResult != nil {
		dstChunk.CipherKey = uploadResult.CipherKey
		dstChunk.IsCompressed = uploadResult.Gzip > 0
	}

	return dstChunk, nil
}

// copyChunksWithSSEKMS handles SSE-KMS aware copying with smart fast/slow path selection
// Returns chunks and destination metadata like SSE-C for consistency
func (s3a *S3ApiServer) copyChunksWithSSEKMS(entry *filer_pb.Entry, r *http.Request, bucket string, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {

	// Parse SSE-KMS headers from copy request
	destKeyID, encryptionContext, bucketKeyEnabled, err := ParseSSEKMSCopyHeaders(r)
	if err != nil {
		return nil, nil, err
	}

	// Check if this is a multipart SSE-KMS object
	isMultipartSSEKMS := false
	sseKMSChunks := 0
	for i, chunk := range entry.GetChunks() {
		glog.V(4).Infof("Chunk %d: sseType=%d, hasKMSMetadata=%t", i, chunk.GetSseType(), len(chunk.GetSseMetadata()) > 0)
		if chunk.GetSseType() == filer_pb.SSEType_SSE_KMS {
			sseKMSChunks++
		}
	}
	isMultipartSSEKMS = sseKMSChunks > 1

	if isMultipartSSEKMS {
		glog.V(2).Infof("Detected multipart SSE-KMS object with %d encrypted chunks for copy", sseKMSChunks)
		return s3a.copyMultipartSSEKMSChunks(r.Context(), entry, destKeyID, encryptionContext, bucketKeyEnabled, dstPath, bucket)
	}

	// Single-part SSE-KMS object: use existing logic
	// If no SSE-KMS headers and source is not SSE-KMS encrypted, use regular copy
	if destKeyID == "" && !IsSSEKMSEncrypted(entry.Extended) {
		chunks, err := s3a.copyChunks(r.Context(), entry, dstPath)
		return chunks, nil, err
	}

	// Apply bucket default encryption if no explicit key specified
	if destKeyID == "" {
		bucketMetadata, err := s3a.getBucketMetadata(bucket)
		if err != nil {
			glog.V(2).Infof("Could not get bucket metadata for default encryption: %v", err)
		} else if bucketMetadata != nil && bucketMetadata.Encryption != nil && bucketMetadata.Encryption.SseAlgorithm == "aws:kms" {
			destKeyID = sseKMSKeyIDOrDefault(bucketMetadata.Encryption.KmsKeyId)
			bucketKeyEnabled = bucketMetadata.Encryption.BucketKeyEnabled
		}
	}

	// Determine copy strategy.
	//
	// DetermineSSEKMSCopyStrategy returns Direct when source and destination
	// share the same KMS key ID, but that's not enough on its own — if the
	// destination request changes the encryption context or the BucketKey
	// flag, the source ciphertext (and its embedded EDK + context) does not
	// satisfy the destination's request. Force the slow re-encrypt path in
	// that case so the destination object gets a freshly-wrapped EDK bound
	// to the requested context/flag.
	strategy, err := DetermineSSEKMSCopyStrategy(entry.Extended, destKeyID)
	if err != nil {
		return nil, nil, err
	}
	if strategy == SSEKMSCopyStrategyDirect && destKeyID != "" && !srcSSEKMSStateMatchesDest(entry.Extended, encryptionContext, bucketKeyEnabled) {
		glog.V(2).Infof("SSE-KMS direct copy rejected — encryption context or bucket-key flag differs; falling back to re-encrypt path for %s", dstPath)
		strategy = SSEKMSCopyStrategyDecryptEncrypt
	}

	glog.V(2).Infof("SSE-KMS copy strategy for %s: %v", dstPath, strategy)

	switch strategy {
	case SSEKMSCopyStrategyDirect:
		// FAST PATH: Direct chunk copy (same key or both unencrypted)
		glog.V(2).Infof("Using fast path: direct chunk copy for %s", dstPath)
		chunks, err := s3a.copyChunks(r.Context(), entry, dstPath)
		// For direct copy, generate destination metadata if we're encrypting to SSE-KMS
		var dstMetadata map[string][]byte
		if destKeyID != "" {
			dstMetadata = make(map[string][]byte)
			if encryptionContext == nil {
				encryptionContext = BuildEncryptionContext(bucket, dstPath, bucketKeyEnabled)
			}
			// Direct (same-key) fast path: chunks were copied as-is and now
			// carry the source's per-chunk SSE-KMS metadata (preserved by
			// createDestinationChunkPreservingSSE in copySingleChunk). Use
			// the first chunk's full key as entry-level so single-chunk
			// reads can unwrap the EDK on the GET path. Earlier this stored
			// only KeyID/context/bucketKey, which made single-chunk reads
			// fail at GET with "Invalid ciphertext format" (#9281).
			if len(chunks) > 0 && len(chunks[0].GetSseMetadata()) > 0 {
				dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = chunks[0].GetSseMetadata()
				glog.V(3).Infof("Set entry-level SSE-KMS key from first dst chunk for direct copy: keyID=%s", destKeyID)
			} else {
				sseKey := &SSEKMSKey{
					KeyID:             destKeyID,
					EncryptionContext: encryptionContext,
					BucketKeyEnabled:  bucketKeyEnabled,
				}
				if kmsMetadata, serializeErr := SerializeSSEKMSMetadata(sseKey); serializeErr == nil {
					dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = kmsMetadata
					glog.V(3).Infof("Generated SSE-KMS metadata for direct copy: keyID=%s", destKeyID)
				} else {
					glog.Errorf("Failed to serialize SSE-KMS metadata for direct copy: %v", serializeErr)
				}
			}
		}
		return chunks, dstMetadata, err

	case SSEKMSCopyStrategyDecryptEncrypt:
		// SLOW PATH: Decrypt source and re-encrypt for destination
		glog.V(2).Infof("Using slow path: decrypt/re-encrypt for %s", dstPath)
		return s3a.copyChunksWithSSEKMSReencryption(r.Context(), entry, destKeyID, encryptionContext, bucketKeyEnabled, dstPath, bucket)

	default:
		return nil, nil, fmt.Errorf("unknown SSE-KMS copy strategy: %v", strategy)
	}
}

// deserializeEntrySSEKMSKey returns the SSE-KMS key serialized into
// entry.Extended[SeaweedFSSSEKMSKey], or nil if the entry is not SSE-KMS
// encrypted. Errors are logged and treated as "not present" so the caller
// can fall back to per-chunk metadata or fail safely.
func deserializeEntrySSEKMSKey(entryExtended map[string][]byte) *SSEKMSKey {
	keyData, ok := entryExtended[s3_constants.SeaweedFSSSEKMSKey]
	if !ok || len(keyData) == 0 {
		return nil
	}
	k, err := DeserializeSSEKMSMetadata(keyData)
	if err != nil {
		glog.V(2).Infof("deserializeEntrySSEKMSKey: failed to deserialize entry-level SSE-KMS key: %v", err)
		return nil
	}
	return k
}

// resolveChunkSSEKMSKey picks the right SSE-KMS key to decrypt a chunk with:
// the chunk's own per-chunk metadata if present (the post-#9211 layout for
// new uploads), else the source object's entry-level key (legacy multipart
// objects). Returns nil + an error if neither is available; the caller can
// then surface a clear "missing metadata" error to the client. The selection
// must mirror the encryption side: each chunk is encrypted with the key
// recorded in its per-chunk metadata at write time, and entry-level metadata
// is the legacy fallback for parts that were written before per-chunk keys
// existed.
func resolveChunkSSEKMSKey(chunk *filer_pb.FileChunk, entryFallback *SSEKMSKey) (*SSEKMSKey, error) {
	if len(chunk.GetSseMetadata()) > 0 {
		key, err := DeserializeSSEKMSMetadata(chunk.GetSseMetadata())
		if err != nil {
			return nil, err
		}
		// PUT may have stored the key commitment only on the entry.
		if entryFallback != nil && len(key.KeyCommitment) == 0 && bytes.Equal(key.EncryptedDataKey, entryFallback.EncryptedDataKey) && bytes.Equal(key.IV, entryFallback.IV) {
			key.KeyCommitment = entryFallback.KeyCommitment
		}
		return key, nil
	}
	if entryFallback != nil {
		glog.V(2).Infof("resolveChunkSSEKMSKey: chunk %s has no per-chunk SSE-KMS metadata; falling back to entry-level key (legacy multipart object)", chunk.GetFileIdString())
		return entryFallback, nil
	}
	return nil, fmt.Errorf("SSE-KMS chunk %s missing per-chunk metadata and no entry-level key available", chunk.GetFileIdString())
}

// srcSSEKMSStateMatchesDest reports whether the source object's stored SSE-KMS
// state (encryption context + bucket-key flag) matches the destination request.
// Used to gate the SSE-KMS direct copy fast path: if either differs the source
// ciphertext can't satisfy the destination's request and we must re-encrypt.
func srcSSEKMSStateMatchesDest(srcMetadata map[string][]byte, dstContext map[string]string, dstBucketKeyEnabled bool) bool {
	srcKey := deserializeEntrySSEKMSKey(srcMetadata)
	if srcKey == nil {
		// Source isn't SSE-KMS encrypted (or its key data is malformed —
		// we conservatively let CanDirectCopySSEKMS make the call there).
		return true
	}
	if srcKey.BucketKeyEnabled != dstBucketKeyEnabled {
		return false
	}
	if !encryptionContextEqual(srcKey.EncryptionContext, dstContext) {
		return false
	}
	return true
}

// encryptionContextEqual treats nil and empty maps as equivalent so a request
// that omits the context header doesn't spuriously diverge from a stored one
// that was serialised as an empty map. reflect.DeepEqual returns false for
// nil-vs-empty, so the empty-case shortcut at the top is required.
func encryptionContextEqual(a, b map[string]string) bool {
	if len(a) == 0 && len(b) == 0 {
		return true
	}
	return reflect.DeepEqual(a, b)
}

// copyChunksWithSSEKMSReencryption handles the slow path: decrypt source and re-encrypt for destination
// Returns chunks and destination metadata like SSE-C for consistency
func (s3a *S3ApiServer) copyChunksWithSSEKMSReencryption(ctx context.Context, entry *filer_pb.Entry, destKeyID string, encryptionContext map[string]string, bucketKeyEnabled bool, dstPath, bucket string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	var dstChunks []*filer_pb.FileChunk

	// Deserialize the source's entry-level SSE-KMS key once. Used as the
	// per-chunk fallback for legacy multipart objects (see resolveChunkSSEKMSKey).
	sourceSSEKey := deserializeEntrySSEKMSKey(entry.Extended)
	if sourceSSEKey != nil {
		glog.V(3).Infof("Extracted source SSE-KMS key: keyID=%s, bucketKey=%t", sourceSSEKey.KeyID, sourceSSEKey.BucketKeyEnabled)
	}

	// A failure part-way leaves the chunks already copied unreferenced.
	rollback := s3a.newChunkCopyRollback()
	defer rollback.release()

	release, err := s3a.holdLargestChunk(ctx, entry.GetChunks())
	defer release()
	if err != nil {
		return nil, nil, err
	}

	// Process chunks
	for _, chunk := range entry.GetChunks() {
		if err := copyAbandoned(ctx); err != nil {
			return nil, nil, err
		}
		dstChunk, err := s3a.copyChunkWithSSEKMSReencryption(chunk, sourceSSEKey, destKeyID, encryptionContext, bucketKeyEnabled, dstPath, bucket)
		if err != nil {
			return nil, nil, fmt.Errorf("copy chunk with SSE-KMS re-encryption: %w", err)
		}
		rollback.add(dstChunk)
		dstChunks = append(dstChunks, dstChunk)
	}

	// Generate destination metadata for SSE-KMS encryption.
	//
	// For multi-chunk objects (isMultipartSSEKMS=true on read), the read path
	// uses per-chunk metadata (already set by copyChunkWithSSEKMSReencryption
	// after #9281). For single-chunk objects (isMultipartSSEKMS=false), the
	// read path falls back to the entry-level SSE-KMS key — so it must be a
	// fully-formed key (with EncryptedDataKey + IV), not just KeyID. Earlier
	// this stored only KeyID/context/bucketKey, leaving EncryptedDataKey
	// empty; reads then failed with "Invalid ciphertext format" when KMS was
	// asked to unwrap an empty EDK.
	//
	// Take the first destination chunk's full per-chunk metadata as the
	// canonical entry-level key — it includes a real EDK + IV minted by
	// CreateSSEKMSEncryptedReaderWithBucketKey.
	dstMetadata := make(map[string][]byte)
	if destKeyID != "" {
		if len(dstChunks) > 0 && len(dstChunks[0].GetSseMetadata()) > 0 {
			dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = dstChunks[0].GetSseMetadata()
			glog.V(3).Infof("Set entry-level SSE-KMS key from first dst chunk: keyID=%s, bucketKey=%t", destKeyID, bucketKeyEnabled)
		} else {
			// 0-byte (no chunks) or no SSE-KMS chunk to crib metadata from:
			// fall back to a stub key so the destination entry is still
			// recognised as SSE-KMS encrypted on read. Mirrors the fallback
			// in copyChunksWithSSEKMS direct branch and copyMultipartCrossEncryption.
			if encryptionContext == nil {
				encryptionContext = BuildEncryptionContext(bucket, dstPath, bucketKeyEnabled)
			}
			sseKey := &SSEKMSKey{
				KeyID:             destKeyID,
				EncryptionContext: encryptionContext,
				BucketKeyEnabled:  bucketKeyEnabled,
			}
			if kmsMetadata, serErr := SerializeSSEKMSMetadata(sseKey); serErr == nil {
				dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = kmsMetadata
			} else {
				glog.Errorf("Failed to serialize SSE-KMS metadata for 0-byte destination: %v", serErr)
			}
		}
	}

	rollback.commit()
	return dstChunks, dstMetadata, nil
}

// copyChunkWithSSEKMSReencryption copies a single chunk with SSE-KMS decrypt/re-encrypt
func (s3a *S3ApiServer) copyChunkWithSSEKMSReencryption(chunk *filer_pb.FileChunk, sourceSSEKey *SSEKMSKey, destKeyID string, encryptionContext map[string]string, bucketKeyEnabled bool, dstPath, bucket string) (*filer_pb.FileChunk, error) {
	// Create destination chunk
	dstChunk := s3a.createDestinationChunk(chunk, chunk.Offset, chunk.Size)

	// Prepare chunk copy (assign new volume and get source URL)
	fileId := chunk.GetFileIdString()
	assignResult, srcUrls, err := s3a.prepareChunkCopy(fileId, dstPath, chunk.Size)
	if err != nil {
		return nil, err
	}

	// Download chunk data
	chunkData, err := s3a.downloadChunkData(srcUrls, fileId, 0, int64(chunk.Size), chunk.CipherKey)
	if err != nil {
		return nil, fmt.Errorf("download chunk data: %w", err)
	}
	chunkData, err = s3a.decryptChunkVolumeCipher(chunkData, chunk)
	if err != nil {
		return nil, err
	}

	var finalData []byte

	// Decrypt source data if it's SSE-KMS encrypted.
	// Multipart SSE-KMS sources have a different EDK + IV per chunk; the
	// per-chunk metadata is the only place those values live, so we MUST use
	// the chunk's own metadata for decryption rather than the entry-level
	// sourceSSEKey (which only matches single-part objects). Earlier this
	// always decrypted with the entry-level key, which produced deterministic
	// wrong bytes on a multipart-source COPY (issue #9281). Use the shared
	// resolveChunkSSEKMSKey helper which centralises this selection.
	var chunkSSEKey *SSEKMSKey
	if chunk.GetSseType() == filer_pb.SSEType_SSE_KMS || sourceSSEKey != nil {
		var resolveErr error
		chunkSSEKey, resolveErr = resolveChunkSSEKMSKey(chunk, sourceSSEKey)
		if resolveErr != nil {
			return nil, fmt.Errorf("resolve SSE-KMS metadata: %w", resolveErr)
		}
	}
	if chunkSSEKey != nil {
		decryptedReader, err := CreateSSEKMSDecryptedReader(context.Background(), bytes.NewReader(chunkData), chunkSSEKey)
		if err != nil {
			return nil, fmt.Errorf("create SSE-KMS decrypted reader: %w", err)
		}

		decryptedData, err := io.ReadAll(decryptedReader)
		if err != nil {
			return nil, fmt.Errorf("decrypt chunk data: %w", err)
		}
		finalData = decryptedData
		glog.V(4).Infof("Decrypted chunk data: %d bytes → %d bytes", len(chunkData), len(finalData))
	} else {
		// Source is not SSE-KMS encrypted, use data as-is
		finalData = chunkData
	}

	// Re-encrypt if destination should be SSE-KMS encrypted
	if destKeyID != "" {
		// Encryption context should already be provided by the caller
		// But ensure we have a fallback for robustness
		if encryptionContext == nil {
			encryptionContext = BuildEncryptionContext(bucket, dstPath, bucketKeyEnabled)
		}

		encryptedReader, destSSEKey, err := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(finalData), destKeyID, encryptionContext, bucketKeyEnabled)
		if err != nil {
			return nil, fmt.Errorf("create SSE-KMS encrypted reader: %w", err)
		}

		reencryptedData, err := io.ReadAll(encryptedReader)
		if err != nil {
			return nil, fmt.Errorf("re-encrypt chunk data: %w", err)
		}

		originalSize := len(finalData)
		finalData = reencryptedData
		glog.V(4).Infof("Re-encrypted chunk data: %d bytes → %d bytes", originalSize, len(finalData))
		dstChunk.Size = uint64(len(finalData))

		// Tag the destination chunk as SSE-KMS with per-chunk metadata. Without
		// this, the chunk's SseType stays NONE, detectPrimarySSEType returns
		// "None" on read, and GetObjectHandler serves still-encrypted volume
		// bytes raw without decryption — yielding deterministic byte
		// corruption on the SSE-KMS copy path (issue #9281).
		//
		// CreateSSEKMSEncryptedReaderWithBucketKey returns destSSEKey freshly
		// populated with KeyID, EncryptionContext, EncryptedDataKey, IV and
		// BucketKey state, with the encryption stream initialised at counter 0
		// for THIS chunk's bytes (each chunk gets its own random IV, not a
		// base-IV-plus-offset scheme). ChunkOffset must therefore stay 0 on
		// read; setting it to chunk.Offset would advance the decryption IV by
		// chunk.Offset/16 blocks past the position the encryption was at,
		// producing deterministic garbage on chunks whose chunk.Offset > 0.
		destSSEKey.ChunkOffset = 0
		if metaErr := s3_sse.StampChunkSSEKMS(dstChunk, destSSEKey); metaErr != nil {
			return nil, fmt.Errorf("serialize SSE-KMS chunk metadata: %w", metaErr)
		}
	}

	// Upload the processed data
	var uploadResult *operation.UploadResult
	err = s3a.uploadCopiedChunk(dstChunk, assignResult, dstPath, uint64(len(finalData)), func(target *filer_pb.AssignVolumeResponse) (uploadErr error) {
		uploadResult, uploadErr = s3a.uploadTransformedChunkData(finalData, target, dstPath)
		return uploadErr
	})
	if err != nil {
		return nil, fmt.Errorf("upload processed chunk data: %w", err)
	}
	if uploadResult != nil {
		dstChunk.CipherKey = uploadResult.CipherKey
		dstChunk.IsCompressed = uploadResult.Gzip > 0
	}

	glog.V(3).Infof("Successfully processed SSE-KMS chunk re-encryption: src_key=%s, dst_key=%s, size=%d→%d",
		getKeyIDString(sourceSSEKey), destKeyID, len(chunkData), len(finalData))

	return dstChunk, nil
}

// getKeyIDString safely gets the KeyID from an SSEKMSKey, handling nil cases
func getKeyIDString(key *SSEKMSKey) string {
	if key == nil {
		return "none"
	}
	if key.KeyID == "" {
		return "default"
	}
	return key.KeyID
}

// EncryptionHeaderContext holds encryption type information and header classifications
type EncryptionHeaderContext struct {
	SrcSSEC, SrcSSEKMS, SrcSSES3                bool
	DstSSEC, DstSSEKMS, DstSSES3                bool
	IsSSECHeader, IsSSEKMSHeader, IsSSES3Header bool
}

// newEncryptionHeaderContext creates a context for encryption header processing
func newEncryptionHeaderContext(headerKey string, srcSSEC, srcSSEKMS, srcSSES3, dstSSEC, dstSSEKMS, dstSSES3 bool) *EncryptionHeaderContext {
	return &EncryptionHeaderContext{
		SrcSSEC: srcSSEC, SrcSSEKMS: srcSSEKMS, SrcSSES3: srcSSES3,
		DstSSEC: dstSSEC, DstSSEKMS: dstSSEKMS, DstSSES3: dstSSES3,
		IsSSECHeader:   isSSECHeader(headerKey),
		IsSSEKMSHeader: isSSEKMSHeader(headerKey, srcSSEKMS, dstSSEKMS),
		IsSSES3Header:  isSSES3Header(headerKey, srcSSES3, dstSSES3),
	}
}

// isSSECHeader checks if the header is SSE-C specific
func isSSECHeader(headerKey string) bool {
	return headerKey == s3_constants.AmzServerSideEncryptionCustomerAlgorithm ||
		headerKey == s3_constants.AmzServerSideEncryptionCustomerKeyMD5 ||
		headerKey == s3_constants.SeaweedFSSSEIV
}

// isSSEKMSHeader checks if the header is SSE-KMS specific
func isSSEKMSHeader(headerKey string, srcSSEKMS, dstSSEKMS bool) bool {
	return (headerKey == s3_constants.AmzServerSideEncryption && (srcSSEKMS || dstSSEKMS)) ||
		headerKey == s3_constants.AmzServerSideEncryptionAwsKmsKeyId ||
		headerKey == s3_constants.SeaweedFSSSEKMSKey ||
		headerKey == s3_constants.SeaweedFSSSEKMSKeyID ||
		headerKey == s3_constants.SeaweedFSSSEKMSEncryption ||
		headerKey == s3_constants.SeaweedFSSSEKMSBucketKeyEnabled ||
		headerKey == s3_constants.SeaweedFSSSEKMSEncryptionContext ||
		headerKey == s3_constants.SeaweedFSSSEKMSBaseIV
}

// isSSES3Header checks if the header is SSE-S3 specific
func isSSES3Header(headerKey string, srcSSES3, dstSSES3 bool) bool {
	return (headerKey == s3_constants.AmzServerSideEncryption && (srcSSES3 || dstSSES3)) ||
		headerKey == s3_constants.SeaweedFSSSES3Key ||
		headerKey == s3_constants.SeaweedFSSSES3Encryption ||
		headerKey == s3_constants.SeaweedFSSSES3BaseIV ||
		headerKey == s3_constants.SeaweedFSSSES3KeyData
}

// shouldSkipCrossEncryptionHeader handles cross-encryption copy scenarios
func (ctx *EncryptionHeaderContext) shouldSkipCrossEncryptionHeader() bool {
	// SSE-C to SSE-KMS: skip SSE-C headers
	if ctx.SrcSSEC && ctx.DstSSEKMS && ctx.IsSSECHeader {
		return true
	}

	// SSE-KMS to SSE-C: skip SSE-KMS headers
	if ctx.SrcSSEKMS && ctx.DstSSEC && ctx.IsSSEKMSHeader {
		return true
	}

	// SSE-C to SSE-S3: skip SSE-C headers
	if ctx.SrcSSEC && ctx.DstSSES3 && ctx.IsSSECHeader {
		return true
	}

	// SSE-S3 to SSE-C: skip SSE-S3 headers
	if ctx.SrcSSES3 && ctx.DstSSEC && ctx.IsSSES3Header {
		return true
	}

	// SSE-KMS to SSE-S3: skip SSE-KMS headers
	if ctx.SrcSSEKMS && ctx.DstSSES3 && ctx.IsSSEKMSHeader {
		return true
	}

	// SSE-S3 to SSE-KMS: skip SSE-S3 headers
	if ctx.SrcSSES3 && ctx.DstSSEKMS && ctx.IsSSES3Header {
		return true
	}

	return false
}

// shouldSkipEncryptedToUnencryptedHeader handles encrypted to unencrypted copy scenarios
func (ctx *EncryptionHeaderContext) shouldSkipEncryptedToUnencryptedHeader() bool {
	// Skip all encryption headers when copying from encrypted to unencrypted
	hasSourceEncryption := ctx.SrcSSEC || ctx.SrcSSEKMS || ctx.SrcSSES3
	hasDestinationEncryption := ctx.DstSSEC || ctx.DstSSEKMS || ctx.DstSSES3
	isAnyEncryptionHeader := ctx.IsSSECHeader || ctx.IsSSEKMSHeader || ctx.IsSSES3Header

	return hasSourceEncryption && !hasDestinationEncryption && isAnyEncryptionHeader
}

// cleanupVersioningMetadata removes versioning-related metadata from Extended attributes
// when copying to non-versioned or suspended-versioning buckets.
// This prevents objects in non-versioned buckets from carrying invalid versioning metadata.
// It also removes the source ETag to prevent metadata inconsistency, as a new ETag will be
// calculated for the destination object.
func cleanupVersioningMetadata(metadata map[string][]byte) {
	delete(metadata, s3_constants.ExtVersionIdKey)
	delete(metadata, s3_constants.ExtDeleteMarkerKey)
	delete(metadata, s3_constants.ExtIsLatestKey)
	delete(metadata, s3_constants.ExtETagKey)
}

// isOrphanedSSES3Header checks if a header is an orphaned SSE-S3 encryption header.
// An orphaned header is one where the encryption indicator exists but the actual key is missing.
// This can happen when an object was previously encrypted but then copied without encryption,
// leaving behind the header but removing the key. These orphaned headers should be stripped
// during copy operations to prevent confusion about the object's actual encryption state.
// Fixes GitHub issue #7562.
func isOrphanedSSES3Header(headerKey string, metadata map[string][]byte) bool {
	if headerKey != s3_constants.AmzServerSideEncryption {
		return false
	}

	// The header is AmzServerSideEncryption. Check if its value indicates SSE-S3.
	if string(metadata[headerKey]) == "AES256" {
		// It's an SSE-S3 header. It's orphaned if the actual encryption key is missing.
		_, hasKey := metadata[s3_constants.SeaweedFSSSES3Key]
		return !hasKey
	}

	return false
}

// shouldSkipEncryptionHeader determines if a header should be skipped when copying extended attributes
// based on the source and destination encryption types. This consolidates the repetitive logic for
// filtering encryption-related headers during copy operations.
func shouldSkipEncryptionHeader(headerKey string,
	srcSSEC, srcSSEKMS, srcSSES3 bool,
	dstSSEC, dstSSEKMS, dstSSES3 bool) bool {

	// Create context to reduce complexity and improve testability
	ctx := newEncryptionHeaderContext(headerKey, srcSSEC, srcSSEKMS, srcSSES3, dstSSEC, dstSSEKMS, dstSSES3)

	// If it's not an encryption header, don't skip it
	if !ctx.IsSSECHeader && !ctx.IsSSEKMSHeader && !ctx.IsSSES3Header {
		return false
	}

	// Handle cross-encryption scenarios (different encryption types)
	if ctx.shouldSkipCrossEncryptionHeader() {
		return true
	}

	// Handle encrypted to unencrypted scenarios
	if ctx.shouldSkipEncryptedToUnencryptedHeader() {
		return true
	}

	// Default: don't skip the header
	return false
}

// processInlineContentForCopy handles encryption/decryption for inline content during copy
// This fixes GitHub #7562 where small files stored inline weren't properly decrypted/re-encrypted
func (s3a *S3ApiServer) processInlineContentForCopy(
	entry *filer_pb.Entry, r *http.Request, dstBucket, dstObject string,
	srcSSEC, srcSSEKMS, srcSSES3 bool,
	dstSSEC, dstSSEKMS, dstSSES3 bool) ([]byte, map[string][]byte, error) {

	content := entry.Content
	var dstMetadata map[string][]byte

	// Check if source is encrypted and needs decryption
	srcEncrypted := srcSSEC || srcSSEKMS || srcSSES3

	// Check if destination needs encryption (explicit request or bucket default)
	dstNeedsEncryption := dstSSEC || dstSSEKMS || dstSSES3
	if !dstNeedsEncryption {
		// Check bucket default encryption
		bucketMetadata, err := s3a.getBucketMetadata(dstBucket)
		if err == nil && bucketMetadata != nil && bucketMetadata.Encryption != nil {
			switch bucketMetadata.Encryption.SseAlgorithm {
			case "aws:kms":
				dstSSEKMS = true
				dstNeedsEncryption = true
			case "AES256":
				dstSSES3 = true
				dstNeedsEncryption = true
			}
		}
	}

	// Decrypt source content if encrypted
	if srcEncrypted {
		decryptedContent, decErr := s3a.decryptInlineContent(entry, srcSSEC, srcSSEKMS, srcSSES3, r)
		if decErr != nil {
			return nil, nil, fmt.Errorf("failed to decrypt inline content: %w", decErr)
		}
		content = decryptedContent
		glog.V(3).Infof("Decrypted inline content: %d bytes", len(content))
	}

	// Re-encrypt if destination needs encryption
	if dstNeedsEncryption {
		encryptedContent, encMetadata, encErr := s3a.encryptInlineContent(content, dstBucket, dstObject, dstSSEC, dstSSEKMS, dstSSES3, r)
		if encErr != nil {
			return nil, nil, fmt.Errorf("failed to encrypt inline content: %w", encErr)
		}
		content = encryptedContent
		dstMetadata = encMetadata
		glog.V(3).Infof("Encrypted inline content: %d bytes", len(content))
	}

	return content, dstMetadata, nil
}

// decryptInlineContent decrypts inline content from an encrypted source
func (s3a *S3ApiServer) decryptInlineContent(entry *filer_pb.Entry, srcSSEC, srcSSEKMS, srcSSES3 bool, r *http.Request) ([]byte, error) {
	content := entry.Content

	if srcSSES3 {
		// Get SSE-S3 key from metadata
		keyData, exists := entry.Extended[s3_constants.SeaweedFSSSES3Key]
		if !exists {
			return nil, fmt.Errorf("SSE-S3 key not found in metadata")
		}

		keyManager := GetSSES3KeyManager()
		sseKey, err := DeserializeSSES3Metadata(keyData, keyManager)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize SSE-S3 key: %w", err)
		}

		// Get IV
		iv := sseKey.IV
		if len(iv) == 0 {
			return nil, fmt.Errorf("SSE-S3 IV not found")
		}

		// Decrypt content
		decryptedReader, err := CreateSSES3DecryptedReader(bytes.NewReader(content), sseKey, iv)
		if err != nil {
			return nil, fmt.Errorf("failed to create SSE-S3 decrypted reader: %w", err)
		}
		return io.ReadAll(decryptedReader)

	} else if srcSSEKMS {
		// Get SSE-KMS key from metadata
		keyData, exists := entry.Extended[s3_constants.SeaweedFSSSEKMSKey]
		if !exists {
			return nil, fmt.Errorf("SSE-KMS key not found in metadata")
		}

		sseKey, err := DeserializeSSEKMSMetadata(keyData)
		if err != nil {
			return nil, fmt.Errorf("failed to deserialize SSE-KMS key: %w", err)
		}

		// Decrypt content
		decryptedReader, err := CreateSSEKMSDecryptedReader(context.Background(), bytes.NewReader(content), sseKey)
		if err != nil {
			return nil, fmt.Errorf("failed to create SSE-KMS decrypted reader: %w", err)
		}
		return io.ReadAll(decryptedReader)

	} else if srcSSEC {
		// Get SSE-C key from request headers
		sourceKey, err := ParseSSECCopySourceHeaders(r)
		if err != nil {
			return nil, fmt.Errorf("failed to parse SSE-C copy source headers: %w", err)
		}

		// Get IV from metadata
		iv, err := GetSSECIVFromMetadata(entry.Extended)
		if err != nil {
			return nil, fmt.Errorf("failed to get SSE-C IV: %w", err)
		}

		// Decrypt content
		decryptedReader, err := CreateSSECDecryptedReader(bytes.NewReader(content), sourceKey, iv)
		if err != nil {
			return nil, fmt.Errorf("failed to create SSE-C decrypted reader: %w", err)
		}
		return io.ReadAll(decryptedReader)
	}

	// Source not encrypted, return as-is
	return content, nil
}

// encryptInlineContent encrypts inline content for the destination
func (s3a *S3ApiServer) encryptInlineContent(content []byte, dstBucket, dstObject string,
	dstSSEC, dstSSEKMS, dstSSES3 bool, r *http.Request) ([]byte, map[string][]byte, error) {

	dstMetadata := make(map[string][]byte)

	if dstSSES3 {
		// Generate SSE-S3 key
		keyManager := GetSSES3KeyManager()
		key, err := keyManager.GetOrCreateKey("")
		if err != nil {
			return nil, nil, fmt.Errorf("failed to generate SSE-S3 key: %w", err)
		}

		// Encrypt content
		encryptedReader, iv, err := CreateSSES3EncryptedReader(bytes.NewReader(content), key)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create SSE-S3 encrypted reader: %w", err)
		}

		encryptedContent, err := io.ReadAll(encryptedReader)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read encrypted content: %w", err)
		}

		// Store IV on key and serialize metadata
		key.IV = iv
		keyData, err := SerializeSSES3Metadata(key)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to serialize SSE-S3 metadata: %w", err)
		}

		dstMetadata[s3_constants.SeaweedFSSSES3Key] = keyData
		dstMetadata[s3_constants.AmzServerSideEncryption] = []byte("AES256")

		return encryptedContent, dstMetadata, nil

	} else if dstSSEKMS {
		// Parse SSE-KMS headers
		keyID, encryptionContext, bucketKeyEnabled, err := ParseSSEKMSCopyHeaders(r)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse SSE-KMS headers: %w", err)
		}

		// Build encryption context if needed
		if encryptionContext == nil {
			encryptionContext = BuildEncryptionContext(dstBucket, dstObject, bucketKeyEnabled)
		}

		// Encrypt content
		encryptedReader, sseKey, err := CreateSSEKMSEncryptedReaderWithBucketKey(
			context.Background(), bytes.NewReader(content), keyID, encryptionContext, bucketKeyEnabled)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create SSE-KMS encrypted reader: %w", err)
		}

		encryptedContent, err := io.ReadAll(encryptedReader)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read encrypted content: %w", err)
		}

		// Serialize metadata
		keyData, err := SerializeSSEKMSMetadata(sseKey)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to serialize SSE-KMS metadata: %w", err)
		}

		dstMetadata[s3_constants.SeaweedFSSSEKMSKey] = keyData
		dstMetadata[s3_constants.AmzServerSideEncryption] = []byte("aws:kms")

		return encryptedContent, dstMetadata, nil

	} else if dstSSEC {
		// Parse SSE-C headers
		destKey, err := ParseSSECHeaders(r)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to parse SSE-C headers: %w", err)
		}

		// Encrypt content
		encryptedReader, iv, err := CreateSSECEncryptedReader(bytes.NewReader(content), destKey)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create SSE-C encrypted reader: %w", err)
		}

		encryptedContent, err := io.ReadAll(encryptedReader)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to read encrypted content: %w", err)
		}

		// Store IV in metadata
		StoreSSECIVInMetadata(dstMetadata, iv)
		dstMetadata[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []byte("AES256")
		dstMetadata[s3_constants.AmzServerSideEncryptionCustomerKeyMD5] = []byte(destKey.KeyMD5)

		return encryptedContent, dstMetadata, nil
	}

	// No encryption needed
	return content, nil, nil
}
