package s3api

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/pquerna/cachecontrol/cacheobject"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/security"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Object lock validation errors
var (
	ErrObjectLockVersioningRequired          = errors.New("object lock headers can only be used on buckets with Object Lock enabled")
	ErrObjectLockInQuery                     = errors.New("object lock parameters in the query need a presigned request of signature V4")
	ErrInvalidObjectLockMode                 = errors.New("invalid object lock mode")
	ErrInvalidLegalHoldStatus                = errors.New("invalid legal hold status")
	ErrInvalidRetentionDateFormat            = errors.New("invalid retention until date format")
	ErrRetentionDateMustBeFuture             = errors.New("retain until date must be in the future")
	ErrObjectLockModeRequiresDate            = errors.New("object lock mode requires retention until date")
	ErrRetentionDateRequiresMode             = errors.New("retention until date requires object lock mode")
	ErrGovernanceBypassVersioningRequired    = errors.New("governance bypass header can only be used on buckets with Object Lock enabled")
	ErrObjectLockNotAuthorized               = errors.New("object lock headers require the corresponding object lock permission")
	ErrInvalidObjectLockDuration             = errors.New("object lock duration must be greater than 0 days")
	ErrObjectLockDurationExceeded            = errors.New("object lock duration exceeds maximum allowed days")
	ErrObjectLockConfigurationMissingEnabled = errors.New("object lock configuration must specify ObjectLockEnabled")
	ErrInvalidObjectLockEnabledValue         = errors.New("invalid object lock enabled value")
	ErrRuleMissingDefaultRetention           = errors.New("rule configuration must specify DefaultRetention")
	ErrDefaultRetentionMissingMode           = errors.New("default retention must specify Mode")
	ErrInvalidDefaultRetentionMode           = errors.New("invalid default retention mode")
	ErrDefaultRetentionMissingPeriod         = errors.New("default retention must specify either Days or Years")
	ErrDefaultRetentionBothDaysAndYears      = errors.New("default retention cannot specify both Days and Years")
	ErrDefaultRetentionDaysOutOfRange        = errors.New("default retention days must be between 0 and 36500")
	ErrDefaultRetentionYearsOutOfRange       = errors.New("default retention years must be between 0 and 100")
)

// hasExplicitEncryption checks if any explicit encryption was provided in the request.
// This helper improves readability and makes the encryption check condition more explicit.
func hasExplicitEncryption(customerKey *SSECustomerKey, sseKMSKey *SSEKMSKey, sseS3Key *SSES3Key) bool {
	return customerKey != nil || sseKMSKey != nil || sseS3Key != nil
}

// BucketDefaultEncryptionResult holds the result of bucket default encryption processing
type BucketDefaultEncryptionResult struct {
	DataReader io.Reader
	SSES3Key   *SSES3Key
	SSEKMSKey  *SSEKMSKey
}

// SSEResponseMetadata holds encryption metadata needed for HTTP response headers
type SSEResponseMetadata struct {
	SSEType           string
	KMSKeyID          string
	BucketKeyEnabled  bool
	EncryptionContext string
	// Checksum fields for S3 additional checksum support
	ChecksumHeaderName string // e.g. "X-Amz-Checksum-Sha256"
	ChecksumValue      string // base64-encoded checksum value
	ChecksumType       string // empty for a part, which AWS does not answer with one
}

func (s3a *S3ApiServer) PutObjectHandler(w http.ResponseWriter, r *http.Request) {
	// http://docs.aws.amazon.com/AmazonS3/latest/dev/UploadingObjects.html

	bucket, object := s3_constants.GetBucketAndObject(r)
	r, commit := withObjectCommit(r)

	// A copy-source header that did not satisfy the CopyObject route is
	// malformed (it needs a '/' separating source bucket from key), and a
	// partNumber/uploadId pair that did not satisfy the UploadPart route is
	// malformed too; neither should be silently written as a plain object.
	if r.Header.Get("X-Amz-Copy-Source") != "" {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidCopySource)
		return
	}
	if r.URL.Query().Has("partNumber") || r.URL.Query().Has("uploadId") {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}

	_, err := validateContentMd5(r.Header)
	if err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidDigest)
		return
	}
	glog.V(2).Infof("PutObjectHandler bucket=%s object=%s size=%d", bucket, object, r.ContentLength)
	if len(object) > s3_constants.MaxS3ObjectKeyLength {
		s3err.WriteErrorResponse(w, r, s3err.ErrKeyTooLongError)
		return
	}
	isVerify, err := s3a.validateTableBucketObjectPathOrVerify(bucket, object)
	if err != nil {
		s3a.writeTableLayoutDenied(w, r, bucket, object)
		return
	}
	if isVerify && !volumeVerifyPutAllowed(r, object) {
		// a verification key refused for its headers or age, not for the layout
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	if errCode := s3a.checkVersionFileWrite(bucket, object, "PutObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// The bucket's policy reaches the engine when the bucket loads; a missing
	// bucket passes so auto-create below still applies.
	if _, errCode := s3a.getBucketConfig(bucket); errCode != s3err.ErrNone && errCode != s3err.ErrNoSuchBucket {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if errCode := s3a.checkNewBucket(r, object); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if errCode, _ := s3a.checkPolicyWithEntry(r, bucket, object, string(s3_constants.ACTION_WRITE), "", nil); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	if !isExtractZip(r) {
		if errCode := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, "", string(s3_constants.ACTION_WRITE), "PutObjectHandler"); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
	}

	if errCode := s3a.checkConditionalHeaders(r, bucket, object); errCode != s3err.ErrNone {
		// The answer tells what is stored now, so the policy is asked about that, too.
		if code := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, "", string(s3_constants.ACTION_WRITE), "PutObjectHandler"); code != s3err.ErrNone {
			errCode = code
		}
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if errCode := ValidateRequestEncryption(r.Header); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	tagSet, headerCode := validatePutHeaders(r)
	if headerCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, headerCode)
		return
	}

	if r.Header.Get("Cache-Control") != "" {
		if _, err = cacheobject.ParseRequestCacheControl(r.Header.Get("Cache-Control")); err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
	}

	if r.Header.Get("Expires") != "" {
		if _, err = time.Parse(http.TimeFormat, r.Header.Get("Expires")); err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrMalformedDate)
			return
		}
	}

	dataReader, s3ErrCode := getRequestDataReader(s3a, r)
	if s3ErrCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, s3ErrCode)
		return
	}
	defer dataReader.Close()

	if isExtractZip(r) {
		s3a.extractZipObject(w, r, bucket, object, dataReader)
		return
	}
	// The mount publishes through this handler too, and sends its POST once: a
	// SlowDown would fail the application's write instead of costing a retry.
	if mountSSES3Collection(r.Context()) == "" {
		r = withPutChunkTimeout(r)
	}

	objectContentType := r.Header.Get("Content-Type")
	var eventETag, eventVersionID string
	isDirectoryMarker := strings.HasSuffix(object, "/")
	if isDirectoryMarker && putObjectBodySize(r) > maxDirectoryMarkerContentSize {
		// Past what a marker holds, only a versioned write keeps the key whole.
		// Otherwise the body is refused before any of it is read; one of unknown
		// length is checked as it is read, below.
		versioningState, vErr := s3a.getVersioningState(bucket)
		if vErr != nil && !errors.Is(vErr, filer_pb.ErrNotFound) {
			glog.Errorf("PutObjectHandler: failed to check versioning for bucket %s: %v", bucket, vErr)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
		if versioningState != s3_constants.VersioningEnabled {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
			return
		}
		isDirectoryMarker = false
	}
	if isDirectoryMarker {
		// The filer mkdir below would implicitly create a missing bucket, so gate it
		// on the same auto-create policy as regular uploads.
		if err := s3a.checkBucket(r, bucket); err == s3err.ErrNoSuchBucket {
			if !s3a.handleAutoCreateBucket(w, r, bucket, object, "PutObjectHandler") {
				return
			}
		} else if err != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, err)
			return
		}

		var aclCode s3err.ErrorCode
		r, aclCode = s3a.preparePutObjectACL(r, bucket)
		if aclCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, aclCode)
			return
		}

		objectLockEnabled, lockErr := s3a.isObjectLockEnabledOnFiler(bucket)
		if lockErr != nil && !errors.Is(lockErr, filer_pb.ErrNotFound) {
			glog.Errorf("PutObjectHandler: failed to check object lock for bucket %s: %v", bucket, lockErr)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
		if validationErr := s3a.validateObjectLockHeaders(r, bucket, object, objectLockEnabled); validationErr != nil {
			glog.V(2).Infof("PutObjectHandler: object lock header validation failed for %s/%s: %v", bucket, object, validationErr)
			s3err.WriteErrorResponse(w, r, mapValidationErrorToS3Error(validationErr))
			return
		}
		dirEtag, errCode, sseRespMetadata := s3a.putDirectoryMarker(r, bucket, object, dataReader, tagSet)
		if errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}
		eventETag = dirEtag
		s3a.setSSEResponseHeaders(w, r, sseRespMetadata)
		setEtag(w, dirEtag)
	} else {
		// Get detailed versioning state for the bucket
		versioningState, err := s3a.getVersioningState(bucket)
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				// Auto-create bucket if it doesn't exist (requires Admin permission)
				if !s3a.handleAutoCreateBucket(w, r, bucket, object, "PutObjectHandler") {
					return
				}
				// Re-fetch versioning state to handle race conditions where
				// another process might have created the bucket with versioning enabled.
				versioningState, err = s3a.getVersioningState(bucket)
				if err != nil {
					glog.Errorf("Error re-checking versioning status for bucket %s after auto-creation: %v", bucket, err)
					s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
					return
				}
			} else {
				glog.Errorf("Error checking versioning status for bucket %s: %v", bucket, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
				return
			}
		}

		// A "dir/" key gets here only past what a marker holds; recheck against
		// the state this write uses, in case versioning changed since.
		if strings.HasSuffix(object, "/") && versioningState != s3_constants.VersioningEnabled {
			s3err.WriteErrorResponse(w, r, s3err.ErrEntityTooLarge)
			return
		}

		var aclCode s3err.ErrorCode
		r, aclCode = s3a.preparePutObjectACL(r, bucket)
		if aclCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, aclCode)
			return
		}

		versioningEnabled := (versioningState == s3_constants.VersioningEnabled)
		versioningConfigured := (versioningState != "")
		if mountSSES3Collection(r.Context()) != "" && versioningConfigured {
			s3err.WriteErrorResponse(w, r, s3err.ErrNotImplemented)
			return
		}

		glog.V(3).Infof("PutObjectHandler: bucket=%s, object=%s, versioningState='%s', versioningEnabled=%v, versioningConfigured=%v", bucket, object, versioningState, versioningEnabled, versioningConfigured)

		// Check if Object Lock is enabled for this bucket
		objectLockEnabled, err := s3a.isObjectLockEnabled(bucket)
		if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
			glog.Errorf("Error checking Object Lock status for bucket %s: %v", bucket, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}

		// Validate object lock headers before processing
		if err := s3a.validateObjectLockHeaders(r, bucket, object, objectLockEnabled); err != nil {
			glog.V(2).Infof("PutObjectHandler: object lock header validation failed for bucket %s, object %s: %v", bucket, object, err)
			s3err.WriteErrorResponse(w, r, mapValidationErrorToS3Error(err))
			return
		}

		// For non-versioned buckets, check if existing object has object lock protections
		// that would prevent overwrite (PUT operations overwrite existing objects in non-versioned buckets)
		if !versioningConfigured {
			governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(r, bucket, object)
			if err := s3a.enforceObjectLockProtections(r, bucket, object, "", governanceBypassAllowed); err != nil {
				glog.V(2).Infof("PutObjectHandler: object lock permissions check failed for %s/%s: %v", bucket, object, err)
				s3err.WriteErrorResponse(w, r, objectLockErrorCode(err))
				return
			}
		}

		switch versioningState {
		case s3_constants.VersioningEnabled:
			// Handle enabled versioning - create new versions with real version IDs
			glog.V(3).Infof("PutObjectHandler: ENABLED versioning detected for %s/%s, calling putVersionedObject", bucket, object)
			versionId, etag, errCode, sseMetadata := s3a.putVersionedObject(r, bucket, object, dataReader, objectContentType)
			if errCode != s3err.ErrNone {
				glog.Errorf("PutObjectHandler: putVersionedObject failed with errCode=%v for %s/%s", errCode, bucket, object)
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}

			glog.V(3).Infof("PutObjectHandler: putVersionedObject returned versionId=%s, etag=%s for %s/%s", versionId, etag, bucket, object)

			// Set version ID in response header
			if versionId != "" {
				w.Header().Set("x-amz-version-id", versionId)
				glog.V(3).Infof("PutObjectHandler: set x-amz-version-id header to %s for %s/%s", versionId, bucket, object)
			} else {
				glog.Errorf("PutObjectHandler: CRITICAL - versionId is EMPTY for versioned bucket %s, object %s", bucket, object)
			}

			// Set ETag in response
			setEtag(w, etag)
			eventETag, eventVersionID = etag, versionId

			// Set SSE response headers for versioned objects
			s3a.setSSEResponseHeaders(w, r, sseMetadata)

		case s3_constants.VersioningSuspended:
			// Handle suspended versioning - overwrite with "null" version ID but preserve existing versions
			glog.V(3).Infof("PutObjectHandler: SUSPENDED versioning detected for %s/%s, calling putSuspendedVersioningObject", bucket, object)
			etag, errCode, sseMetadata := s3a.putSuspendedVersioningObject(r, bucket, object, dataReader, objectContentType)
			if errCode != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}

			// Note: Suspended versioning should NOT return x-amz-version-id header per AWS S3 spec
			// The object is stored with "null" version internally but no version header is returned

			// Set ETag in response
			setEtag(w, etag)
			eventETag = etag

			// Set SSE response headers for suspended versioning
			s3a.setSSEResponseHeaders(w, r, sseMetadata)
		default:
			// Handle regular PUT (never configured versioning)
			filePath := s3a.toFilerPath(bucket, object)
			if objectContentType == "" && !(r.Method == http.MethodPost && r.Header.Get("If-Match") != "" && r.Context().Value(mountSSES3CollectionKey{}) != nil) {
				dataReader = mimeDetect(r, dataReader)
			}

			ttlSec := s3a.lifecycleTTLForObjectWrite(bucket, object, putObjectBodySize(r))
			etag, errCode, sseMetadata := s3a.putToFiler(r, filePath, dataReader, bucket, object, 1, ttlSec, nil, false, "")

			if errCode != s3err.ErrNone {
				s3err.WriteErrorResponse(w, r, errCode)
				return
			}

			// No version ID header for never-configured versioning
			setEtag(w, etag)
			eventETag = etag

			// Set SSE response headers based on encryption type used
			s3a.setSSEResponseHeaders(w, r, sseMetadata)
		}
	}
	stats_collect.RecordBucketActiveTime(bucket)
	stats_collect.S3UploadedObjectsCounter.WithLabelValues(bucket).Inc()

	logTsNs, size := commit.noted()
	s3a.publishObjectEvent(r, s3notification.Event{
		Name: s3notification.EventObjectCreatedPut, Bucket: bucket, Key: object,
		Size: size, ETag: eventETag, VersionID: eventVersionID, LogTsNs: logTsNs,
	})
	writeSuccessResponseEmpty(w, r)
}

// maxDirectoryMarkerContentSize is the most content a "dir/" marker can carry. The
// key is stored as the filer directory itself, its content inline in the entry,
// where every listing of the parent and every metadata subscriber receives it.
// Only a versioning-enabled bucket takes a larger body, as a versioned object:
// the unversioned paths name the entry by the last path element, so "dir/"
// would land on the object "dir/dir".
const maxDirectoryMarkerContentSize = 1024

// putObjectBodySize is the length the body of a PUT declares, or -1
// when it declares none. An aws-chunked body counts by its decoded length, which
// getRequestDataReader holds it to, never by the encoded Content-Length.
func putObjectBodySize(r *http.Request) int64 {
	if isAwsChunkedUpload(r) {
		if decoded, ok := decodedContentLength(r); ok {
			return decoded
		}
		return -1
	}
	return r.ContentLength
}

func (s3a *S3ApiServer) withObjectWriteLock(bucket, object string, preconditionFn func() s3err.ErrorCode, fn func() s3err.ErrorCode) s3err.ErrorCode {
	runPrecondition := func() s3err.ErrorCode {
		if preconditionFn == nil {
			return s3err.ErrNone
		}
		return preconditionFn()
	}

	if object == "" || s3a.newObjectWriteLock == nil {
		if errCode := runPrecondition(); errCode != s3err.ErrNone {
			return errCode
		}
		return fn()
	}

	lock, err := s3a.newObjectWriteLock(bucket, object)
	if err != nil {
		glog.Warningf("withObjectWriteLock: %v", err)
		return s3err.ErrServiceUnavailable
	}
	if lock == nil {
		if errCode := runPrecondition(); errCode != s3err.ErrNone {
			return errCode
		}
		return fn()
	}
	defer func() {
		if err := lock.StopShortLivedLock(); err != nil {
			glog.Warningf("withObjectWriteLock: failed to release lock for %s/%s: %v", bucket, object, err)
		}
	}()

	if errCode := runPrecondition(); errCode != s3err.ErrNone {
		return errCode
	}

	return fn()
}

// putFinalize folds an object write's finalize into its create. On the routed
// path the mutations it builds at commit time ride in the entry's PUT transaction
// under lockKey, committing atomically (e.g. the .versions pointer flip); off the
// ring afterCreate does the equivalent under the object write lock. A finalize
// with no mutations runs only via afterCreate.
type putFinalize struct {
	lockKey     string
	mutations   func() []*filer_pb.ObjectMutation
	afterCreate func(entry *filer_pb.Entry) s3err.ErrorCode
	// conditionAltKey is the .versions directory of a suspended-versioning
	// write. Its pointer names the current version, unless that is the entry at
	// the write path, so check and write stay under the filer lock
	conditionAltKey string
	// newVersion re-mints a versioned write's id at commit time, so the
	// version orders after every write committed during its upload or lock
	// wait. It renames entry and returns the new write path.
	newVersion func(entry *filer_pb.Entry) string
	// latestGuard returns the condition the routed version PUT carries on
	// the .versions entry read before the id is minted: a version committed
	// in between may order after the new id, so the PUT re-mints.
	latestGuard func() (string, *filer_pb.WriteCondition)
}

// maxLatestGuardAttempts counts the one with the entry read before the upload.
const maxLatestGuardAttempts = 4

const (
	// defaultUploadChunkSizeMB applies when the filer reports no -maxMB.
	defaultUploadChunkSizeMB = 8
	// maxUploadChunkSizeMB keeps the byte count inside int32.
	maxUploadChunkSizeMB = 2047
)

// uploadChunkSize is how large a chunk the S3 write path cuts. It follows the
// filer's -maxMB so an object written through S3 chunks the same way the same
// bytes written through the filer, WebDAV or a mount would.
func (s3a *S3ApiServer) uploadChunkSize() int32 {
	sizeMB := s3a.option.MaxMB
	if sizeMB <= 0 {
		sizeMB = defaultUploadChunkSizeMB
	}
	if sizeMB > maxUploadChunkSizeMB {
		sizeMB = maxUploadChunkSizeMB
	}
	return sizeMB * 1024 * 1024
}

// multipartPartContextKey marks a putToFiler request as writing a staged
// multipart part, carrying the filer the upload's directory lives on.
// Encryption for the upload is decided at CreateMultipartUpload and replayed
// through request headers, so bucket default encryption must not be
// re-evaluated for part writes.
type multipartPartContextKey struct{}

func withMultipartPart(r *http.Request, upload uploadFilerClient) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), multipartPartContextKey{}, upload))
}

// validatePutHeaders checks x-amz-storage-class, x-amz-tagging and
// x-amz-write-offset-bytes, so the handlers can reject them before reading the
// body and putToFiler before uploading any chunk. It returns the parsed tag set.
func validatePutHeaders(r *http.Request) (map[string]string, s3err.ErrorCode) {
	if writeOffsetRequested(r) {
		return nil, s3err.ErrNotImplemented
	}
	if sc := r.Header.Get(s3_constants.AmzStorageClass); sc != "" && !validateStorageClass(sc) {
		return nil, s3err.ErrInvalidStorageClass
	}
	tagging := r.Header.Get(s3_constants.AmzObjectTagging)
	if tagging == "" {
		return nil, s3err.ErrNone
	}
	tagSet, err := parseTagsHeader(tagging)
	if err == nil {
		err = ValidateTags(tagSet)
	}
	if err != nil {
		glog.V(1).Infof("invalid tagging header %q: %v", tagging, err)
		return nil, s3err.ErrInvalidTag
	}
	return tagSet, s3err.ErrNone
}

func isMultipartPartRequest(r *http.Request) bool {
	_, marked := multipartPartUpload(r)
	return marked
}

func multipartPartUpload(r *http.Request) (uploadFilerClient, bool) {
	upload, marked := r.Context().Value(multipartPartContextKey{}).(uploadFilerClient)
	return upload, marked
}

// newPutChunkedUploadOption builds the chunked-upload options putToFiler uses.
// Every chunk records the object path as the needle's Content-Location pair.
func (s3a *S3ApiServer) newPutChunkedUploadOption(r *http.Request, bucket, object, collection string,
	assignFunc func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error)) *operation.ChunkedUploadOption {
	const smallFileLimit = 256 * 1024 // 256KB - store inline in filer
	return &operation.ChunkedUploadOption{
		ChunkSize:       s3a.uploadChunkSize(),
		SmallFileLimit:  smallFileLimit,
		Collection:      collection,
		DataCenter:      s3a.option.DataCenter,
		SaveSmallInline: false, // S3 API always creates chunks, never stores inline
		MimeType:        r.Header.Get("Content-Type"),
		Cipher:          s3a.cipher, // encrypt data on volume servers
		PairMap:         contentLocationPairMap(s3a.objectContentLocation(r, bucket, object)),
		AssignFunc:      assignFunc,
		LookupJwtFunc:   s3a.lookupVolumeJwt,
		// A body that crawls below the minimum rate is cut and answered as
		// SlowDown, so the gateway does not hold chunk buffers on it.
		BodyDeadline: true,
		// putToFiler hashes the body itself, before any SSE encryption.
		SkipMd5Hash:  true,
		ChunkTimeout: putChunkTimeout(r),
	}
}

// putDirectoryMarker stores the body of a "dir/" key as the marker on the
// directory's own entry. A body past what a marker holds is refused.
func (s3a *S3ApiServer) putDirectoryMarker(r *http.Request, bucket, object string, dataReader io.Reader, tagSet map[string]string) (etag string, errCode s3err.ErrorCode, sseMetadata SSEResponseMetadata) {
	replace, errCode := s3a.newReplaceCheck(r, bucket, object, "")
	if errCode != s3err.ErrNone {
		return "", errCode, SSEResponseMetadata{}
	}
	objectContentType := r.Header.Get("Content-Type")

	// Split the object into directory path and name
	objectWithoutSlash := strings.TrimSuffix(object, "/")
	dirName := path.Dir(objectWithoutSlash)
	entryName := path.Base(objectWithoutSlash)

	if dirName == "." {
		dirName = ""
	}
	dirName = strings.TrimPrefix(dirName, "/")

	// Construct full directory path
	fullDirPath := s3a.bucketDir(bucket)
	if dirName != "" {
		fullDirPath = fullDirPath + "/" + dirName
	}

	// Read any content through dataReader (handles chunked encoding properly),
	// never more than a marker holds plus the byte that proves it too large.
	dirContent, readErr := io.ReadAll(io.LimitReader(dataReader, maxDirectoryMarkerContentSize+1))
	if readErr != nil {
		glog.Errorf("PutObjectHandler: failed to read directory marker content %s/%s: %v", bucket, object, readErr)
		if errors.Is(readErr, io.ErrUnexpectedEOF) {
			readErr = operation.ErrTruncatedBody // as the chunked upload of an object names it
		}
		return "", mapChunkedUploadErrorToS3Error(r.Context(), readErr), SSEResponseMetadata{}
	}
	if len(dirContent) > maxDirectoryMarkerContentSize {
		return "", s3err.ErrEntityTooLarge, SSEResponseMetadata{}
	}

	// ETag of the marker content, empty or not
	dirMd5 := util.Md5(dirContent)
	expectedMd5, md5Err := validateContentMd5(r.Header)
	if md5Err != nil {
		return "", s3err.ErrInvalidDigest, SSEResponseMetadata{}
	}
	if len(expectedMd5) > 0 && !contentMd5Matches(util.BodyMd5Of(dirMd5, dirContent), expectedMd5) {
		return "", s3err.ErrBadDigest, SSEResponseMetadata{}
	}
	checksumAlgo, checksumHeaderName, checksumErrCode := detectRequestedChecksumAlgorithm(r)
	if checksumErrCode != s3err.ErrNone {
		return "", checksumErrCode, SSEResponseMetadata{}
	}
	if checksumAlgo == ChecksumAlgorithmNone {
		checksumAlgo, checksumHeaderName = ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME
	}
	checksumValue := ""
	if checksumHash := getCheckSumWriter(checksumAlgo); checksumHash != nil {
		checksumHash.Write(dirContent)
		checksumValue = base64.StdEncoding.EncodeToString(checksumHash.Sum(nil))
		if expected := lookupHeaderOrQuery(r, parseRequestQuery(r), checksumHeaderName); expected != "" && expected != checksumValue {
			return "", s3err.ErrBadDigest, SSEResponseMetadata{}
		}
	}
	markerSize := int64(len(dirContent))

	// SSE applies to marker content too — it is stored in entry.Content
	if !IsSSECRequest(r) && r.Header.Get(s3_constants.AmzServerSideEncryption) == "" {
		encryptionConfig, encErr := s3a.GetBucketEncryptionConfig(bucket)
		if encErr != nil && !errors.Is(encErr, ErrNoEncryptionConfig) {
			glog.Errorf("putDirectoryMarker: read encryption config for bucket %s: %v", bucket, encErr)
			return "", s3err.ErrInternalError, SSEResponseMetadata{}
		}
		applyCopyBucketDefaultEncryptionHeaders(r, encryptionConfig)
	}
	sseResult, sseErrCode := s3a.handleAllSSEEncryption(r, bytes.NewReader(dirContent), 0)
	if sseErrCode != s3err.ErrNone {
		return "", sseErrCode, SSEResponseMetadata{}
	}
	dirContent, err := io.ReadAll(sseResult.DataReader)
	if err != nil {
		glog.Errorf("PutObjectHandler: failed to encrypt directory marker content %s/%s: %v", bucket, object, err)
		return "", s3err.ErrInternalError, SSEResponseMetadata{}
	}
	if sseResult.CustomerKey != nil {
		// As in putToFiler, the ETag of an SSE-C object is not about its plaintext.
		dirMd5 = util.Md5(dirContent)
	}
	dirEtag := fmt.Sprintf("%x", dirMd5)

	glog.V(2).Infof("PutObjectHandler: explicit directory marker %s/%s (contentType=%q, len=%d)",
		bucket, object, objectContentType, r.ContentLength)
	markerStorageClass, scCode := s3a.objectStorageClass(r.Header, bucket)
	if scCode != s3err.ErrNone {
		return "", scCode, SSEResponseMetadata{}
	}
	versioned, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		glog.Errorf("PutObjectHandler: read versioning of bucket %s: %v", bucket, err)
		return "", s3err.ErrInternalError, SSEResponseMetadata{}
	}
	// The marker replaces the entry at the path, which is checked under the
	// same lock the marker delete takes.
	markerCode := s3a.withObjectWriteLock(bucket, object, func() s3err.ErrorCode {
		return s3a.checkConditionalHeaders(r, bucket, object)
	}, func() s3err.ErrorCode {
		return s3a.writeDirectoryMarker(r, replace, fullDirPath, entryName,
			func(entry *filer_pb.Entry) {
				if objectContentType == "" {
					objectContentType = s3_constants.FolderMimeType
				}
				if len(dirContent) > 0 {
					entry.Content = dirContent
				}
				entry.Attributes.Mime = objectContentType
				entry.Attributes.Md5 = dirMd5

				// Store ETag in extended attributes for consistency with regular objects
				if entry.Extended == nil {
					entry.Extended = make(map[string][]byte)
				}
				entry.Extended[s3_constants.ExtETagKey] = []byte(dirEtag)
				if versioned {
					entry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
				}
				if checksumValue != "" {
					entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(checksumHeaderName)
					entry.Extended[s3_constants.ExtChecksumValue] = []byte(checksumValue)
					entry.Extended[s3_constants.ExtChecksumType] = []byte(s3_constants.ChecksumTypeFullObject)
				}
				if markerStorageClass != "" {
					entry.Extended[s3_constants.AmzStorageClass] = []byte(markerStorageClass)
				}
				for key, value := range tagSet {
					entry.Extended[S3TAG_PREFIX+key] = []byte(value)
				}
				// A marker keeps its user metadata like any object: file-system
				// clients such as s3fs store a directory's mode, owner and
				// times there.
				storeObjectHeaders(entry.Extended, r.Header)

				storeSSEMetadata(entry, sseResult)

				// Set object owner for directory objects (same as regular objects)
				s3a.setObjectOwnerFromRequest(r, bucket, entry)
				applyPutObjectACL(r, entry)

				if lockErr := s3a.extractObjectLockMetadataFromRequest(r, entry); lockErr != nil {
					glog.Errorf("PutObjectHandler: failed to extract object lock metadata for %s/%s: %v", bucket, object, lockErr)
				}
			})
	})
	if markerCode != s3err.ErrNone {
		return "", markerCode, SSEResponseMetadata{}
	}
	noteObjectCommit(r.Context(), 0, markerSize)
	sseRespMetadata := SSEResponseMetadata{SSEType: sseResult.SSEType}
	if checksumValue != "" {
		sseRespMetadata.ChecksumHeaderName, sseRespMetadata.ChecksumValue = checksumHeaderName, checksumValue
		sseRespMetadata.ChecksumType = s3_constants.ChecksumTypeFullObject
	}
	if sseResult.SSEKMSKey != nil {
		sseRespMetadata.KMSKeyID = sseResult.SSEKMSKey.KeyID
		sseRespMetadata.BucketKeyEnabled = sseResult.SSEKMSKey.BucketKeyEnabled
	}
	return dirEtag, s3err.ErrNone, sseRespMetadata
}

// putToFiler writes one chunk of object bytes (a full PutObject body, a
// single MPU part, a copy-part destination). lifecycleTTLSec is non-zero
// only for top-level PutObject paths where the lifecycle XML's
// Expiration.Days fast path applies — MPU parts and copy-parts always
// pass 0 because their own keys aren't the user-visible object the rule
// targets and a part write would otherwise bind a TTL clock starting
// before CompleteMultipartUpload.
//
// storageDestination overrides the path the filer resolves filer.conf storage
// rules against, empty meaning filePath. MPU parts stage under the bucket's
// .uploads folder but their bytes become the object, so they pass the object's
// path the way the x-seaweedfs-destination header used to carry it.
func (s3a *S3ApiServer) putToFiler(r *http.Request, filePath string, dataReader io.Reader, bucket string, object string, partNumber int, lifecycleTTLSec int32, finalize *putFinalize, uniqueWritePath bool, storageDestination string) (etag string, code s3err.ErrorCode, sseMetadata SSEResponseMetadata) {
	if !s3_constants.IsValidBucketName(bucket) || (object != "" && !s3_constants.IsValidObjectKey(object)) {
		return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
	}
	if strings.HasSuffix(filePath, "/") {
		// The last path element names the entry: "dir/" would be stored as "dir/dir".
		return "", s3err.ErrEntityTooLarge, SSEResponseMetadata{}
	}
	var replace *replaceCheck
	if object != "" {
		replacedPath := ""
		if finalize == nil || finalize.newVersion == nil {
			replacedPath = filePath
		}
		if replace, code = s3a.newReplaceCheck(r, bucket, object, replacedPath); code != s3err.ErrNone {
			return "", code, SSEResponseMetadata{}
		}
	}
	expectedCollection := mountSSES3Collection(r.Context())
	var mountBase *filer_pb.Entry
	var ranges mount_write.Ranges
	var mountRanges, trackLayout bool
	if expectedCollection != "" && r.Header.Get("If-Match") != "" {
		var baseErr error
		mountBase, baseErr = s3a.getObjectEntryRoutedByKey(bucket, object)
		if errors.Is(baseErr, filer_pb.ErrNotFound) {
			return "", s3err.ErrPreconditionFailed, SSEResponseMetadata{}
		}
		if baseErr != nil {
			return "", s3err.ErrInternalError, SSEResponseMetadata{}
		}
		expectedInode, _ := r.Context().Value(mountSSES3InodeKey{}).(uint64)
		revision := r.URL.Query().Get(s3_constants.MountSSES3RevisionQuery)
		if revision != strconv.FormatInt(mountBase.GetCommitTsNs(), 10) || !regularMountSSES3Base(mountBase) || objectETag(mountBase) != r.Header.Get("If-Match") ||
			expectedInode != mountBase.GetAttributes().GetInode() {
			return "", s3err.ErrPreconditionFailed, SSEResponseMetadata{}
		}
		if wire := r.URL.Query().Get(s3_constants.MountSSES3RangesQuery); wire != "" {
			mountRanges = true
			trackLayout = lifecycleTTLSec == 0
			if wire != s3_constants.MountSSES3Full {
				// Check tag-conditioned read grants against the very entry
				// that will be compared under the Filer path lock.
				if code := s3a.recheckMountRead(r, bucket, object, mountBase.Extended); code != s3err.ErrNone {
					return "", code, SSEResponseMetadata{}
				}
				if !mount_write.Eligible(mountBase, expectedCollection) {
					return "", s3err.ErrPreconditionFailed, SSEResponseMetadata{}
				}
				ranges = mount_write.Parse(wire, r.ContentLength, mountBase)
				if ranges == nil || !ranges.FitsFlat(mountBase.Chunks) {
					return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
				}
				// Size filters apply to the resulting object, not the packed body.
				size := max(mountBase.Attributes.FileSize, uint64(ranges[len(ranges)-1].End))
				if s3a.lifecycleTTLForObjectWrite(bucket, object, int64(size)) != 0 {
					return "", s3err.ErrMountFullUploadRequired, SSEResponseMetadata{}
				}
				lifecycleTTLSec, trackLayout = 0, true
			}
		}
	}
	stages := newPutStages(r)
	defer stages.record()

	tagSet, headerCode := validatePutHeaders(r)
	if headerCode != s3err.ErrNone {
		return "", headerCode, SSEResponseMetadata{}
	}
	storageClass := r.Header.Get(s3_constants.AmzStorageClass)
	if object != "" {
		var scCode s3err.ErrorCode
		if storageClass, scCode = s3a.objectStorageClass(r.Header, bucket); scCode != s3err.ErrNone {
			return "", scCode, SSEResponseMetadata{}
		}
	}
	// NEW OPTIMIZATION: Write directly to volume servers, bypassing filer proxy
	// This eliminates the filer proxy overhead for PUT operations
	// Note: filePath is now passed directly instead of URL (no parsing needed)
	// Each part is encrypted independently from offset 0 and decrypted from its
	// per-chunk metadata on GET. SSE-KMS gives every part its own DEK and SSE-S3
	// its own random IV, so no two parts share a CTR keystream.
	partOffset := int64(0)

	plaintextHash := util.NewMd5()
	dataReader = io.TeeReader(dataReader, plaintextHash)
	var contentMd5Hash hash.Hash
	if r.Header.Get("Content-Md5") != "" {
		if contentMd5Hash = util.NewContentMd5(); contentMd5Hash != nil {
			dataReader = io.TeeReader(dataReader, contentMd5Hash)
		}
	}

	// Parse the request's query string once. AWS SDK presigners hoist signed
	// headers such as x-amz-sdk-checksum-algorithm into the URL's query string,
	// so the checksum detection and (later) expected-checksum verification below
	// both need to consult the query in addition to headers.
	requestQuery := parseRequestQuery(r)

	// Detect and set up additional checksum computation (S3 checksum algorithm support)
	checksumAlgo, checksumHeaderName, checksumErrCode := detectRequestedChecksumAlgorithmQ(r, requestQuery)
	if checksumErrCode != s3err.ErrNone {
		return "", checksumErrCode, SSEResponseMetadata{}
	}
	// S3 attaches a CRC64NVME to every object uploaded without a checksum:
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity-upload.html
	// PutObject returns it; UploadPart returns a checksum only when one was sent.
	echoChecksum := checksumAlgo != ChecksumAlgorithmNone || !isMultipartPartRequest(r)
	if checksumAlgo == ChecksumAlgorithmNone {
		checksumAlgo, checksumHeaderName = ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME
	}
	var checksumHash hash.Hash
	if checksumAlgo != ChecksumAlgorithmNone {
		checksumHash = getCheckSumWriter(checksumAlgo)
		if checksumHash != nil {
			dataReader = io.TeeReader(dataReader, checksumHash)
		}
	}

	plainReader := dataReader

	// Handle all SSE encryption types in a unified manner
	sseResult, sseErrorCode := s3a.handleAllSSEEncryption(r, dataReader, partOffset)
	if sseErrorCode != s3err.ErrNone {
		return "", sseErrorCode, SSEResponseMetadata{}
	}

	// Extract results from unified SSE handling
	dataReader = sseResult.DataReader
	customerKey := sseResult.CustomerKey
	sseIV := sseResult.SSEIV
	sseKMSKey := sseResult.SSEKMSKey
	sseKMSMetadata := sseResult.SSEKMSMetadata
	sseS3Key := sseResult.SSES3Key
	sseS3Metadata := sseResult.SSES3Metadata
	sseType := sseResult.SSEType

	// Apply bucket default encryption if no explicit encryption was provided
	// This implements AWS S3 behavior where bucket default encryption automatically applies
	if !isMultipartPartRequest(r) && !hasExplicitEncryption(customerKey, sseKMSKey, sseS3Key) {
		glog.V(4).Infof("putToFiler: no explicit encryption detected, checking for bucket default encryption")

		// Apply bucket default encryption and get the result
		encryptionResult, applyErr := s3a.applyBucketDefaultEncryption(bucket, r, dataReader)
		if applyErr != nil {
			glog.Errorf("Failed to apply bucket default encryption: %v", applyErr)
			return "", MapKMSErrorToS3Error(applyErr), SSEResponseMetadata{}
		}

		// Update variables based on the result
		dataReader = encryptionResult.DataReader
		sseS3Key = encryptionResult.SSES3Key
		sseKMSKey = encryptionResult.SSEKMSKey

		// If bucket-default encryption selected an algorithm, reflect it in SSE type
		if sseType == "" {
			if sseS3Key != nil {
				sseType = s3_constants.SSETypeS3
			} else if sseKMSKey != nil {
				sseType = s3_constants.SSETypeKMS
			}
		}

		// If bucket default encryption was applied, serialize the metadata (SSE-S3 and SSE-KMS are mutually exclusive)
		var metaErr error
		if sseS3Key != nil && len(sseS3Metadata) == 0 {
			sseS3Metadata, metaErr = SerializeSSES3Metadata(sseS3Key)
			if metaErr != nil {
				glog.Errorf("Failed to serialize SSE-S3 metadata for bucket default encryption: %v", metaErr)
				return "", MapKMSErrorToS3Error(metaErr), SSEResponseMetadata{}
			}
		} else if sseKMSKey != nil && len(sseKMSMetadata) == 0 {
			sseKMSMetadata, metaErr = SerializeSSEKMSMetadata(sseKMSKey)
			if metaErr != nil {
				glog.Errorf("Failed to serialize SSE-KMS metadata for bucket default encryption: %v", metaErr)
				return "", s3err.ErrInternalError, SSEResponseMetadata{}
			}
		}

		sseResult.SSEKMSKey = sseKMSKey
		sseResult.SSEKMSMetadata = sseKMSMetadata
		sseResult.SSES3Key = sseS3Key
		sseResult.SSES3Metadata = sseS3Metadata
		sseResult.SSEType = sseType
	} else {
		glog.V(4).Infof("putToFiler: explicit encryption already applied, skipping bucket default encryption")
	}

	// filePath is already provided directly - no URL parsing needed
	// Step 1 & 2: Use auto-chunking to handle large files without OOM
	// Chunk size and inline limit are set in newPutChunkedUploadOption.
	collection := ""
	if expectedCollection == "" && s3a.option.FilerGroup != "" {
		collection = s3a.getCollectionName(bucket)
	}

	assignPath := filePath
	if storageDestination != "" {
		assignPath = storageDestination
	}

	// Create assign function for chunked upload
	// A later range write retains these chunks, so a full publication marks
	// its layout only if no chunk was assigned under a TTL path rule.
	var assignedTTL atomic.Bool
	assignFunc := func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
		assignReq := &filer_pb.AssignVolumeRequest{
			Count:            int32(count),
			Replication:      "",
			Collection:       collection,
			DiskType:         "",
			DataCenter:       s3a.option.DataCenter,
			Path:             assignPath,
			ExpectedDataSize: expectedDataSize,
			TtlSec:           lifecycleTTLSec,
			RequireNoTtl:     ranges != nil || trackLayout && !assignedTTL.Load(),
		}
		assignResult, err := s3a.assignUploadVolume(ctx, assignReq)
		if ranges == nil && assignReq.RequireNoTtl && errors.Is(err, filer_pb.ErrTtlNotAllowed) {
			assignedTTL.Store(true)
			assignReq.RequireNoTtl = false
			assignResult, err = s3a.assignUploadVolume(ctx, assignReq)
		}
		if err != nil {
			return nil, nil, err
		}

		// This is an assertion, not a placement override: the Filer chooses
		// the collection using the server's path rules. Do not upload a
		// chunk if the rule is missing or disagrees with the mount.
		if err := verifyMountSSES3Collection(expectedCollection, assignResult.GetCollection()); err != nil {
			return nil, nil, err
		}
		// Convert filer_pb.AssignVolumeResponse to operation.AssignResult
		result := &operation.AssignResult{
			Fid:       assignResult.FileId,
			Url:       assignResult.Location.Url,
			PublicUrl: assignResult.Location.PublicUrl,
			Count:     uint64(count),
			Auth:      security.EncodedJwt(assignResult.Auth),
			Fsync:     assignResult.Fsync || expectedCollection != "",
		}
		for _, replica := range assignResult.Replicas {
			result.Replicas = append(result.Replicas, operation.Location{
				Url:        replica.Url,
				PublicUrl:  replica.PublicUrl,
				DataCenter: replica.DataCenter,
			})
		}
		return nil, result, nil
	}

	// Upload with auto-chunking
	// Chunk uploads follow the request context: when the client goes away the
	// uploads stop and release their buffers. Orphan cleanup below and the
	// metadata commit later run on context.Background(), so an aborted upload
	// still has its already-written chunks deleted and a commit in flight is
	// never cut short.
	if mountRanges && (sseS3Key == nil || checksumHeaderName != s3_constants.AmzChecksumSHA256) {
		return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
	}
	chunkOption := s3a.newPutChunkedUploadOption(r, bucket, object, collection, assignFunc)
	if dataReader == plainReader && len(ranges) == 0 {
		chunkOption.BodyMd5 = func() []byte { return plaintextHash.Sum(nil) }
	}
	chunkOption.SkipMd5Hash = customerKey == nil
	chunkResult, err := stages.uploadRanges(r.Context(), dataReader, chunkOption, ranges)
	if err != nil {
		if errors.Is(r.Context().Err(), context.Canceled) {
			glog.V(1).Infof("putToFiler: chunked upload stopped, client gone: %v", err)
		} else {
			glog.Errorf("putToFiler: chunked upload failed: %v", err)
		}

		// UploadReaderInChunks returns the chunks that landed before the
		// failure. Delete them after answering: under load the volumes take
		// seconds per delete, and a client that waits for them as well as for
		// the failed upload gives up before it is told to slow down.
		if chunkResult != nil && len(chunkResult.FileChunks) > 0 {
			glog.Warningf("putToFiler: Upload failed, cleaning up %d orphaned chunks after the answer", len(chunkResult.FileChunks))
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
		}

		return "", mapChunkedUploadErrorToS3Error(r.Context(), err), SSEResponseMetadata{}
	}
	// A 0-byte upload creates no chunks, so UploadReaderInChunks never invokes
	// assignFunc. Still verify the Filer's path placement rule before creating
	// or replacing the entry.
	if expectedCollection != "" && len(chunkResult.FileChunks) == 0 {
		ctx := metadata.AppendToOutgoingContext(r.Context(), filer_pb.PlacementOnlyKey, "true")
		placement, assignErr := s3a.assignUploadVolume(ctx, &filer_pb.AssignVolumeRequest{Count: 1, Path: assignPath, DataCenter: s3a.option.DataCenter, TtlSec: lifecycleTTLSec})
		if assignErr == nil {
			assignErr = verifyMountSSES3Collection(expectedCollection, placement.GetCollection())
		}
		if assignErr != nil {
			return "", mapChunkedUploadErrorToS3Error(r.Context(), assignErr), SSEResponseMetadata{}
		}
	}

	// Step 3: Calculate MD5 hash and add SSE metadata to chunks
	md5Sum := plaintextHash.Sum(nil)
	contentMd5 := r.Header.Get("Content-Md5")
	if contentMd5 != "" {
		expectedMd5, err := base64.StdEncoding.DecodeString(contentMd5)
		if err != nil {
			glog.Errorf("putToFiler: Invalid Content-Md5 header: %v, attempting to cleanup %d orphaned chunks", err, len(chunkResult.FileChunks))
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
			return "", s3err.ErrInvalidDigest, SSEResponseMetadata{}
		}
		if !contentMd5Matches(util.BodyMd5(md5Sum, contentMd5Hash), expectedMd5) {
			glog.Warningf("putToFiler: Checksum verification failed, attempting to cleanup %d orphaned chunks", len(chunkResult.FileChunks))
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
			return "", s3err.ErrBadDigest, SSEResponseMetadata{}
		}
	}
	if customerKey != nil {
		// Listings show the ETag to callers without the key, so that of an SSE-C
		// object is the MD5 of its ciphertext.
		md5Sum = chunkResult.Md5Hash.Sum(nil)
	}
	glog.V(4).Infof("putToFiler: Chunked upload SUCCESS - path=%s, chunks=%d, size=%d",
		filePath, len(chunkResult.FileChunks), chunkResult.TotalSize)

	// Log chunk details for debugging (verbose only - high frequency)
	if glog.V(4) {
		for i, chunk := range chunkResult.FileChunks {
			glog.Infof("  PUT Chunk[%d]: fid=%s, offset=%d, size=%d", i, chunk.GetFileIdString(), chunk.Offset, chunk.Size)
		}
	}

	// Add SSE metadata to all chunks if present
	for _, chunk := range chunkResult.FileChunks {
		switch {
		case customerKey != nil:
			// SSE-C: Create per-chunk metadata (matches filer logic)
			chunk.SseType = filer_pb.SSEType_SSE_C
			if len(sseIV) > 0 {
				// PartOffset tracks position within the encrypted stream
				// Since ALL uploads (single-part and multipart parts) encrypt starting from offset 0,
				// PartOffset = chunk.Offset represents where this chunk is in that encrypted stream
				// - Single-part: chunk.Offset is position in the file's encrypted stream
				// - Multipart: chunk.Offset is position in this part's encrypted stream
				ssecMetadataStruct := struct {
					Algorithm  string `json:"algorithm"`
					IV         string `json:"iv"`
					KeyMD5     string `json:"keyMD5"`
					PartOffset int64  `json:"partOffset"`
				}{
					Algorithm:  "AES256",
					IV:         base64.StdEncoding.EncodeToString(sseIV),
					KeyMD5:     customerKey.KeyMD5,
					PartOffset: chunk.Offset, // Position within the encrypted stream (always encrypted from 0)
				}
				if ssecMetadata, serErr := json.Marshal(ssecMetadataStruct); serErr == nil {
					chunk.SseMetadata = ssecMetadata
				}
			}
		case sseKMSKey != nil:
			// SSE-KMS: Create per-chunk metadata with chunk-specific offsets
			// Each chunk needs its own metadata with ChunkOffset set for proper IV calculation during decryption
			// Create a copy of the SSE-KMS key with chunk-specific offset
			chunkSSEKey := &SSEKMSKey{
				KeyID:             sseKMSKey.KeyID,
				EncryptedDataKey:  sseKMSKey.EncryptedDataKey,
				EncryptionContext: sseKMSKey.EncryptionContext,
				BucketKeyEnabled:  sseKMSKey.BucketKeyEnabled,
				IV:                sseKMSKey.IV,
				ChunkOffset:       chunk.Offset, // Set chunk-specific offset for IV calculation
				KeyCommitment:     sseKMSKey.KeyCommitment,
			}

			// Serialize per-chunk metadata
			if serErr := s3_sse.StampChunkSSEKMS(chunk, chunkSSEKey); serErr != nil {
				glog.Errorf("Failed to serialize SSE-KMS metadata for chunk at offset %d: %v", chunk.Offset, serErr)
			}
		case sseS3Key != nil:
			// SSE-S3: Create per-chunk metadata with chunk-specific IVs
			// Each chunk needs its own IV calculated from the base IV + chunk offset
			chunkSSEKey := s3_sse.SSES3ChunkKey(sseS3Key, sseS3Key.IV, chunk.Offset)

			// Only this metadata records the part's random IV, so a chunk
			// stored without it could not be decrypted.
			if serErr := s3_sse.StampChunkSSES3(chunk, chunkSSEKey); serErr != nil {
				glog.Errorf("Failed to serialize SSE-S3 metadata for chunk at offset %d: %v", chunk.Offset, serErr)
				s3a.deleteOrphanedChunks(context.Background(), chunkResult.FileChunks)
				return "", s3err.ErrInternalError, SSEResponseMetadata{}
			}
		}
	}

	// Step 4: Create metadata entry
	now := time.Now()
	// Create entry
	fileMode := s3a.resolveFileMode(r)
	entry := &filer_pb.Entry{
		Name:        path.Base(filePath),
		IsDirectory: false,
		Attributes: &filer_pb.FuseAttributes{
			Crtime:   now.Unix(),
			Mtime:    now.Unix(),
			FileMode: fileMode,
			Uid:      filer_pb.OS_UID,
			Gid:      filer_pb.OS_GID,
			Mime:     octetStream,
			FileSize: uint64(chunkResult.TotalSize),
			TtlSec:   lifecycleTTLSec,
		},
		Chunks:   chunkResult.FileChunks, // All chunks from auto-chunking
		Extended: make(map[string][]byte),
	}

	if contentType := r.Header.Get("Content-Type"); contentType != "" {
		setContentType(entry, object, contentType)
	}

	// Only a complete body has a plaintext object MD5. A range POST gets
	// an opaque validator over the resulting layout, including fresh FIDs.
	if ranges != nil {
		merged, ok := spliceMountChunks(mountBase.Chunks, chunkResult.FileChunks, ranges)
		if !ok {
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
			return "", s3err.ErrInternalError, SSEResponseMetadata{}
		}
		entry.Chunks = merged
		entry.Attributes.FileSize = max(mountBase.Attributes.FileSize, uint64(ranges[len(ranges)-1].End))
	}
	if trackLayout && !assignedTTL.Load() && len(entry.Chunks) > 0 {
		entry.Extended[s3_constants.MountSSES3LayoutKey] = mount_write.Layout(expectedCollection, entry.Chunks)
	}
	if ranges == nil {
		entry.Attributes.Md5 = md5Sum
		etag = filer.ETag(entry)
	} else {
		etag = fmt.Sprintf("%s-%d", entry.Extended[s3_constants.MountSSES3LayoutKey], len(entry.Chunks))
	}

	// Store ETag in Extended attribute for future retrieval (e.g. multipart parts)
	entry.Extended[s3_constants.ExtETagKey] = []byte(etag)

	// Stamp this write's identity: an ambiguously committed PUT is told apart
	// from an identical older object by it during recovery, which chunk identity
	// cannot do for a chunkless (empty) object.
	entry.Extended[s3_constants.SeaweedFSWriteId] = []byte(uuid.NewString())

	// Store additional checksum if one was computed
	checksumBase64 := ""
	if checksumHash != nil && checksumHeaderName != "" {
		checksumBase64 = base64.StdEncoding.EncodeToString(checksumHash.Sum(nil))
		// Verify against client-provided checksum if present in request headers
		// (non-chunked uploads send the value directly; chunked uploads validate in the reader)
		if expectedChecksum := lookupHeaderOrQuery(r, requestQuery, checksumHeaderName); expectedChecksum != "" {
			if expectedChecksum != checksumBase64 {
				glog.Warningf("putToFiler: checksum mismatch for %s: expected %s, got %s", checksumHeaderName, expectedChecksum, checksumBase64)
				s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
				return "", s3err.ErrBadDigest, SSEResponseMetadata{}
			}
		}
		// A patch checksum authenticates only the request body.
		if ranges == nil {
			entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(checksumHeaderName)
			entry.Extended[s3_constants.ExtChecksumValue] = []byte(checksumBase64)
			if !isMultipartPartRequest(r) {
				// A single PUT's checksum covers the whole object, whatever the algorithm.
				entry.Extended[s3_constants.ExtChecksumType] = []byte(s3_constants.ChecksumTypeFullObject)
			}
			glog.V(3).Infof("putToFiler: stored checksum %s=%s for %s", checksumHeaderName, checksumBase64, filePath)
		}
	}

	// Set object owner according to bucket ownership settings.
	s3a.setObjectOwnerFromRequest(r, bucket, entry)
	applyPutObjectACL(r, entry)

	// Set version ID if present. It is later used as a filer path segment, so a
	// value carrying "/", "\\" or ".." must never be stored.
	if versionIdHeader := r.Header.Get(s3_constants.ExtVersionIdKey); versionIdHeader != "" {
		if !isValidVersionID(versionIdHeader) {
			glog.Warningf("putToFiler: rejecting invalid version ID %q for object %s", versionIdHeader, filePath)
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
			return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
		}
		entry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionIdHeader)
		glog.V(3).Infof("putToFiler: setting version ID %s for object %s", versionIdHeader, filePath)
	}
	s3a.markNotVersion(object, entry)

	for _, metadataHeader := range []string{
		s3_constants.ExtObjectLockModeKey,
		s3_constants.ExtRetentionUntilDateKey,
		s3_constants.ExtLegalHoldKey,
	} {
		if value := r.Header.Get(metadataHeader); value != "" {
			entry.Extended[metadataHeader] = []byte(value)
		}
	}
	// Read after the body, which can take long to arrive: the default in force
	// when the object is created counts. Parts get it when they are completed.
	if object != "" && !hasExplicitRetention(r) {
		if err := s3a.applyBucketDefaultRetention(bucket, entry); err != nil {
			glog.Errorf("putToFiler: default retention for %s: %v", filePath, err)
			s3a.deleteOrphanedChunksAfterAnswer(chunkResult.FileChunks)
			if errors.Is(err, filer_pb.ErrBucketDeleted) {
				return "", s3err.ErrNoSuchBucket, SSEResponseMetadata{}
			}
			return "", s3err.ErrInternalError, SSEResponseMetadata{}
		}
	}

	// Set TTL-based S3 expiry flag only if object has a TTL
	if entry.Attributes.TtlSec > 0 {
		entry.Extended[s3_constants.SeaweedFSExpiresS3] = []byte("true")
	}

	storeObjectHeaders(entry.Extended, r.Header)

	// Store the storage class validated before the chunk upload
	if storageClass != "" {
		entry.Extended[s3_constants.AmzStorageClass] = []byte(storageClass)
	}

	// Store the tags validated before the chunk upload
	for key, value := range tagSet {
		entry.Extended[s3_constants.AmzObjectTagging+"-"+key] = []byte(value)
	}
	if len(tagSet) > 0 {
		glog.V(3).Infof("putToFiler: stored %d tags from X-Amz-Tagging header", len(tagSet))
	}

	storeSSEMetadata(entry, sseResult)
	if mountBase != nil {
		entry.Attributes.MtimeNs = int32(now.Nanosecond())
		preserveMountSSES3Attributes(r.Header, entry, mountBase)
		preserveMountResponseMetadata(r, entry, mountBase)
		if stamp, ok := r.Context().Value(mountSSES3MtimeKey{}).(time.Time); ok {
			entry.Attributes.Mtime, entry.Attributes.MtimeNs = stamp.Unix(), int32(stamp.Nanosecond())
		}
		if id := r.URL.Query().Get(s3_constants.MountSSES3UploadQuery); id != "" {
			entry.Extended[s3_constants.MountSSES3UploadKey] = []byte(id)
		}
	}

	// Parts stay flat because completion rebases their offsets. A mount
	// write also stays flat: the default manifest uploader independently
	// assigns to the bucket collection and cannot honor the assertion.
	if object != "" && expectedCollection == "" {
		entry.Chunks = s3a.manifestizeChunks(filePath, bucket, lifecycleTTLSec, entry.GetChunks())
	}

	// Step 4: Save metadata to filer via gRPC
	// Use context.Background() to ensure metadata save completes even if HTTP request is cancelled
	// This matches the chunk upload behavior and prevents orphaned chunks
	glog.V(3).Infof("putToFiler: About to create entry - dir=%s, name=%s, chunks=%d, extended keys=%d",
		path.Dir(filePath), path.Base(filePath), len(entry.Chunks), len(entry.Extended))
	var createErr error
	var createCond *filer_pb.WriteCondition
	var rollbackErr error
	entryCreated := false
	createSubmitted := false
	refusedUnsent := false
	var commitLogTsNs int64
	var owner pb.ServerAddress
	routedAmbiguous := false
	preconditionFn := func() s3err.ErrorCode {
		if object == "" {
			return s3err.ErrNone
		}
		return s3a.checkConditionalHeaders(r, bucket, object)
	}
	writeCtx := context.WithoutCancel(r.Context()) // a write that was sent is waited for
	createOnce := func(cond *filer_pb.WriteCondition, guard replaceGuard) s3err.ErrorCode {
		putCond := bothHold(cond, guard.replaced)
		createCond = bothHold(putCond, guard.current)
		send := func(client filer_pb.SeaweedFilerClient) (*filer_pb.CreateEntryResponse, error) {
			createSubmitted = true
			if guard.current != nil {
				// A create has a condition on its own path only.
				request, conditionKey, altKey := guard.inRequest(nil, "")
				lockKey := filePath
				if finalize != nil {
					lockKey = finalize.lockKey
				}
				req := routedPutRequest(s3a.objectRouteKey(bucket, object), lockKey, filePath, entry, request, conditionKey, altKey, altKey != "", putCond, "", nil)
				req.RequestId = uuid.NewString()
				resp, err := client.ObjectTransaction(writeCtx, req)
				if err == nil {
					if err = routedPutError(resp); errors.Is(err, errObjectPrecondition) || errors.Is(err, errUploadRemoved) {
						err = filer_pb.ErrPreconditionFailed
					}
					return &filer_pb.CreateEntryResponse{LogTsNs: resp.LogTsNs}, err
				}
				if status.Code(err) != codes.Unimplemented {
					return nil, err
				}
			}
			glog.V(3).Infof("putToFiler: Calling CreateEntry for %s", filePath)
			return filer_pb.CreateEntryWithResponse(writeCtx, client, &filer_pb.CreateEntryRequest{
				Directory:          path.Dir(filePath),
				Entry:              entry,
				Condition:          putCond,
				Fsync:              expectedCollection != "",
				ExpectedCollection: expectedCollection,
				RequireNoTtl:       ranges != nil,
			})
		}
		create := func(client filer_pb.SeaweedFilerClient) error {
			resp, err := send(client)
			// A verification key in a table bucket never becomes a prefix
			// object: the directory it meets is a namespace, created after the
			// handler looked.
			if expectedCollection == "" && errors.Is(err, filer_pb.ErrExistingIsDirectory) && !isReservedDirectoryName(entry.Name) &&
				!(isVolumeVerifyKey(object) && s3a.isTableBucket(bucket)) {
				// Other keys are nested under this one. S3 keys are flat, so the key is
				// stored on the directory they live under rather than refused.
				entry.MarkPrefixObject()
				resp, err = send(client)
			}
			if err != nil {
				glog.Errorf("putToFiler: CreateEntry returned error: %v", err)
				return err
			}
			commitLogTsNs = resp.LogTsNs
			if expectedCollection != "" {
				commitLogTsNs = mountCommitTime(resp)
			}
			return nil
		}
		// A create must not be replayed once possibly sent: a lost commit followed
		// by a delete or another write leaves an entry whose chunks are already
		// reclaimed, and the replay would store it again.
		if cond != nil && owner != "" {
			// The condition and the routed write serialize on the owner's
			// per-path lock. Failover cannot preserve that: another filer's lock
			// is a different boundary, and its forwarding is only correct when
			// its ring view agrees — exactly what is not guaranteed after an
			// ambiguous write. The create goes to the owner alone; an
			// unreachable owner leaves the outcome uncertain.
			createErr = s3a.withFiler(owner, false, create)
			switch status.Code(createErr) {
			case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded:
				s3a.markOwnerUnreachable(owner)
			}
		} else if upload, ok := multipartPartUpload(r); ok && cond == nil {
			createErr = upload.WithFilerClient(false, create)
		} else if s3a.filerClient != nil {
			createErr = s3a.withFilerClientFailover(context.Background(), "", false, false, create)
		} else {
			createErr = s3a.withFilerClient(context.Background(), false, create)
		}
		if createErr != nil {
			return filerErrorToS3Error(createErr)
		}
		entryCreated = true
		if finalize != nil && finalize.afterCreate != nil {
			if afterCreateCode := finalize.afterCreate(entry); afterCreateCode != s3err.ErrNone {
				rollbackErr = s3a.rmObject(context.Background(), path.Dir(filePath), path.Base(filePath), true, false)
				if rollbackErr != nil {
					glog.Errorf("putToFiler: failed to rollback created entry for %s after post-create error: %v", filePath, rollbackErr)
				} else {
					entryCreated = false
				}
				return afterCreateCode
			}
		}
		return s3err.ErrNone
	}
	createUnderLock := func(cond *filer_pb.WriteCondition) s3err.ErrorCode {
		if replace == nil {
			return createOnce(cond, replaceGuard{})
		}
		uncertain := routedAmbiguous || createSubmitted
		for attempt := 1; ; attempt++ {
			// With a base the mount asks for the entry as it is, whatever it has.
			guard, code := s3a.mayReplace(replace, attempt > 1 || mountBase != nil)
			if code != s3err.ErrNone {
				refusedUnsent = !uncertain
				return code
			}
			code = createOnce(cond, guard)
			if !guard.isSet() || !errors.Is(createErr, filer_pb.ErrPreconditionFailed) || uncertain || mountBase != nil {
				return code
			}
			// The filer stored nothing. Either the request's condition failed or the guard.
			if code = preconditionFn(); code == s3err.ErrNone && attempt == replaceAttempts {
				code = s3err.ErrServiceUnavailable
			}
			if code != s3err.ErrNone {
				refusedUnsent = true
				return code
			}
		}
	}

	// Route the create to the object's owner filer (its per-path lock serializes
	// it); unparseable or unroutable conditions fall back to the lock.
	var createCode s3err.ErrorCode
	routed := false
	answerLost := false
	condAltKey := ""
	if finalize != nil {
		condAltKey = finalize.conditionAltKey
	}
	remintVersion := func() {
		if finalize != nil && finalize.newVersion != nil {
			filePath = finalize.newVersion(entry)
		}
	}
	// ObjectTransaction has no fsync flag. Mount writes use the conditional
	// CreateEntry path below, preserving owner routing and the entry guard.
	if owner = s3a.routableWriteOwner(bucket, object); owner != "" && expectedCollection == "" {
		if cond, ok := routeWriteCondition(r, uniqueWritePath && condAltKey == ""); ok {
			// Routed mutations ride in the PUT's transaction (committing atomically),
			// so lockKey is the object path they carry, not the version file path.
			lockKey, finalizeMutations := filePath, []*filer_pb.ObjectMutation(nil)
			if finalize != nil && finalize.mutations != nil {
				lockKey, finalizeMutations = finalize.lockKey, finalize.mutations()
			}
			routeKey := s3a.objectRouteKey(bucket, object)
			var resp *filer_pb.ObjectTransactionResponse
			var err error
			var decided replaceGuard
			for attempt := 0; ; attempt++ {
				guardKey, guard := "", (*filer_pb.WriteCondition)(nil)
				if finalize != nil && finalize.latestGuard != nil && attempt < maxLatestGuardAttempts {
					guardKey, guard = finalize.latestGuard()
				}
				if decided, createCode = s3a.mayReplace(replace, attempt > 0); createCode != s3err.ErrNone {
					break
				}
				sent, conditionKey, altKey := decided.inRequest(cond, condAltKey)
				if decided.replaced != nil {
					guard = decided.replaced
					if len(finalizeMutations) == 0 && altKey == "" && decided.current == nil {
						sent, guard = joinGuard(sent, guard)
					}
				}
				if cond != nil && decided.current != nil && altKey == "" {
					if createCode = s3a.checkConditionalHeaders(r, bucket, object); createCode != s3err.ErrNone {
						break
					}
				}
				remintVersion()
				resp, err = s3a.routedPut(writeCtx, owner, routeKey, lockKey, filePath, entry, sent, conditionKey, altKey, altKey != "", guard, guardKey, finalizeMutations)
				if err != nil || resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
					break
				}
				if !firstMutationFailed(resp) {
					if sent == cond {
						break
					}
					// Either the request's condition failed or the guard.
					if createCode = s3a.checkConditionalHeaders(r, bucket, object); createCode != s3err.ErrNone {
						break
					}
				}
				if decided.isSet() && attempt+1 == replaceAttempts {
					createCode = s3err.ErrServiceUnavailable
					break
				}
			}
			if createCode == s3err.ErrNone && err == nil && resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && condAltKey != "" {
				// A filer that ignores condition_alt_key evaluated the empty
				// null slot alone; resend the transaction against the entry the
				// read path serves, still under the object's path lock.
				conditionKey := filePath
				if resolved, resolveErr := s3a.resolveObjectEntry(bucket, object, ""); resolveErr == nil &&
					resolved != nil &&
					string(resolved.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" &&
					resolved.Name != path.Base(filePath) {
					conditionKey = condAltKey + "/" + resolved.Name
				}
				glog.Warningf("putToFiler: routed PUT to %s precondition-failed for %s; resending against %s", owner, filePath, conditionKey)
				resp, err = s3a.routedPut(writeCtx, owner, routeKey, lockKey, filePath, entry, cond, conditionKey, condAltKey, false, decided.replaced, "", finalizeMutations)
				if err == nil && resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED && firstMutationFailed(resp) {
					createCode = s3err.ErrServiceUnavailable
				}
			}
			switch {
			case createCode != s3err.ErrNone:
				// Nothing was sent, or the filer refused it before it stored anything.
				routed, refusedUnsent = true, true
			case err != nil:
				routedAmbiguous, answerLost = true, true
				glog.Warningf("putToFiler: routed PUT to %s failed for %s, falling back to lock: %v", owner, filePath, err)
			case resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED:
				createCode, routed = s3err.ErrPreconditionFailed, true
			case resp.ErrorCode == filer_pb.FilerError_ENTRY_NAME_TOO_LONG && resp.FailedMutation != nil && *resp.FailedMutation == 0:
				// The filer refuses the name before the first mutation stores anything.
				createCode, routed = s3err.ErrKeyTooLongError, true
			case resp.ErrorCode == filer_pb.FilerError_READ_ONLY && resp.FailedMutation != nil && *resp.FailedMutation == 0:
				// The path's rule refuses the first mutation before it stores anything.
				createCode, routed = s3err.ErrAccessDenied, true
			case resp.ErrorCode == filer_pb.FilerError_BUCKET_DELETED:
				createCode, createErr, routed = s3err.ErrNoSuchBucket, filer_pb.ErrBucketDeleted, true
			case resp.Error != "":
				// A mutation can store the entry before a later step of the
				// same mutation fails, so even an error from the first mutation
				// does not prove nothing committed — every transaction error is
				// ambiguous until the recovery lookup decides.
				routedAmbiguous = true
				glog.Warningf("putToFiler: routed PUT to %s returned %q for %s, falling back to lock", owner, resp.Error, filePath)
			default:
				entryCreated, routed, createCode = true, true, s3err.ErrNone
				commitLogTsNs = resp.LogTsNs
				// Bundled mutations already finalized in the transaction above;
				// a finalize with none (suspended versioning) runs off the lock.
				if len(finalizeMutations) == 0 && finalize != nil && finalize.afterCreate != nil {
					createCode = finalize.afterCreate(entry)
				}
			}
		}
	}
	var lockCond *filer_pb.WriteCondition
	if !routed {
		// The lock is a lease, so the filer re-checks the condition under its
		// path lock. A suspended write's condition names the latest version,
		// which the create's own path cannot express.
		if object != "" && condAltKey == "" && !routedAmbiguous {
			lockCond, _ = routeWriteCondition(r, uniqueWritePath)
			lockCond = withMountSSES3Precondition(lockCond, mountBase)
		}
		createAgain := func() s3err.ErrorCode {
			return s3a.createAfterAmbiguousRoute(filePath, bucket, object, owner, answerLost, entry, chunkResult.FileChunks, finalize, &entryCreated, &commitLogTsNs, s3a.uploadedChunksExist, createUnderLock)
		}
		createFn := func() s3err.ErrorCode {
			remintVersion()
			code := createUnderLock(lockCond)
			if lockCond == nil && object != "" && expectedCollection == "" && filerAnswerLost(createErr) {
				answerLost = true
				code = createAgain()
			}
			return code
		}
		if routedAmbiguous {
			createFn = createAgain
		}
		createCode = s3a.withObjectWriteLock(bucket, object, preconditionFn, createFn)
	}
	if createCode != s3err.ErrNone {
		if createErr != nil {
			glog.Errorf("putToFiler: failed to create entry for %s: %v", filePath, createErr)
		}

		// If the entry was never created, the uploaded chunks are orphaned and must be deleted.
		if !entryCreated && (refusedUnsent || expectedCollection != "" && !createSubmitted) {
			// A peer may already occupy the name. No metadata RPC could
			// have referenced these freshly assigned file IDs.
			orphaned := chunkResult.FileChunks
			if expectedCollection == "" {
				manifestChunks, _ := filer.SeparateManifestChunks(entry.GetChunks())
				orphaned = append(manifestChunks, orphaned...)
			}
			s3a.deleteOrphanedChunksAfterAnswer(orphaned)
		} else if !entryCreated {
			// A failed create does not prove the entry is absent: a lost response
			// can hide a commit (issue #11366) and the filer can fail after
			// inserting the entry (issue #11387), so the entry's presence — not
			// the error class — decides the chunks' fate.
			routeObject := object
			if upload, ok := multipartPartUpload(r); ok {
				routeObject = upload.object
			}
			expectedChunks := chunkResult.FileChunks
			if ranges != nil {
				expectedChunks = entry.Chunks
			}
			landed, absent, landedTsNs := s3a.confirmCreateLanded(filePath, bucket, object, routeObject, entry, expectedChunks, finalize)
			if landed {
				createCode, commitLogTsNs = s3err.ErrNone, landedTsNs
			}
			// The filer forwards a conditional create to its ring owner, which
			// the lookups may not reach; only a refusal proves it never committed.
			// The name is refused before anything is stored, and so is a write
			// into a deleted bucket.
			refused := lockCond != nil && errors.Is(createErr, filer_pb.ErrPreconditionFailed) ||
				!routedAmbiguous && !answerLost && mountCreateRefused(createErr) || errors.Is(createErr, filer_pb.ErrEntryNameTooLong) || errors.Is(createErr, filer_pb.ErrBucketDeleted)
			reclaim := createCond == nil || createErr == nil || refused
			overMarker := !answerLost && errors.Is(createErr, filer_pb.ErrExistingIsDirectory)
			if createCode != s3err.ErrNone && (refused || overMarker || absent && reclaim) {
				orphaned := chunkResult.FileChunks
				if manifestChunks, _ := filer.SeparateManifestChunks(entry.GetChunks()); len(manifestChunks) > 0 {
					orphaned = append(manifestChunks, orphaned...)
				}
				if len(orphaned) > 0 {
					glog.Warningf("putToFiler: finalization failed, attempting to cleanup %d orphaned chunks", len(orphaned))
					s3a.deleteOrphanedChunksAfterAnswer(orphaned)
				}
			}
		}

		if createCode != s3err.ErrNone {
			return "", createCode, SSEResponseMetadata{}
		}
	}
	glog.V(3).Infof("putToFiler: CreateEntry SUCCESS for %s", filePath)
	noteObjectCommit(r.Context(), commitLogTsNs, int64(filer.FileSize(entry)))

	glog.V(2).Infof("putToFiler: Metadata saved SUCCESS - path=%s, etag(hex)=%s, size=%d, partNumber=%d",
		filePath, etag, entry.Attributes.FileSize, partNumber)

	BucketTrafficReceived(chunkResult.TotalSize, r)

	// Build SSE response metadata with encryption details
	responseMetadata := SSEResponseMetadata{SSEType: sseType}
	if echoChecksum {
		responseMetadata.ChecksumHeaderName = checksumHeaderName
		responseMetadata.ChecksumValue = checksumBase64
		if ranges == nil && !isMultipartPartRequest(r) {
			responseMetadata.ChecksumType = s3_constants.ChecksumTypeFullObject
		}
	}

	// For SSE-KMS, include key ID and bucket-key-enabled flag from stored metadata
	if sseKMSKey != nil {
		responseMetadata.KMSKeyID = sseKMSKey.KeyID
		responseMetadata.BucketKeyEnabled = sseKMSKey.BucketKeyEnabled
		glog.V(4).Infof("putToFiler: returning SSE-KMS metadata - keyID=%s, bucketKeyEnabled=%v",
			sseKMSKey.KeyID, sseKMSKey.BucketKeyEnabled)
	}

	return etag, s3err.ErrNone, responseMetadata
}

// createLookupTimeout bounds the entry lookups confirmCreateLanded runs under
// the object write lock, so a hung filer cannot stall the write path.
const createLookupTimeout = 10 * time.Second

// createAfterAmbiguousRoute decides, inside the object write lock, what an
// ambiguous routed PUT left behind before re-committing its entry. A stored
// entry resolving to the uploaded chunks means the route landed and the create
// is already done. A different stored entry means a concurrent write
// superseded the commit, and its old-chunk cleanup may have deleted this
// entry's chunks — committing would write back a stale entry pointing at dead
// needles, so the request fails for the client to retry with a fresh upload.
// Unresolvable lookups fail the same way; only a proven-absent entry with
// verifiably-live chunks or a directory conflict with them falls through to
// the normal create — an empty upload has nothing to verify, so neither the
// absent nor the lookalike-entry outcome is provable for it.
func (s3a *S3ApiServer) createAfterAmbiguousRoute(filePath, bucket, object string, owner pb.ServerAddress, answerLost bool, entry *filer_pb.Entry, uploaded []*filer_pb.FileChunk, finalize *putFinalize, entryCreated *bool, commitLogTsNs *int64, chunksExist func(ctx context.Context, chunks []*filer_pb.FileChunk) bool, createUnderLock func(cond *filer_pb.WriteCondition) s3err.ErrorCode) s3err.ErrorCode {
	dir, name := path.Dir(filePath), path.Base(filePath)
	lookupCtx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
	defer cancel()
	// The verified state and the create are made atomic by a WriteCondition on
	// the create itself, which the filer evaluates under its per-path lock — a
	// routed write committing in between fails the precondition instead of
	// being clobbered, and the next pass re-derives the verdict from what the
	// racer left.
	for attempt := 0; attempt < 2; attempt++ {
		existing, uncertain := s3a.lookupCommittedEntry(lookupCtx, s3a.createTargetFilers(owner, bucket, object), dir, name)
		if existing != nil {
			if uncertain {
				// A filer earlier in the list could not answer and may hold a
				// newer entry; this match is not authoritative.
				glog.Warningf("putToFiler: ambiguous routed PUT for %s matches an entry but a filer could not be checked; not recovering", filePath)
				return s3err.ErrServiceUnavailable
			}
			// An object on a directory is compared like any other when the answer
			// was lost. A filer that did answer has refused to replace it, and
			// createUnderLock does.
			if existing.IsDirectory && !(answerLost && existing.IsPrefixObject()) {
				// The directory can postdate this PUT's commit: the route may
				// have stored the file entry, a delete removed it, and a nested
				// write recreated the directory before recovery took the lock.
				// Re-committing is only safe while the uploaded chunks verifiably
				// survive — that delete may already have reclaimed the needles,
				// and a create retrying over the directory would store an entry
				// pointing at dead chunks.
				if !chunksExist(lookupCtx, uploaded) {
					glog.Warningf("putToFiler: ambiguous routed PUT for %s resolved to a directory and its chunks cannot be verified; not re-applying entry", filePath)
					return s3err.ErrServiceUnavailable
				}
				code := createUnderLock(&filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
					Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
					ExpectedEntry: existing,
				}}})
				if code != s3err.ErrPreconditionFailed {
					return code
				}
				continue
			}
			resolved, _, resolveErr := filer.ResolveChunkManifest(lookupCtx, s3a.createLookupFileIdFunction(), existing.GetChunks(), 0, math.MaxInt64, s3a.filerClient, false)
			if resolveErr != nil || !sameFileChunks(resolved, uploaded) {
				glog.Warningf("putToFiler: ambiguous routed PUT for %s was superseded by another write; not committing stale entry", filePath)
				return s3err.ErrServiceUnavailable
			}
			// An empty PUT carries no fids, so two chunkless entries compare
			// equal even when the stored one predates this write; only this
			// write's stamped id proves the entry is its own commit.
			if len(uploaded) == 0 && !sameStoredEntry(existing, entry) {
				glog.Warningf("putToFiler: ambiguous routed PUT for %s cannot prove an empty stored entry is its own; not claiming it", filePath)
				return s3err.ErrServiceUnavailable
			}
			if err := s3a.ensureObjectParent(lookupCtx, bucket, dir); err != nil {
				glog.Errorf("putToFiler: ambiguous routed PUT for %s stored the entry but its directory is still missing: %v", filePath, err)
				return s3err.ErrInternalError
			}
			*entryCreated = true
			*commitLogTsNs = existing.GetCommitTsNs()
			if finalize != nil && finalize.afterCreate != nil {
				if code := finalize.afterCreate(entry); code != s3err.ErrNone {
					// Same undo the create path applies when post-create
					// finalization fails.
					if rbErr := s3a.rmObject(context.Background(), dir, name, true, false); rbErr != nil {
						glog.Errorf("putToFiler: failed to rollback recovered entry for %s: %v", filePath, rbErr)
					}
					return code
				}
			}
			return s3err.ErrNone
		}
		if uncertain {
			glog.Warningf("putToFiler: cannot confirm what ambiguous routed PUT for %s committed; not re-applying entry", filePath)
			return s3err.ErrServiceUnavailable
		}
		// An absent entry cannot prove an empty PUT never committed — the routed
		// create may have landed and a delete already reclaimed it — and there
		// are no chunks to verify either way. IF_NOT_EXISTS would recreate an
		// object a delete already removed, so the outcome stays uncertain.
		if len(uploaded) == 0 {
			glog.Warningf("putToFiler: ambiguous routed PUT for %s left no entry and no chunks to verify; not re-applying entry", filePath)
			return s3err.ErrServiceUnavailable
		}
		if !chunksExist(lookupCtx, uploaded) {
			glog.Warningf("putToFiler: ambiguous routed PUT for %s left no entry and its chunks cannot be verified; not re-applying entry", filePath)
			return s3err.ErrServiceUnavailable
		}
		code := createUnderLock(clause(filer_pb.WriteCondition_IF_NOT_EXISTS))
		if code != s3err.ErrPreconditionFailed {
			return code
		}
	}
	return s3err.ErrServiceUnavailable
}

// lookupCommittedEntry returns the entry any of the candidate filers stores
// for dir/name. uncertain reports that a filer earlier in the list could not
// answer, so a found entry is not authoritative — the unreachable filer may
// hold a newer one.
func (s3a *S3ApiServer) lookupCommittedEntry(ctx context.Context, targets []pb.ServerAddress, dir, name string) (existing *filer_pb.Entry, uncertain bool) {
	for _, target := range targets {
		e, lookupErr := s3a.lookupEntryOnFiler(ctx, target, dir, name)
		if e != nil {
			return e, uncertain
		}
		if lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound) {
			uncertain = true
		}
	}
	return nil, uncertain
}

// uploadedChunksExist probes every uploaded chunk's needle on the volumes the
// master reports for it. A proven-absent entry is only safe to re-commit when
// its chunks survive: if the routed PUT committed and a delete then removed
// the entry, its chunk cleanup may have reclaimed the needles too.
func (s3a *S3ApiServer) uploadedChunksExist(ctx context.Context, uploaded []*filer_pb.FileChunk) bool {
	lookupFileId := s3a.createLookupFileIdFunction()
	for _, chunk := range uploaded {
		fileId := chunk.GetFileIdString()
		urls, err := lookupFileId(ctx, fileId)
		if err != nil || len(urls) == 0 {
			return false
		}
		jwt := filer.ChunkReadJwt(urls, fileId)
		found := false
		for _, fileUrl := range urls {
			if chunkNeedleExists(ctx, fileUrl, jwt) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func chunkNeedleExists(ctx context.Context, fileUrl, jwt string) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, fileUrl, nil)
	if err != nil {
		return false
	}
	if jwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+string(jwt))
	}
	resp, err := util_http.Do(req)
	if err != nil {
		return false
	}
	util_http.CloseResponse(resp)
	return resp.StatusCode == http.StatusOK
}

// confirmCreateLanded resolves a create whose outcome is uncertain: a stored
// entry resolving to the uploaded chunks confirms the write landed — the
// finalization the error skipped then runs under the object write lock, and
// landed reports success — while absent requires every filer the create could
// have committed on to lack the entry, the only outcome where the uploaded
// chunks are orphaned. routeObject picks the owner filers to check: the object
// itself, or for a staged part the object its upload completes into.
func (s3a *S3ApiServer) confirmCreateLanded(filePath, bucket, object, routeObject string, entry *filer_pb.Entry, uploaded []*filer_pb.FileChunk, finalize *putFinalize) (landed, absent bool, commitLogTsNs int64) {
	dir, name := path.Dir(filePath), path.Base(filePath)
	owner := s3a.routableWriteOwner(bucket, routeObject)
	lookupCtx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
	defer cancel()
	// Verify, finalize, and roll back inside one critical section: a concurrent
	// write to the same key must not slip in between them.
	s3a.withObjectWriteLock(bucket, object, nil, func() s3err.ErrorCode {
		targets := s3a.createTargetFilers(owner, bucket, routeObject)
		existing, uncertain := s3a.lookupCommittedEntry(lookupCtx, targets, dir, name)
		if existing == nil {
			absent = len(targets) > 0 && !uncertain
			return s3err.ErrNone
		}
		if uncertain {
			// The match may sit on a replica behind the filer that could not
			// answer; it is not authoritative enough to finalize on.
			return s3err.ErrNone
		}
		if len(uploaded) == 0 {
			// No chunks to compare; only this write's stamped id proves the
			// entry is its own commit rather than an identical older object.
			if !sameStoredEntry(existing, entry) {
				return s3err.ErrNone
			}
		} else {
			resolved, _, resolveErr := filer.ResolveChunkManifest(lookupCtx, s3a.createLookupFileIdFunction(), existing.GetChunks(), 0, math.MaxInt64, s3a.filerClient, false)
			if resolveErr != nil || !sameFileChunks(resolved, uploaded) {
				return s3err.ErrNone
			}
		}
		if err := s3a.ensureObjectParent(lookupCtx, bucket, dir); err != nil {
			glog.Errorf("putToFiler: create entry for %s failed and its directory is still missing: %v", filePath, err)
			return s3err.ErrNone
		}
		glog.Warningf("putToFiler: create entry for %s failed but the entry exists, treating the write as successful", filePath)
		commitLogTsNs = existing.GetCommitTsNs()
		if finalize == nil || finalize.afterCreate == nil {
			landed = true
			return s3err.ErrNone
		}
		if code := finalize.afterCreate(entry); code != s3err.ErrNone {
			// Same undo the create path applies when post-create finalization fails.
			if rbErr := s3a.rmObject(context.Background(), dir, name, true, false); rbErr != nil {
				glog.Errorf("putToFiler: failed to rollback recovered entry for %s: %v", filePath, rbErr)
			}
			return s3err.ErrNone
		}
		landed = true
		return s3err.ErrNone
	})
	return landed, absent, commitLogTsNs
}

// createTargetFilers lists the filers a failed create could have committed on:
// the routed owner and the prior one mid-rebalance first, then the failover
// set the lock path dials. Deduped, empty addresses skipped.
func (s3a *S3ApiServer) createTargetFilers(owner pb.ServerAddress, bucket, object string) []pb.ServerAddress {
	var filers []pb.ServerAddress
	seen := map[pb.ServerAddress]bool{}
	add := func(f pb.ServerAddress) {
		if f != "" && !seen[f] {
			seen[f] = true
			filers = append(filers, f)
		}
	}
	add(owner)
	add(s3a.priorWriteOwner(bucket, object))
	if s3a.filerClient != nil {
		add(s3a.filerClient.GetCurrentFiler())
		for _, f := range s3a.filerClient.GetAllFilers() {
			add(f)
		}
	}
	for _, f := range s3a.option.Filers {
		add(f)
	}
	return filers
}

// sameFileChunks reports whether two chunk lists reference the same needles,
// regardless of order. File id strings are normalized through the parsed Fid so
// a non-canonical representation cannot masquerade as a different chunk.
func sameFileChunks(a, b []*filer_pb.FileChunk) bool {
	if len(a) != len(b) {
		return false
	}
	key := func(c *filer_pb.FileChunk) string {
		fid := c.GetFid()
		if fid == nil {
			fid, _ = filer_pb.ToFileIdObject(c.GetFileIdString())
		}
		if fid == nil {
			return c.GetFileIdString()
		}
		return fmt.Sprintf("%d,%x,%x", fid.VolumeId, fid.FileKey, fid.Cookie)
	}
	counts := make(map[string]int, len(a))
	for _, c := range a {
		counts[key(c)]++
	}
	for _, c := range b {
		k := key(c)
		if counts[k] == 0 {
			return false
		}
		counts[k]--
	}
	return true
}

// sameStoredEntry reports whether the stored entry is this write's own
// commit. Matching metadata cannot say so — an identical older object carries
// the same fields — but the write id putToFiler stamps into every entry does:
// the filer stores Extended verbatim, so the id rides the commit and a lookup
// reads it back. An entry without this write's id cannot be claimed.
func sameStoredEntry(existing, entry *filer_pb.Entry) bool {
	id := entry.GetExtended()[s3_constants.SeaweedFSWriteId]
	return len(id) > 0 && bytes.Equal(existing.GetExtended()[s3_constants.SeaweedFSWriteId], id)
}

// checksumAlgorithmMapping maps algorithm name strings to their enum and header name.
var checksumAlgorithmMapping = map[string]struct {
	alg  ChecksumAlgorithm
	name string
}{
	"CRC32":     {ChecksumAlgorithmCRC32, s3_constants.AmzChecksumCRC32},
	"CRC32C":    {ChecksumAlgorithmCRC32C, s3_constants.AmzChecksumCRC32C},
	"CRC64NVME": {ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME},
	"SHA1":      {ChecksumAlgorithmSHA1, s3_constants.AmzChecksumSHA1},
	"SHA256":    {ChecksumAlgorithmSHA256, s3_constants.AmzChecksumSHA256},
	"SHA512":    {ChecksumAlgorithmSHA512, s3_constants.AmzChecksumSHA512},
	"MD5":       {ChecksumAlgorithmMD5, s3_constants.AmzChecksumMD5},
	"XXHASH64":  {ChecksumAlgorithmXXHASH64, s3_constants.AmzChecksumXXHASH64},
	"XXHASH3":   {ChecksumAlgorithmXXHASH3, s3_constants.AmzChecksumXXHASH3},
	"XXHASH128": {ChecksumAlgorithmXXHASH128, s3_constants.AmzChecksumXXHASH128},
}

// trailerToChecksumAlgorithm maps trailer header names to their algorithm and canonical header name.
var trailerToChecksumAlgorithm = map[string]struct {
	alg  ChecksumAlgorithm
	name string
}{
	"x-amz-checksum-crc32":     {ChecksumAlgorithmCRC32, s3_constants.AmzChecksumCRC32},
	"x-amz-checksum-crc32c":    {ChecksumAlgorithmCRC32C, s3_constants.AmzChecksumCRC32C},
	"x-amz-checksum-crc64nvme": {ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME},
	"x-amz-checksum-sha1":      {ChecksumAlgorithmSHA1, s3_constants.AmzChecksumSHA1},
	"x-amz-checksum-sha256":    {ChecksumAlgorithmSHA256, s3_constants.AmzChecksumSHA256},
	"x-amz-checksum-sha512":    {ChecksumAlgorithmSHA512, s3_constants.AmzChecksumSHA512},
	"x-amz-checksum-md5":       {ChecksumAlgorithmMD5, s3_constants.AmzChecksumMD5},
	"x-amz-checksum-xxhash64":  {ChecksumAlgorithmXXHASH64, s3_constants.AmzChecksumXXHASH64},
	"x-amz-checksum-xxhash3":   {ChecksumAlgorithmXXHASH3, s3_constants.AmzChecksumXXHASH3},
	"x-amz-checksum-xxhash128": {ChecksumAlgorithmXXHASH128, s3_constants.AmzChecksumXXHASH128},
}

// checksumHeaders is the ordered list of individual checksum headers to check.
// Using a slice ensures deterministic selection order.
var checksumHeaders = []struct {
	header string
	alg    ChecksumAlgorithm
	name   string
}{
	{s3_constants.AmzChecksumCRC32, ChecksumAlgorithmCRC32, s3_constants.AmzChecksumCRC32},
	{s3_constants.AmzChecksumCRC32C, ChecksumAlgorithmCRC32C, s3_constants.AmzChecksumCRC32C},
	{s3_constants.AmzChecksumCRC64NVME, ChecksumAlgorithmCRC64NVMe, s3_constants.AmzChecksumCRC64NVME},
	{s3_constants.AmzChecksumSHA1, ChecksumAlgorithmSHA1, s3_constants.AmzChecksumSHA1},
	{s3_constants.AmzChecksumSHA256, ChecksumAlgorithmSHA256, s3_constants.AmzChecksumSHA256},
	{s3_constants.AmzChecksumSHA512, ChecksumAlgorithmSHA512, s3_constants.AmzChecksumSHA512},
	{s3_constants.AmzChecksumMD5, ChecksumAlgorithmMD5, s3_constants.AmzChecksumMD5},
	{s3_constants.AmzChecksumXXHASH64, ChecksumAlgorithmXXHASH64, s3_constants.AmzChecksumXXHASH64},
	{s3_constants.AmzChecksumXXHASH3, ChecksumAlgorithmXXHASH3, s3_constants.AmzChecksumXXHASH3},
	{s3_constants.AmzChecksumXXHASH128, ChecksumAlgorithmXXHASH128, s3_constants.AmzChecksumXXHASH128},
}

// ChecksumResult carries the flexible-checksum members S3 returns inside an XML
// response body, keyed by the canonical x-amz-checksum-* header name.
type ChecksumResult struct {
	ChecksumCRC32     string `xml:"ChecksumCRC32,omitempty"`
	ChecksumCRC32C    string `xml:"ChecksumCRC32C,omitempty"`
	ChecksumCRC64NVME string `xml:"ChecksumCRC64NVME,omitempty"`
	ChecksumSHA1      string `xml:"ChecksumSHA1,omitempty"`
	ChecksumSHA256    string `xml:"ChecksumSHA256,omitempty"`
	ChecksumSHA512    string `xml:"ChecksumSHA512,omitempty"`
	ChecksumMD5       string `xml:"ChecksumMD5,omitempty"`
	ChecksumXXHASH64  string `xml:"ChecksumXXHASH64,omitempty"`
	ChecksumXXHASH3   string `xml:"ChecksumXXHASH3,omitempty"`
	ChecksumXXHASH128 string `xml:"ChecksumXXHASH128,omitempty"`
}

func (c *ChecksumResult) SetChecksum(headerName, value string) {
	switch headerName {
	case s3_constants.AmzChecksumCRC32:
		c.ChecksumCRC32 = value
	case s3_constants.AmzChecksumCRC32C:
		c.ChecksumCRC32C = value
	case s3_constants.AmzChecksumCRC64NVME:
		c.ChecksumCRC64NVME = value
	case s3_constants.AmzChecksumSHA1:
		c.ChecksumSHA1 = value
	case s3_constants.AmzChecksumSHA256:
		c.ChecksumSHA256 = value
	case s3_constants.AmzChecksumSHA512:
		c.ChecksumSHA512 = value
	case s3_constants.AmzChecksumMD5:
		c.ChecksumMD5 = value
	case s3_constants.AmzChecksumXXHASH64:
		c.ChecksumXXHASH64 = value
	case s3_constants.AmzChecksumXXHASH3:
		c.ChecksumXXHASH3 = value
	case s3_constants.AmzChecksumXXHASH128:
		c.ChecksumXXHASH128 = value
	}
}

func (c *ChecksumResult) GetChecksum(headerName string) string {
	switch headerName {
	case s3_constants.AmzChecksumCRC32:
		return c.ChecksumCRC32
	case s3_constants.AmzChecksumCRC32C:
		return c.ChecksumCRC32C
	case s3_constants.AmzChecksumCRC64NVME:
		return c.ChecksumCRC64NVME
	case s3_constants.AmzChecksumSHA1:
		return c.ChecksumSHA1
	case s3_constants.AmzChecksumSHA256:
		return c.ChecksumSHA256
	case s3_constants.AmzChecksumSHA512:
		return c.ChecksumSHA512
	case s3_constants.AmzChecksumMD5:
		return c.ChecksumMD5
	case s3_constants.AmzChecksumXXHASH64:
		return c.ChecksumXXHASH64
	case s3_constants.AmzChecksumXXHASH3:
		return c.ChecksumXXHASH3
	case s3_constants.AmzChecksumXXHASH128:
		return c.ChecksumXXHASH128
	}
	return ""
}

// lookupHeaderOrQuery returns the value of an x-amz-* parameter, checking the
// request headers first and falling back to the pre-parsed query values. AWS
// SDK presigners hoist headers such as x-amz-sdk-checksum-algorithm into the
// signed URL's query string, so the server must accept either location.
// Query parameter lookup is case-insensitive to tolerate SDK/canonicalization
// variations.
func lookupHeaderOrQuery(r *http.Request, query url.Values, key string) string {
	if v := r.Header.Get(key); v != "" {
		return v
	}
	if len(query) == 0 {
		return ""
	}
	if v := query.Get(key); v != "" {
		return v
	}
	for k, vs := range query {
		if len(vs) == 0 || vs[0] == "" {
			continue
		}
		if strings.EqualFold(k, key) {
			return vs[0]
		}
	}
	return ""
}

// parseRequestQuery returns the parsed query for a request, or nil if there
// is no raw query to parse. Callers that perform multiple header-or-query
// lookups on the same request should call this once and thread the result
// into lookupHeaderOrQuery / detectRequestedChecksumAlgorithmQ to avoid
// re-parsing the query on every lookup.
func parseRequestQuery(r *http.Request) url.Values {
	if r == nil || r.URL == nil || r.URL.RawQuery == "" {
		return nil
	}
	return r.URL.Query()
}

// Appending is not supported, and a plain write would replace the object
// with the appended bytes. Presigners hoist the offset into the query; only
// the keys are decoded, so a malformed value cannot hide it.
func writeOffsetRequested(r *http.Request) bool {
	if len(r.Header.Values(s3_constants.AmzWriteOffsetBytes)) > 0 {
		return true
	}
	if r.URL == nil {
		return false
	}
	for _, pair := range strings.Split(r.URL.RawQuery, "&") {
		key, _, _ := strings.Cut(pair, "=")
		if unescaped, err := url.QueryUnescape(key); err == nil {
			key = unescaped
		}
		if strings.EqualFold(key, s3_constants.AmzWriteOffsetBytes) {
			return true
		}
	}
	return false
}

// detectRequestedChecksumAlgorithm detects the checksum algorithm requested by the client.
// It checks the x-amz-sdk-checksum-algorithm header, x-amz-checksum-algorithm header,
// x-amz-trailer header (including comma-separated values), and individual x-amz-checksum-*
// headers. For presigned URLs, the same parameters are accepted from the query string
// because AWS SDK presigners hoist those headers into the query. Returns the algorithm
// enum, the canonical HTTP header name, and an error code if an unsupported algorithm is
// specified.
//
// This wrapper parses the query string on the caller's behalf. Hot paths that
// also need to inspect the query for other parameters (see putToFiler) should
// call detectRequestedChecksumAlgorithmQ with a pre-parsed url.Values.
func detectRequestedChecksumAlgorithm(r *http.Request) (ChecksumAlgorithm, string, s3err.ErrorCode) {
	return detectRequestedChecksumAlgorithmQ(r, parseRequestQuery(r))
}

// detectRequestedChecksumAlgorithmQ is the pre-parsed-query variant of
// detectRequestedChecksumAlgorithm. Pass nil for `query` when the caller has
// no parsed query to reuse. SHA-1 and MD5 are refused under fips140=only. A
// checksum value of another algorithm is refused too: only the value of the
// returned one is compared with the body.
func detectRequestedChecksumAlgorithmQ(r *http.Request, query url.Values) (ChecksumAlgorithm, string, s3err.ErrorCode) {
	alg, name, code := detectAnyChecksumAlgorithm(r, query)
	if alg.refusedByFips140() {
		return ChecksumAlgorithmNone, "", s3err.ErrNotImplemented
	}
	if code == s3err.ErrNone && hasOtherChecksumValue(r, query, alg) {
		return ChecksumAlgorithmNone, "", s3err.ErrInvalidRequest
	}
	return alg, name, code
}

// hasOtherChecksumValue reports whether the request carries a checksum value of
// an algorithm other than alg.
func hasOtherChecksumValue(r *http.Request, query url.Values, alg ChecksumAlgorithm) bool {
	for _, entry := range checksumHeaders {
		if entry.alg != alg && lookupHeaderOrQuery(r, query, entry.header) != "" {
			return true
		}
	}
	return false
}

// detectAnyChecksumAlgorithm reads the requested checksum algorithm from the
// SDK algorithm header, the algorithm header, x-amz-trailer or a checksum
// value header, in that order.
func detectAnyChecksumAlgorithm(r *http.Request, query url.Values) (ChecksumAlgorithm, string, s3err.ErrorCode) {
	// Check x-amz-sdk-checksum-algorithm (set by AWS SDKs; hoisted to query for presigned URLs)
	if algo := lookupHeaderOrQuery(r, query, s3_constants.AmzSdkChecksumAlgorithm); algo != "" {
		if m, ok := checksumAlgorithmMapping[strings.ToUpper(algo)]; ok {
			return m.alg, m.name, s3err.ErrNone
		}
		glog.Warningf("unsupported checksum algorithm in %s: %q", s3_constants.AmzSdkChecksumAlgorithm, algo)
		return ChecksumAlgorithmNone, "", s3err.ErrInvalidRequest
	}

	// Check x-amz-checksum-algorithm header (also accept from query for presigned URLs)
	if algo := lookupHeaderOrQuery(r, query, s3_constants.AmzChecksumAlgorithm); algo != "" {
		if m, ok := checksumAlgorithmMapping[strings.ToUpper(algo)]; ok {
			return m.alg, m.name, s3err.ErrNone
		}
		glog.Warningf("unsupported checksum algorithm in %s: %q", s3_constants.AmzChecksumAlgorithm, algo)
		return ChecksumAlgorithmNone, "", s3err.ErrInvalidRequest
	}

	// Check x-amz-trailer header (used by chunked uploads, may be comma-separated)
	if trailer := r.Header.Get(s3_constants.AmzTrailer); trailer != "" {
		for _, part := range strings.Split(trailer, ",") {
			part = strings.TrimSpace(strings.ToLower(part))
			if part == "" {
				continue
			}
			if m, ok := trailerToChecksumAlgorithm[part]; ok {
				return m.alg, m.name, s3err.ErrNone
			}
			// Non-checksum trailers (e.g. x-amz-server-side-encryption) are fine — skip them
		}
	}

	// Check individual checksum headers (non-chunked uploads send the value directly;
	// presigned URLs may hoist them to the query string)
	// Uses ordered slice for deterministic selection
	for _, entry := range checksumHeaders {
		if lookupHeaderOrQuery(r, query, entry.header) != "" {
			return entry.alg, entry.name, s3err.ErrNone
		}
	}

	return ChecksumAlgorithmNone, "", s3err.ErrNone
}

const defaultFileMode = uint32(0660)

// resolveFileMode determines the file permission mode for an S3 upload.
// Priority: validated PUT ACL > X-Amz-Acl header > server default > defaultFileMode.
func (s3a *S3ApiServer) resolveFileMode(r *http.Request) uint32 {
	cannedAcl := r.Header.Get(s3_constants.AmzCannedAcl)
	if metadata, ok := r.Context().Value(putObjectACLContextKey{}).(putObjectACLMetadata); ok {
		// Signed query ACLs must resolve identically to signed ACL headers.
		cannedAcl = metadata.canned
	}
	if cannedAcl != "" {
		switch cannedAcl {
		case s3_constants.CannedAclPublicRead, s3_constants.CannedAclAuthenticatedRead,
			s3_constants.CannedAclBucketOwnerRead:
			return 0644
		case s3_constants.CannedAclPublicReadWrite:
			return 0666
		case s3_constants.CannedAclPrivate, s3_constants.CannedAclBucketOwnerFullControl:
			return defaultFileMode
		}
	}
	if s3a.option.DefaultFileMode != 0 {
		return s3a.option.DefaultFileMode
	}
	return defaultFileMode
}

func setEtag(w http.ResponseWriter, etag string) {
	if etag != "" {
		w.Header()["ETag"] = []string{quoteETag(etag)}
	}
}

func quoteETag(etag string) string {
	if etag == "" || strings.HasPrefix(etag, "\"") {
		return etag
	}
	return strconv.Quote(etag)
}

// setSSEResponseHeaders sets appropriate SSE response headers based on encryption type
func (s3a *S3ApiServer) setSSEResponseHeaders(w http.ResponseWriter, r *http.Request, sseMetadata SSEResponseMetadata) {
	switch sseMetadata.SSEType {
	case s3_constants.SSETypeS3:
		// SSE-S3: Return the encryption algorithm
		w.Header().Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)

	case s3_constants.SSETypeC:
		// SSE-C: Echo back the customer-provided algorithm and key MD5
		if algo := r.Header.Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm); algo != "" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionCustomerAlgorithm, algo)
		}
		if keyMD5 := r.Header.Get(s3_constants.AmzServerSideEncryptionCustomerKeyMD5); keyMD5 != "" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionCustomerKeyMD5, keyMD5)
		}

	case s3_constants.SSETypeKMS:
		// SSE-KMS: Return the KMS key ID and algorithm
		w.Header().Set(s3_constants.AmzServerSideEncryption, "aws:kms")

		// Use metadata from stored encryption config (for bucket-default encryption)
		// or fall back to request headers (for explicit encryption)
		if sseMetadata.KMSKeyID != "" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, sseMetadata.KMSKeyID)
		} else if keyID := r.Header.Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId); keyID != "" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, keyID)
		}

		if sseMetadata.EncryptionContext != "" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionContext, sseMetadata.EncryptionContext)
		}

		// Set bucket-key-enabled header if it was enabled
		if sseMetadata.BucketKeyEnabled {
			w.Header().Set(s3_constants.AmzServerSideEncryptionBucketKeyEnabled, "true")
		} else if bucketKeyEnabled := r.Header.Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled); bucketKeyEnabled == "true" {
			w.Header().Set(s3_constants.AmzServerSideEncryptionBucketKeyEnabled, "true")
		}
	}

	// Set checksum response header if a checksum was computed
	if sseMetadata.ChecksumHeaderName != "" && sseMetadata.ChecksumValue != "" {
		w.Header().Set(sseMetadata.ChecksumHeaderName, sseMetadata.ChecksumValue)
		if sseMetadata.ChecksumType != "" {
			w.Header().Set(s3_constants.AmzChecksumType, sseMetadata.ChecksumType)
		}
	}
}

// isReservedDirectoryName reports whether a directory standing at an object's path is
// one SeaweedFS keeps its own state in - a multipart staging folder, or a key's version
// history - rather than a prefix the key can be stored on. Writing the object onto it
// would replace that state with the object's own.
func isReservedDirectoryName(name string) bool {
	return name == s3_constants.MultipartUploadsFolder || strings.HasSuffix(name, s3_constants.VersionsFolder)
}

func filerErrorToS3Error(err error) s3err.ErrorCode {
	if err == nil {
		return s3err.ErrNone
	}

	// Filer sentinel errors — matched via errors.Is() after crossing gRPC boundary
	switch {
	case errors.Is(err, filer_pb.ErrTtlNotAllowed):
		return s3err.ErrMountFullUploadRequired
	case errors.Is(err, filer_pb.ErrEntryNameTooLong):
		return s3err.ErrKeyTooLongError
	case errors.Is(err, filer_pb.ErrParentIsFile), errors.Is(err, filer_pb.ErrExistingIsFile):
		return s3err.ErrExistingObjectIsFile
	case errors.Is(err, filer_pb.ErrExistingIsDirectory):
		return s3err.ErrExistingObjectIsDirectory
	case errors.Is(err, weed_server.ErrReadOnly):
		return s3err.ErrAccessDenied
	case errors.Is(err, filer_pb.ErrPreconditionFailed):
		return s3err.ErrPreconditionFailed
	case errors.Is(err, filer_pb.ErrBucketDeleted):
		return s3err.ErrNoSuchBucket
	}

	// A transport failure leaves the outcome ambiguous — the write may have
	// been applied anyway — so it must stay retryable, not a permanent 4xx.
	switch status.Code(err) {
	case codes.Canceled, codes.DeadlineExceeded, codes.Unavailable:
		return s3err.ErrServiceUnavailable
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return s3err.ErrServiceUnavailable
	}

	// Non-filer errors that don't go through CreateEntryResponse — string matching required
	errString := err.Error()
	switch {
	case errString == constants.ErrMsgBadDigest:
		return s3err.ErrBadDigest
	case strings.Contains(errString, "context canceled") || strings.Contains(errString, "code = Canceled"):
		return s3err.ErrServiceUnavailable
	default:
		return s3err.ErrInternalError
	}
}

// s3AssignVolumeTimeout bounds one AssignVolume RPC; it mirrors operation's
// unexported assignVolumeTimeout.
const s3AssignVolumeTimeout = 30 * time.Second

// s3ChunkTimeout bounds what one chunk of a PUT does after it is read: its
// assigns, writes and retries together. S3 clients wait about 60s for response
// headers once they have sent the body (minio-go, rclone, boto3's read
// timeout). The body is read only as chunk buffers free up, so after the
// client's last byte the gateway can still wait for one chunk to finish before
// it reads the last one, and then for that last chunk: two chunks' time, which
// this bound keeps under a minute. A chunk that needs longer is answered as
// SlowDown, which those clients retry with backoff, instead of a request the
// client gives up on and sends again while the first one is still writing.
// With a filer -maxMB of 15 or more one chunk's write alone may need the whole
// bound at the slowest rate the body deadline allows; such a chunk keeps only the
// bounds of its own steps, as before (see operation.ChunkedUploadOption.ChunkTimeout).
//
// Only PutObject and UploadPart set it (withPutChunkTimeout): their clients
// stream the body, wait for the headers and retry SlowDown. The other writes
// through putToFiler keep no chunk bound: a form POST mostly answers a
// browser, which does not retry SlowDown; a mount's SSE-S3 publication is sent
// once and never replayed; an archive extraction answers once
// for all its members and cannot retry one of them; a streamed UploadPartCopy
// reads its bytes from the cluster and answers under the copy keep-alive
// unless it returns SSE headers.
const s3ChunkTimeout = 25 * time.Second

// putChunkTimeoutContextKey marks a putToFiler request as one s3ChunkTimeout
// bounds.
type putChunkTimeoutContextKey struct{}

// withPutChunkTimeout puts the chunks of r's upload under s3ChunkTimeout.
func withPutChunkTimeout(r *http.Request) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), putChunkTimeoutContextKey{}, true))
}

// putChunkTimeout is the chunk bound of r's upload: s3ChunkTimeout when
// withPutChunkTimeout marked it, none otherwise.
func putChunkTimeout(r *http.Request) time.Duration {
	if marked, _ := r.Context().Value(putChunkTimeoutContextKey{}).(bool); marked {
		return s3ChunkTimeout
	}
	return 0
}

// assignUploadVolume asks a filer for a volume for one upload chunk. ctx follows
// the client, so the call is bounded by s3AssignVolumeTimeout too, and the filer
// walk gets the same context: a client that went away is not evidence against
// the filer that was answering, and the next filer is not asked on its behalf.
func (s3a *S3ApiServer) assignUploadVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	assignCtx, cancel := context.WithTimeout(ctx, s3AssignVolumeTimeout)
	defer cancel()
	var assignResult *filer_pb.AssignVolumeResponse
	err := s3a.withFilerClient(assignCtx, false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.AssignVolume(assignCtx, req)
		if err != nil {
			return assignVolumeError(err)
		}
		if err := filer_pb.AssignVolumeResponseError(resp); err != nil {
			return assignVolumeError(err)
		}
		assignResult = resp
		return nil
	})
	return assignResult, err
}

// mapChunkedUploadErrorToS3Error classifies a failed streaming upload. A truncated
// request body (client abort or reverse-proxy timeout) is a request error, so report
// IncompleteBody (400) rather than a 500 a reverse proxy would relay as a confusing
// 502. Only the source read is tagged, so a volume-server upload fault still maps to
// InternalError.
//
// reqCtx is the request context, which separates the two ways a body ends early: a
// peer that went away, and a body that arrived short while the peer was still there.
// Both surface as the same read error, so without this they are indistinguishable in
// logs even though they point at opposite causes — a network path versus a client.
// The chunk uploads run on reqCtx, so once the peer is gone any upload error
// (including a gRPC Canceled or a transport "context canceled") is the client
// going away, not a fault; that is checked first. Orphan cleanup and the
// metadata commit do not use reqCtx.
//
// This reads cancellation as "the peer is gone", which is what net/http means by it
// today: nothing on the S3 request path cancels reqCtx for its own reasons. Anything
// added later that does — a request budget, an auth deadline, shutdown draining —
// would have to cancel with its own cause and be excluded here, otherwise a body
// truncated at that instant gets attributed to the peer.
//
// A read-only destination (the filer refused the volume assign, e.g. bucket over
// quota) is AccessDenied, as in filerErrorToS3Error and mapCopyErrorToS3Error.
func mapChunkedUploadErrorToS3Error(reqCtx context.Context, err error) s3err.ErrorCode {
	switch {
	case errors.Is(reqCtx.Err(), context.Canceled):
		return s3err.ErrClientDisconnected
	case errors.Is(err, filer_pb.ErrTtlNotAllowed):
		return s3err.ErrMountFullUploadRequired
	case errors.Is(err, weed_server.ErrReadOnly), errors.Is(err, errMountSSES3Placement):
		return s3err.ErrAccessDenied
	case strings.Contains(err.Error(), s3err.ErrMsgContentSha256Mismatch):
		return s3err.ErrContentSHA256Mismatch
	case strings.Contains(err.Error(), s3err.ErrMsgPayloadChecksumMismatch):
		// boto3 sends the body again after this one, not after InvalidDigest.
		return s3err.ErrBadDigest
	case strings.Contains(err.Error(), s3err.ErrMsgChunkSignatureMismatch):
		return s3err.ErrSignatureDoesNotMatch
	case errors.Is(err, operation.ErrTruncatedBody), errors.Is(err, errDecodedLengthShort), errors.Is(err, errMalformedEncoding):
		return s3err.ErrIncompleteBody
	case errors.Is(err, errDecodedLengthExceeded), errors.Is(err, errTrailerTooLong),
		strings.Contains(err.Error(), s3err.ErrMsgChecksumAlgorithmMismatch):
		return s3err.ErrInvalidRequest
	case operation.IsUploadOverloaded(err), errors.Is(err, operation.ErrUploadStalled), errors.Is(err, operation.ErrChunkTimedOut):
		// The volumes are short of upload budget, a stalled write used up its
		// retries, or a chunk's assigns and writes ran out of time: load the
		// client should back off from, not a fault.
		return s3err.ErrTooManyRequest
	case isVolumeReadRefused(err):
		// A part copy's source volumes refused the read for load.
		return s3err.ErrTooManyRequest
	case isAssignOutOfCapacity(err):
		// The master had no writable volume for the whole assign wait: writes
		// are filling volumes faster than new ones are created. Like a volume
		// short of upload budget, that is load to back off from.
		return s3err.ErrTooManyRequest
	case operation.IsStorageFullError(err):
		// No growth can free a slot before the client gives up, so a
		// retryable answer would only spend its retries.
		return s3err.ErrStorageFull
	default:
		// A part copy's source can fail to decrypt mid-stream.
		return MapKMSErrorToS3Error(err)
	}
}

// errAssignOutOfCapacity marks a volume assign that failed because the
// cluster had no writable volume to offer in time.
var errAssignOutOfCapacity = errors.New("no writable volume in time")

// assignCapacityError is an assign failure that also matches
// errAssignOutOfCapacity, keeping the failure's own text.
type assignCapacityError struct{ error }

func (e assignCapacityError) Unwrap() []error { return []error{e.error, errAssignOutOfCapacity} }

// assignVolumeError wraps the failure of one AssignVolume call, marked when
// the cluster had no writable volume to offer in time. Only the assign's own
// failure is judged here: an upload error it is later joined with, such as
// the deadline of the write that led to a reassign, must not count.
func assignVolumeError(err error) error {
	wrapped := fmt.Errorf("assign volume: %w", err)
	if assignOutOfCapacity(err) {
		return assignCapacityError{wrapped}
	}
	return wrapped
}

// assignOutOfCapacity reports whether an assign failed for lack of a writable
// volume: the master's own verdict (ResourceExhausted, "no writable volumes
// ... volume growth in progress"), or the assign deadline passing while the
// filer was still retrying it.
func assignOutOfCapacity(err error) bool {
	switch status.Code(err) {
	case codes.ResourceExhausted, codes.DeadlineExceeded:
		return true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	// A filer reports its own assign failure as text in the response, so the
	// master's verdict and the filer's deadline arrive without a type.
	text := err.Error()
	return strings.Contains(text, "no writable volumes") || strings.Contains(text, context.DeadlineExceeded.Error())
}

// isAssignOutOfCapacity reports whether err carries an assign that failed for
// lack of a writable volume, as assignVolumeError marked it.
func isAssignOutOfCapacity(err error) bool {
	return errors.Is(err, errAssignOutOfCapacity)
}

// setObjectOwnerFromRequest sets the object owner metadata based on the bucket ownership policy.
// When BucketOwnerEnforced (the modern AWS default), the bucket owner owns all objects.
// Otherwise, the uploader's account ID is used (ObjectWriter mode).
func (s3a *S3ApiServer) setObjectOwnerFromRequest(r *http.Request, bucket string, entry *filer_pb.Entry) {
	var ownerId string

	// Check if bucketRegistry is available
	if s3a.bucketRegistry == nil {
		// Fallback to uploader if registry unavailable
		ownerId = r.Header.Get(s3_constants.AmzAccountId)
		glog.V(2).Infof("setObjectOwnerFromRequest: bucketRegistry unavailable, fallback to uploader %s", ownerId)
	} else {
		// Check bucket ownership policy
		bucketMetadata, errCode := s3a.bucketRegistry.GetBucketMetadata(bucket)
		useBucketOwner := errCode == s3err.ErrNone && bucketMetadata != nil &&
			bucketMetadata.ObjectOwnership == s3_constants.OwnershipBucketOwnerEnforced &&
			bucketMetadata.Owner != nil && bucketMetadata.Owner.ID != nil

		if useBucketOwner {
			ownerId = *bucketMetadata.Owner.ID
			glog.V(2).Infof("setObjectOwnerFromRequest: using bucket owner %s (BucketOwnerEnforced)", ownerId)
		} else {
			ownerId = r.Header.Get(s3_constants.AmzAccountId)
			if errCode != s3err.ErrNone || bucketMetadata == nil {
				glog.V(2).Infof("setObjectOwnerFromRequest: fallback to uploader %s", ownerId)
			} else if bucketMetadata.ObjectOwnership == s3_constants.OwnershipBucketOwnerEnforced {
				glog.V(2).Infof("setObjectOwnerFromRequest: BucketOwnerEnforced but no owner found, fallback to uploader %s", ownerId)
			} else {
				glog.V(2).Infof("setObjectOwnerFromRequest: using uploader %s (ObjectWriter mode)", ownerId)
			}
		}
	}

	if ownerId != "" {
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(ownerId)
	}
}

// putSuspendedVersioningObject handles PUT operations for buckets with suspended versioning.
//
// Key architectural approach:
// Instead of creating the file and then updating its metadata (which can cause race conditions and duplicate versions),
// we set all required metadata as HTTP headers BEFORE calling putToFiler. The filer automatically stores any header
// starting with "Seaweed-" in entry.Extended during file creation, ensuring atomic metadata persistence.
//
// This approach eliminates:
// - Race conditions from read-after-write consistency delays
// - Need for retry loops and exponential backoff
// - Duplicate entries from separate create/update operations
//
// For suspended versioning, objects are stored as regular files (version ID "null") in the bucket directory,
// while existing versions from when versioning was enabled remain preserved in the .versions subdirectory.
func (s3a *S3ApiServer) putSuspendedVersioningObject(r *http.Request, bucket, object string, dataReader io.Reader, objectContentType string) (etag string, errCode s3err.ErrorCode, sseMetadata SSEResponseMetadata) {
	// Normalize object path to ensure consistency with toFilerPath behavior
	normalizedObject := removeDuplicateSlashes(object)

	glog.V(3).Infof("putSuspendedVersioningObject: START bucket=%s, object=%s, normalized=%s",
		bucket, object, normalizedObject)

	filePath := s3a.toFilerPath(bucket, normalizedObject)

	body := dataReader
	if objectContentType == "" {
		body = mimeDetect(r, body)
	}

	// Set all metadata headers BEFORE calling putToFiler
	// This ensures the metadata is set during file creation, not after
	// The filer automatically stores any header starting with "Seaweed-" in entry.Extended

	// Set version ID to "null" for suspended versioning
	r.Header.Set(s3_constants.ExtVersionIdKey, "null")

	// Extract and set object lock metadata as headers
	// This handles retention mode, retention date, and legal hold
	explicitMode := r.Header.Get(s3_constants.AmzObjectLockMode)
	explicitRetainUntilDate := r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate)

	if explicitMode != "" {
		r.Header.Set(s3_constants.ExtObjectLockModeKey, explicitMode)
		glog.V(2).Infof("putSuspendedVersioningObject: setting object lock mode header: %s", explicitMode)
	}

	if explicitRetainUntilDate != "" {
		// Parse and convert to Unix timestamp
		parsedTime, err := time.Parse(time.RFC3339, explicitRetainUntilDate)
		if err != nil {
			glog.Errorf("putSuspendedVersioningObject: failed to parse retention until date: %v", err)
			return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
		}
		r.Header.Set(s3_constants.ExtRetentionUntilDateKey, strconv.FormatInt(parsedTime.Unix(), 10))
		glog.V(2).Infof("putSuspendedVersioningObject: setting retention until date header (timestamp: %d)", parsedTime.Unix())
	}

	if legalHold := r.Header.Get(s3_constants.AmzObjectLockLegalHold); legalHold != "" {
		if legalHold == s3_constants.LegalHoldOn || legalHold == s3_constants.LegalHoldOff {
			r.Header.Set(s3_constants.ExtLegalHoldKey, legalHold)
			glog.V(2).Infof("putSuspendedVersioningObject: setting legal hold header: %s", legalHold)
		} else {
			glog.Errorf("putSuspendedVersioningObject: invalid legal hold value: %s", legalHold)
			return "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
		}
	}

	// Versioned/suspended bucket → resolver returns 0; pass it directly.
	// afterCreate retires the null delete marker a preceding DELETE left, clears the
	// prior latest pointer and stamps the displaced version with NoncurrentSinceNs
	// off-ring under the write lock; routed, the same writes ride in the PUT's
	// transaction. Only once the write has committed: retiring the marker for a write
	// that then fails leaves the pointer naming a marker that is gone, and the read
	// path heals that by promoting an older version, republishing the deleted key.
	// A conditional suspended write is checked on the current version: the one
	// the latest pointer names, or else the null slot. Naming the directory that
	// holds the pointer lets the routed transaction evaluate that rule under the
	// filer lock instead of splitting check and write across a gateway lock that
	// routed writes skip.
	conditionAltKey := ""
	if headers, headersErr := parseConditionalHeaders(r); headersErr == s3err.ErrNone && headers.isSet {
		// The filer resolves the latest pointer under the same lock that
		// serializes the write, so the condition cannot read a version a
		// concurrent delete has already displaced.
		conditionAltKey = s3a.toFilerPath(bucket, normalizedObject+s3_constants.VersionsFolder)
	}
	etag, errCode, sseMetadata = s3a.putToFiler(r, filePath, body, bucket, normalizedObject, 1, 0, &putFinalize{
		conditionAltKey: conditionAltKey,
		lockKey:         filePath,
		mutations: func() []*filer_pb.ObjectMutation {
			return s3a.suspendedNullFinalize(bucket, normalizedObject)
		},
		afterCreate: func(entry *filer_pb.Entry) s3err.ErrorCode {
			writtenETag := string(entry.Extended[s3_constants.ExtETagKey])
			if err := s3a.finalizeSuspendedNullWrite(context.WithoutCancel(r.Context()), "", bucket, normalizedObject, s3_constants.ExtETagKey, writtenETag); err != nil {
				glog.Warningf("putSuspendedVersioningObject: failed to retire the null delete marker: %v", err)
			}
			return s3err.ErrNone
		},
	}, true, "")
	if errCode != s3err.ErrNone {
		glog.Errorf("putSuspendedVersioningObject: failed to upload object: %v", errCode)
		return "", errCode, SSEResponseMetadata{}
	}

	glog.V(2).Infof("putSuspendedVersioningObject: successfully created null version for %s/%s", bucket, object)

	return etag, s3err.ErrNone, sseMetadata
}

// removeNullVersionFile deletes the "null" version file from an object's .versions
// directory, leaving real versions alone. Best-effort: a leftover null version is
// superseded by the object at the regular path on the next read.
func (s3a *S3ApiServer) removeNullVersionFile(bucket, object string) {
	versionsDir := s3a.bucketDir(bucket) + "/" + object + s3_constants.VersionsFolder
	entries, _, err := s3a.list(versionsDir, "", "", false, 1000)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if versionIdFromEntry(entry) != "null" {
			continue
		}
		if rmErr := s3a.rm(context.Background(), versionsDir, entry.Name, true, false); rmErr != nil {
			glog.Warningf("removeNullVersionFile: %s/%s: %v", bucket, object, rmErr)
		}
		return
	}
}

// updateIsLatestFlagsForSuspendedVersioning clears the latest version metadata of
// the .versions directory when a new "null" version becomes the latest during
// suspended versioning. IsLatest is not stored with the versions: it follows from
// that metadata, so all of them then show IsLatest=false.
func (s3a *S3ApiServer) updateIsLatestFlagsForSuspendedVersioning(ctx context.Context, bucket, object string) error {
	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := object + s3_constants.VersionsFolder

	versionsEntry, err := s3a.getEntry(bucketDir, versionsObjectPath)
	if err != nil {
		if isFilerNotFound(err) {
			glog.V(2).Infof("updateIsLatestFlagsForSuspendedVersioning: no .versions directory for %s/%s", bucket, object)
			return nil
		}
		return fmt.Errorf("look up versions directory: %w", err)
	}
	if versionsEntry.Extended != nil {
		// Capture previously-latest filename before clearing the pointer.
		prevLatestFileName := string(versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey])

		// Stamp the demoted version BEFORE the .versions/ pointer
		// clear. The pointer clear emits a meta-log event the lifecycle
		// router consumes, then looks up the demoted version. If the
		// stamp isn't already on the entry, the router falls back to a
		// sibling-mtime derivation that can be wrong (versioned COPY
		// in particular keeps the source's mtime). Best-effort:
		// transient stamp-write failures are logged, lifecycle then
		// falls back to the legacy derivation.
		if prevLatestFileName != "" {
			s3a.markVersionNoncurrent(bucketDir, versionsObjectPath, prevLatestFileName, time.Now().UnixNano())
		}

		// Remove latest version metadata so all versions show IsLatest=false.
		// Also wipe cached list-metadata (size/mtime/etag/owner/delete-marker):
		// they were stamped from the prior latest, and stale cached mtime
		// would let lifecycle compute SuccessorModTime off the displaced
		// version's age rather than today's null PUT.
		delete(versionsEntry.Extended, s3_constants.ExtLatestVersionIdKey)
		delete(versionsEntry.Extended, s3_constants.ExtLatestVersionFileNameKey)
		clearCachedVersionMetadata(versionsEntry.Extended)
		// Record that the null object is current explicitly: an absent pointer
		// alone also looks like replication lag to a reader.
		versionsEntry.Extended[s3_constants.ExtNullVersionIsLatestKey] = []byte("true")

		// Update the .versions directory entry
		err = s3a.storeVersionsEntry(ctx, bucketDir, versionsObjectPath, versionsEntry)
		if err != nil {
			return fmt.Errorf("failed to update .versions directory metadata: %w", err)
		}

		glog.V(2).Infof("updateIsLatestFlagsForSuspendedVersioning: cleared latest version metadata for %s/%s", bucket, object)
	}

	return nil
}

func (s3a *S3ApiServer) putVersionedObject(r *http.Request, bucket, object string, dataReader io.Reader, objectContentType string) (versionId string, etag string, errCode s3err.ErrorCode, sseMetadata SSEResponseMetadata) {
	// Normalize object path to ensure consistency with toFilerPath behavior
	normalizedObject := removeDuplicateSlashes(object)

	// Check if .versions directory exists to determine format
	useInvertedFormat, versionsEntry, err := s3a.lookupVersionIdFormat(bucket, normalizedObject)
	if err != nil {
		glog.Errorf("putVersionedObject: %v", err)
		return "", "", s3err.ErrInternalError, SSEResponseMetadata{}
	}

	// Generate version ID using the appropriate format
	versionId = generateVersionId(useInvertedFormat)

	glog.V(2).Infof("putVersionedObject: creating version %s for %s/%s (normalized: %s, inverted=%v)", versionId, bucket, object, normalizedObject, useInvertedFormat)

	// Create the version file name
	versionFileName := s3a.getVersionFileName(versionId)

	// Upload directly to the versions directory
	// We need to construct the object path relative to the bucket
	versionObjectPath := normalizedObject + s3_constants.VersionsFolder + "/" + versionFileName
	versionFilePath := s3a.toFilerPath(bucket, versionObjectPath)
	body := dataReader
	if objectContentType == "" {
		body = mimeDetect(r, body)
	}

	glog.V(2).Infof("putVersionedObject: uploading %s/%s version %s to %s", bucket, object, versionId, versionFilePath)

	r.Header.Set(s3_constants.ExtVersionIdKey, versionId)
	defer r.Header.Del(s3_constants.ExtVersionIdKey)

	explicitMode := r.Header.Get(s3_constants.AmzObjectLockMode)
	explicitRetainUntilDate := r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate)

	if explicitMode != "" {
		r.Header.Set(s3_constants.ExtObjectLockModeKey, explicitMode)
		defer r.Header.Del(s3_constants.ExtObjectLockModeKey)
	}
	if explicitRetainUntilDate != "" {
		parsedTime, parseErr := time.Parse(time.RFC3339, explicitRetainUntilDate)
		if parseErr != nil {
			glog.Errorf("putVersionedObject: failed to parse retention until date: %v", parseErr)
			return "", "", s3err.ErrInvalidRequest, SSEResponseMetadata{}
		}
		r.Header.Set(s3_constants.ExtRetentionUntilDateKey, strconv.FormatInt(parsedTime.Unix(), 10))
		defer r.Header.Del(s3_constants.ExtRetentionUntilDateKey)
	}
	if legalHold := r.Header.Get(s3_constants.AmzObjectLockLegalHold); legalHold != "" {
		r.Header.Set(s3_constants.ExtLegalHoldKey, legalHold)
		defer r.Header.Del(s3_constants.ExtLegalHoldKey)
	}

	// Versioned bucket: resolver returns 0 by construction. Pass 0
	// directly — versioned objects sit on regular volumes and the
	// lifecycle worker handles their expiration.
	etag, errCode, sseMetadata = s3a.putToFiler(r, versionFilePath, body, bucket, normalizedObject, 1, 0,
		s3a.versionedFinalize(context.WithoutCancel(r.Context()), bucket, normalizedObject, &versionId, useInvertedFormat, versionsEntry), true, "")
	if errCode != s3err.ErrNone {
		glog.Errorf("putVersionedObject: failed to upload version: %v", errCode)
		return "", "", errCode, SSEResponseMetadata{}
	}

	glog.V(2).Infof("putVersionedObject: successfully created version %s for %s/%s (normalized: %s)", versionId, bucket, object, normalizedObject)
	return versionId, etag, s3err.ErrNone, sseMetadata
}

// updateLatestVersionInDirectory updates the .versions directory metadata to indicate the latest version
// versionEntry contains the metadata (size, ETag, mtime, owner) to cache for single-scan list efficiency
func (s3a *S3ApiServer) updateLatestVersionInDirectory(ctx context.Context, bucket, object, versionId, versionFileName string, versionEntry *filer_pb.Entry) error {
	bucketDir := s3a.bucketDir(bucket)
	versionsObjectPath := object + s3_constants.VersionsFolder

	// Get the current .versions directory entry with retry logic for filer consistency
	var versionsEntry *filer_pb.Entry
	var err error
	maxRetries := 8
	for attempt := 1; attempt <= maxRetries; attempt++ {
		versionsEntry, err = s3a.getEntry(bucketDir, versionsObjectPath)
		if err == nil {
			break
		}

		if attempt < maxRetries {
			// Exponential backoff with higher base: 100ms, 200ms, 400ms, 800ms, 1600ms, 3200ms, 6400ms
			delay := time.Millisecond * time.Duration(100*(1<<(attempt-1)))
			time.Sleep(delay)
		}
	}

	if err != nil {
		glog.Errorf("updateLatestVersionInDirectory: failed to get .versions directory for %s/%s after %d attempts: %v", bucket, object, maxRetries, err)
		return fmt.Errorf("failed to get .versions directory after %d attempts: %w", maxRetries, err)
	}

	// Add or update the latest version metadata
	if versionsEntry.Extended == nil {
		versionsEntry.Extended = make(map[string][]byte)
	}
	// Capture the previously-latest version's filename before overwriting
	// the pointer so the lifecycle engine can stamp NoncurrentSinceNs on
	// the demoted entry. Same-file overwrites (idempotent retries) are
	// detected by filename equality and skip the stamp.
	prevLatestFileName := string(versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey])

	// A newer version may have committed while this write's outcome was
	// uncertain; a pointer already naming one newer than this version must
	// keep latest where it belongs instead of pointing back.
	prevLatestVersionId := string(versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey])
	if prevLatestVersionId != "" && versionId != "null" && compareVersionIds(prevLatestVersionId, versionId) < 0 {
		// This version is born noncurrent: stamp it so the lifecycle engine
		// can compute NoncurrentDays, but leave latest where it belongs.
		s3a.markVersionNoncurrent(bucketDir, versionsObjectPath, versionFileName, time.Now().UnixNano())
		glog.V(2).Infof("updateLatestVersionInDirectory: %s/%s already points at newer version %s; keeping it", bucket, object, prevLatestVersionId)
		return nil
	}

	// Stamp the demoted entry BEFORE updating the .versions/ directory
	// pointer. The pointer-flip emits a meta-log event that the
	// lifecycle router consumes; that router then looks up the demoted
	// version. If the stamp isn't on the entry yet, the router falls
	// back to a sibling-mtime derivation that can be arbitrarily wrong
	// — versioned COPY is the clean break, since the new latest keeps
	// the source object's mtime instead of recording the demotion
	// moment. Stamping first closes that race.
	//
	// Best-effort: a transient stamp-write failure is logged but not
	// fatal; the lifecycle engine still falls back to the legacy
	// derivation in that case.
	if prevLatestFileName != "" && prevLatestFileName != versionFileName {
		s3a.markVersionNoncurrent(bucketDir, versionsObjectPath, prevLatestFileName, time.Now().UnixNano())
	}

	versionsEntry.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(versionId)
	versionsEntry.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte(versionFileName)
	delete(versionsEntry.Extended, s3_constants.ExtNullVersionIsLatestKey)

	// Cache list metadata for single-scan efficiency (avoids extra getEntry per object during list)
	setCachedListMetadata(versionsEntry, versionEntry)

	// Update the .versions directory entry with metadata
	err = s3a.storeVersionsEntry(ctx, bucketDir, versionsObjectPath, versionsEntry)
	if err != nil {
		glog.Errorf("updateLatestVersionInDirectory: failed to update .versions directory metadata: %v", err)
		return fmt.Errorf("failed to update .versions directory metadata: %w", err)
	}

	return nil
}

// hasExplicitRetention reports whether the request names a retention, which
// then takes the place of the bucket's default.
func hasExplicitRetention(r *http.Request) bool {
	return r.Header.Get(s3_constants.AmzObjectLockMode) != "" || r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate) != ""
}

// extractObjectLockMetadataFromRequest extracts object lock headers from PUT requests
// and applies bucket default retention if no explicit retention is provided
func (s3a *S3ApiServer) extractObjectLockMetadataFromRequest(r *http.Request, entry *filer_pb.Entry) error {
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}

	// Extract explicit object lock mode (GOVERNANCE or COMPLIANCE)
	explicitMode := r.Header.Get(s3_constants.AmzObjectLockMode)
	if explicitMode != "" {
		entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(explicitMode)
		glog.V(2).Infof("extractObjectLockMetadataFromRequest: storing explicit object lock mode: %s", explicitMode)
	}

	// Extract explicit retention until date
	explicitRetainUntilDate := r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate)
	if explicitRetainUntilDate != "" {
		// Parse the ISO8601 date and convert to Unix timestamp for storage
		parsedTime, err := time.Parse(time.RFC3339, explicitRetainUntilDate)
		if err != nil {
			glog.Errorf("extractObjectLockMetadataFromRequest: failed to parse retention until date, expected format: %s, error: %v", time.RFC3339, err)
			return ErrInvalidRetentionDateFormat
		}
		entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(parsedTime.Unix(), 10))
		glog.V(2).Infof("extractObjectLockMetadataFromRequest: storing explicit retention until date (timestamp: %d)", parsedTime.Unix())
	}

	// Extract legal hold status
	if legalHold := r.Header.Get(s3_constants.AmzObjectLockLegalHold); legalHold != "" {
		// Store S3 standard "ON"/"OFF" values directly
		if legalHold == s3_constants.LegalHoldOn || legalHold == s3_constants.LegalHoldOff {
			entry.Extended[s3_constants.ExtLegalHoldKey] = []byte(legalHold)
			glog.V(2).Infof("extractObjectLockMetadataFromRequest: storing legal hold: %s", legalHold)
		} else {
			glog.Errorf("extractObjectLockMetadataFromRequest: unexpected legal hold value provided, expected 'ON' or 'OFF'")
			return ErrInvalidLegalHoldStatus
		}
	}

	// Apply bucket default retention if no explicit retention was provided
	// This implements AWS S3 behavior where bucket default retention automatically applies to new objects
	if !hasExplicitRetention(r) {
		bucket, _ := s3_constants.GetBucketAndObject(r)
		if err := s3a.applyBucketDefaultRetention(bucket, entry); err != nil {
			glog.V(2).Infof("extractObjectLockMetadataFromRequest: skipping bucket default retention for %s: %v", bucket, err)
			// Don't fail the upload if default retention can't be applied - this matches AWS behavior
		}
	}

	return nil
}

// applyBucketDefaultEncryption applies bucket default encryption settings to a new object
// This implements AWS S3 behavior where bucket default encryption automatically applies to new objects
// when no explicit encryption headers are provided in the upload request.
// Returns the modified dataReader and encryption keys instead of using pointer parameters for better code clarity.
func (s3a *S3ApiServer) applyBucketDefaultEncryption(bucket string, r *http.Request, dataReader io.Reader) (*BucketDefaultEncryptionResult, error) {
	// Check if bucket has default encryption configured
	encryptionConfig, err := s3a.GetBucketEncryptionConfig(bucket)
	if err != nil {
		// Check if this is just "no encryption configured" vs a real error
		if errors.Is(err, ErrNoEncryptionConfig) {
			// No default encryption configured, return original reader
			return &BucketDefaultEncryptionResult{DataReader: dataReader}, nil
		}
		// Real error - propagate to prevent silent encryption bypass
		return nil, fmt.Errorf("failed to read bucket encryption config: %v", err)
	}
	if encryptionConfig == nil {
		// No default encryption configured, return original reader
		return &BucketDefaultEncryptionResult{DataReader: dataReader}, nil
	}

	if encryptionConfig.SseAlgorithm == "" {
		// No encryption algorithm specified
		return &BucketDefaultEncryptionResult{DataReader: dataReader}, nil
	}

	glog.V(3).Infof("applyBucketDefaultEncryption: applying default encryption %s for bucket %s", encryptionConfig.SseAlgorithm, bucket)

	switch encryptionConfig.SseAlgorithm {
	case EncryptionTypeAES256:
		// Apply SSE-S3 (AES256) encryption
		return s3a.applySSES3DefaultEncryption(dataReader)

	case EncryptionTypeKMS:
		// Apply SSE-KMS encryption
		return s3a.applySSEKMSDefaultEncryption(bucket, r, dataReader, encryptionConfig)

	default:
		return nil, fmt.Errorf("unsupported default encryption algorithm: %s", encryptionConfig.SseAlgorithm)
	}
}

// applySSES3DefaultEncryption applies SSE-S3 encryption as bucket default
func (s3a *S3ApiServer) applySSES3DefaultEncryption(dataReader io.Reader) (*BucketDefaultEncryptionResult, error) {
	// Generate SSE-S3 key
	keyManager := GetSSES3KeyManager()
	key, err := keyManager.GetOrCreateKey("")
	if err != nil {
		return nil, fmt.Errorf("failed to generate SSE-S3 key for default encryption: %v", err)
	}

	// Create encrypted reader
	encryptedReader, iv, encErr := CreateSSES3EncryptedReader(dataReader, key)
	if encErr != nil {
		return nil, fmt.Errorf("failed to create SSE-S3 encrypted reader for default encryption: %v", encErr)
	}

	// Store IV on the key object for later decryption
	key.IV = iv

	// Store key in manager for later retrieval
	keyManager.StoreKey(key)
	glog.V(3).Infof("applySSES3DefaultEncryption: applied SSE-S3 default encryption with key ID: %s", key.KeyID)

	return &BucketDefaultEncryptionResult{
		DataReader: encryptedReader,
		SSES3Key:   key,
	}, nil
}

// applySSEKMSDefaultEncryption applies SSE-KMS encryption as bucket default
func (s3a *S3ApiServer) applySSEKMSDefaultEncryption(bucket string, r *http.Request, dataReader io.Reader, encryptionConfig *s3_pb.EncryptionConfiguration) (*BucketDefaultEncryptionResult, error) {
	keyID := sseKMSKeyIDOrDefault(encryptionConfig.KmsKeyId)

	// Check if bucket key is enabled in configuration
	bucketKeyEnabled := encryptionConfig.BucketKeyEnabled

	// Build encryption context for KMS
	// Use bucket parameter passed to function (not from request parsing)
	_, object := s3_constants.GetBucketAndObject(r)
	encryptionContext := BuildEncryptionContext(bucket, object, bucketKeyEnabled)

	// Create SSE-KMS encrypted reader
	encryptedReader, sseKey, encErr := CreateSSEKMSEncryptedReaderWithBucketKey(dataReader, keyID, encryptionContext, bucketKeyEnabled)
	if encErr != nil {
		return nil, fmt.Errorf("failed to create SSE-KMS encrypted reader for default encryption: %w", encErr)
	}

	glog.V(3).Infof("applySSEKMSDefaultEncryption: applied SSE-KMS default encryption with key ID: %s", keyID)

	return &BucketDefaultEncryptionResult{
		DataReader: encryptedReader,
		SSEKMSKey:  sseKey,
	}, nil
}

// applyBucketDefaultRetention applies bucket default retention settings to a new object
// This implements AWS S3 behavior where bucket default retention automatically applies to new objects
// when no explicit retention headers are provided in the upload request
func (s3a *S3ApiServer) applyBucketDefaultRetention(bucket string, entry *filer_pb.Entry) error {
	// Safety check - if bucket config cache is not available, skip default retention
	if s3a.bucketConfigCache == nil {
		return nil
	}

	// Get bucket configuration (getBucketConfig handles caching internally)
	bucketConfig, errCode := s3a.getBucketConfig(bucket)
	if errCode == s3err.ErrNoSuchBucket {
		return fmt.Errorf("%w: %s", filer_pb.ErrBucketDeleted, bucket)
	}
	if errCode != s3err.ErrNone {
		return fmt.Errorf("failed to get bucket config: %v", errCode)
	}

	// Check if bucket has cached Object Lock configuration
	if bucketConfig.ObjectLockConfig == nil {
		return nil // No Object Lock configuration
	}

	objectLockConfig := bucketConfig.ObjectLockConfig

	// Check if there's a default retention rule
	if objectLockConfig.Rule == nil || objectLockConfig.Rule.DefaultRetention == nil {
		return nil // No default retention configured
	}

	defaultRetention := objectLockConfig.Rule.DefaultRetention

	// Validate default retention has required fields
	if defaultRetention.Mode == "" {
		glog.Warningf("applyBucketDefaultRetention: ignoring default retention of bucket %s: no mode", bucket)
		return nil
	}

	if !defaultRetention.DaysSet && !defaultRetention.YearsSet {
		glog.Warningf("applyBucketDefaultRetention: ignoring default retention of bucket %s: no period", bucket)
		return nil
	}

	// Calculate retention until date based on default retention period
	var retainUntilDate time.Time
	now := time.Now()

	if defaultRetention.DaysSet && defaultRetention.Days > 0 {
		retainUntilDate = now.AddDate(0, 0, defaultRetention.Days)
	} else if defaultRetention.YearsSet && defaultRetention.Years > 0 {
		retainUntilDate = now.AddDate(defaultRetention.Years, 0, 0)
	}

	// Apply default retention to the object
	if entry.Extended == nil {
		entry.Extended = make(map[string][]byte)
	}

	entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(defaultRetention.Mode)
	entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(retainUntilDate.Unix(), 10))

	glog.V(2).Infof("applyBucketDefaultRetention: applied default retention %s until %s for bucket %s",
		defaultRetention.Mode, retainUntilDate.Format(time.RFC3339), bucket)

	return nil
}

// checkObjectLockHeaderPermission reports whether the caller may set object
// lock through PutObject-style request headers. On AWS these headers require
// the dedicated s3:PutObjectRetention / s3:PutObjectLegalHold permissions;
// s3:PutObject alone must not be enough, or any writer can pin data with
// COMPLIANCE retention. Without auth there is nothing to check against.
func (s3a *S3ApiServer) checkObjectLockHeaderPermission(r *http.Request, bucket, object string, action Action) bool {
	if s3a.iam == nil || !s3a.iam.isEnabled() {
		return true
	}
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity == nil {
		var errCode s3err.ErrorCode
		identity, errCode, _ = s3a.iam.authenticateRequestInternal(r)
		if errCode != s3err.ErrNone {
			return false
		}
	}
	r = r.WithContext(policy_engine.WithRequestObjectLock(r.Context(), policy_engine.ObjectLockFromHeaders(r.Header)))
	return s3a.iam.authorizeObjectKeyAction(r, identity, r.Method, action, bucket, s3_constants.NormalizeObjectKey(object), "") == s3err.ErrNone
}

// validateObjectLockHeaders validates object lock headers in PUT requests
// objectLockEnabled should be true only if the bucket has Object Lock configured
func (s3a *S3ApiServer) validateObjectLockHeaders(r *http.Request, bucket, object string, objectLockEnabled bool) error {
	if onlyInQuery(r, s3_constants.AmzObjectLockMode, s3_constants.AmzObjectLockRetainUntilDate, s3_constants.AmzObjectLockLegalHold) {
		return ErrObjectLockInQuery
	}

	// Extract object lock headers from request
	mode := r.Header.Get(s3_constants.AmzObjectLockMode)
	retainUntilDateStr := r.Header.Get(s3_constants.AmzObjectLockRetainUntilDate)
	legalHold := r.Header.Get(s3_constants.AmzObjectLockLegalHold)

	// Check if any object lock headers are present
	hasObjectLockHeaders := mode != "" || retainUntilDateStr != "" || legalHold != ""

	// Object lock headers can only be used on buckets with Object Lock enabled
	// Per AWS S3: Object Lock can only be enabled at bucket creation, and once enabled,
	// objects can have retention/legal-hold metadata. Without Object Lock enabled,
	// these headers must be rejected.
	if hasObjectLockHeaders && !objectLockEnabled {
		return ErrObjectLockVersioningRequired
	}

	// Validate object lock mode if present
	if mode != "" {
		if mode != s3_constants.RetentionModeGovernance && mode != s3_constants.RetentionModeCompliance {
			return ErrInvalidObjectLockMode
		}
	}

	// Validate retention date if present
	if retainUntilDateStr != "" {
		retainUntilDate, err := time.Parse(time.RFC3339, retainUntilDateStr)
		if err != nil {
			return ErrInvalidRetentionDateFormat
		}

		// Retention date must be in the future
		if retainUntilDate.Before(time.Now()) {
			return ErrRetentionDateMustBeFuture
		}
	}

	// If mode is specified, retention date must also be specified
	if mode != "" && retainUntilDateStr == "" {
		return ErrObjectLockModeRequiresDate
	}

	// If retention date is specified, mode must also be specified
	if retainUntilDateStr != "" && mode == "" {
		return ErrRetentionDateRequiresMode
	}

	// Validate legal hold if present
	if legalHold != "" {
		if legalHold != s3_constants.LegalHoldOn && legalHold != s3_constants.LegalHoldOff {
			return ErrInvalidLegalHoldStatus
		}
	}

	// Governance bypass headers are only valid for buckets with Object Lock enabled
	if governanceBypassRequested(r) && !objectLockEnabled {
		return ErrGovernanceBypassVersioningRequired
	}

	if mode != "" || retainUntilDateStr != "" {
		if !s3a.checkObjectLockHeaderPermission(r, bucket, object, s3_constants.ACTION_PUT_OBJECT_RETENTION) {
			return ErrObjectLockNotAuthorized
		}
	}
	if legalHold != "" {
		if !s3a.checkObjectLockHeaderPermission(r, bucket, object, s3_constants.ACTION_PUT_OBJECT_LEGAL_HOLD) {
			return ErrObjectLockNotAuthorized
		}
	}

	return nil
}

// mapValidationErrorToS3Error maps object lock validation errors to appropriate S3 error codes
func mapValidationErrorToS3Error(err error) s3err.ErrorCode {
	// Check for sentinel errors first
	switch {
	case errors.Is(err, ErrObjectLockVersioningRequired):
		// For object lock operations on non-versioned buckets, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrObjectLockInQuery):
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrInvalidObjectLockMode):
		// For invalid object lock mode, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrInvalidLegalHoldStatus):
		// For invalid legal hold status in XML body, return MalformedXML
		// AWS S3 treats invalid status values in XML as malformed content
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrInvalidRetentionDateFormat):
		// For malformed retention date format, return MalformedDate
		// This matches the test expectations
		return s3err.ErrMalformedDate
	case errors.Is(err, ErrRetentionDateMustBeFuture):
		// For retention dates in the past, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrObjectLockModeRequiresDate):
		// For mode without retention date, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrRetentionDateRequiresMode):
		// For retention date without mode, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrGovernanceBypassVersioningRequired):
		// For governance bypass on non-versioned bucket, return InvalidRequest
		// This matches the test expectations
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrObjectLockNotAuthorized):
		return s3err.ErrAccessDenied
	case errors.Is(err, ErrMalformedXML):
		// For malformed XML in request body, return MalformedXML
		// This matches the test expectations for invalid retention mode and legal hold status
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrInvalidRetentionPeriod):
		// For invalid retention period (e.g., Days <= 0), return InvalidRetentionPeriod
		// This matches the test expectations
		return s3err.ErrInvalidRetentionPeriod
	case errors.Is(err, ErrComplianceModeActive):
		// For compliance mode retention violations, return AccessDenied
		// This matches the test expectations
		return s3err.ErrAccessDenied
	case errors.Is(err, ErrGovernanceModeActive):
		// For governance mode retention violations, return AccessDenied
		// This matches the test expectations
		return s3err.ErrAccessDenied
	case errors.Is(err, ErrObjectUnderLegalHold):
		// For legal hold violations, return AccessDenied
		// This matches the test expectations
		return s3err.ErrAccessDenied
	case errors.Is(err, ErrGovernanceBypassNotPermitted):
		// For governance bypass permission violations, return AccessDenied
		// This matches the test expectations
		return s3err.ErrAccessDenied
	// Validation error constants
	case errors.Is(err, ErrObjectLockConfigurationMissingEnabled):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrInvalidObjectLockEnabledValue):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrRuleMissingDefaultRetention):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrDefaultRetentionMissingMode):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrInvalidDefaultRetentionMode):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrDefaultRetentionMissingPeriod):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrDefaultRetentionBothDaysAndYears):
		return s3err.ErrMalformedXML
	case errors.Is(err, ErrDefaultRetentionDaysOutOfRange):
		return s3err.ErrInvalidRetentionPeriod
	case errors.Is(err, ErrDefaultRetentionYearsOutOfRange):
		return s3err.ErrInvalidRetentionPeriod
	}

	// Check for error constants from the updated validation functions
	switch {
	case errors.Is(err, ErrRetentionMissingMode):
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrRetentionMissingRetainUntilDate):
		return s3err.ErrInvalidRequest
	case errors.Is(err, ErrInvalidRetentionModeValue):
		return s3err.ErrMalformedXML
	}

	return s3err.ErrInvalidRequest
}

// EntryGetter interface for dependency injection in tests
// Simplified to only mock the data access dependency
type EntryGetter interface {
	getEntry(parentDirectoryPath, entryName string) (*filer_pb.Entry, error)
}

// conditionalHeaders holds parsed conditional header values
type conditionalHeaders struct {
	ifMatch           string
	ifNoneMatch       string
	ifModifiedSince   time.Time
	ifUnmodifiedSince time.Time
	isSet             bool // true if any conditional headers are present
}

// parseHTTPDate parses a conditional date header. It accepts the three HTTP-date
// formats required by RFC 9110 via http.ParseTime, then falls back to RFC1123 so
// the non-standard "UTC" zone that Go clients emit with t.UTC().Format(time.RFC1123)
// keeps working as it did before http.ParseTime was adopted.
func parseHTTPDate(value string) (time.Time, error) {
	if t, err := http.ParseTime(value); err == nil {
		return t, nil
	}
	return time.Parse(time.RFC1123, value)
}

// parseConditionalHeaders extracts and validates conditional headers from the request
func parseConditionalHeaders(r *http.Request) (conditionalHeaders, s3err.ErrorCode) {
	headers := conditionalHeaders{
		ifMatch:     r.Header.Get(s3_constants.IfMatch),
		ifNoneMatch: r.Header.Get(s3_constants.IfNoneMatch),
	}

	ifModifiedSinceStr := r.Header.Get(s3_constants.IfModifiedSince)
	ifUnmodifiedSinceStr := r.Header.Get(s3_constants.IfUnmodifiedSince)

	// Check if any conditional headers are present
	headers.isSet = headers.ifMatch != "" || headers.ifNoneMatch != "" ||
		ifModifiedSinceStr != "" || ifUnmodifiedSinceStr != ""

	if !headers.isSet {
		return headers, s3err.ErrNone
	}

	// Parse date headers with validation
	var err error
	if ifModifiedSinceStr != "" {
		headers.ifModifiedSince, err = parseHTTPDate(ifModifiedSinceStr)
		if err != nil {
			glog.V(3).Infof("parseConditionalHeaders: Invalid If-Modified-Since format: %v", err)
			return headers, s3err.ErrInvalidRequest
		}
	}

	if ifUnmodifiedSinceStr != "" {
		headers.ifUnmodifiedSince, err = parseHTTPDate(ifUnmodifiedSinceStr)
		if err != nil {
			glog.V(3).Infof("parseConditionalHeaders: Invalid If-Unmodified-Since format: %v", err)
			return headers, s3err.ErrInvalidRequest
		}
	}

	return headers, s3err.ErrNone
}

// parseConditionalHeadersForReads extracts the conditional headers of a GET or
// HEAD. Like S3, a read ignores an If-Modified-Since or If-Unmodified-Since that
// is not an HTTP-date, and an If-Modified-Since later than now.
func parseConditionalHeadersForReads(r *http.Request) conditionalHeaders {
	headers := conditionalHeaders{
		ifMatch:     r.Header.Get(s3_constants.IfMatch),
		ifNoneMatch: r.Header.Get(s3_constants.IfNoneMatch),
	}
	if t, err := parseHTTPDate(r.Header.Get(s3_constants.IfModifiedSince)); err == nil && !t.After(time.Now()) {
		headers.ifModifiedSince = t
	}
	if t, err := parseHTTPDate(r.Header.Get(s3_constants.IfUnmodifiedSince)); err == nil {
		headers.ifUnmodifiedSince = t
	}
	headers.isSet = headers.ifMatch != "" || headers.ifNoneMatch != "" ||
		!headers.ifModifiedSince.IsZero() || !headers.ifUnmodifiedSince.IsZero()
	return headers
}

// S3ApiServer implements EntryGetter interface
func (s3a *S3ApiServer) getObjectETag(entry *filer_pb.Entry) string {
	return objectETag(entry)
}

// ObjectETag exposes objectETag to callers outside this package.
func ObjectETag(entry *filer_pb.Entry) string {
	return objectETag(entry)
}

func objectETag(entry *filer_pb.Entry) string {
	// Try to get ETag from Extended attributes first
	if etagBytes, hasETag := entry.Extended[s3_constants.ExtETagKey]; hasETag {
		if len(etagBytes) > 0 {
			return quoteETag(string(etagBytes))
		}
		// Empty stored ETag — fall through to Md5/chunk-based calculation
	}
	// The remote ETag still describes this entry only while the local copy
	// holds the remote bytes: a synced cache fill, or a remote-only entry
	// with no local content. Content changes made through the filer clear
	// the sync stamp (Filer.UpdateEntry) or add chunks or inline content;
	// resizes without new bytes show up in FileSize, and a cut to zero in the
	// cut mark. Metadata-only updates like utimens keep the remote bytes, so
	// Mtime is not part of the check.
	if remote := entry.RemoteEntry; remote != nil && remote.RemoteETag != "" &&
		entry.GetAttributes().GetFileSize() == uint64(remote.RemoteSize) &&
		(remote.LastLocalSyncTsNs > 0 || (len(entry.Chunks) == 0 && len(entry.Content) == 0)) &&
		!filer_pb.IsRemoteCut(entry.Extended, remote) {
		return quoteETag(remote.RemoteETag)
	}
	// Check for Md5 in Attributes (matches filer.ETag behavior)
	// Note: len(nil slice) == 0 in Go, so no need for explicit nil check
	if entry.Attributes != nil && len(entry.Attributes.Md5) > 0 {
		return fmt.Sprintf("\"%x\"", entry.Attributes.Md5)
	}
	// No stored MD5 and no chunks: the bytes are the inline content, possibly
	// none (an empty file written through a mount), and the ETag is their MD5
	if etag, ok := filer.ETagOfInlineContent(entry); ok {
		return quoteETag(etag)
	}
	// Fallback: calculate ETag from chunks
	if len(entry.Chunks) == 0 {
		return `""`
	}
	return quoteETag(filer.ETagChunks(entry.Chunks))
}

// etagMatches reports whether an If-Match (weak=false) or If-None-Match
// (weak=true) value matches the object's ETag.
func (s3a *S3ApiServer) etagMatches(headerValue, objectETag string, weak bool) bool {
	return util.ETagListMatches(headerValue, objectETag, weak)
}

func normalizeConditionalTargetEntry(entry *filer_pb.Entry) *filer_pb.Entry {
	if entry == nil {
		return nil
	}
	if entry.Extended != nil {
		if deleteMarker, exists := entry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
			return nil
		}
	}
	return entry
}

// validateConditionalHeaders checks conditional headers against the provided entry
func (s3a *S3ApiServer) validateConditionalHeaders(r *http.Request, headers conditionalHeaders, entry *filer_pb.Entry, bucket, object string) s3err.ErrorCode {
	if !headers.isSet {
		return s3err.ErrNone
	}

	entry = normalizeConditionalTargetEntry(entry)
	objectExists := entry != nil

	// For PUT requests, all specified conditions must be met.
	// The evaluation order follows RFC 7232 Section 6 and AWS S3 behavior:
	//   1. If-Match
	//   2. If-Unmodified-Since (ignored when If-Match is present, per RFC 7232 Section 3.4)
	//   3. If-None-Match
	//   4. If-Modified-Since (ignored when If-None-Match is present, per RFC 7232 Section 3.3)

	// 1. Check If-Match
	if headers.ifMatch != "" {
		// AWS answers 404 when there is no current version (or it is a delete marker)
		if !objectExists {
			return s3err.ErrNoSuchKey
		}
		// If `ifMatch` is "*", the condition is met if the object exists.
		// Otherwise, we need to check the ETag.
		if headers.ifMatch != "*" {
			// Use production getObjectETag method
			objectETag := s3a.getObjectETag(entry)
			// Use production etagMatches method
			if !s3a.etagMatches(headers.ifMatch, objectETag, false) {
				return s3err.ErrPreconditionFailed
			}
		}
		glog.V(3).Infof("validateConditionalHeaders: If-Match passed for object %s/%s", bucket, object)
	}

	// 2. Check If-Unmodified-Since
	// Per RFC 7232 Section 3.4: "A recipient MUST ignore If-Unmodified-Since
	// if the request contains an If-Match header field"
	if !headers.ifUnmodifiedSince.IsZero() && headers.ifMatch == "" {
		if objectExists {
			if entry.Attributes != nil {
				objectModTime := time.Unix(entry.Attributes.Mtime, 0)
				if objectModTime.After(headers.ifUnmodifiedSince) {
					glog.V(3).Infof("validateConditionalHeaders: If-Unmodified-Since failed - object modified after %s", r.Header.Get(s3_constants.IfUnmodifiedSince))
					return s3err.ErrPreconditionFailed
				}
				glog.V(3).Infof("validateConditionalHeaders: If-Unmodified-Since passed - object not modified since %s", r.Header.Get(s3_constants.IfUnmodifiedSince))
			}
		}
	}

	// 3. Check If-None-Match
	if headers.ifNoneMatch != "" {
		if objectExists {
			if headers.ifNoneMatch == "*" {
				glog.V(3).Infof("validateConditionalHeaders: If-None-Match=* failed - object %s/%s exists", bucket, object)
				return s3err.ErrPreconditionFailed
			}
			// Use production getObjectETag method
			objectETag := s3a.getObjectETag(entry)
			// Use production etagMatches method
			if s3a.etagMatches(headers.ifNoneMatch, objectETag, true) {
				glog.V(3).Infof("validateConditionalHeaders: If-None-Match failed - ETag matches %s", objectETag)
				return s3err.ErrPreconditionFailed
			}
			glog.V(3).Infof("validateConditionalHeaders: If-None-Match passed - ETag %s doesn't match %s", objectETag, headers.ifNoneMatch)
		} else {
			glog.V(3).Infof("validateConditionalHeaders: If-None-Match passed - object %s/%s does not exist", bucket, object)
		}
	}

	// 4. Check If-Modified-Since
	// Per RFC 7232 Section 3.3: "A recipient MUST ignore If-Modified-Since
	// if the request contains an If-None-Match header field"
	if !headers.ifModifiedSince.IsZero() && headers.ifNoneMatch == "" {
		if objectExists {
			if entry.Attributes != nil {
				objectModTime := time.Unix(entry.Attributes.Mtime, 0)
				if !objectModTime.After(headers.ifModifiedSince) {
					glog.V(3).Infof("validateConditionalHeaders: If-Modified-Since failed - object not modified since %s", r.Header.Get(s3_constants.IfModifiedSince))
					return s3err.ErrPreconditionFailed
				}
				glog.V(3).Infof("validateConditionalHeaders: If-Modified-Since passed - object modified after %s", r.Header.Get(s3_constants.IfModifiedSince))
			}
		}
	}

	return s3err.ErrNone
}

// checkConditionalHeaders is the production method that uses the S3ApiServer as EntryGetter
func (s3a *S3ApiServer) checkConditionalHeaders(r *http.Request, bucket, object string) s3err.ErrorCode {
	// Fast path: if no conditional headers are present, skip object resolution entirely.
	// This avoids expensive lookups (especially getLatestObjectVersion retries in versioned buckets)
	// for the common case where no conditions are specified.
	headers, errCode := parseConditionalHeaders(r)
	if errCode != s3err.ErrNone {
		return errCode
	}
	if !headers.isSet {
		return s3err.ErrNone
	}

	// Use resolveObjectEntry to correctly handle versioned objects.
	// This ensures we check conditions against the LATEST version, not a null version.
	entry, err := s3a.resolveObjectEntry(bucket, object, "")
	if err != nil {
		if errors.Is(err, ErrBucketNotFound) {
			if headers.ifMatch != "" {
				return s3err.ErrNoSuchBucket
			}
			entry = nil
		} else if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrDeleteMarker) {
			entry = nil
		} else {
			glog.Errorf("checkConditionalHeaders: error resolving object entry for %s/%s: %v", bucket, object, err)
			return s3err.ErrInternalError
		}
	}
	return s3a.validateConditionalHeaders(r, headers, entry, bucket, object)
}

// validateConditionalHeadersForReads checks conditional headers for read operations against the provided entry
func (s3a *S3ApiServer) validateConditionalHeadersForReads(r *http.Request, headers conditionalHeaders, entry *filer_pb.Entry, bucket, object string) ConditionalHeaderResult {
	if !headers.isSet {
		return ConditionalHeaderResult{ErrorCode: s3err.ErrNone, Entry: entry}
	}

	entry = normalizeConditionalTargetEntry(entry)
	objectExists := entry != nil

	// A precondition only fails against an object that exists: AWS keeps GET/HEAD of a
	// missing key a missing-key answer, so a condition never turns absence into 412.
	// If-None-Match and If-Modified-Since pass here and the handler answers 404 itself.
	if !objectExists {
		if headers.ifMatch != "" || !headers.ifUnmodifiedSince.IsZero() {
			glog.V(3).Infof("validateConditionalHeadersForReads: object %s/%s does not exist", bucket, object)
			return ConditionalHeaderResult{ErrorCode: s3err.ErrNoSuchKey, Entry: nil}
		}
		return ConditionalHeaderResult{ErrorCode: s3err.ErrNone, Entry: nil}
	}

	// Object exists - check all conditions
	// The evaluation order follows RFC 7232 Section 6 and AWS S3 behavior:
	//   1. If-Match
	//   2. If-Unmodified-Since (ignored when If-Match is present, per RFC 7232 Section 3.4)
	//   3. If-None-Match
	//   4. If-Modified-Since (ignored when If-None-Match is present, per RFC 7232 Section 3.3)

	// 1. Check If-Match (412 Precondition Failed if fails)
	if headers.ifMatch != "" {
		// If `ifMatch` is "*", the condition is met if the object exists.
		// Otherwise, we need to check the ETag.
		if headers.ifMatch != "*" {
			// Use production getObjectETag method
			objectETag := s3a.getObjectETag(entry)
			// Use production etagMatches method
			if !s3a.etagMatches(headers.ifMatch, objectETag, false) {
				glog.V(3).Infof("validateConditionalHeadersForReads: If-Match failed for object %s/%s - header If-Match: [%s], object ETag: [%s]", bucket, object, headers.ifMatch, objectETag)
				return ConditionalHeaderResult{ErrorCode: s3err.ErrPreconditionFailed, Entry: entry}
			}
		}
		glog.V(3).Infof("validateConditionalHeadersForReads: If-Match passed for object %s/%s", bucket, object)
	}

	// 2. Check If-Unmodified-Since (412 Precondition Failed if fails)
	// Per RFC 7232 Section 3.4: "A recipient MUST ignore If-Unmodified-Since
	// if the request contains an If-Match header field"
	if !headers.ifUnmodifiedSince.IsZero() && headers.ifMatch == "" {
		objectModTime := time.Unix(entry.Attributes.Mtime, 0)
		if objectModTime.After(headers.ifUnmodifiedSince) {
			glog.V(3).Infof("validateConditionalHeadersForReads: If-Unmodified-Since failed - object modified after %s", r.Header.Get(s3_constants.IfUnmodifiedSince))
			return ConditionalHeaderResult{ErrorCode: s3err.ErrPreconditionFailed, Entry: entry}
		}
		glog.V(3).Infof("validateConditionalHeadersForReads: If-Unmodified-Since passed - object not modified since %s", r.Header.Get(s3_constants.IfUnmodifiedSince))
	}

	// 3. Check If-None-Match (304 Not Modified if fails)
	if headers.ifNoneMatch != "" {
		// Use production getObjectETag method
		objectETag := s3a.getObjectETag(entry)

		if headers.ifNoneMatch == "*" {
			glog.V(3).Infof("validateConditionalHeadersForReads: If-None-Match=* failed - object %s/%s exists", bucket, object)
			return ConditionalHeaderResult{ErrorCode: s3err.ErrNotModified, ETag: objectETag, Entry: entry}
		}
		// Use production etagMatches method
		if s3a.etagMatches(headers.ifNoneMatch, objectETag, true) {
			glog.V(3).Infof("validateConditionalHeadersForReads: If-None-Match failed - ETag matches %s", objectETag)
			return ConditionalHeaderResult{ErrorCode: s3err.ErrNotModified, ETag: objectETag, Entry: entry}
		}
		glog.V(3).Infof("validateConditionalHeadersForReads: If-None-Match passed - ETag %s doesn't match %s", objectETag, headers.ifNoneMatch)
	}

	// 4. Check If-Modified-Since (304 Not Modified if fails)
	// Per RFC 7232 Section 3.3: "A recipient MUST ignore If-Modified-Since
	// if the request contains an If-None-Match header field"
	if !headers.ifModifiedSince.IsZero() && headers.ifNoneMatch == "" {
		objectModTime := time.Unix(entry.Attributes.Mtime, 0)
		if !objectModTime.After(headers.ifModifiedSince) {
			// Use production getObjectETag method
			objectETag := s3a.getObjectETag(entry)
			glog.V(3).Infof("validateConditionalHeadersForReads: If-Modified-Since failed - object not modified since %s", r.Header.Get(s3_constants.IfModifiedSince))
			return ConditionalHeaderResult{ErrorCode: s3err.ErrNotModified, ETag: objectETag, Entry: entry}
		}
		glog.V(3).Infof("validateConditionalHeadersForReads: If-Modified-Since passed - object modified after %s", r.Header.Get(s3_constants.IfModifiedSince))
	}

	// Return success with the fetched entry for reuse
	return ConditionalHeaderResult{ErrorCode: s3err.ErrNone, Entry: entry}
}

// checkConditionalHeadersForReads is the production method that uses the S3ApiServer as EntryGetter
func (s3a *S3ApiServer) checkConditionalHeadersForReads(r *http.Request, bucket, object string) ConditionalHeaderResult {
	// Fast path: if no conditional headers are present, skip object resolution entirely.
	// This avoids expensive lookups (especially getLatestObjectVersion retries in versioned buckets)
	// for the common case where no conditions are specified.
	headers := parseConditionalHeadersForReads(r)
	if !headers.isSet {
		return ConditionalHeaderResult{ErrorCode: s3err.ErrNone, Entry: nil}
	}

	// Use resolveObjectEntry to correctly handle versioned objects: the version the
	// request names, or the LATEST version rather than a null version.
	versionId := r.URL.Query().Get("versionId")
	entry, err := s3a.resolveObjectEntry(bucket, object, versionId)
	if err != nil {
		if errors.Is(err, ErrBucketNotFound) {
			return ConditionalHeaderResult{ErrorCode: s3err.ErrNoSuchBucket, Entry: nil}
		} else if errors.Is(err, filer_pb.ErrNotFound) || errors.Is(err, ErrDeleteMarker) {
			entry = nil
		} else {
			glog.Errorf("checkConditionalHeadersForReads: error resolving object entry for %s/%s: %v", bucket, object, err)
			return ConditionalHeaderResult{ErrorCode: failedLookupCode(err), Entry: nil}
		}
	}
	// A named version that resolves to nothing is the handler's answer to give: only it
	// knows whether the bucket is versioned, and so whether that is NoSuchVersion.
	if versionId != "" && normalizeConditionalTargetEntry(entry) == nil {
		return ConditionalHeaderResult{ErrorCode: s3err.ErrNone, Entry: nil}
	}
	result := s3a.validateConditionalHeadersForReads(r, headers, entry, bucket, object)
	if entry != nil && normalizeConditionalTargetEntry(entry) == nil {
		result.DeleteMarker = entry
	}
	return result
}

// lookupVolumeJwt mints a fresh volume-server JWT for an existing file id, so a
// cleanup delete that runs past the assignment JWT's expiry still authenticates.
func (s3a *S3ApiServer) lookupVolumeJwt(ctx context.Context, fileId string) security.EncodedJwt {
	if s3a.masterClient == nil {
		return ""
	}
	return operation.LookupJwt(ctx, s3a.masterClient.GetMaster(ctx), s3a.option.GrpcDialOption, fileId, false)
}

// orphanCleanupTimeout bounds a cleanup that runs after the answer, so one
// stuck volume cannot keep its goroutines.
const orphanCleanupTimeout = time.Minute

// deleteOrphanedChunksAfterAnswer deletes chunks a failed write left behind
// without holding the request; s3a.orphanCleanups counts the ones running.
func (s3a *S3ApiServer) deleteOrphanedChunksAfterAnswer(chunks []*filer_pb.FileChunk) {
	if len(chunks) == 0 {
		return
	}
	s3a.orphanCleanups.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), orphanCleanupTimeout)
		defer cancel()
		s3a.deleteOrphanedChunks(ctx, chunks)
	})
}

// deleteOrphanedChunks attempts to delete chunks that were uploaded but whose entry creation failed
// This prevents resource leaks and wasted storage. Errors are logged but don't prevent cleanup attempts.
// The volume lookups and the deletes stop when ctx is done.
func (s3a *S3ApiServer) deleteOrphanedChunks(ctx context.Context, chunks []*filer_pb.FileChunk) {
	if len(chunks) == 0 {
		return
	}

	// Extract file IDs from chunks
	var fileIds []string
	for _, chunk := range chunks {
		if chunk.GetFileIdString() != "" {
			fileIds = append(fileIds, chunk.GetFileIdString())
		}
	}

	if len(fileIds) == 0 {
		glog.Warningf("deleteOrphanedChunks: no valid file IDs found in %d chunks", len(chunks))
		return
	}

	glog.V(3).Infof("deleteOrphanedChunks: attempting to delete %d file IDs: %v", len(fileIds), fileIds)

	// Create a lookup function that queries the filer for volume locations
	// This is similar to createLookupFileIdFunction but returns the format needed by DeleteFileIdsWithLookupVolumeId
	lookupFunc := func(vids []string) (map[string]*operation.LookupResult, error) {
		results := make(map[string]*operation.LookupResult)

		// withFilerClient, not WithFilerClient: ctx running out is the
		// caller's deadline, not a failure of the filer that was answering.
		err := s3a.withFilerClient(ctx, false, func(client filer_pb.SeaweedFilerClient) error {
			// Query filer for all volume IDs at once
			resp, err := client.LookupVolume(ctx, &filer_pb.LookupVolumeRequest{
				VolumeIds: vids,
			})
			if err != nil {
				return err
			}

			// Convert filer response to operation.LookupResult format
			for vid, locs := range resp.LocationsMap {
				result := &operation.LookupResult{
					VolumeOrFileId: vid,
				}

				for _, loc := range locs.Locations {
					result.Locations = append(result.Locations, operation.Location{
						Url:        loc.Url,
						PublicUrl:  loc.PublicUrl,
						DataCenter: loc.DataCenter,
						GrpcPort:   int(loc.GrpcPort),
					})
				}

				results[vid] = result
			}
			return nil
		})

		return results, err
	}

	// Attempt deletion using the operation package's batch delete with custom lookup
	deleteResults := operation.DeleteFileIdsWithLookupVolumeId(ctx, s3a.option.GrpcDialOption, fileIds, false, lookupFunc)

	// Log results - track successes and failures
	successCount := 0
	failureCount := 0
	for _, result := range deleteResults {
		if result.Error != "" {
			glog.Warningf("deleteOrphanedChunks: failed to delete chunk %s: %s (status: %d)",
				result.FileId, result.Error, result.Status)
			failureCount++
		} else {
			glog.V(4).Infof("deleteOrphanedChunks: successfully deleted chunk %s (size: %d bytes)",
				result.FileId, result.Size)
			successCount++
		}
	}

	if failureCount > 0 {
		glog.Warningf("deleteOrphanedChunks: cleanup completed with %d successes and %d failures out of %d chunks",
			successCount, failureCount, len(fileIds))
	} else {
		glog.V(3).Infof("deleteOrphanedChunks: successfully deleted all %d orphaned chunks", successCount)
	}
}

func validateStorageClass(sc string) bool {
	switch StorageClass(sc) {
	case "STANDARD", "REDUCED_REDUNDANCY", "STANDARD_IA", "ONEZONE_IA", "INTELLIGENT_TIERING", "GLACIER", "DEEP_ARCHIVE", "OUTPOSTS", "GLACIER_IR", "SNOW":
		return true
	}
	return false
}

func (s3a *S3ApiServer) getStorageClassFromExtended(extended map[string][]byte) string {
	if extended != nil {
		if sc, ok := extended[s3_constants.AmzStorageClass]; ok {
			return string(sc)
		}
	}
	return "STANDARD"
}

// storeObjectHeaders keeps what a PUT stores with an object from its request
// headers: the user metadata and the standard headers S3 returns on GET and
// HEAD. An empty user metadata value is kept, as S3 does and as
// CreateMultipartUpload and CopyObject already do. Response-Content-Disposition
// is not stored: a signature does not have to cover it.
func storeObjectHeaders(extended map[string][]byte, h http.Header) {
	for k, v := range h {
		if len(v) > 0 && (len(v[0]) > 0 || strings.HasPrefix(k, s3_constants.AmzUserMetaPrefix)) {
			if strings.HasPrefix(k, s3_constants.AmzUserMetaPrefix) {
				// Go's HTTP server canonicalizes headers (e.g., x-amz-meta-foo → X-Amz-Meta-Foo)
				// We store them as they come in (after canonicalization) to preserve the user's intent
				extended[k] = []byte(v[0])
			} else {
				switch k {
				case "Cache-Control", "Expires", "Content-Disposition", "Content-Language":
					extended[k] = []byte(v[0])
				case "Content-Encoding":
					if ce := storedContentEncoding(v); ce != "" {
						extended[k] = []byte(ce)
					}
				}
			}
		}
	}
}
