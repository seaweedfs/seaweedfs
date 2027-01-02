package s3api

import (
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	stats_collect "github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	deleteMultipleObjectsLimit = 1000
)

type deleteMutationResult struct {
	versionId    string
	deleteMarker bool
	logTsNs      int64 // the filer's stamp of the commit, 0 when the path returns none
}

// removedEvent is the event a delete that produced result publishes: a delete
// that left a marker in place of the key is DeleteMarkerCreated.
func removedEvent(bucket, object, requestedVersionId string, result deleteMutationResult) s3notification.Event {
	name := s3notification.EventObjectRemovedDelete
	if requestedVersionId == "" && result.deleteMarker {
		name = s3notification.EventObjectRemovedDeleteMarkerCreated
	}
	return s3notification.Event{Name: name, Bucket: bucket, Key: object, VersionID: result.versionId, LogTsNs: result.logTsNs}
}

// deleteObjectsConcurrency is how many keys of a DeleteObjects request are deleted at a time.
const deleteObjectsConcurrency = 16

// deleteKeyOutcome is what became of one key of a DeleteObjects request. The normalized key is
// empty when it names nothing that can be stored.
type deleteKeyOutcome struct {
	key    string
	result deleteMutationResult
	code   s3err.ErrorCode
}

func deleteErrorFromCode(code s3err.ErrorCode, key, versionId string) DeleteError {
	apiErr := s3err.GetAPIError(code)
	return DeleteError{
		Code:      apiErr.Code,
		Message:   apiErr.Description,
		Key:       key,
		VersionId: versionId,
	}
}

func validateDeleteObjectIdentifier(object ObjectIdentifier) s3err.ErrorCode {
	if !s3_constants.IsValidObjectKey(object.Key) || !isValidVersionID(object.VersionId) {
		return s3err.ErrInvalidRequest
	}
	return s3err.ErrNone
}

// isMissingDeleteConditionTarget reports whether a conditional delete found no
// current object. The error text can hold the object key, so it is not searched.
func isMissingDeleteConditionTarget(err error) bool {
	return errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound || errors.Is(err, ErrDeleteMarker)
}

func (s3a *S3ApiServer) resolveDeleteConditionalEntry(bucket, object, versionId, versioningState string) (*filer_pb.Entry, error) {
	if !isValidVersionID(versionId) {
		return nil, errInvalidVersionID
	}
	normalizedObject := s3_constants.NormalizeObjectKey(object)

	if versionId != "" {
		if versionId == "null" {
			return s3a.getObjectEntryRoutedByKey(bucket, normalizedObject)
		}
		return s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedObject, s3a.getVersionedObjectDir(bucket, normalizedObject), s3a.getVersionFileName(versionId))
	}

	switch versioningState {
	case s3_constants.VersioningEnabled:
		entry, err := s3a.getLatestObjectVersion(bucket, normalizedObject)
		if err != nil {
			return nil, err
		}
		return normalizeConditionalTargetEntry(entry), nil
	default:
		entry, err := s3a.resolveObjectEntry(bucket, normalizedObject, "")
		if err != nil {
			return nil, err
		}
		return normalizeConditionalTargetEntry(entry), nil
	}
}

func (s3a *S3ApiServer) validateDeleteIfMatch(entry *filer_pb.Entry, ifMatch string, missingCode s3err.ErrorCode) s3err.ErrorCode {
	if ifMatch == "" {
		return s3err.ErrNone
	}
	if entry == nil {
		return missingCode
	}
	if ifMatch == "*" {
		return s3err.ErrNone
	}
	if !s3a.etagMatches(ifMatch, s3a.getObjectETag(entry), false) {
		return s3err.ErrPreconditionFailed
	}
	return s3err.ErrNone
}

func (s3a *S3ApiServer) checkDeleteIfMatch(bucket, object, versionId, versioningState, ifMatch string, missingCode s3err.ErrorCode) s3err.ErrorCode {
	if ifMatch == "" {
		return s3err.ErrNone
	}

	entry, err := s3a.resolveDeleteConditionalEntry(bucket, object, versionId, versioningState)
	if err != nil {
		if isMissingDeleteConditionTarget(err) {
			return missingCode
		}
		glog.Errorf("checkDeleteIfMatch: failed to resolve %s/%s (versionId=%s): %v", bucket, object, versionId, err)
		return s3err.ErrInternalError
	}

	return s3a.validateDeleteIfMatch(entry, ifMatch, missingCode)
}

// deleteCondition is what a delete expects of its object. A field that is empty
// expects nothing.
type deleteCondition struct {
	ifMatch      string // If-Match, or the ETag of a key in DeleteObjects
	lastModified string // an HTTP date, or like 2026-05-04T03:02:01Z
	size         string
}

// checkDeleteCondition checks the object that a delete is about against want. It
// returns the condition on which the delete has to commit, so that it does not
// take what is stored under the key after the check. gone reports that there is
// no object for a size or a time to be compared with: nothing is deleted then, and
// no delete marker is written over what may be stored meanwhile.
func (s3a *S3ApiServer) checkDeleteCondition(bucket, object, versionId, versioningState string, want deleteCondition, missingCode s3err.ErrorCode) (commit *filer_pb.WriteCondition, gone bool, code s3err.ErrorCode) {
	if want.lastModified == "" && want.size == "" {
		return buildDeleteCondition(want.ifMatch), false, s3a.checkDeleteIfMatch(bucket, object, versionId, versioningState, want.ifMatch, missingCode)
	}
	var lastModified time.Time
	var size uint64
	var err error
	if want.lastModified != "" {
		if lastModified, err = parseHTTPDate(want.lastModified); err != nil {
			lastModified, err = time.Parse(time.RFC3339, want.lastModified)
		}
	}
	if want.size != "" && err == nil {
		size, err = strconv.ParseUint(want.size, 10, 63)
	}
	if err != nil {
		return nil, false, s3err.ErrInvalidArgument
	}

	entry, err := s3a.resolveDeleteTarget(bucket, object, versionId, versioningState)
	switch {
	case errors.Is(err, filer_pb.ErrNotFound) && want.ifMatch != "":
		return nil, false, missingCode
	case errors.Is(err, filer_pb.ErrNotFound):
		// When the owner does not answer, another filer does, and it may not have
		// the object yet.
		if owner := s3a.routableWriteOwner(bucket, object); owner != "" && s3a.ownerRecentlyUnreachable(owner) {
			return nil, false, s3err.ErrServiceUnavailable
		}
		return nil, true, s3err.ErrNone
	case err != nil:
		glog.Errorf("checkDeleteCondition: failed to resolve %s/%s (versionId=%s): %v", bucket, object, versionId, err)
		return nil, false, s3err.ErrInternalError
	case entry == nil:
		return nil, false, s3err.ErrPreconditionFailed // a delete marker has no size, and no time to read
	}
	etag := s3a.getObjectETag(entry)
	if want.size != "" && int64(size) != objectEntrySize(entry) ||
		want.lastModified != "" && lastModified.Unix() != entry.GetAttributes().GetMtime() ||
		want.ifMatch != "" && want.ifMatch != "*" && !s3a.etagMatches(want.ifMatch, etag, false) {
		return nil, false, s3err.ErrPreconditionFailed
	}
	// The same ETag has the same size. The same content can be stored again.
	commit = buildDeleteCondition(cmp.Or(etag, "*"))
	if want.lastModified != "" {
		commit.Clauses = append(commit.Clauses,
			&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: lastModified.Unix()},
			&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_MODIFIED_SINCE, UnixTime: lastModified.Unix() - 1})
	}
	return commit, false, s3err.ErrNone
}

// resolveDeleteTarget returns the entry of the object that a delete is about, nil
// for a delete marker, or ErrNotFound.
func (s3a *S3ApiServer) resolveDeleteTarget(bucket, object, versionId, versioningState string) (entry *filer_pb.Entry, err error) {
	key := s3_constants.NormalizeObjectKey(object)
	if versionId == "" && strings.HasSuffix(key, "/") {
		if entry, err = s3a.getObjectEntryRoutedByKey(bucket, strings.TrimSuffix(key, "/")); err == nil {
			// The key can hold a version, whose body the directory's entry is too small for.
			holdsVersion, versionErr := s3a.directoryKeyReadsVersion(bucket, key, "", entry)
			if versionErr != nil {
				return nil, versionErr
			}
			if holdsVersion {
				return s3a.getLatestObjectVersion(bucket, key)
			}
		}
	} else {
		entry, err = s3a.resolveDeleteConditionalEntry(bucket, key, versionId, versioningState)
	}
	switch {
	case errors.Is(err, ErrDeleteMarker):
		return nil, nil
	case err != nil && !isMissingDeleteConditionTarget(err):
		return nil, err
	case err == nil && (entry == nil || isNullVersionObject(entry, key) || versionId != "" && versionId != "null"):
		return normalizeConditionalTargetEntry(entry), nil
	}
	// nothing there, or the entry of other keys: "dir" and "dir/" share theirs
	if versionId == "null" {
		// the null version of a suspended delete is a marker, kept with the versions
		if marker, markerErr := s3a.nullDeleteMarkerEntry(bucket, key); marker != nil || markerErr != nil {
			return nil, markerErr
		}
	}
	return nil, filer_pb.ErrNotFound
}

// objectEntrySize is the size of an object as listings and reads report it. The
// body of a "dir/" key is kept in its entry, without a FileSize.
func objectEntrySize(entry *filer_pb.Entry) int64 {
	size := int64(filer.FileSize(entry))
	if size == 0 && entry.IsDirectory {
		size = int64(len(entry.Content))
	}
	return size
}

// condition, when set, is what checkDeleteCondition returned. A routed PUT does not
// take the object write lock, so a delete marker re-checks it in the
// transaction that writes the marker, and a suspended delete in the one
// that also deletes the null version.
func (s3a *S3ApiServer) deleteVersionedObject(r *http.Request, bucket, object, versionId, versioningState string, condition *filer_pb.WriteCondition) (deleteMutationResult, s3err.ErrorCode) {
	var result deleteMutationResult
	// A delete without a version id stores a delete marker.
	if versionId == "" {
		if code := s3a.checkVersionFileWrite(bucket, object, "deleteVersionedObject"); code != s3err.ErrNone {
			return result, code
		}
	}

	switch {
	case versionId != "":
		versionEntry, versionLookupErr := s3a.getSpecificObjectVersion(bucket, object, versionId)
		onlyOnOwner := false
		if versionId == "null" && versionLookupErr != nil {
			if owner := s3a.routableWriteOwner(bucket, object); owner != "" {
				// A filer behind the owner may have answered.
				versionEntry, versionLookupErr = s3a.nullVersionOnOwner(owner, bucket, object)
				if versionLookupErr != nil && !errors.Is(versionLookupErr, filer_pb.ErrNotFound) {
					glog.Errorf("deleteVersionedObject: failed to look up null version of %s/%s on %s: %v", bucket, object, owner, versionLookupErr)
					return result, s3err.ErrInternalError
				}
				onlyOnOwner = versionLookupErr == nil
			}
		}
		nullMarker := false
		if versionId == "null" && errors.Is(versionLookupErr, filer_pb.ErrNotFound) {
			marker, markerErr := s3a.nullDeleteMarkerEntry(bucket, object)
			if markerErr != nil {
				glog.Errorf("deleteVersionedObject: failed to look up null delete marker for %s/%s: %v", bucket, object, markerErr)
				return result, s3err.ErrInternalError
			}
			versionEntry, versionLookupErr, nullMarker = marker, nil, marker != nil
		}
		if versionLookupErr == nil && versionEntry != nil && versionEntry.Extended != nil {
			if deleteMarker, ok := versionEntry.Extended[s3_constants.ExtDeleteMarkerKey]; ok && string(deleteMarker) == "true" {
				result.deleteMarker = true
			}
		}
		// DeleteObjects names the version in its body, not in the query.
		keyReq := objectKeyPolicyRequest(r, r.Method, bucket, object, versionId)
		governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(keyReq, bucket, object)
		if err := s3a.enforceObjectLockProtections(keyReq, bucket, object, versionId, governanceBypassAllowed); err != nil {
			glog.V(2).Infof("deleteVersionedObject: object lock check failed for %s/%s version %s: %v", bucket, object, versionId, err)
			return result, objectLockErrorCode(err)
		}
		if versionId == "null" && condition != nil && versionLookupErr == nil && (nullMarker || versionEntry == nil) {
			return result, s3err.ErrPreconditionFailed // no null version to meet it, or a delete marker since the check
		}
		var deleteErr error
		if nullMarker {
			// The marker was read from the key's owner, so it is deleted there.
			if owner := s3a.routableWriteOwner(bucket, object); owner != "" {
				if logTsNs, code, settled := s3a.routedDeleteNullMarker(owner, bucket, object, false, nil); settled {
					if code != s3err.ErrNone {
						return result, code
					}
					result.versionId, result.logTsNs = versionId, logTsNs
					return result, s3err.ErrNone
				}
			}
			deleteErr = s3a.deleteVersionFile(r.Context(), bucket, s3_constants.NormalizeObjectKey(object), versionId, false)
		} else {
			// A null version that was found is deleted on the owner too.
			var owner pb.ServerAddress
			if versionId == "null" && versionEntry != nil {
				owner = s3a.routableWriteOwner(bucket, object)
			}
			if owner != "" {
				worm, lockErr := s3a.isObjectLockEnabledOnFiler(bucket)
				if lockErr != nil {
					// the delete below checks neither the lock nor the condition
					glog.Errorf("deleteVersionedObject: cannot read the object lock of %s: %v", bucket, lockErr)
					return result, s3err.ErrInternalError
				}
				bypassOn := func(entry *filer_pb.Entry) bool {
					return governanceBypassAllowed && s3a.governanceBypassAllowedOn(keyReq, entry, bucket, object)
				}
				if logTsNs, code, settled := s3a.deleteNullVersionOnOwner(r.Context(), owner, bucket, object, versionEntry, worm, bypassOn, condition); settled {
					if code != s3err.ErrNone {
						return result, code
					}
					s3a.repointAfterNullVersionDelete(bucket, object)
					result.versionId, result.logTsNs = versionId, logTsNs
					return result, s3err.ErrNone
				}
			}
			if onlyOnOwner {
				glog.Errorf("deleteVersionedObject: null version of %s/%s was not deleted on its owner", bucket, object)
				return result, s3err.ErrInternalError
			}
			if owner != "" {
				// Unless the default filer has it to delete, only the owner can tell
				// that the null version is gone.
				normalizedObject := s3_constants.NormalizeObjectKey(object)
				entry, err := s3a.getEntry(s3a.bucketDir(bucket), normalizedObject)
				if err != nil || !isNullVersionObject(entry, normalizedObject) {
					if _, err = s3a.nullVersionOnOwner(owner, bucket, object); !errors.Is(err, filer_pb.ErrNotFound) {
						glog.Errorf("deleteVersionedObject: null version of %s/%s was not deleted on %s: %v", bucket, object, owner, err)
						return result, s3err.ErrInternalError
					}
				}
			}
			deleteErr = s3a.deleteSpecificObjectVersion(r.Context(), bucket, object, versionId, false)
			if deleteErr == nil && versionId == "null" {
				s3a.repointAfterNullVersionDelete(bucket, object)
			}
		}
		if deleteErr != nil {
			glog.Errorf("deleteVersionedObject: failed to delete specific version %s for %s/%s: %v", versionId, bucket, object, deleteErr)
			return result, failedChangeCode(deleteErr)
		}
		result.versionId = versionId
		return result, s3err.ErrNone

	case versioningState == s3_constants.VersioningEnabled:
		deleteMarkerVersionId, logTsNs, err := s3a.createDeleteMarkerIf(bucket, object, nil, condition)
		if errors.Is(err, errLatestVersionChanged) {
			return result, s3err.ErrPreconditionFailed
		}
		if errors.Is(err, filer_pb.ErrBucketDeleted) {
			return result, s3err.ErrNoSuchBucket
		}
		if err != nil {
			glog.Errorf("deleteVersionedObject: failed to create delete marker for %s/%s: %v", bucket, object, err)
			return result, s3err.ErrInternalError
		}
		result.versionId = deleteMarkerVersionId
		result.logTsNs = logTsNs
		result.deleteMarker = true
		return result, s3err.ErrNone

	case versioningState == s3_constants.VersioningSuspended:
		keyReq := objectKeyPolicyRequest(r, r.Method, bucket, object, versionId)
		governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(keyReq, bucket, object)
		if err := s3a.enforceObjectLockProtections(keyReq, bucket, object, "null", governanceBypassAllowed); err != nil {
			glog.V(2).Infof("deleteVersionedObject: object lock check failed for %s/%s null version: %v", bucket, object, err)
			return result, objectLockErrorCode(err)
		}
		// Delete the null version and write its marker on the owner the routed
		// reads consult: on the default filer an absent entry is a successful
		// delete, so a null version that only reached the owner would survive a
		// reported success, and a marker there would not hide the versions yet.
		// Without an owner any filer takes the transaction. An unsettled attempt
		// falls back to the lock path.
		worm, lockErr := s3a.isObjectLockEnabledOnFiler(bucket)
		if lockErr != nil {
			glog.Errorf("deleteVersionedObject: cannot read the object lock of %s: %v", bucket, lockErr)
			return result, s3err.ErrInternalError
		}
		logTsNs, code, settled := s3a.routedSuspendedDelete(r.Context(), s3a.routableWriteOwner(bucket, object), bucket, object, worm, worm && governanceBypassAllowed, condition)
		if settled {
			if code != s3err.ErrNone {
				return result, code
			}
			result.versionId, result.logTsNs, result.deleteMarker = "null", logTsNs, true
			return result, s3err.ErrNone
		}
		normalizedObject := s3_constants.NormalizeObjectKey(object)
		nullEntry, err := s3a.getEntry(s3a.bucketDir(bucket), normalizedObject)
		if err != nil && !isFilerNotFound(err) {
			glog.Errorf("deleteVersionedObject: failed to look up null version for %s/%s: %v", bucket, object, err)
			return result, s3err.ErrInternalError
		}
		// Suspended versioning overwrites the null version with a single null delete
		// marker (S3 spec), so the marker replaces any prior one instead of piling up.
		if err := s3a.createNullDeleteMarker(bucket, object); errors.Is(err, filer_pb.ErrBucketDeleted) {
			return result, s3err.ErrNoSuchBucket
		} else if err != nil {
			glog.Errorf("deleteVersionedObject: failed to create null delete marker for suspended versioning %s/%s: %v", bucket, object, err)
			return result, s3err.ErrInternalError
		}
		// The null version goes after its marker, which a PUT since then has retired.
		if current, err := s3a.getEntry(s3a.bucketDir(bucket), normalizedObject); err == nil && proto.Equal(nullEntry, current) {
			if current.IsDirectory {
				err = s3a.deleteSpecificObjectVersion(r.Context(), bucket, object, "null", false)
			} else {
				dir, name := util.NewFullPath(s3a.bucketDir(bucket), normalizedObject).DirAndName()
				err = s3a.rmNotModified(r.Context(), dir, name, current)
			}
			if err != nil {
				glog.Errorf("deleteVersionedObject: failed to delete null version for %s/%s: %v", bucket, object, err)
				return result, failedChangeCode(err)
			}
		} else if err != nil && !isFilerNotFound(err) {
			glog.Errorf("deleteVersionedObject: failed to look up null version for %s/%s: %v", bucket, object, err)
			return result, s3err.ErrInternalError
		}
		result.versionId = "null"
		result.deleteMarker = true
		return result, s3err.ErrNone
	}

	glog.Errorf("deleteVersionedObject: unsupported versioning state %q for %s/%s", versioningState, bucket, object)
	return result, s3err.ErrInternalError
}

// deleteUnversionedObjectWithClient removes the bare object entry. When
// metadataOnly is true the filer skips per-chunk DeleteFile RPCs and
// relies on the volume's natural TTL to reclaim chunks; pass true only
// when the entry's Attributes.TtlSec > 0 so the volume is guaranteed to
// drop the chunks on its own.
func (s3a *S3ApiServer) deleteUnversionedObjectWithClient(ctx context.Context, client filer_pb.SeaweedFilerClient, bucket, object string, metadataOnly bool) error {
	if !s3_constants.IsValidBucketName(bucket) || !s3_constants.IsValidObjectKey(object) {
		return errors.New("invalid bucket or object path")
	}
	target := util.NewFullPath(s3a.bucketDir(bucket), object)
	dir, name := target.DirAndName()
	// The caller holds one client for a whole batch, so a dropped reply is
	// replayed on that client rather than by re-entering WithFilerClient.
	return retryFilerOp(ctx, "delete "+string(target), func() error {
		return deleteObjectEntry(ctx, client, dir, name, !metadataOnly, false)
	})
}

func (s3a *S3ApiServer) DeleteObjectHandler(w http.ResponseWriter, r *http.Request) {

	bucket, object := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteObjectHandler %s %s", bucket, object)
	// The filer ops below each retry, and a failover walk runs the whole set
	// once per filer, so the backoff comes out of one allowance held here.
	r = r.WithContext(withFilerRetryBudget(r.Context(), filerRetryRequestBudget))
	if _, err := s3a.validateTableBucketObjectPathOrVerify(bucket, object); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	// Check for specific version ID in query parameters
	versionId := r.URL.Query().Get("versionId")

	// Get detailed versioning state for proper handling of suspended vs enabled versioning
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("Error checking versioning status for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	versioningConfigured := (versioningState != "")

	if errCode := s3a.checkVersionIdConfigured(bucket, versionId); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	if errCode := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, versionId, string(s3_constants.ACTION_WRITE), "DeleteObjectHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	var auditLog *s3err.AccessLog
	if s3err.Logger != nil {
		auditLog = s3err.GetAccessLog(r, http.StatusNoContent, s3err.ErrNone)
	}

	var condition *filer_pb.WriteCondition
	var gone bool
	checkCondition := func() (code s3err.ErrorCode) {
		condition, gone, code = s3a.checkDeleteCondition(bucket, object, versionId, versioningState, deleteCondition{
			ifMatch:      r.Header.Get(s3_constants.IfMatch),
			lastModified: r.Header.Get(s3_constants.AmzIfMatchLastModifiedTime),
			size:         r.Header.Get(s3_constants.AmzIfMatchSize),
		}, s3err.ErrPreconditionFailed)
		return code
	}
	if errCode := checkCondition(); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	var deleteResult deleteMutationResult
	var deleteCode s3err.ErrorCode

	deleteHandled := gone
	if gone {
		deleteResult.versionId = versionId
	}

	// A trailing-slash key is a directory marker in every bucket, versioned or not, and
	// is deleted the same way: the raw delete below cannot handle a directory that still
	// has children, and versioning has nothing to add to a key that is not an object.
	if !deleteHandled && (versionId == "" || !versioningConfigured) && strings.HasSuffix(object, "/") {
		deleteCode, deleteHandled = s3a.withObjectWriteLock(bucket, object, checkCondition, func() s3err.ErrorCode {
			if gone {
				return s3err.ErrNone
			}
			return s3a.deleteDirectoryMarker(r, bucket, object, nil, func() (bool, s3err.ErrorCode) {
				code := checkCondition()
				return gone, code
			})
		}), true
	}

	// Fast path: route the delete to the owner filer under its per-path lock;
	// routedObjectOwner excludes versioned/object-lock buckets.
	if !deleteHandled && !versioningConfigured && !strings.HasSuffix(object, "/") {
		if owner, ownerOk := s3a.routedObjectOwner(bucket, object); ownerOk {
			logTsNs, err := s3a.routedDelete(r.Context(), owner, bucket, object, condition)
			switch {
			case errors.Is(err, errObjectPrecondition):
				deleteCode, deleteHandled = s3err.ErrPreconditionFailed, true
			case keptByPathRule(err):
				deleteCode, deleteHandled = s3err.ErrAccessDenied, true
			case err != nil:
				// The lock path decides again, and reaches a filer the routed
				// delete could not.
				glog.Warningf("DeleteObjectHandler: routed delete to %s failed for %s/%s, falling back to lock: %v", owner, bucket, object, err)
			default:
				deleteCode, deleteHandled = s3err.ErrNone, true
				deleteResult.logTsNs = logTsNs
			}
		}
	}
	// Versioned/suspended delete with no specific version: route off the lock when
	// the bucket has an owner. createDeleteMarker routes its own pointer flip; a
	// delete marker never removes a locked version, so object-lock buckets route
	// here too. A conditional delete stays on the lock path, which re-checks
	// its condition under the lock, so concurrent ones cannot all pass the check above.
	if !deleteHandled && versioningConfigured && versionId == "" && condition == nil {
		if owner := s3a.routableWriteOwner(bucket, object); owner != "" {
			deleteResult, deleteCode = s3a.deleteVersionedObject(r, bucket, object, versionId, versioningState, nil)
			deleteHandled = true
		}
	}
	// Specific-version delete: route off the lock. A real version recomputes the
	// .versions pointer excluding it and deletes the version file; the null
	// version is the regular object entry, deleted directly. Object-lock buckets
	// gate the delete on the version's WORM guards, evaluated on the owner — for
	// governance bypass the retention guard is scoped to COMPLIANCE so the filer
	// allows a governance-mode delete while still denying compliance and legal
	// hold, without the gateway reading the version. If-Match rides the same
	// transaction, so concurrent conditional deletes of one version cannot both
	// pass.
	if !deleteHandled && versionId != "" {
		worm, lockErr := s3a.isObjectLockEnabledOnFiler(bucket)
		bypassGranted := worm && s3a.evaluateGovernanceBypassRequest(r, bucket, object)
		bypassOn := func(entry *filer_pb.Entry) bool {
			return bypassGranted && s3a.governanceBypassAllowedOn(r, entry, bucket, object)
		}
		if lockErr == nil {
			if owner := s3a.objectWriteOwner(bucket, object); owner != "" {
				deleteResult.versionId = versionId
				ve, vErr := s3a.getSpecificObjectVersion(bucket, object, versionId)
				if versionId == "null" && vErr != nil {
					// A filer behind the owner may have answered.
					ve, vErr = s3a.nullVersionOnOwner(owner, bucket, object)
				}
				// The owner does not check tags, so an unread version keeps its retention.
				bypass := vErr == nil && bypassOn(ve)
				if vErr == nil && ve != nil && ve.Extended != nil {
					if dm, ok := ve.Extended[s3_constants.ExtDeleteMarkerKey]; ok && string(dm) == "true" {
						deleteResult.deleteMarker = true
					}
				}
				if versionId == "null" {
					var marker *filer_pb.Entry
					var markerErr error
					if errors.Is(vErr, filer_pb.ErrNotFound) {
						marker, markerErr = s3a.nullDeleteMarkerEntry(bucket, object)
					}
					switch {
					case markerErr != nil:
						glog.Errorf("DeleteObjectHandler: failed to look up null delete marker for %s/%s: %v", bucket, object, markerErr)
						deleteCode, deleteHandled = s3err.ErrInternalError, true
					case marker != nil:
						deleteResult.deleteMarker = true
						deleteResult.logTsNs, deleteCode, deleteHandled = s3a.routedDeleteNullMarker(owner, bucket, object, bypass, condition)
					case errors.Is(vErr, filer_pb.ErrNotFound):
						// An entry at the key's path, if any, belongs to another key.
						deleteCode, deleteHandled = s3err.ErrNone, true
						if condition != nil {
							deleteCode = s3err.ErrPreconditionFailed
						} else {
							s3a.repointAfterNullVersionDelete(bucket, object)
						}
					case vErr != nil:
						glog.Errorf("DeleteObjectHandler: failed to look up null version of %s/%s on %s: %v", bucket, object, owner, vErr)
						deleteCode, deleteHandled = s3err.ErrInternalError, true
					default:
						deleteResult.logTsNs, deleteCode, deleteHandled = s3a.deleteNullVersionOnOwner(r.Context(), owner, bucket, object, ve, worm, bypassOn, condition)
						if deleteHandled && deleteCode == s3err.ErrNone {
							s3a.repointAfterNullVersionDelete(bucket, object)
						}
					}
				} else {
					// A version id never changes kind, so a marker read here is
					// the one deleted; markers carry no WORM guard.
					deleteResult.logTsNs, deleteCode = s3a.routedDeleteSpecificVersion(owner, bucket, object, versionId, worm && !deleteResult.deleteMarker, bypass, false, condition)
					deleteHandled = true
				}
			}
		}
	}
	if !deleteHandled {
		deleteCode = s3a.withObjectWriteLock(bucket, object, checkCondition, func() s3err.ErrorCode {
			if gone {
				deleteResult.versionId = versionId
				return s3err.ErrNone
			}
			if versioningConfigured {
				result, errCode := s3a.deleteVersionedObject(r, bucket, object, versionId, versioningState, condition)
				if errCode != s3err.ErrNone {
					return errCode
				}
				deleteResult = result
				return s3err.ErrNone
			}

			governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(r, bucket, object)
			if err := s3a.enforceObjectLockProtections(r, bucket, object, "", governanceBypassAllowed); err != nil {
				glog.V(2).Infof("DeleteObjectHandler: object lock check failed for %s/%s: %v", bucket, object, err)
				return objectLockErrorCode(err)
			}

			// The entry at the key's path may be the marker of "<object>/", which
			// this delete leaves as it is. If-Match rides the commit, as a routed
			// write does not take this lock.
			logTsNs, err := s3a.deleteObjectKeyOnOwner(r.Context(), s3a.routableWriteOwner(bucket, object), nil, bucket, object, condition, true)
			switch {
			case errors.Is(err, errObjectPrecondition):
				return s3err.ErrPreconditionFailed
			case err != nil:
				glog.Errorf("DeleteObjectHandler: failed to delete %s/%s: %v", bucket, object, err)
				return failedChangeCode(err)
			}
			deleteResult.logTsNs = logTsNs

			return s3err.ErrNone
		})
	}
	if deleteCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, deleteCode)
		return
	}
	s3a.publishObjectEvent(r, removedEvent(bucket, object, versionId, deleteResult))

	if deleteResult.versionId != "" {
		w.Header().Set("x-amz-version-id", deleteResult.versionId)
	}
	if deleteResult.deleteMarker {
		w.Header().Set("x-amz-delete-marker", "true")
	}

	if auditLog != nil {
		auditLog.Key = strings.TrimPrefix(object, "/")
		s3err.PostAccessLog(*auditLog)
		s3err.MarkAuditLogged(r)
	}

	stats_collect.RecordBucketActiveTime(bucket)
	stats_collect.S3DeletedObjectsCounter.WithLabelValues(bucket).Inc()
	w.WriteHeader(http.StatusNoContent)
}

// ObjectIdentifier represents an object to be deleted with its key name and optional version ID.
type ObjectIdentifier struct {
	Key                   string `xml:"Key"`
	VersionId             string `xml:"VersionId,omitempty"`
	ETag                  string `xml:"ETag,omitempty"`
	LastModifiedTime      string `xml:"LastModifiedTime,omitempty"`
	Size                  string `xml:"Size,omitempty"`
	DeleteMarker          bool   `xml:"DeleteMarker,omitempty"`
	DeleteMarkerVersionId string `xml:"DeleteMarkerVersionId,omitempty"`
}

// DeleteObjectsRequest - xml carrying the object key names which needs to be deleted.
type DeleteObjectsRequest struct {
	// Element to enable quiet mode for the request
	Quiet bool
	// List of objects to be deleted
	Objects []ObjectIdentifier `xml:"Object"`
}

// DeleteError structure.
type DeleteError struct {
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId,omitempty"`
}

// DeleteObjectsResponse container for multiple object deletes.
type DeleteObjectsResponse struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ DeleteResult" json:"-"`

	// Collection of all deleted objects
	DeletedObjects []ObjectIdentifier `xml:"Deleted,omitempty"`

	// Collection of errors deleting certain objects.
	Errors []DeleteError `xml:"Error,omitempty"`
}

// authorizeBatchDeleteKey authorizes one key of a DeleteObjects body.
func (s3a *S3ApiServer) authorizeBatchDeleteKey(r *http.Request, identity *Identity, bucket, key, versionId string) s3err.ErrorCode {
	errCode := s3a.iam.AuthorizeObjectDelete(r, identity, bucket, key, versionId)
	// Defer to the recheck, mirroring the copy-source fallback: a
	// tag-conditioned Allow may still grant what phase one denied.
	if errCode == s3err.ErrAccessDenied {
		errCode = recheckedErrorCode(errCode, s3a.recheckPolicyForKeyWithLookup(r, http.MethodDelete, bucket, key, versionId, string(s3_constants.ACTION_WRITE), "DeleteMultipleObjectsHandler"))
	}
	return errCode
}

// authorizeBatchDelete authorizes a DeleteObjects request as a whole: the caller
// may write to the bucket, or delete at least one of the objects. Keys that name
// no object do not count.
func (s3a *S3ApiServer) authorizeBatchDelete(r *http.Request, identity *Identity, bucket string, objects []ObjectIdentifier) s3err.ErrorCode {
	denial := s3a.iam.VerifyActionPermission(r, identity, s3_constants.ACTION_WRITE, bucket, "")
	if denial == s3err.ErrNone {
		return s3err.ErrNone
	}
	r = objectKeyPolicyRequest(r, r.Method, bucket, "", "")
	for _, object := range objects {
		key := s3_constants.NormalizeObjectKey(object.Key)
		if key == "" || validateDeleteObjectIdentifier(object) != s3err.ErrNone {
			continue
		}
		switch errCode := s3a.authorizeBatchDeleteKey(requestWithIfMatch(r, object.ETag), identity, bucket, key, object.VersionId); errCode {
		case s3err.ErrNone:
			return s3err.ErrNone
		case s3err.ErrAccessDenied:
		default:
			denial = errCode // not decided, such as by a filer that does not answer
		}
	}
	return denial
}

// DeleteMultipleObjectsHandler - Delete multiple objects
func (s3a *S3ApiServer) DeleteMultipleObjectsHandler(w http.ResponseWriter, r *http.Request) {

	bucket, _ := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteMultipleObjectsHandler %s", bucket)

	bodyChecksum, errCode := parseRequestBodyChecksum(r)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	deleteXMLBytes, err := readRequestBody(r, s3_constants.GetRequestBodyLimitFromContext(r, iamRequestBodyLimit))
	if err != nil {
		s3err.WriteErrorResponse(w, r, requestBodyErrorCode(err, s3err.ErrInternalError))
		return
	}

	if errCode := bodyChecksum.verify(deleteXMLBytes); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	deleteObjects := &DeleteObjectsRequest{}
	if err := newXMLDecoder(deleteXMLBytes, deleteMultipleObjectsLimit).Decode(deleteObjects); err != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	if len(deleteObjects.Objects) > deleteMultipleObjectsLimit {
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}

	// Per-key authorization: keys arrive in the body, so the route Auth middleware
	// only authenticated. Authorize each key via AuthorizeObjectDelete below.
	var identity *Identity
	if id := s3_constants.GetIdentityFromContext(r); id != nil {
		identity, _ = id.(*Identity)
	}

	// The keys below each drive their own bounded filer retries, and the client
	// picks how many keys there are, so the whole batch shares one allowance.
	r = r.WithContext(withFilerRetryBudget(r.Context(), filerRetryRequestBudget))

	// The answers below tell whether the bucket exists. An anonymous caller only
	// gets them with a grant on the bucket.
	if s3a.iam.isEnabled() && (identity == nil || isAnonymousIdentity(identity)) {
		if errCode := s3a.authorizeBatchDelete(r, identity, bucket, deleteObjects.Objects); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, s3a.iam.refineDenialForBucketName(r, identity, errCode))
			return
		}
	}

	var deletedObjects []ObjectIdentifier
	var deleteErrors []DeleteError
	var auditLog *s3err.AccessLog

	if s3err.Logger != nil {
		auditLog = s3err.GetAccessLog(r, http.StatusNoContent, s3err.ErrNone)
	}

	release, errCode := s3a.LimitBucketOnly(r, bucket, s3_constants.ACTION_WRITE)
	defer release()
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Get detailed versioning state for proper handling of suspended vs enabled versioning
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("Error checking versioning status for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	versioningConfigured := (versioningState != "")

	outcomes := make([]deleteKeyOutcome, len(deleteObjects.Objects))
	err = s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		r := objectKeyPolicyRequest(r, r.Method, bucket, "", "")
		// delete file entries
		deleteKey := func(object ObjectIdentifier) (outcome deleteKeyOutcome) {
			if outcome.code = validateDeleteObjectIdentifier(object); outcome.code != s3err.ErrNone {
				return outcome
			}
			key := s3_constants.NormalizeObjectKey(object.Key)
			if key == "" {
				// A key of only slashes can never name a stored entry; like a
				// missing key the delete is an idempotent no-op, and a
				// conditional delete has no target to match.
				if object.ETag != "" {
					outcome.code = s3err.ErrNoSuchKey
				}
				return outcome
			}
			if _, err := s3a.validateTableBucketObjectPathOrVerify(bucket, key); err != nil {
				outcome.code = s3err.ErrAccessDenied
				return outcome
			}
			r, identity, code := s3a.iam.refreshIdentity(r, identity)
			if code != s3err.ErrNone {
				outcome.code = code
				return outcome
			}
			keyReq := requestWithIfMatch(r, object.ETag)
			if outcome.code = s3a.authorizeBatchDeleteKey(keyReq, identity, bucket, key, object.VersionId); outcome.code != s3err.ErrNone {
				return outcome
			}
			if outcome.code = s3a.checkVersionIdConfigured(bucket, object.VersionId); outcome.code != s3err.ErrNone {
				return outcome
			}
			if outcome.code = s3a.recheckTagConditionedPolicyWithLookup(objectKeyPolicyRequest(keyReq, http.MethodDelete, bucket, key, object.VersionId), bucket, key, object.VersionId, string(s3_constants.ACTION_WRITE), "DeleteMultipleObjectsHandler"); outcome.code != s3err.ErrNone {
				return outcome
			}

			outcome.key = key
			// Off the lock where DeleteObject is: on the owner of an unversioned key, and
			// for the delete marker of a versioned one.
			want := deleteCondition{ifMatch: object.ETag, lastModified: object.LastModifiedTime, size: object.Size}
			if object.VersionId == "" && want == (deleteCondition{}) && !strings.HasSuffix(key, "/") {
				if owner, routed := s3a.routedObjectOwner(bucket, key); routed {
					logTsNs, err := s3a.routedDelete(r.Context(), owner, bucket, key, nil)
					if err == nil {
						outcome.result.logTsNs = logTsNs
						return outcome
					}
					if keptByPathRule(err) {
						outcome.code = s3err.ErrAccessDenied
						return outcome
					}
					glog.Warningf("DeleteMultipleObjectsHandler: routed delete to %s failed for %s/%s, falling back to lock: %v", owner, bucket, key, err)
				} else if versioningConfigured && s3a.routableWriteOwner(bucket, key) != "" {
					outcome.result, outcome.code = s3a.deleteVersionedObject(r, bucket, key, "", versioningState, nil)
					return outcome
				}
			}
			var condition *filer_pb.WriteCondition
			var gone bool
			checkCondition := func() (code s3err.ErrorCode) {
				condition, gone, code = s3a.checkDeleteCondition(bucket, key, object.VersionId, versioningState, want, s3err.ErrNoSuchKey)
				return code
			}
			outcome.code = s3a.withObjectWriteLock(bucket, key, checkCondition, func() s3err.ErrorCode {
				if gone {
					outcome.result.versionId = object.VersionId
					return s3err.ErrNone
				}
				// As in DeleteObject: a delete marker cannot stand in for the directory
				// without hiding the children underneath it.
				if (object.VersionId == "" || !versioningConfigured) && strings.HasSuffix(key, "/") {
					return s3a.deleteDirectoryMarker(r, bucket, key, nil, func() (bool, s3err.ErrorCode) {
						code := checkCondition()
						return gone, code
					})
				}
				if versioningConfigured {
					result, errCode := s3a.deleteVersionedObject(r, bucket, key, object.VersionId, versioningState, condition)
					if errCode != s3err.ErrNone {
						return errCode
					}
					outcome.result = result
					return s3err.ErrNone
				}

				lockReq := objectKeyPolicyRequest(r, r.Method, bucket, key, object.VersionId)
				governanceBypassAllowed := s3a.evaluateGovernanceBypassRequest(lockReq, bucket, key)
				if err := s3a.enforceObjectLockProtections(lockReq, bucket, key, "", governanceBypassAllowed); err != nil {
					glog.V(2).Infof("DeleteMultipleObjectsHandler: object lock check failed for %s/%s: %v", bucket, key, err)
					return objectLockErrorCode(err)
				}

				// The entry at the key's path may be the marker of "<key>/", which
				// this delete leaves as it is. The ETag rides the commit, as a
				// routed write does not take this lock.
				logTsNs, err := s3a.deleteObjectKeyOnOwner(r.Context(), s3a.routableWriteOwner(bucket, key), client, bucket, key, condition, true)
				switch {
				case errors.Is(err, errObjectPrecondition):
					return s3err.ErrPreconditionFailed
				case err != nil:
					glog.Errorf("DeleteMultipleObjectsHandler: failed to delete %s/%s: %v", bucket, key, err)
					return failedChangeCode(err)
				}
				outcome.result.logTsNs = logTsNs

				return s3err.ErrNone
			})
			return outcome
		}

		// Different keys go side by side, the versions of one key in the order of the
		// request. Directory markers go last, the deepest first: their directory can
		// hold other keys.
		var objects, markers []string
		byKey := make(map[string][]int)
		for i, object := range deleteObjects.Objects {
			if object.Key == "" {
				continue
			}
			key := s3_constants.NormalizeObjectKey(object.Key)
			if _, found := byKey[key]; !found && strings.HasSuffix(key, "/") {
				markers = append(markers, key)
			} else if !found {
				objects = append(objects, key)
			}
			byKey[key] = append(byKey[key], i)
		}
		slices.SortStableFunc(markers, func(a, b string) int {
			return strings.Count(b, "/") - strings.Count(a, "/")
		})
		waves := [][]string{objects}
		for i, marker := range markers {
			if i == 0 || strings.Count(marker, "/") != strings.Count(markers[i-1], "/") {
				waves = append(waves, nil)
			}
			waves[len(waves)-1] = append(waves[len(waves)-1], marker)
		}
		for _, keys := range waves {
			var wg sync.WaitGroup
			executor := util.NewLimitedConcurrentExecutor(deleteObjectsConcurrency)
			for _, key := range keys {
				wg.Add(1)
				executor.Execute(func() {
					defer wg.Done()
					for _, i := range byKey[key] {
						outcomes[i] = deleteKey(deleteObjects.Objects[i])
					}
				})
			}
			wg.Wait()
		}

		// Note: Empty folder cleanup is now handled asynchronously by EmptyFolderCleaner
		// which listens to metadata events and uses consistent hashing for coordination

		return nil
	})
	if err != nil {
		glog.Errorf("DeleteMultipleObjectsHandler: failed to initialize filer client for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	var events []s3notification.Event
	deletedCount := 0
	for i, object := range deleteObjects.Objects {
		if object.Key == "" {
			continue
		}
		outcome := outcomes[i]
		if outcome.code != s3err.ErrNone {
			deleteErrors = append(deleteErrors, deleteErrorFromCode(outcome.code, object.Key, object.VersionId))
			continue
		}

		deletedCount++
		if outcome.key == "" {
			if !deleteObjects.Quiet {
				deletedObjects = append(deletedObjects, ObjectIdentifier{Key: object.Key, VersionId: object.VersionId})
			}
			continue
		}
		events = append(events, removedEvent(bucket, outcome.key, object.VersionId, outcome.result))
		if !deleteObjects.Quiet {
			deletedObject := ObjectIdentifier{
				Key:       object.Key,
				VersionId: outcome.result.versionId,
			}
			if outcome.result.deleteMarker {
				deletedObject.DeleteMarker = true
				deletedObject.DeleteMarkerVersionId = outcome.result.versionId
				// Empty for a marker this delete created, the marker's own id for one it removed.
				deletedObject.VersionId = object.VersionId
			}
			deletedObjects = append(deletedObjects, deletedObject)
		}

		if auditLog != nil {
			auditLog.Key = object.Key
			s3err.PostAccessLog(*auditLog)
			s3err.MarkAuditLogged(r)
		}
	}

	// One wait covers every key's events.
	s3a.publishObjectEvent(r, events...)

	deleteResp := DeleteObjectsResponse{}
	if !deleteObjects.Quiet {
		deleteResp.DeletedObjects = deletedObjects
	}
	deleteResp.Errors = deleteErrors
	stats_collect.RecordBucketActiveTime(bucket)
	stats_collect.S3DeletedObjectsCounter.WithLabelValues(bucket).Add(float64(deletedCount))

	writeSuccessResponseXML(w, r, deleteResp)

}
