package s3api

import (
	"encoding/xml"
	"errors"
	"io"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// GetObjectTaggingHandler - GET object tagging
// API reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectTagging.html
func (s3a *S3ApiServer) GetObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {

	bucket, object := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("GetObjectTaggingHandler %s %s", bucket, object)
	if err := s3a.validateTableBucketObjectPath(bucket, object); err != nil {
		glog.V(3).Infof("GetObjectTaggingHandler: table bucket path validation failed for %s/%s: %v", bucket, object, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	// Check for specific version ID in query parameters
	versionId := r.URL.Query().Get("versionId")
	if errCode := s3a.checkVersionIdConfigured(bucket, versionId); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Check if versioning is configured for the bucket (Enabled or Suspended)
	versioningConfigured, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("GetObjectTaggingHandler: Error checking versioning status for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	var entry *filer_pb.Entry

	if versioningConfigured {
		// Handle versioned object tagging retrieval
		if versionId != "" {
			// Request for specific version
			glog.V(2).Infof("GetObjectTaggingHandler: requesting tags for specific version %s of %s/%s", versionId, bucket, object)
			entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
		} else {
			// Request for latest version
			glog.V(2).Infof("GetObjectTaggingHandler: requesting tags for latest version of %s/%s", bucket, object)
			entry, err = s3a.getLatestObjectVersion(bucket, object)
		}

		if err != nil {
			glog.Errorf("GetObjectTaggingHandler: Failed to get object version %s for %s/%s: %v", versionId, bucket, object, err)
			s3err.WriteErrorResponse(w, r, s3a.versionMissCode(bucket, object, versionId, err))
			return
		}

		// Check if this is a delete marker
		if entry.Extended != nil {
			if deleteMarker, exists := entry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
				s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
				return
			}
		}
	} else {
		// Handle regular (non-versioned) object tagging retrieval
		entry, err = s3a.getObjectEntryRoutedByKey(bucket, object)
		if err == nil {
			if err = checkKeyEntry(entry, object); errors.Is(err, errDirectoryKeyHoldsObject) {
				// "dir/" is the directory the object "dir" has other keys under,
				// with no tags of its own, as its HEAD shows.
				entry, err = bareDirectoryView(entry), nil
			}
		}
		if err != nil {
			if err == filer_pb.ErrNotFound {
				glog.Errorf("GetObjectTaggingHandler %s: %v", r.URL, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
			} else {
				glog.Errorf("GetObjectTaggingHandler %s: %v", r.URL, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			}
			return
		}
	}

	action := s3_constants.S3_ACTION_GET_OBJECT_TAGGING
	if versionId != "" {
		action = s3_constants.S3_ACTION_GET_OBJECT_VERSION_TAGGING
	}
	if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, action, entry.Extended, "GetObjectTaggingHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Extract tags from the entry's extended attributes
	tags := make(map[string]string)
	if entry.Extended != nil {
		for k, v := range entry.Extended {
			if len(k) > len(S3TAG_PREFIX) && k[:len(S3TAG_PREFIX)] == S3TAG_PREFIX {
				tags[k[len(S3TAG_PREFIX):]] = string(v)
			}
		}
	}

	if versioningConfigured {
		setTaggingVersionIdHeader(w, versionId, entry)
	}
	writeSuccessResponseXML(w, r, FromTags(tags))

}

// PutObjectTaggingHandler Put object tagging
// API reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html
func (s3a *S3ApiServer) PutObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {

	bucket, object := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("PutObjectTaggingHandler %s %s", bucket, object)
	if err := s3a.validateTableBucketObjectPath(bucket, object); err != nil {
		glog.V(3).Infof("PutObjectTaggingHandler: table bucket path validation failed for %s/%s: %v", bucket, object, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	tagging := &Tagging{}
	input, err := io.ReadAll(io.LimitReader(r.Body, r.ContentLength))
	if err != nil {
		glog.Errorf("PutObjectTaggingHandler read input %s: %v", r.URL, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if err = xml.Unmarshal(input, tagging); err != nil {
		glog.Errorf("PutObjectTaggingHandler Unmarshal %s: %v", r.URL, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrMalformedXML)
		return
	}
	tags := tagging.ToTags()
	// A key may appear only once in a tag set; the map keeps one of them.
	if len(tags) != len(tagging.TagSet.Tag) {
		glog.Errorf("PutObjectTaggingHandler duplicate tag keys %s", r.URL)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidTag)
		return
	}
	err = ValidateTags(tags)
	if err != nil {
		glog.Errorf("PutObjectTaggingHandler ValidateTags error %s: %v", r.URL, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidTag)
		return
	}
	r = r.WithContext(policy_engine.WithRequestObjectTags(r.Context(), tags))
	if identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity); s3a.iam != nil && s3a.iam.isActionExplicitlyDeniedByApplicablePolicies(r, identity, s3_constants.ACTION_TAGGING, bucket, object) {
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	// Check for specific version ID in query parameters
	versionId := r.URL.Query().Get("versionId")
	if errCode := s3a.checkVersionIdConfigured(bucket, versionId); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Check if versioning is configured for the bucket (Enabled or Suspended)
	versioningConfigured, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("PutObjectTaggingHandler: Error checking versioning status for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	var entry *filer_pb.Entry

	if versioningConfigured {
		// Handle versioned object tagging modification
		if versionId != "" {
			// Request for specific version
			glog.V(2).Infof("PutObjectTaggingHandler: modifying tags for specific version %s of %s/%s", versionId, bucket, object)
			entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
		} else {
			// Request for latest version
			glog.V(2).Infof("PutObjectTaggingHandler: modifying tags for latest version of %s/%s", bucket, object)
			entry, err = s3a.getLatestObjectVersion(bucket, object)
		}

		if err != nil {
			glog.Errorf("PutObjectTaggingHandler: Failed to get object version %s for %s/%s: %v", versionId, bucket, object, err)
			s3err.WriteErrorResponse(w, r, s3a.versionMissCode(bucket, object, versionId, err))
			return
		}

		// Check if this is a delete marker
		if entry.Extended != nil {
			if deleteMarker, exists := entry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
				s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
				return
			}
		}
	} else {
		// Handle regular (non-versioned) object tagging modification. The entry is
		// named the way the read path names it, so a "dir/" key is the directory's
		// own entry; split with the slash kept, its lookup found the directory but
		// the update went to "dir/dir".
		dir, name := util.NewFullPath(s3a.bucketDir(bucket), object).DirAndName()

		putAction := s3_constants.S3_ACTION_PUT_OBJECT_TAGGING
		if versionId != "" {
			putAction = s3_constants.S3_ACTION_PUT_OBJECT_VERSION_TAGGING
		}
		if errCode := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, versionId, putAction, "PutObjectTaggingHandler"); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}

		// Each entry the update reads is checked again, as the one above was.
		updated, logTsNs, err := s3a.setTags(s3a.routableWriteOwner(bucket, object), dir, name, tags, false, func(entry *filer_pb.Entry) error {
			if err := checkKeyEntry(entry, object); err != nil {
				return err
			}
			return refusal(s3a.recheckPolicyWithObjectEntry(r, bucket, object, putAction, entry.Extended, "PutObjectTaggingHandler"))
		})
		if err != nil {
			s3err.WriteErrorResponse(w, r, tagUpdateError("PutObjectTaggingHandler", r, err))
			return
		}

		s3a.publishObjectUpdate(r, s3notification.EventObjectTaggingPut, bucket, object, versionId, updated, logTsNs)
		w.WriteHeader(http.StatusOK)
		s3err.PostLog(r, http.StatusOK, s3err.ErrNone)
		return
	}

	putAction := s3_constants.S3_ACTION_PUT_OBJECT_TAGGING
	if versionId != "" {
		putAction = s3_constants.S3_ACTION_PUT_OBJECT_VERSION_TAGGING
	}
	if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, putAction, entry.Extended, "PutObjectTaggingHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// For versioned objects, resolve the directory holding the entry to update. A null
	// version lives under its full key's parent directory, so a nested key must not fall
	// back to the bucket root and rewrite a different object sharing the same basename.
	updateDirectory, versionFile := s3a.objectMetadataUpdateDirectory(bucket, object, versioningConfigured, versionId, entry)

	// Update the entry with tags, on the owner the read resolved it from
	nullVersion := !versionFile
	updated, logTsNs, err := s3a.setTags(s3a.routableWriteOwner(bucket, object), updateDirectory, entry.Name, tags, versionFile, func(entry *filer_pb.Entry) error {
		if nullVersion {
			if err := nullVersionGone(entry, object); err != nil {
				return err
			}
		}
		return refusal(s3a.recheckPolicyWithObjectEntry(r, bucket, object, putAction, entry.Extended, "PutObjectTaggingHandler"))
	})
	if err != nil {
		s3err.WriteErrorResponse(w, r, tagUpdateError("PutObjectTaggingHandler", r, err))
		return
	}

	glog.V(3).Infof("PutObjectTaggingHandler: Successfully updated tags for %s/%s", bucket, object)
	// The entry written is the one read again from the filer: a version file that
	// predates the version-id attribute has its id only from the resolution above.
	updated = attachResolvedVersionId(updated, resolvedSourceVersionId(versionId, entry))
	s3a.publishObjectUpdate(r, s3notification.EventObjectTaggingPut, bucket, object, versionId, updated, logTsNs)
	setTaggingVersionIdHeader(w, versionId, updated)
	w.WriteHeader(http.StatusOK)
	s3err.PostLog(r, http.StatusOK, s3err.ErrNone)
}

// DeleteObjectTaggingHandler Delete object tagging
// API reference: https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjectTagging.html
func (s3a *S3ApiServer) DeleteObjectTaggingHandler(w http.ResponseWriter, r *http.Request) {

	bucket, object := s3_constants.GetBucketAndObject(r)
	glog.V(3).Infof("DeleteObjectTaggingHandler %s/%s", bucket, object)
	if err := s3a.validateTableBucketObjectPath(bucket, object); err != nil {
		glog.V(3).Infof("DeleteObjectTaggingHandler: table bucket path validation failed for %s/%s: %v", bucket, object, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
		return
	}

	// Check for specific version ID in query parameters
	versionId := r.URL.Query().Get("versionId")
	if errCode := s3a.checkVersionIdConfigured(bucket, versionId); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// Check if versioning is configured for the bucket (Enabled or Suspended)
	versioningConfigured, err := s3a.isVersioningConfigured(bucket)
	if err != nil {
		if err == filer_pb.ErrNotFound {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchBucket)
			return
		}
		glog.Errorf("DeleteObjectTaggingHandler: Error checking versioning status for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}

	var entry *filer_pb.Entry

	if versioningConfigured {
		// Handle versioned object tagging deletion
		if versionId != "" {
			// Request for specific version
			glog.V(2).Infof("DeleteObjectTaggingHandler: deleting tags for specific version %s of %s/%s", versionId, bucket, object)
			entry, err = s3a.getSpecificObjectVersion(bucket, object, versionId)
		} else {
			// Request for latest version
			glog.V(2).Infof("DeleteObjectTaggingHandler: deleting tags for latest version of %s/%s", bucket, object)
			entry, err = s3a.getLatestObjectVersion(bucket, object)
		}

		if err != nil {
			glog.Errorf("DeleteObjectTaggingHandler: Failed to get object version %s for %s/%s: %v", versionId, bucket, object, err)
			s3err.WriteErrorResponse(w, r, s3a.versionMissCode(bucket, object, versionId, err))
			return
		}

		// Check if this is a delete marker
		if entry.Extended != nil {
			if deleteMarker, exists := entry.Extended[s3_constants.ExtDeleteMarkerKey]; exists && string(deleteMarker) == "true" {
				s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchKey)
				return
			}
		}
	} else {
		// Handle regular (non-versioned) object tagging deletion, on the entry the
		// read path names (see the PUT above)
		dir, name := util.NewFullPath(s3a.bucketDir(bucket), object).DirAndName()

		deleteAction := s3_constants.S3_ACTION_DELETE_OBJECT_TAGGING
		if versionId != "" {
			deleteAction = s3_constants.S3_ACTION_DELETE_OBJECT_VERSION_TAGGING
		}
		if errCode := s3a.recheckTagConditionedPolicyWithLookup(r, bucket, object, versionId, deleteAction, "DeleteObjectTaggingHandler"); errCode != s3err.ErrNone {
			s3err.WriteErrorResponse(w, r, errCode)
			return
		}

		updated, logTsNs, err := s3a.rmTags(s3a.routableWriteOwner(bucket, object), dir, name, false, func(entry *filer_pb.Entry) error {
			if err := checkKeyEntry(entry, object); err != nil {
				return err
			}
			return refusal(s3a.recheckPolicyWithObjectEntry(r, bucket, object, deleteAction, entry.Extended, "DeleteObjectTaggingHandler"))
		})
		if err != nil {
			s3err.WriteErrorResponse(w, r, tagUpdateError("DeleteObjectTaggingHandler", r, err))
			return
		}

		if updated != nil {
			s3a.publishObjectUpdate(r, s3notification.EventObjectTaggingDelete, bucket, object, versionId, updated, logTsNs)
		}
		w.WriteHeader(http.StatusNoContent)
		s3err.PostLog(r, http.StatusNoContent, s3err.ErrNone)
		return
	}

	deleteAction := s3_constants.S3_ACTION_DELETE_OBJECT_TAGGING
	if versionId != "" {
		deleteAction = s3_constants.S3_ACTION_DELETE_OBJECT_VERSION_TAGGING
	}
	if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, deleteAction, entry.Extended, "DeleteObjectTaggingHandler"); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	// For versioned objects, resolve the directory holding the entry to update. A null
	// version lives under its full key's parent directory, so a nested key must not fall
	// back to the bucket root and rewrite a different object sharing the same basename.
	updateDirectory, versionFile := s3a.objectMetadataUpdateDirectory(bucket, object, versioningConfigured, versionId, entry)

	// Remove all tags, on the owner the read resolved the entry from
	nullVersion := !versionFile
	updated, logTsNs, err := s3a.rmTags(s3a.routableWriteOwner(bucket, object), updateDirectory, entry.Name, versionFile, func(entry *filer_pb.Entry) error {
		if nullVersion {
			if err := nullVersionGone(entry, object); err != nil {
				return err
			}
		}
		return refusal(s3a.recheckPolicyWithObjectEntry(r, bucket, object, deleteAction, entry.Extended, "DeleteObjectTaggingHandler"))
	})
	if err != nil {
		s3err.WriteErrorResponse(w, r, tagUpdateError("DeleteObjectTaggingHandler", r, err))
		return
	}

	if updated != nil {
		glog.V(3).Infof("DeleteObjectTaggingHandler: Successfully deleted tags for %s/%s", bucket, object)
		updated = attachResolvedVersionId(updated, resolvedSourceVersionId(versionId, entry))
		s3a.publishObjectUpdate(r, s3notification.EventObjectTaggingDelete, bucket, object, versionId, updated, logTsNs)
		entry = updated
	}
	setTaggingVersionIdHeader(w, versionId, entry)
	w.WriteHeader(http.StatusNoContent)
	s3err.PostLog(r, http.StatusNoContent, s3err.ErrNone)
}

// tagUpdateError maps a failed tag update to its S3 error.
func tagUpdateError(handlerName string, r *http.Request, err error) s3err.ErrorCode {
	var refused s3ErrorCode
	switch {
	case errors.As(err, &refused):
		return s3err.ErrorCode(refused)
	case errors.Is(err, filer_pb.ErrNotFound):
		glog.V(2).Infof("%s %s: %v", handlerName, r.URL, err)
		return s3err.ErrNoSuchKey
	case errors.Is(err, errDirectoryKeyHoldsObject):
		// The tags would replace those of the object "dir", as a marker written
		// there would replace the object.
		glog.V(2).Infof("%s %s: %v", handlerName, r.URL, err)
		return s3err.ErrExistingObjectIsFile
	case errors.Is(err, errObjectWrittenDuringUpdate):
		glog.V(1).Infof("%s %s: %v", handlerName, r.URL, err)
		return s3err.ErrOperationAborted
	}
	glog.Errorf("%s %s: %v", handlerName, r.URL, err)
	return s3err.ErrInternalError
}

// setTaggingVersionIdHeader reports the version the tagging request acted on,
// "null" for an object written before versioning was enabled.
func setTaggingVersionIdHeader(w http.ResponseWriter, versionId string, entry *filer_pb.Entry) {
	versionId = resolvedSourceVersionId(versionId, entry)
	if versionId == "" {
		versionId = "null"
	}
	w.Header().Set("x-amz-version-id", versionId)
}
