package s3api

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3notification"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// isDirectoryMarkerSelfCopy reports whether a copy names a "dir/" key as both its
// source and its destination in a bucket that has never been versioned. There the
// key can only be the marker kept on the directory's own entry, so the copy updates
// that entry in place. Once versioning has been configured, the key may also name
// an object stored as a version, and the copy keeps the object path.
func isDirectoryMarkerSelfCopy(srcBucket, srcObject, srcVersionId, srcVersioningState, dstBucket, dstObject string) bool {
	return srcBucket == dstBucket && srcObject == dstObject && srcVersionId == "" &&
		strings.HasSuffix(srcObject, "/") && strings.Trim(srcObject, "/") != "" &&
		srcVersioningState == "" && !inReservedDirectory(strings.Trim(srcObject, "/"))
}

// inReservedDirectory reports whether a key lies in a directory the gateway
// keeps multipart uploads or versions in. Such a directory is not a marker.
func inReservedDirectory(key string) bool {
	for _, name := range strings.Split(key, "/") {
		if isReservedDirectoryName(name) {
			return true
		}
	}
	return false
}

// directoryMarkerEncryptionHeaders are the request headers that ask for the
// destination's encryption, the ones the bucket's default encryption adds to a
// copy that asked for none among them.
var directoryMarkerEncryptionHeaders = []string{
	s3_constants.AmzServerSideEncryption,
	s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
	s3_constants.AmzServerSideEncryptionContext,
	s3_constants.AmzServerSideEncryptionBucketKeyEnabled,
	s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
	s3_constants.AmzServerSideEncryptionCustomerKey,
	s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
}

// copyDirectoryMarkerOntoItself answers a copy of a "dir/" key onto itself the way
// a metadata-only self-copy answers for an object: the marker's user metadata, tags,
// storage class and Content-Type change. The directory entry is updated in place,
// so the keys under it stay as they are, and the marker's bytes are not rewritten:
// it keeps its encryption, the bucket's default encryption (applied when a marker
// is written) does not apply, and a copy that asks for a marker's bytes stored
// another way is not implemented. File-system clients such as s3fs change a
// directory's mode, owner and times this way; before, the copy failed with
// NoSuchKey because the source is a directory.
func (s3a *S3ApiServer) copyDirectoryMarkerOntoItself(w http.ResponseWriter, r, dstPolicyReq *http.Request, bucket, object string, replaceMeta, replaceTagging, requestsEncryption bool, t time.Time) {
	// The marker is found the way its HEAD and DELETE find it.
	key := strings.TrimSuffix(strings.TrimPrefix(object, "/"), "/")
	parentDir, _ := util.FullPath(s3a.bucketDir(bucket) + "/" + key).DirAndName()

	var etag string
	var size, logTsNs int64
	var copied *filer_pb.Entry
	changeChecked := false
	// The same lock the marker's PUT and DELETE take. A write under another key
	// can still change the directory entry (an object "dir" turns it into a
	// prefix object), so the update commits only on the entry it was made from;
	// a conflict reads it again.
	update := func() s3err.ErrorCode {
		current, err := s3a.getObjectEntryRoutedByKey(bucket, key)
		if err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				return s3err.ErrNoSuchKey
			}
			glog.Errorf("CopyObjectHandler: read directory marker %s/%s: %v", bucket, object, err)
			return filerErrorToS3Error(err)
		}
		if !isDirectoryMarkerEntry(current) {
			// A file there, or data of the key without the slash: no marker.
			return s3err.ErrNoSuchKey
		}
		if errCode := s3a.recheckCopySourcePolicy(r, bucket, object, "", current.Extended, "CopyObjectHandler"); errCode != s3err.ErrNone {
			return errCode
		}
		// Whether the copy changes anything is decided on the first read: after a
		// commit whose reply was lost, a retry reads the change already made.
		if !changeChecked {
			if !(replaceMeta || replaceTagging || requestsEncryption || s3a.copyChangesStorageClass(r.Header, current)) {
				return s3err.ErrInvalidCopyDest
			}
			changeChecked = true
		}
		if errCode := s3a.validateConditionalCopyHeaders(r, current); errCode != s3err.ErrNone {
			return errCode
		}
		headers, errCode := parseConditionalHeaders(r)
		if errCode != s3err.ErrNone {
			return errCode
		}
		if errCode = s3a.validateConditionalHeaders(r, headers, current, bucket, object); errCode != s3err.ErrNone {
			return errCode
		}
		if errCode = s3a.recheckPolicyWithObjectEntry(dstPolicyReq, bucket, object, string(s3_constants.ACTION_WRITE), current.Extended, "CopyObjectHandler"); errCode != s3err.ErrNone {
			return errCode
		}
		if err := ValidateCopyEncryption(current.Extended, r.Header); err != nil {
			return MapCopyValidationError(err)
		}
		// The marker's bytes stay as they are stored. A marker with bytes is
		// updated in place only when the copy asks for them stored the same
		// way; one without bytes has nothing to store another way, so it keeps
		// its encryption whatever the copy asks for. Either way the metadata is
		// made from the client's own headers, without the ones the bucket's
		// default encryption added.
		hasBytes := len(current.GetContent()) > 0
		asksForEncryption := requestsEncryption || r.Header.Get(s3_constants.AmzCopySourceServerSideEncryptionCustomerAlgorithm) != ""
		if hasBytes && asksForEncryption && !s3a.canUseMetadataOnlySelfCopy(current, r, bucket, object) {
			return s3err.ErrNotImplemented
		}
		metadataHeader := r.Header
		if !hasBytes || !requestsEncryption {
			metadataHeader = r.Header.Clone()
			for _, h := range directoryMarkerEncryptionHeaders {
				metadataHeader.Del(h)
			}
		}
		updatedMetadata, err := processMetadataBytes(metadataHeader, current.Extended, replaceMeta, replaceTagging)
		if err != nil {
			glog.Errorf("CopyObjectHandler ValidateTags error %s: %v", r.URL, err)
			return s3err.ErrInvalidTag
		}
		if scCode := s3a.applyBucketDefaultStorageClass(r.Header, bucket, updatedMetadata); scCode != s3err.ErrNone {
			return scCode
		}
		applyPutObjectACL(r, &filer_pb.Entry{Extended: updatedMetadata})
		updated := cloneProtoEntry(current)
		updated.Extended = mergeCopyMetadata(updated.Extended, updatedMetadata)
		if errCode := s3a.applyCopyObjectLockHeaders(r, bucket, object, updated); errCode != s3err.ErrNone {
			return errCode
		}
		if updated.Attributes == nil {
			updated.Attributes = &filer_pb.FuseAttributes{}
		}
		// The directory keeps its mode: it is what lets a mount traverse it. A
		// REPLACE without a Content-Type gives the marker the type its PUT
		// gives it, not an object's default, which reads as a file; so does a
		// copy onto a directory that had no type, which makes it a marker that
		// DELETE of "dir/" clears again.
		updated.Attributes.Mime = resolveDestinationMime(r.Header, current.GetAttributes().GetMime(), replaceMeta)
		if updated.Attributes.Mime == "" || replaceMeta && r.Header.Get("Content-Type") == "" {
			updated.Attributes.Mime = s3_constants.FolderMimeType
		}
		updated.Attributes.Mtime = t.Unix()
		if logTsNs, err = s3a.conditionalUpdateEntry(context.Background(), parentDir, updated, current); err != nil {
			switch status.Code(err) {
			case codes.FailedPrecondition:
				return s3err.ErrConditionalRequestConflict
			case codes.NotFound:
				return s3err.ErrNoSuchKey
			}
			glog.Errorf("CopyObjectHandler: update directory marker %s/%s: %v", bucket, object, err)
			return filerErrorToS3Error(err)
		}
		etag = filer.ETag(updated)
		copied = updated
		size = int64(filer.FileSize(updated))
		return s3err.ErrNone
	}
	var code s3err.ErrorCode
	for attempt := 0; attempt < 3; attempt++ {
		code = s3a.withObjectWriteLock(bucket, object, nil, update)
		if code != s3err.ErrConditionalRequestConflict {
			break
		}
	}
	if code != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, code)
		return
	}
	s3a.publishObjectEvent(r, s3notification.Event{
		Name: s3notification.EventObjectCreatedCopy, Bucket: bucket, Key: object,
		Size: size, ETag: etag, LogTsNs: logTsNs,
	})
	setEtag(w, etag)
	s3a.addSSEResponseHeadersFromEntry(w, r, copied, s3a.detectPrimarySSEType(copied))
	writeSuccessResponseXML(w, r, CopyObjectResult{
		ETag:         quoteETag(etag),
		LastModified: t,
	})
}
