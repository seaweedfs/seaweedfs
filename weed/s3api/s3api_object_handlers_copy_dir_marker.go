package s3api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"slices"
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
	return srcBucket == dstBucket && srcObject == dstObject && (srcVersionId == "" || srcVersionId == "null") &&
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

// directoryMarkerSource presents the marker of a "dir/" key as the object a
// copy reads: its bytes and metadata, without the directory. It is nil when the
// key has no marker. While the key holds a version it is that one, unless
// versionId asks for the marker, the null version.
func (s3a *S3ApiServer) directoryMarkerSource(bucket, object, versionId string) (*filer_pb.Entry, error) {
	if !strings.HasSuffix(object, "/") || inReservedDirectory(strings.Trim(object, "/")) {
		return nil, nil
	}
	entry, err := s3a.getObjectEntryRoutedByKey(bucket, s3_constants.NormalizeObjectKey(object))
	if errors.Is(err, filer_pb.ErrNotFound) || err == nil && !isDirectoryMarkerOnly(entry) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	holdsVersion, err := s3a.directoryKeyReadsVersion(bucket, object, versionId, entry)
	if err != nil {
		return nil, err
	}
	if holdsVersion {
		return s3a.getLatestObjectVersion(bucket, object)
	}
	marker := cloneProtoEntry(entry)
	marker.IsDirectory = false
	marker.Attributes.FileMode &^= uint32(os.ModeDir)
	marker.Attributes.FileSize = uint64(len(marker.Content))
	return marker, nil
}

// copyToDirectoryMarker copies source onto a "dir/" key as a PUT of its bytes
// would store them, with the metadata the copy resolved.
func (s3a *S3ApiServer) copyToDirectoryMarker(w http.ResponseWriter, r *http.Request, source *filer_pb.Entry, metadata map[string][]byte, mime, bucket, object string, t time.Time) {
	var data []byte
	size := int64(filer.FileSize(source))
	if len(source.Content) > 0 {
		var err error
		data, err = s3a.decryptInlineContent(source, IsSSECEncrypted(source.Extended), IsSSEKMSEncrypted(source.Extended), IsSSES3EncryptedInternal(source.Extended), r)
		if err != nil {
			glog.Errorf("CopyObjectHandler: read %s/%s source: %v", bucket, object, err)
			s3err.WriteErrorResponse(w, r, s3a.mapCopyErrorToS3Error(err))
			return
		}
	} else if size > 0 {
		reader, err := s3a.openSourcePlaintextReader(r.Context(), source, r.Header, 0, size-1)
		if err == nil {
			data, err = io.ReadAll(reader)
			reader.Close()
		}
		if err != nil || int64(len(data)) != size {
			glog.Errorf("CopyObjectHandler: read %s/%s source: %d of %d bytes: %v", bucket, object, len(data), size, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
	}

	// The marker takes its metadata from these headers, as on a PUT.
	put, commit := withObjectCommit(r.Clone(r.Context()))
	put.ContentLength = int64(len(data))
	for name := range put.Header {
		if hasPrefixFold(name, s3_constants.AmzUserMetaPrefix) || slices.Contains(copyReplaceSystemHeaders, name) {
			delete(put.Header, name)
		}
	}
	for _, name := range []string{"Content-Type", "Content-Md5", s3_constants.AmzStorageClass} {
		put.Header.Del(name)
	}
	tagSet := map[string]string{}
	for key, value := range metadata {
		if tag, found := strings.CutPrefix(key, S3TAG_PREFIX); found {
			tagSet[tag] = string(value)
		} else if hasPrefixFold(key, s3_constants.AmzUserMetaPrefix) || slices.Contains(copyReplaceSystemHeaders, key) || key == s3_constants.AmzStorageClass {
			put.Header[key] = []string{string(value)}
		}
	}
	if mime != "" {
		put.Header.Set("Content-Type", mime)
	}
	// The checksum algorithm is that of the source, unless the copy names one
	// or fips140=only refuses it.
	if algorithm, _, code := detectRequestedChecksumAlgorithm(put); code == s3err.ErrNone && algorithm == ChecksumAlgorithmNone {
		if name := checksumAlgorithmNameFromHeaderName(string(source.Extended[s3_constants.ExtChecksumAlgorithm])); name != "" && !(name == "SHA1" && fips140Enforced()) {
			put.Header.Set(s3_constants.AmzChecksumAlgorithm, name)
		}
	}
	objectLockEnabled, err := s3a.isObjectLockEnabled(bucket)
	if err != nil {
		glog.Errorf("CopyObjectHandler: object lock state for bucket %s: %v", bucket, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	etag, errCode, sseMetadata := s3a.putDirectoryMarker(put, bucket, object, bytes.NewReader(data), tagSet, objectLockEnabled)
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	logTsNs, written := commit.noted()
	s3a.publishObjectEvent(r, s3notification.Event{
		Name: s3notification.EventObjectCreatedCopy, Bucket: bucket, Key: object,
		Size: written, ETag: etag, LogTsNs: logTsNs,
	})
	s3a.setSSEResponseHeaders(w, put, sseMetadata)
	setEtag(w, etag)
	result := copyObjectResult(etag, t, nil)
	result.SetChecksum(sseMetadata.ChecksumHeaderName, sseMetadata.ChecksumValue)
	result.ChecksumType = sseMetadata.ChecksumType
	writeSuccessResponseXML(w, r, result)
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
func (s3a *S3ApiServer) copyDirectoryMarkerOntoItself(w http.ResponseWriter, r, dstPolicyReq *http.Request, bucket, object, versionId string, replaceMeta, replaceTagging, requestsEncryption bool, t time.Time) {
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
		if errCode := s3a.recheckCopySourcePolicy(r, bucket, object, versionId, current.Extended, "CopyObjectHandler"); errCode != s3err.ErrNone {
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
		size = int64(max(filer.FileSize(updated), uint64(len(updated.Content))))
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
	setCopySourceVersionId(w, versionId)
	setEtag(w, etag)
	s3a.addSSEResponseHeadersFromEntry(w, r, copied, s3a.detectPrimarySSEType(copied))
	writeSuccessResponseXML(w, r, copyObjectResult(etag, t, copied))
}
