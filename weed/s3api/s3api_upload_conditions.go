package s3api

import (
	"context"
	"maps"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// uploadHeaders are headers with settings of an object that CreateMultipartUpload has, and
// the parts and the completion of the upload do not. Policies for s3:PutObject can have
// conditions on them, and that action covers all of these requests. So they are judged by
// the headers that the upload was created with, as on AWS.
var uploadHeaders = []string{
	s3_constants.AmzCannedAcl,
	s3_constants.AmzAclFullControl,
	s3_constants.AmzAclRead,
	s3_constants.AmzAclReadAcp,
	s3_constants.AmzAclWrite,
	s3_constants.AmzAclWriteAcp,
	s3_constants.AmzServerSideEncryption,
	s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
	s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
	s3_constants.AmzStorageClass,
	s3_constants.AmzObjectTagging,
	s3_constants.AmzObjectLockMode,
	s3_constants.AmzObjectLockRetainUntilDate,
	s3_constants.AmzObjectLockLegalHold,
	"X-Amz-Website-Redirect-Location",
}

// encodeUploadHeaders returns the uploadHeaders and the metadata in h as the upload keeps
// them. It is empty without any.
func encodeUploadHeaders(h http.Header) string {
	kept := make(url.Values)
	for _, name := range uploadHeaders {
		if values := h.Values(name); len(values) > 0 {
			kept[name] = values
		}
	}
	for name, values := range h {
		if hasPrefixFold(name, s3_constants.AmzUserMetaPrefix) {
			kept[name] = values
		}
	}
	return kept.Encode()
}

// uploadConditions returns the values that the headers of its creation give an upload in the
// conditions of policies, or nil if neither the upload nor the object it committed is found.
func (s3a *S3ApiServer) uploadConditions(bucket, object, uploadID string) map[string][]string {
	entry, err := s3a.uploadFiler(bucket, object).getEntry(s3a.genUploadsFolder(bucket), uploadID)
	if isFilerNotFound(err) {
		// A completion is sent again when its answer is lost. The upload is
		// gone by then, but the current object may be the one it committed,
		// which keeps what the upload was created with.
		entry, err = s3a.resolveObjectEntry(bucket, object, "")
		if entry != nil && string(entry.Extended[s3_constants.SeaweedFSUploadId]) != uploadID {
			return nil
		}
	}
	if err != nil || entry == nil {
		return nil
	}
	return uploadEntryConditions(entry, uploadID)
}

// uploadCreationTime is when the upload was created. Its id has the time, and so has the
// object that it became, whose own creation time is that of the completion.
func uploadCreationTime(entry *filer_pb.Entry, uploadID string) time.Time {
	if _, suffix, ok := strings.Cut(uploadID, "_"); ok {
		if id, err := uuid.Parse(suffix); err == nil && id.Version() == 7 {
			return time.Unix(id.Time().UnixTime())
		}
	}
	return time.Unix(entry.Attributes.GetCrtime(), 0)
}

func uploadEntryConditions(entry *filer_pb.Entry, uploadID string) map[string][]string {
	headers, err := url.ParseQuery(string(entry.Extended[s3_constants.SeaweedFSUploadHeaders]))
	if err != nil {
		glog.Errorf("headers of the upload %s: %v", entry.Name, err)
	}
	if headers.Get(s3_constants.AmzServerSideEncryption) == "" {
		// The default of the bucket, or the upload is from an earlier version.
		if _, ok := entry.Extended[s3_constants.SeaweedFSSSEKMSKeyID]; ok {
			headers.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmKMS)
		} else if _, ok := entry.Extended[s3_constants.SeaweedFSSSES3Encryption]; ok {
			headers.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
		}
	}
	// An upload from an earlier version has its metadata here only. That of the object it
	// became can be from a later copy of the object onto itself.
	if _, committed := entry.Extended[s3_constants.SeaweedFSUploadId]; !committed {
		for key, value := range entry.Extended {
			if hasPrefixFold(key, s3_constants.AmzUserMetaPrefix) && !headers.Has(key) {
				headers.Set(key, string(value))
			}
		}
	}
	// as of then: what is left of a retention gets less with every day
	ctx := policy_engine.WithRequestTime(context.Background(), uploadCreationTime(entry, uploadID))
	creation, err := http.NewRequestWithContext(ctx, http.MethodPost, "/?uploads=", nil)
	if err != nil {
		return nil
	}
	creation.Header = http.Header(headers)
	conditions := policy_engine.RequestConditionValues(creation)
	maps.DeleteFunc(conditions, func(key string, _ []string) bool {
		// The others are about the request itself, such as its time and method.
		return !strings.HasPrefix(key, "s3:x-amz-") && !strings.HasPrefix(key, "s3:object-lock-") &&
			!strings.HasPrefix(key, policy_engine.RequestObjectTagPrefix) && key != policy_engine.RequestObjectTagKeys
	})
	return conditions
}

// addUploadConditions adds to the values of a request that adds a part to an upload, or
// completes it, those of the upload.
func addUploadConditions(values map[string][]string, r *http.Request, s3Action, bucket, object string, lookup func(bucket, object, uploadID string) map[string][]string) {
	uploadID := r.URL.Query().Get("uploadId")
	if lookup == nil || uploadID == "" || !policy_engine.IsMultipartContinuationAction(s3Action) {
		return
	}
	maps.Copy(values, lookup(bucket, object, uploadID))
}
