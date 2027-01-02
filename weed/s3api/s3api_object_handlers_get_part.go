package s3api

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

const (
	multipartUploadStatusInProgress = "IN_PROGRESS"
	multipartUploadStatusCompleted  = "COMPLETED"
)

// GetPartHandler reads one part of a multipart upload: the latest attempt of
// an open upload's part, or the bytes that part became in the object a
// completed upload assembled.
// https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetPart.html
func (s3a *S3ApiServer) GetPartHandler(w http.ResponseWriter, r *http.Request) {
	bucket, object := s3_constants.GetBucketAndObject(r)
	if errCode := s3a.checkBucket(r, bucket); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}

	query := r.URL.Query()
	partNumber, err := strconv.Atoi(query.Get("partNumber"))
	if err != nil || partNumber < 1 || partNumber > s3_constants.MaxS3MultipartParts {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}
	// GetPart decrypts SSE-S3/SSE-KMS parts on its own and never takes SSE-C
	if r.Header.Get(s3_constants.AmzServerSideEncryption) != "" {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidArgument)
		return
	}
	if r.Header.Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm) != "" {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	if _, _, ok := requestedByteRange(r.Header.Get("Range"), 0); !ok {
		r.Header.Del("Range")
	}

	uploadID := query.Get("uploadId")
	if s3a.checkUploadId(object, uploadID) != nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchUpload)
		return
	}

	uploadEntry, err := s3a.uploadFiler(bucket, object).getEntry(s3a.genUploadsFolder(bucket), uploadID)
	if err != nil && !isFilerNotFound(err) {
		glog.Errorf("GetPart %s/%s upload %s: %v", bucket, object, uploadID, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if isMultipartUploadEntry(uploadEntry) {
		s3a.getOpenUploadPart(w, r, bucket, object, uploadID, partNumber, uploadEntry)
		return
	}
	s3a.getCompletedUploadPart(w, r, bucket, object, uploadID, partNumber)
}

func (s3a *S3ApiServer) getOpenUploadPart(w http.ResponseWriter, r *http.Request, bucket, object, uploadID string, partNumber int, uploadEntry *filer_pb.Entry) {
	if errCode := s3a.checkIncompleteUploadGrant(r, bucket, object, uploadEntry.Extended); errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	part, err := s3a.latestPartAttempt(bucket, object, uploadID, partNumber)
	if err != nil {
		if isFilerNotFound(err) {
			s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchUpload)
			return
		}
		glog.Errorf("GetPart %s/%s upload %s part %d: %v", bucket, object, uploadID, partNumber, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if part == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchPart)
		return
	}
	sseType := s3a.detectPrimarySSEType(part)
	if sseType == s3_constants.SSETypeC {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}
	w.Header().Set(s3_constants.AmzMultipartUploadStatus, multipartUploadStatusInProgress)
	setEtag(w, getEtagFromEntry(part))
	// setResponseHeaders knows the parts of a completed object only, but a whole
	// open part is exactly what its stored checksum covers.
	if r.Header.Get("Range") == "" && asksForChecksum(r) {
		if name, value := part.Extended[s3_constants.ExtChecksumAlgorithm], part.Extended[s3_constants.ExtChecksumValue]; len(name) > 0 && len(value) > 0 {
			w.Header().Set(string(name), string(value))
		}
	}
	s3a.streamPart(w, r, part, sseType, bucket, object, "")
}

func (s3a *S3ApiServer) getCompletedUploadPart(w http.ResponseWriter, r *http.Request, bucket, object, uploadID string, partNumber int) {
	entry, err := s3a.uploadCompleted(bucket, uploadID, object)
	if err != nil {
		glog.Errorf("GetPart %s/%s upload %s completed check: %v", bucket, object, uploadID, err)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	if entry == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchUpload)
		return
	}

	versionId := string(entry.Extended[s3_constants.ExtVersionIdKey])
	if versionId == "" {
		// An object from before versioning is the null version, current or not.
		versioned, err := s3a.isVersioningConfigured(bucket)
		if err != nil {
			glog.Errorf("GetPart %s/%s upload %s versioning: %v", bucket, object, uploadID, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
			return
		}
		if versioned {
			versionId = "null"
		}
	}
	errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, string(s3_constants.ACTION_READ), entry.Extended, "GetPartHandler")
	if errCode == s3err.ErrNone && versionId != "" {
		errCode = s3a.checkVersionReadGrant(r, bucket, object, versionId, entry.Extended)
	}
	if errCode != s3err.ErrNone {
		s3err.WriteErrorResponse(w, r, errCode)
		return
	}
	// The request names an upload, and with it the version it became.
	recordServedObjectEntry(r, bucket, object, s3_constants.ACTION_READ, entry.Extended)

	sseType := s3a.detectPrimarySSEType(entry)
	if sseType == s3_constants.SSETypeC {
		s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
		return
	}

	// Without recorded boundaries the part cannot be told apart from its
	// neighbours, and guessing one chunk per part would serve the wrong bytes.
	_, partInfo, _ := s3a.getMultipartInfo(entry, partNumber)
	if partInfo == nil {
		s3err.WriteErrorResponse(w, r, s3err.ErrNoSuchPart)
		return
	}
	if partInfo.EndChunk == partInfo.StartChunk && partInfo.EndOffset <= partInfo.StartOffset {
		if r.Header.Get("Range") != "" {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRange)
			return
		}
		if versionId != "" {
			w.Header().Set("x-amz-version-id", versionId)
		}
		w.Header().Set(s3_constants.AmzMultipartUploadStatus, multipartUploadStatusCompleted)
		setEtag(w, partInfo.ETag)
		if partInfo.Checksum != "" && asksForChecksum(r) {
			w.Header().Set(string(entry.Extended[s3_constants.ExtChecksumAlgorithm]), partInfo.Checksum)
			setChecksumType(w, entry)
		}
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}
	partStart, partEnd, ok := partRange(partInfo, entry.Chunks)
	if !ok {
		glog.Errorf("GetPart %s/%s upload %s: part %d boundary out of range", bucket, object, uploadID, partNumber)
		s3err.WriteErrorResponse(w, r, s3err.ErrInternalError)
		return
	}
	readStart, readEnd := partStart, partEnd
	clientRange := r.Header.Get("Range")
	if clientRange != "" {
		if readStart, readEnd, err = adjustRangeForPart(partStart, partEnd, clientRange); err != nil {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRange)
			return
		}
	}
	r.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", readStart, readEnd))

	if versionId != "" {
		w.Header().Set("x-amz-version-id", versionId)
	}
	w.Header().Set(s3_constants.AmzMultipartUploadStatus, multipartUploadStatusCompleted)
	setEtag(w, partInfo.ETag)
	pw := &partRangeWriter{
		ResponseWriter: w,
		ranged:         clientRange != "",
		contentRange:   fmt.Sprintf("bytes %d-%d/%d", readStart-partStart, readEnd-partStart, partEnd-partStart+1),
		checksum:       string(entry.Extended[s3_constants.ExtChecksumAlgorithm]),
	}
	s3a.streamPart(pw, r, entry, sseType, bucket, object, versionId)
}

func (s3a *S3ApiServer) streamPart(w http.ResponseWriter, r *http.Request, entry *filer_pb.Entry, sseType, bucket, object, versionId string) {
	if err := s3a.streamFromVolumeServersWithSSE(w, r, entry, sseType, bucket, object, versionId); err != nil {
		if streamCanceled(r.Context(), err) {
			logCanceledStream(r, "GetPartHandler", bucket, object, err)
		} else {
			glog.Errorf("GetPart %s/%s: %v", bucket, object, err)
		}
		writeStreamErrorResponse(w, r, err)
	}
}

// latestPartAttempt returns the newest stored attempt of an open upload's
// part, or nil when that part number was never uploaded.
func (s3a *S3ApiServer) latestPartAttempt(bucket, object, uploadID string, partNumber int) (*filer_pb.Entry, error) {
	input := &s3.ListPartsInput{
		Bucket:   aws.String(bucket),
		Key:      aws.String(object),
		UploadId: aws.String(uploadID),
		MaxParts: aws.Int64(1),
	}
	var latest *filer_pb.Entry
	// "%04d" also prefixes the five-digit part number 10000 under part 1000
	name := fmt.Sprintf("%04d", partNumber)
	_, err := s3a.scanPartAttempts(input, name, name, func(n int) bool { return n == partNumber }, func(_ int, entry *filer_pb.Entry) bool {
		if latest == nil || compareLatestPartAttempt(entry, latest) < 0 {
			latest = entry
		}
		return false
	})
	return latest, err
}

// checkIncompleteUploadGrant enforces s3:GetIncompleteUpload, which AWS
// requires on top of the read grant before a part of an open upload is served.
// Conditions on tags are decided on those of the upload, for both grants.
func (s3a *S3ApiServer) checkIncompleteUploadGrant(r *http.Request, bucket, object string, upload map[string][]byte) s3err.ErrorCode {
	if errCode := s3a.recheckPolicyWithObjectEntry(r, bucket, object, string(s3_constants.ACTION_READ), upload, "GetPartHandler"); errCode != s3err.ErrNone {
		return errCode
	}
	if errCode := s3a.checkFurtherGrant(r, bucket, object, s3_constants.ACTION_GET_INCOMPLETE_UPLOAD, upload); errCode != s3err.ErrNone {
		return errCode
	}
	return s3a.recheckPolicyWithObjectEntry(r, bucket, object, s3_constants.ACTION_GET_INCOMPLETE_UPLOAD, upload, "GetPartHandler")
}

// partRangeWriter answers a read of a completed upload's part the way GetPart
// does: byte positions count from the part's start, and a read of the whole
// part is a 200 rather than the object range it was served as. The part's
// checksum covers the whole part only.
type partRangeWriter struct {
	http.ResponseWriter
	ranged       bool
	contentRange string
	checksum     string // the name of its header
}

func (p *partRangeWriter) WriteHeader(code int) {
	if code == http.StatusPartialContent {
		if p.ranged {
			p.Header().Set("Content-Range", p.contentRange)
			p.Header().Del(p.checksum)
			p.Header().Del(s3_constants.AmzChecksumType)
		} else {
			p.Header().Del("Content-Range")
			code = http.StatusOK
		}
	}
	p.ResponseWriter.WriteHeader(code)
}

func (p *partRangeWriter) Unwrap() http.ResponseWriter {
	return p.ResponseWriter
}
