package s3api

import (
	"cmp"
	"container/heap"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"math"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"

	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

const (
	multipartExt     = ".part"
	multiPartMinSize = 5 * 1024 * 1024
)

type InitiateMultipartUploadResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ InitiateMultipartUploadResult"`
	s3.CreateMultipartUploadOutput

	// Checksum fields — returned as HTTP response headers, not in the XML body
	ChecksumAlgorithm string `xml:"-"`
	ChecksumType      string `xml:"-"`

	SSE SSEResponseMetadata `xml:"-"`
}

// getRequestScheme determines the URL scheme (http or https) from the request
// Checks X-Forwarded-Proto header first (for proxies), then TLS state
func getRequestScheme(r *http.Request) string {
	// Several proxies may each have added theirs, the first is the client's.
	proto, _, _ := strings.Cut(r.Header.Get("X-Forwarded-Proto"), ",")
	if proto = strings.ToLower(strings.TrimSpace(proto)); proto == "http" || proto == "https" {
		return proto
	}
	// Check if connection is TLS
	if r.TLS != nil {
		return "https"
	}
	return "http"
}

func (s3a *S3ApiServer) createMultipartUpload(r *http.Request, input *s3.CreateMultipartUploadInput) (output *InitiateMultipartUploadResult, code s3err.ErrorCode) {

	glog.V(2).Infof("createMultipartUpload input %v", input)

	// as the policies have seen them, with an ACL that is in the signed query
	policyRequest, errCode := putObjectACLPolicyRequest(r, s3_constants.ACTION_WRITE, *input.Bucket, *input.Key)
	if errCode != s3err.ErrNone {
		return nil, errCode
	}
	headers := encodeUploadHeaders(policyRequest.Header)
	uploadIdString := s3a.generateUploadID(*input.Key)

	// a time-ordered uuid keeps uploads of one key in initiation order
	uploadIdString = uploadIdString + "_" + strings.ReplaceAll(uuid.Must(uuid.NewV7()).String(), "-", "")

	// Validate checksum algorithm before creating the upload directory
	checksumAlgo, checksumHeaderName, checksumErrCode := detectRequestedChecksumAlgorithm(r)
	if checksumErrCode != s3err.ErrNone {
		return nil, checksumErrCode
	}

	// Resolve and validate the requested checksum type (x-amz-checksum-type)
	// against the algorithm so CompleteMultipartUpload knows whether to produce a
	// COMPOSITE or FULL_OBJECT checksum.
	checksumType := ""
	if checksumHeaderName != "" {
		resolvedType, typeErr := resolveMultipartChecksumType(checksumAlgo, r.Header.Get(s3_constants.AmzChecksumType))
		if typeErr != nil {
			glog.Warningf("createMultipartUpload: %v", typeErr)
			return nil, s3err.ErrInvalidRequest
		}
		checksumType = resolvedType
	}

	encryptionConfig, err := s3a.prepareMultipartEncryptionConfig(r, *input.Bucket, uploadIdString)
	if err != nil {
		_, errorCode := handleMultipartError("prepare encryption configuration", err, MapKMSErrorToS3Error(err))
		return nil, errorCode
	}
	if encryptionConfig.IsSSEKMS && !hasSSECHeaders(r.Header) {
		if errCode := checkMultipartKMSKey(*input.Bucket, *input.Key, encryptionConfig); errCode != s3err.ErrNone {
			return nil, errCode
		}
	}

	if err := s3a.uploadFiler(*input.Bucket, *input.Key).mkdir(s3a.genUploadsFolder(*input.Bucket), uploadIdString, func(entry *filer_pb.Entry) {
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended[s3_constants.ExtMultipartObjectKey] = []byte(*input.Key)
		if headers != "" {
			entry.Extended[s3_constants.SeaweedFSUploadHeaders] = []byte(headers)
		}
		// Set object owner for multipart upload
		amzAccountId := r.Header.Get(s3_constants.AmzAccountId)
		if amzAccountId != "" {
			entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(amzAccountId)
		}

		for k, v := range input.Metadata {
			entry.Extended[k] = []byte(*v)
		}
		if input.ContentType != nil {
			entry.Attributes.Mime = *input.ContentType
		}
		applyPutObjectACL(r, entry)
		// the ACL may have made the bucket's owner the owner of the object
		if amzAccountId != "" {
			entry.Extended[s3_constants.ExtMultipartInitiator] = []byte(amzAccountId)
		}
		entry.Extended[s3_constants.ExtMultipartFileMode] = []byte(strconv.FormatUint(uint64(s3a.resolveFileMode(r)), 8))
		s3a.applyMultipartEncryptionConfig(entry, encryptionConfig)

		// Store the requested checksum algorithm and type so CompleteMultipartUpload
		// can compute the object checksum from per-part checksums
		if checksumHeaderName != "" {
			entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(checksumHeaderName)
			if checksumType != "" {
				entry.Extended[s3_constants.ExtChecksumType] = []byte(checksumType)
			}
		}

		// Extract and store object lock metadata from request headers
		// This ensures object lock settings from create_multipart_upload are preserved
		if err := s3a.extractObjectLockMetadataFromRequest(r, entry); err != nil {
			glog.Errorf("createMultipartUpload: failed to extract object lock metadata: %v", err)
			// Don't fail the upload - this matches AWS behavior for invalid metadata
		}
		// Completion replaces the bucket's default with the one in force then. It is
		// stored for a gateway of an older version, which takes what the upload has.
		if !hasExplicitRetention(r) && len(entry.Extended[s3_constants.ExtObjectLockModeKey]) > 0 {
			entry.Extended[s3_constants.ExtMultipartDefaultRetention] = []byte("true")
		}
	}); err != nil {
		_, errorCode := handleMultipartError("create multipart upload directory", err, filerErrorToS3Error(err))
		return nil, errorCode
	}

	output = &InitiateMultipartUploadResult{
		CreateMultipartUploadOutput: s3.CreateMultipartUploadOutput{
			Bucket:   input.Bucket,
			Key:      objectKey(input.Key),
			UploadId: aws.String(uploadIdString),
		},
		ChecksumAlgorithm: checksumAlgorithmNameFromHeaderName(checksumHeaderName),
		ChecksumType:      checksumType,
		SSE:               multipartSSEResponseMetadata(r, encryptionConfig),
	}

	return
}

// multipartSSEResponseMetadata reports the encryption an upload was initiated
// with; SSE-C wins over a bucket default, as it does for the parts.
func multipartSSEResponseMetadata(r *http.Request, config *MultipartEncryptionConfig) SSEResponseMetadata {
	switch {
	case hasSSECHeaders(r.Header):
		return SSEResponseMetadata{SSEType: s3_constants.SSETypeC}
	case config == nil:
		return SSEResponseMetadata{}
	case config.IsSSEKMS:
		return SSEResponseMetadata{
			SSEType:           s3_constants.SSETypeKMS,
			KMSKeyID:          config.KMSKeyID,
			BucketKeyEnabled:  config.BucketKeyEnabled,
			EncryptionContext: config.EncryptionContext,
		}
	case config.IsSSES3:
		return SSEResponseMetadata{SSEType: s3_constants.SSETypeS3}
	}
	return SSEResponseMetadata{}
}

type CompleteMultipartUploadResult struct {
	XMLName  xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ CompleteMultipartUploadResult"`
	Location *string  `xml:"Location,omitempty"`
	Bucket   *string  `xml:"Bucket,omitempty"`
	Key      *string  `xml:"Key,omitempty"`
	ETag     *string  `xml:"ETag,omitempty"`

	ChecksumResult
	ChecksumType string `xml:"ChecksumType,omitempty"`

	// VersionId is NOT included in XML body - it should only be in x-amz-version-id HTTP header

	// Store the VersionId internally for setting HTTP header, but don't marshal to XML
	VersionId *string `xml:"-"`

	SSE SSEResponseMetadata `xml:"-"`
}

// copySSEHeadersFromFirstPart copies all SSE-related headers from the first part to the destination entry
// This is critical for detectPrimarySSEType to work correctly and ensures encryption metadata is preserved
func copySSEHeadersFromFirstPart(dst *filer_pb.Entry, firstPart *filer_pb.Entry, context string) {
	if firstPart == nil || firstPart.Extended == nil {
		return
	}

	// Copy ALL SSE-related headers (not just SeaweedFSSSEKMSKey)
	sseKeys := []string{
		// SSE-C headers
		s3_constants.SeaweedFSSSEIV,
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
		// SSE-KMS headers
		s3_constants.SeaweedFSSSEKMSKey,
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
		// SSE-S3 headers
		s3_constants.SeaweedFSSSES3Key,
		// Common SSE header (for SSE-KMS and SSE-S3)
		s3_constants.AmzServerSideEncryption,
	}

	for _, key := range sseKeys {
		if value, exists := firstPart.Extended[key]; exists {
			dst.Extended[key] = value
			glog.V(4).Infof("completeMultipartUpload: copied SSE header %s from first part (%s)", key, context)
		}
	}
}

type multipartPartBoundary struct {
	PartNumber int    `json:"part"`
	StartChunk int    `json:"start"`
	EndChunk   int    `json:"end"`
	ETag       string `json:"etag"`
	// Byte offsets of the part; the chunk indexes above stop matching once
	// the chunk list is folded into manifest chunks.
	StartOffset int64 `json:"startOffset,omitempty"`
	EndOffset   int64 `json:"endOffset,omitempty"` // exclusive
	// The part's checksum, in the object's checksum algorithm.
	Checksum string `json:"checksum,omitempty"`
}

type multipartSSES3Info struct {
	keyData []byte
	key     *SSES3Key
	baseIV  []byte
}

type multipartCompletionState struct {
	deleteEntries      []*filer_pb.Entry
	partEntries        map[int][]*filer_pb.Entry
	pentry             *filer_pb.Entry
	sses3Info          *multipartSSES3Info
	mime               string
	finalParts         []*filer_pb.FileChunk
	offset             int64
	partBoundaries     []multipartPartBoundary
	multipartETag      string
	entityWithTtl      bool
	checksumHeaderName string // e.g. "X-Amz-Checksum-Crc32", empty if no checksum
	checksumValue      string // multipart checksum: "base64-N" (COMPOSITE) or "base64" (FULL_OBJECT)
	checksumType       string // s3_constants.ChecksumType* (COMPOSITE or FULL_OBJECT)

	newManifestChunks       []*filer_pb.FileChunk // blobs folded for finalParts; orphans until the entry commits
	manifestsReferenced     bool                  // failed rollback left an entry holding newManifestChunks
	supersededPartManifests []*filer_pb.FileChunk // part-entry blobs replaced by flattening; deleted after commit
	metadataOnlyCleanup     bool                  // deleteEntries share chunks with the live object; keep their data
	uploadDirRemoved        bool                  // the finalize transaction already removed .uploads/<uploadId>
	unrequestedParts        []*filer_pb.Entry     // part entries the request does not name; freed once the object commits
	objectDir, objectName   string                // where this completion writes its object (the version file when versioned)
}

func (s3a *S3ApiServer) completeMultipartResult(r *http.Request, input *s3.CompleteMultipartUploadInput, etag string, entry *filer_pb.Entry) *CompleteMultipartUploadResult {
	result := &CompleteMultipartUploadResult{
		Location: aws.String(fmt.Sprintf("%s://%s/%s/%s", getRequestScheme(r), r.Host, url.PathEscape(*input.Bucket), urlPathEscape(*input.Key))),
		Bucket:   input.Bucket,
		ETag:     aws.String(etag),
		Key:      objectKey(input.Key),
		SSE:      s3a.completedObjectSSE(entry),
	}
	if entry != nil && entry.Extended != nil {
		if versionIdBytes, ok := entry.Extended[s3_constants.ExtVersionIdKey]; ok {
			versionId := string(versionIdBytes)
			if versionId != "" && versionId != "null" {
				result.VersionId = aws.String(versionId)
			}
		}
		s3a.setCompletedChecksum(r, result, entry, string(entry.Extended[s3_constants.ExtChecksumAlgorithm]), string(entry.Extended[s3_constants.ExtChecksumValue]))
		result.ChecksumType = string(entry.Extended[s3_constants.ExtChecksumType])
	}
	return result
}

// setCompletedChecksum reports the object's checksum. That of an SSE-C object is
// one of its plaintext, so a request without the key succeeds but is not told it.
func (s3a *S3ApiServer) setCompletedChecksum(r *http.Request, result *CompleteMultipartUploadResult, entry *filer_pb.Entry, headerName, value string) {
	if s3a.checkDirectorySSEAccess(r, entry, s3a.detectPrimarySSEType(entry)) == s3err.ErrNone {
		result.SetChecksum(headerName, value)
	}
}

// completedObjectSSE is the encryption CompleteMultipartUpload reports, read
// from the object entry the way HEAD reads it; AWS sends no SSE-C headers here.
func (s3a *S3ApiServer) completedObjectSSE(entry *filer_pb.Entry) SSEResponseMetadata {
	switch s3a.detectPrimarySSEType(entry) {
	case s3_constants.SSETypeS3:
		return SSEResponseMetadata{SSEType: s3_constants.SSETypeS3}
	case s3_constants.SSETypeKMS:
		sse := SSEResponseMetadata{SSEType: s3_constants.SSETypeKMS}
		if key, err := DeserializeSSEKMSMetadata(entry.Extended[s3_constants.SeaweedFSSSEKMSKey]); err == nil {
			sse.KMSKeyID, sse.BucketKeyEnabled = key.KeyID, key.BucketKeyEnabled
		}
		return sse
	}
	return SSEResponseMetadata{}
}

func extractMultipartSSES3Info(entry *filer_pb.Entry) (*multipartSSES3Info, error) {
	if entry == nil || entry.Extended == nil {
		return nil, nil
	}
	if encryptionType := string(entry.Extended[s3_constants.SeaweedFSSSES3Encryption]); encryptionType != s3_constants.SSEAlgorithmAES256 {
		return nil, nil
	}

	baseIVEncoded := entry.Extended[s3_constants.SeaweedFSSSES3BaseIV]
	if len(baseIVEncoded) == 0 {
		return nil, fmt.Errorf("missing SSE-S3 multipart base IV")
	}
	baseIV, err := base64.StdEncoding.DecodeString(string(baseIVEncoded))
	if err != nil {
		return nil, fmt.Errorf("decode SSE-S3 multipart base IV: %w", err)
	}
	if len(baseIV) != s3_constants.AESBlockSize {
		return nil, fmt.Errorf("invalid SSE-S3 multipart base IV length %d", len(baseIV))
	}

	keyDataEncoded := entry.Extended[s3_constants.SeaweedFSSSES3KeyData]
	if len(keyDataEncoded) == 0 {
		return nil, fmt.Errorf("missing SSE-S3 multipart key data")
	}
	keyData, err := base64.StdEncoding.DecodeString(string(keyDataEncoded))
	if err != nil {
		return nil, fmt.Errorf("decode SSE-S3 multipart key data: %w", err)
	}

	key, err := DeserializeSSES3Metadata(keyData, GetSSES3KeyManager())
	if err != nil {
		return nil, fmt.Errorf("deserialize SSE-S3 multipart key data: %w", err)
	}

	return &multipartSSES3Info{
		keyData: keyData,
		key:     key,
		baseIV:  baseIV,
	}, nil
}

func completedMultipartChunk(chunk *filer_pb.FileChunk, offset int64, sses3Info *multipartSSES3Info) (*filer_pb.FileChunk, error) {
	finalChunk := &filer_pb.FileChunk{
		FileId:       chunk.GetFileIdString(),
		Offset:       offset,
		Size:         chunk.Size,
		ModifiedTsNs: chunk.ModifiedTsNs,
		CipherKey:    chunk.CipherKey,
		ETag:         chunk.ETag,
		IsCompressed: chunk.IsCompressed,
		SseType:      chunk.SseType,
		SseMetadata:  chunk.SseMetadata,
	}

	if sses3Info == nil {
		return finalChunk, nil
	}
	if finalChunk.GetSseType() != filer_pb.SSEType_NONE && finalChunk.GetSseType() != filer_pb.SSEType_SSE_S3 {
		return finalChunk, nil
	}
	// Trust existing per-chunk SSE-S3 metadata: if the part went through
	// putToFiler's chunk loop with a non-nil sseS3Key it carries an offset
	// derived IV that we cannot recover from the upload-entry alone. We do
	// not validate that the embedded IV equals calculateIVWithOffset(baseIV,
	// chunk.Offset); only completely missing metadata is backfilled. This
	// keeps healthy parts untouched and limits backfill to the cases that
	// caused #8908.
	if finalChunk.GetSseType() == filer_pb.SSEType_SSE_S3 && len(finalChunk.GetSseMetadata()) > 0 {
		return finalChunk, nil
	}

	// Only parts written before each part got its own random IV can lack the
	// metadata. Those were encrypted from offset 0 at the upload's base IV, so
	// a chunk's IV is CalculateIVWithOffset(baseIV, chunk.Offset_part_local),
	// with no partNumber term. Parts written since always carry per-chunk
	// metadata (putToFiler's chunk loop) and return above.
	chunkKey := s3_sse.SSES3ChunkKey(sses3Info.key, sses3Info.baseIV, chunk.GetOffset())
	if err := s3_sse.StampChunkSSES3(finalChunk, chunkKey); err != nil {
		return nil, fmt.Errorf("serialize SSE-S3 chunk metadata for %s: %w", chunk.GetFileIdString(), err)
	}
	return finalChunk, nil
}

// applyMultipartSSES3HeadersFromUploadEntry writes the canonical object-level
// SSE-S3 attributes (SeaweedFSSSES3Key / X-Amz-Server-Side-Encryption) onto a
// completed multipart entry when they are missing. detectPrimarySSEType uses
// the object-level X-Amz-Server-Side-Encryption header to recognize SSE-S3 on
// inline / small-object reads, and IsSSES3EncryptedInternal requires both keys
// to consider an object encrypted at all. Without this, an object whose first
// part lacked the canonical attributes (e.g. a part written through a path
// that did not set them) would be served as unencrypted on GET.
func applyMultipartSSES3HeadersFromUploadEntry(dst *filer_pb.Entry, sses3Info *multipartSSES3Info) {
	if dst == nil || sses3Info == nil {
		return
	}
	if dst.Extended == nil {
		dst.Extended = make(map[string][]byte)
	}
	if _, exists := dst.Extended[s3_constants.SeaweedFSSSES3Key]; !exists {
		dst.Extended[s3_constants.SeaweedFSSSES3Key] = sses3Info.keyData
	}
	if _, exists := dst.Extended[s3_constants.AmzServerSideEncryption]; !exists {
		dst.Extended[s3_constants.AmzServerSideEncryption] = []byte(s3_constants.SSEAlgorithmAES256)
	}
}

// uploadListPageSize is how many entries one listing of an upload directory
// asks for.
const uploadListPageSize = s3_constants.MaxS3MultipartParts + 1

// listUploadEntries returns every entry of an upload directory, one page at a
// time. Each UploadPart and UploadPartCopy attempt is an entry of its own, so a
// directory can hold more entries than the upload has parts, and one listing
// capped at the part limit would leave the parts that sort last out. An error
// is returned with the entries listed before it.
func (s3a *S3ApiServer) listUploadEntries(bucket, object, uploadDirectory string) ([]*filer_pb.Entry, error) {
	upload := s3a.uploadFiler(bucket, object)
	var all []*filer_pb.Entry
	startFrom := ""
	for {
		entries, isLast, err := upload.list(uploadDirectory, "", startFrom, false, uploadListPageSize)
		if err != nil {
			return all, err
		}
		all = append(all, entries...)
		if isLast || len(entries) == 0 || entries[len(entries)-1].Name == startFrom {
			return all, nil
		}
		startFrom = entries[len(entries)-1].Name
	}
}

type completedPartAttempt struct {
	partNumber int
	etag       string
}

func (s3a *S3ApiServer) prepareMultipartCompletionState(r *http.Request, input *s3.CompleteMultipartUploadInput, parts *CompleteMultipartUpload, uploadDirectory, entryName, dirName string, completedPartNumbers []int, completedPartMap map[int][]string, unmatched map[completedPartAttempt]bool, maxPartNo int) (*multipartCompletionState, *CompleteMultipartUploadResult, s3err.ErrorCode) {
	if output, committed := s3a.committedCompletion(r, input); output != nil {
		parentCtx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
		defer cancel()
		if err := s3a.ensureObjectParent(parentCtx, *input.Bucket, dirName); err != nil {
			glog.Errorf("completeMultipartUpload %s/%s: committed object's directory %s is missing: %v", *input.Bucket, *input.Key, dirName, err)
			return nil, nil, s3err.ErrInternalError
		}
		cleanupEntries, cleanupErr := s3a.listUploadEntries(*input.Bucket, *input.Key, uploadDirectory)
		if cleanupErr != nil && !errors.Is(cleanupErr, filer_pb.ErrNotFound) {
			glog.Warningf("completeMultipartUpload: failed to list stale upload directory %s for cleanup: %v", uploadDirectory, cleanupErr)
		}
		if output.VersionId != nil {
			dirName = s3a.toFilerPath(*input.Bucket, *input.Key+s3_constants.VersionsFolder)
			entryName = s3a.getVersionFileName(*output.VersionId)
		}
		uploadRemoved := errors.Is(cleanupErr, filer_pb.ErrNotFound)
		var selected map[int][]*filer_pb.Entry
		if !uploadRemoved && s3a.objectWriteOwner(*input.Bucket, *input.Key) != "" {
			if cleanupErr != nil {
				uploadRemoved = true
			} else if len(cleanupEntries) > 0 {
				var ok bool
				selected, _, ok = s3a.matchCommittedPartEntries(r.Context(), committed, cleanupEntries)
				if !ok {
					// Could not resolve committed manifests to identify unused attempts;
					// leave the upload directory intact rather than stripping it metadata-only.
					uploadRemoved = true
				}
			}
		}
		return &multipartCompletionState{
			objectDir:           dirName,
			objectName:          entryName,
			finalParts:          committed.Chunks,
			partEntries:         selected,
			deleteEntries:       cleanupEntries,
			metadataOnlyCleanup: true,
			uploadDirRemoved:    uploadRemoved,
		}, output, s3err.ErrNone
	}
	if errCode := s3a.recheckTagConditionedPolicyWithLookup(r, *input.Bucket, *input.Key, "", string(s3_constants.ACTION_WRITE), "CompleteMultipartUploadHandler"); errCode != s3err.ErrNone {
		return nil, nil, errCode
	}

	entries, err := s3a.listUploadEntries(*input.Bucket, *input.Key, uploadDirectory)
	if err != nil {
		glog.Errorf("completeMultipartUpload %s %s error: %v", *input.Bucket, *input.UploadId, err)
		if isFilerNotFound(err) {
			if output, code := s3a.resumeCommittedObject(r, input, dirName, entryName, false); code != s3err.ErrNoSuchUpload {
				return &multipartCompletionState{metadataOnlyCleanup: true, uploadDirRemoved: true}, output, code
			}
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedNoSuchUpload).Inc()
			return nil, nil, s3err.ErrNoSuchUpload
		}
		// a store error must not read as "upload gone": the client would drop a fully-uploaded object
		return nil, nil, s3err.ErrInternalError
	}
	if len(entries) == 0 {
		if output, code := s3a.resumeCommittedObject(r, input, dirName, entryName, true); code != s3err.ErrNoSuchUpload {
			return &multipartCompletionState{metadataOnlyCleanup: true, uploadDirRemoved: s3a.objectWriteOwner(*input.Bucket, *input.Key) != ""}, output, code
		}
		stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedNoSuchUpload).Inc()
		return nil, nil, s3err.ErrNoSuchUpload
	}

	pentry, err := s3a.uploadFiler(*input.Bucket, *input.Key).getEntry(s3a.genUploadsFolder(*input.Bucket), *input.UploadId)
	if err != nil {
		glog.Errorf("completeMultipartUpload %s %s error: %v", *input.Bucket, *input.UploadId, err)
		if errors.Is(err, filer_pb.ErrNotFound) {
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedNoSuchUpload).Inc()
			return nil, nil, s3err.ErrNoSuchUpload
		}
		return nil, nil, s3err.ErrInternalError
	}
	// only createMultipartUpload stamps the key; a directory a part write left behind is not an upload
	if !isMultipartUploadEntry(pentry) {
		stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedNoSuchUpload).Inc()
		return nil, nil, s3err.ErrNoSuchUpload
	}

	// A failed upload removal on a suspended bucket can leave this upload's
	// null object hidden behind a prior version or delete marker in .versions.
	// Finish removing the upload against that committed object's chunks (even
	// if a late same-ETag UploadPart landed) before retiring the stale pointer.
	if versioningState, vErr := s3a.getVersioningState(*input.Bucket); vErr == nil && versioningState == s3_constants.VersioningSuspended {
		owner := s3a.objectWriteOwner(*input.Bucket, *input.Key)
		if state, res, code, handled := s3a.resumePendingSuspendedUpload(r, input, owner, dirName, entryName, entries); handled {
			return state, res, code
		}
	}

	deleteEntries := make([]*filer_pb.Entry, 0)
	var unrequestedParts []*filer_pb.Entry
	partEntries := make(map[int][]*filer_pb.Entry, len(entries))
	entityTooSmall := false
	entityWithTtl := false
	// The client decides how many attempts are stored and how many ETags it lists:
	// an entry takes one lookup, and no line of the log at the usual levels.
	requested := make(map[completedPartAttempt]bool, len(parts.Parts))
	for _, part := range parts.Parts {
		requested[completedPartAttempt{part.PartNumber, normalizeCompletePartETag(part.ETag)}] = true
	}
	for _, entry := range entries {
		foundEntry := false
		glog.V(4).Infof("completeMultipartUpload part entries %s", entry.Name)
		if entry.IsDirectory || !strings.HasSuffix(entry.Name, multipartExt) {
			continue
		}
		partNumber, parseErr := filer.ParseMultipartPartNumber(entry.Name)
		if parseErr != nil {
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedPartNumber).Inc()
			glog.V(3).Infof("completeMultipartUpload failed to parse partNumber %s:%s", entry.Name, parseErr)
			continue
		}
		if _, ok := completedPartMap[partNumber]; !ok {
			unrequestedParts = append(unrequestedParts, entry)
			continue
		}
		stored := completedPartAttempt{partNumber, normalizeCompletePartETag(getEtagFromEntry(entry))}
		switch {
		case stored.etag == "":
			glog.V(3).Infof("completeMultipartUpload %s has no ETag", entry.Name)
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedEtagInvalid).Inc()
		case !requested[stored]:
			glog.V(3).Infof("completeMultipartUpload %s ETag %s is not listed", entry.Name, stored.etag)
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedEtagMismatch).Inc()
		case filer.FileSize(entry) == 0 && partNumber != maxPartNo:
			glog.V(3).Infof("completeMultipartUpload %s empty part", entry.Name)
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedPartEmpty).Inc()
		default:
			partEntries[partNumber] = append(partEntries[partNumber], entry)
			foundEntry = true
			delete(unmatched, stored)
		}
		if foundEntry {
			if !entityWithTtl && entry.Attributes != nil && entry.Attributes.TtlSec > 0 {
				entityWithTtl = true
			}
			if len(completedPartNumbers) > 1 && partNumber != completedPartNumbers[len(completedPartNumbers)-1] &&
				entry.Attributes.FileSize < multiPartMinSize {
				glog.V(3).Infof("completeMultipartUpload %s part file size less 5mb", entry.Name)
				entityTooSmall = true
			}
		} else {
			deleteEntries = append(deleteEntries, entry)
		}
	}
	if len(unmatched) != 0 {
		glog.Errorf("completeMultipartUpload %s %s: %d listed parts have no entry with their ETag", *input.Bucket, *input.UploadId, len(unmatched))
		return nil, nil, s3err.ErrInvalidPartOrder
	}
	if entityTooSmall {
		stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompleteEntityTooSmall).Inc()
		return nil, nil, s3err.ErrEntityTooSmall
	}

	mime := ""
	if pentry.Attributes != nil {
		mime = pentry.Attributes.Mime
	}
	sses3Info, sses3Err := extractMultipartSSES3Info(pentry)
	if sses3Err != nil {
		glog.Errorf("completeMultipartUpload %s %s SSE-S3 metadata error: %v", *input.Bucket, *input.UploadId, sses3Err)
		return nil, nil, s3err.ErrInternalError
	}
	finalParts := make([]*filer_pb.FileChunk, 0)
	partBoundaries := make([]multipartPartBoundary, 0, len(completedPartNumbers))
	var supersededPartManifests []*filer_pb.FileChunk
	var offset int64

	for _, partNumber := range completedPartNumbers {
		partEntriesByNumber, ok := partEntries[partNumber]
		if !ok {
			glog.Errorf("completeMultipartUpload %s %s: part %d has no entry with a listed ETag", *input.Bucket, *input.UploadId, partNumber)
			stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedPartNotFound).Inc()
			return nil, nil, s3err.ErrInvalidPart
		}
		found := false

		if len(partEntriesByNumber) > 1 {
			sortEntriesByLatestChunk(partEntriesByNumber)
		}
		for _, entry := range partEntriesByNumber {
			if found {
				// A repeated matching ETag can put the selected entry in this list twice.
				if entry.Name != partEntriesByNumber[0].Name {
					deleteEntries = append(deleteEntries, entry)
				}
				stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedPartEntryMismatch).Inc()
				continue
			}

			// a part may carry manifest chunks (the filer folds oversized part
			// copies); the offset rebase below needs flat chunks
			removedManifests, flattenErr := s3a.flattenManifestChunks(r.Context(), entry)
			if flattenErr != nil {
				glog.Errorf("completeMultipartUpload %s %s part %d resolve manifest chunks: %v", *input.Bucket, *input.UploadId, partNumber, flattenErr)
				return nil, nil, manifestResolveErrorCode(flattenErr)
			}
			supersededPartManifests = append(supersededPartManifests, removedManifests...)

			partStartChunk := len(finalParts)
			partStartOffset := offset
			partETag := getEtagFromEntry(entry)

			partSize := filer.FileSize(entry)
			if partSize > uint64(math.MaxInt64-offset) {
				return nil, nil, s3err.ErrEntityTooLarge
			}
			for _, chunk := range entry.GetChunks() {
				if chunk.Offset < 0 || uint64(chunk.Offset) > partSize || chunk.Size > partSize-uint64(chunk.Offset) {
					return nil, nil, s3err.ErrInternalError
				}
				// Keep part-local offsets for encryption metadata derivation;
				// only the destination chunk's position is translated.
				finalChunk, chunkErr := completedMultipartChunk(chunk, partStartOffset+chunk.Offset, sses3Info)
				if chunkErr != nil {
					glog.Errorf("completeMultipartUpload %s %s SSE-S3 chunk metadata error: %v", *input.Bucket, *input.UploadId, chunkErr)
					return nil, nil, s3err.ErrInternalError
				}
				finalParts = append(finalParts, finalChunk)
			}
			offset = partStartOffset + int64(partSize)

			partEndChunk := len(finalParts)
			partBoundaries = append(partBoundaries, multipartPartBoundary{
				PartNumber:  partNumber,
				StartChunk:  partStartChunk,
				EndChunk:    partEndChunk,
				ETag:        partETag,
				StartOffset: partStartOffset,
				EndOffset:   offset,
			})

			found = true
		}
	}
	if value := lookupHeaderOrQuery(r, parseRequestQuery(r), s3_constants.AmzMpObjectSize); value != "" {
		if size, err := strconv.ParseInt(value, 10, 64); err != nil || size != offset {
			return nil, nil, s3err.ErrInvalidRequest
		}
	}
	// GET refuses a non-empty object with no chunks, so a layout of holes only
	// must not commit.
	if len(finalParts) == 0 && offset > 0 {
		glog.Warningf("completeMultipartUpload %s %s parts hold %d bytes of holes and no data", *input.Bucket, *input.UploadId, offset)
		stats.S3HandlerCounter.WithLabelValues(stats.ErrorCompletedPartEmpty).Inc()
		return nil, nil, s3err.ErrInvalidPart
	}

	// Compute the object checksum from per-part checksums if the upload was
	// initiated with a checksum algorithm (stored in the upload dir entry).
	// The checksum type (COMPOSITE or FULL_OBJECT) is resolved from the
	// x-amz-checksum-type header captured at CreateMultipartUpload
	checksumHeaderName := ""
	checksumType := ""
	checksumValue := ""
	if pentry.Extended != nil {
		if algoName, ok := pentry.Extended[s3_constants.ExtChecksumAlgorithm]; ok {
			checksumHeaderName = string(algoName)
		}
	}
	if checksumHeaderName != "" {
		algo := checksumAlgorithmFromHeaderName(checksumHeaderName)
		if algo.refusedByFips140() {
			return nil, nil, s3err.ErrNotImplemented
		}
		requestedType := ""
		if pentry.Extended != nil {
			requestedType = string(pentry.Extended[s3_constants.ExtChecksumType])
		}
		resolvedType, typeErr := resolveMultipartChecksumType(algo, requestedType)
		if typeErr != nil {
			glog.Errorf("completeMultipartUpload: %v", typeErr)
			return nil, nil, s3err.ErrInvalidRequest
		}
		query := parseRequestQuery(r)
		if completeType := lookupHeaderOrQuery(r, query, s3_constants.AmzChecksumType); completeType != "" && !strings.EqualFold(completeType, resolvedType) {
			return nil, nil, s3err.ErrBadDigest
		}
		checksumType = resolvedType

		provided := make(map[int]ChecksumResult, len(parts.Parts))
		for _, part := range parts.Parts {
			provided[part.PartNumber] = part.ChecksumResult
		}
		for _, partNumber := range completedPartNumbers {
			partChecksums := provided[partNumber]
			providedChecksum := partChecksums.GetChecksum(checksumHeaderName)
			if providedChecksum == "" {
				// COMPOSITE uploads must carry every part checksum in the
				// request; FULL_OBJECT uploads instead carry the whole-object
				// checksum in a request header.
				if checksumType == s3_constants.ChecksumTypeComposite {
					if partChecksums != (ChecksumResult{}) {
						return nil, nil, s3err.ErrBadDigest
					}
					return nil, nil, s3err.ErrInvalidRequest
				}
				continue
			}
			raw, _, decodeErr := decodePartChecksum(partNumber, partEntries[partNumber], checksumHeaderName)
			if decodeErr != nil {
				glog.Errorf("completeMultipartUpload: %v", decodeErr)
				return nil, nil, s3err.ErrInvalidPart
			}
			if providedChecksum != base64.StdEncoding.EncodeToString(raw) {
				return nil, nil, s3err.ErrBadDigest
			}
		}

		var checksumErr error
		if checksumType == s3_constants.ChecksumTypeFullObject {
			checksumValue, checksumErr = computeFullObjectChecksum(checksumHeaderName, partEntries, completedPartNumbers)
		} else {
			checksumValue, checksumErr = computeCompositeChecksum(checksumHeaderName, partEntries, completedPartNumbers)
		}
		if checksumErr != nil {
			glog.Errorf("completeMultipartUpload: %s checksum computation failed: %v", checksumType, checksumErr)
			return nil, nil, s3err.ErrInvalidPart
		}
		if objectChecksum := lookupHeaderOrQuery(r, query, checksumHeaderName); objectChecksum != "" && !matchesObjectChecksum(objectChecksum, checksumValue) {
			return nil, nil, s3err.ErrBadDigest
		}
		// S3 answers the value of another algorithm as one that does not match.
		if hasOtherChecksumValue(r, query, algo) {
			return nil, nil, s3err.ErrBadDigest
		}
	} else if hasUndeclaredChecksum(r, parseRequestQuery(r)) {
		return nil, nil, s3err.ErrInvalidRequest
	} else if value, err := computeFullObjectChecksum(s3_constants.AmzChecksumCRC64NVME, partEntries, completedPartNumbers); err == nil {
		// Parts uploaded without a checksum each got a CRC64NVME (putToFiler);
		// as on S3, the object gets their combination as a FULL_OBJECT checksum.
		// Without one on every part, such as a copied part, it gets none.
		if objectChecksum := lookupHeaderOrQuery(r, parseRequestQuery(r), s3_constants.AmzChecksumCRC64NVME); objectChecksum != "" && objectChecksum != value {
			return nil, nil, s3err.ErrBadDigest
		}
		checksumHeaderName = s3_constants.AmzChecksumCRC64NVME
		checksumType = s3_constants.ChecksumTypeFullObject
		checksumValue = value
	}

	if checksumHeaderName != "" {
		for i := range partBoundaries {
			partNumber := partBoundaries[i].PartNumber
			if raw, _, err := decodePartChecksum(partNumber, partEntries[partNumber], checksumHeaderName); err == nil {
				partBoundaries[i].Checksum = base64.StdEncoding.EncodeToString(raw)
			}
		}
	}

	// Fold after the boundaries captured byte offsets; finalParts is flat
	// here, so anything folded out is newly created.
	finalParts = s3a.manifestizeChunks(dirName+"/"+entryName, *input.Bucket, 0, finalParts)
	newManifestChunks, _ := filer.SeparateManifestChunks(finalParts)

	return &multipartCompletionState{
		deleteEntries:           deleteEntries,
		partEntries:             partEntries,
		pentry:                  pentry,
		sses3Info:               sses3Info,
		mime:                    mime,
		finalParts:              finalParts,
		offset:                  offset,
		partBoundaries:          partBoundaries,
		multipartETag:           calculateMultipartETag(partEntries, completedPartNumbers),
		entityWithTtl:           entityWithTtl,
		checksumHeaderName:      checksumHeaderName,
		checksumValue:           checksumValue,
		checksumType:            checksumType,
		newManifestChunks:       newManifestChunks,
		supersededPartManifests: supersededPartManifests,
		unrequestedParts:        unrequestedParts,
	}, nil, s3err.ErrNone
}

// isUploadOnlyKey reports whether an upload entry key stays off the completed object.
func isUploadOnlyKey(k string) bool {
	return k == s3_constants.ExtMultipartObjectKey || k == s3_constants.ExtMultipartCommitTarget || k == s3_constants.ExtMultipartFileMode || k == s3_constants.ExtMultipartInitiator ||
		k == s3_constants.ExtMultipartDefaultRetention
}

// resolveMultipartFileMode prefers the mode CreateMultipartUpload resolved, so its canned ACL applies.
func (s3a *S3ApiServer) resolveMultipartFileMode(pentry *filer_pb.Entry) uint32 {
	if pentry != nil {
		if raw := pentry.Extended[s3_constants.ExtMultipartFileMode]; len(raw) > 0 {
			if parsed, err := strconv.ParseUint(string(raw), 8, 32); err == nil && parsed != 0 {
				return uint32(parsed)
			}
		}
	}
	if s3a.option.DefaultFileMode != 0 {
		return s3a.option.DefaultFileMode
	}
	return defaultFileMode
}

func (s3a *S3ApiServer) completeMultipartUpload(r *http.Request, input *s3.CompleteMultipartUploadInput, parts *CompleteMultipartUpload) (output *CompleteMultipartUploadResult, code s3err.ErrorCode) {

	glog.V(2).Infof("completeMultipartUpload input %v", input)
	if len(parts.Parts) == 0 {
		return nil, s3err.ErrMalformedXML
	}
	completedPartNumbers := []int{}
	completedPartMap := make(map[int][]string)
	var unmatched map[completedPartAttempt]bool

	maxPartNo := 1
	lastSeenPartNo := 0

	for _, part := range parts.Parts {
		if part.PartNumber < lastSeenPartNo {
			return nil, s3err.ErrInvalidPartOrder
		}
		lastSeenPartNo = part.PartNumber
		if previous, ok := completedPartMap[part.PartNumber]; !ok {
			completedPartNumbers = append(completedPartNumbers, part.PartNumber)
		} else {
			// A resend can name distinct attempts of the same part. Require each
			// to match, and never let one entry be both selected and deleted.
			if unmatched == nil {
				unmatched = make(map[completedPartAttempt]bool)
			}
			if len(previous) == 1 {
				unmatched[completedPartAttempt{part.PartNumber, normalizeCompletePartETag(previous[0])}] = true
			}
			attempt := completedPartAttempt{part.PartNumber, normalizeCompletePartETag(part.ETag)}
			if unmatched[attempt] {
				return nil, s3err.ErrInvalidPartOrder
			}
			unmatched[attempt] = true
		}
		completedPartMap[part.PartNumber] = append(completedPartMap[part.PartNumber], part.ETag)
		maxPartNo = maxInt(maxPartNo, part.PartNumber)
	}

	uploadDirectory := s3a.genUploadsFolder(*input.Bucket) + "/" + *input.UploadId
	entryName, dirName := s3a.getEntryNameAndDir(input)
	var completionState *multipartCompletionState
	// Route the completion's writes to the object's owner filer when known, off
	// the distributed lock. Idempotent replay is handled gateway-side in
	// prepareMultipartCompletionState (it returns the existing result when the
	// object already carries this UploadId), so the lock is not needed to dedupe
	// retries. With no owner yet (no ring), keep the lock as the bootstrap path.
	owner := s3a.objectWriteOwner(*input.Bucket, *input.Key)
	routeKey := s3a.objectRouteKey(*input.Bucket, *input.Key)
	// The write condition rides the commit transaction so the owner filer
	// evaluates it under the object's path lock — the gateway's earlier
	// checkConditionalHeaders is only a fast-path. Every header form reduces
	// to clauses, so reducible is false only when the headers cannot parse,
	// where the lock path reports the same parse error.
	cond, reducible := buildWriteCondition(r)
	completionBody := func() s3err.ErrorCode {
		var prepCode s3err.ErrorCode
		completionState, output, prepCode = s3a.prepareMultipartCompletionState(r, input, parts, uploadDirectory, entryName, dirName, completedPartNumbers, completedPartMap, unmatched, maxPartNo)
		if prepCode != s3err.ErrNone || output != nil {
			return prepCode
		}
		completionState.objectDir, completionState.objectName = dirName, entryName

		etagQuote := "\"" + completionState.multipartETag + "\""
		var completedEntry *filer_pb.Entry
		// Check if versioning is configured for this bucket BEFORE creating any files.
		versioningState, vErr := s3a.getVersioningState(*input.Bucket)
		if vErr != nil {
			glog.Errorf("completeMultipartUpload: failed to get versioning state for bucket %s: %v", *input.Bucket, vErr)
			return s3err.ErrInternalError
		}
		if strings.HasSuffix(*input.Key, "/") && versioningState != s3_constants.VersioningEnabled {
			// Only a version keeps such data under its key, see PutObjectHandler.
			return s3err.ErrEntityTooLarge
		}
		// Completion creates the object, so the default in force now counts,
		// unless the upload names a retention.
		upload := completionState.pentry
		if errCode := s3a.mayStoreGrants(*input.Bucket, GetAcpGrants(upload.Extended)); errCode != s3err.ErrNone {
			return errCode
		}
		if len(upload.Extended[s3_constants.ExtMultipartDefaultRetention]) > 0 {
			delete(upload.Extended, s3_constants.ExtObjectLockModeKey)
			delete(upload.Extended, s3_constants.ExtRetentionUntilDateKey)
		}
		if len(upload.Extended[s3_constants.ExtObjectLockModeKey]) == 0 && len(upload.Extended[s3_constants.ExtRetentionUntilDateKey]) == 0 {
			if err := s3a.applyBucketDefaultRetention(*input.Bucket, upload); err != nil {
				glog.Errorf("completeMultipartUpload: default retention for %s/%s: %v", *input.Bucket, *input.Key, err)
				if errors.Is(err, filer_pb.ErrBucketDeleted) {
					return s3err.ErrNoSuchBucket
				}
				return s3err.ErrInternalError
			}
		}
		// Full object key, not just entryName, so the right .versions directory is used.
		normalizedKey := s3_constants.NormalizeObjectKey(*input.Key)

		if versioningState == s3_constants.VersioningEnabled {
			useInvertedFormat, formatErr := s3a.getVersionIdFormat(*input.Bucket, normalizedKey)
			if formatErr != nil {
				glog.Errorf("completeMultipartUpload: %v", formatErr)
				return s3err.ErrInternalError
			}
			versionId := generateVersionId(useInvertedFormat)
			versionFileName := s3a.getVersionFileName(versionId)
			versionDir := s3a.toFilerPath(*input.Bucket, normalizedKey+s3_constants.VersionsFolder)
			completionState.objectDir, completionState.objectName = versionDir, versionFileName

			// Capture timestamp and owner once for consistency between version entry and cache entry
			versionMtime := time.Now().Unix()
			amzAccountId := r.Header.Get(s3_constants.AmzAccountId)

			// Fills in the version entry; on the routed path this runs inside the
			// finalize transaction, on the fallback inside mkFile.
			decorateVersionEntry := func(versionEntry *filer_pb.Entry) {
				if versionEntry.Extended == nil {
					versionEntry.Extended = make(map[string][]byte)
				}
				versionEntry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
				versionEntry.Extended[s3_constants.SeaweedFSUploadId] = []byte(*input.UploadId)
				// Store parts count for x-amz-mp-parts-count header
				versionEntry.Extended[s3_constants.SeaweedFSMultipartPartsCount] = []byte(fmt.Sprintf("%d", len(completedPartNumbers)))
				// Store part boundaries for GetObject with PartNumber
				if partBoundariesJSON, err := json.Marshal(completionState.partBoundaries); err == nil {
					versionEntry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = partBoundariesJSON
				}

				// Set object owner for versioned multipart objects
				if amzAccountId != "" {
					versionEntry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(amzAccountId)
				}

				for k, v := range completionState.pentry.Extended {
					if !isUploadOnlyKey(k) {
						versionEntry.Extended[k] = v
					}
				}

				// Persist ETag to ensure subsequent HEAD/GET uses the same value
				versionEntry.Extended[s3_constants.ExtETagKey] = []byte(completionState.multipartETag)
				// Store the object checksum computed from per-part checksums
				if completionState.checksumHeaderName != "" && completionState.checksumValue != "" {
					versionEntry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(completionState.checksumHeaderName)
					versionEntry.Extended[s3_constants.ExtChecksumValue] = []byte(completionState.checksumValue)
					if completionState.checksumType != "" {
						versionEntry.Extended[s3_constants.ExtChecksumType] = []byte(completionState.checksumType)
					}
				}

				// Preserve ALL SSE metadata from the first part (if any)
				// SSE metadata is stored in individual parts, not the upload directory
				if len(completedPartNumbers) > 0 && len(completionState.partEntries[completedPartNumbers[0]]) > 0 {
					firstPartEntry := completionState.partEntries[completedPartNumbers[0]][0]
					copySSEHeadersFromFirstPart(versionEntry, firstPartEntry, "versioned")
				}
				applyMultipartSSES3HeadersFromUploadEntry(versionEntry, completionState.sses3Info)
				setContentType(versionEntry, *input.Key, completionState.mime)
				versionEntry.Attributes.FileMode = s3a.resolveMultipartFileMode(completionState.pentry)
				versionEntry.Attributes.FileSize = uint64(completionState.offset)
				versionEntry.Attributes.Mtime = versionMtime
				completedEntry = versionEntry
			}

			// Construct entry with metadata for caching in .versions directory
			// Reuse versionMtime to keep list vs. HEAD timestamps aligned
			// multipartETag is precomputed
			versionEntryForCache := &filer_pb.Entry{
				Attributes: &filer_pb.FuseAttributes{
					FileSize: uint64(completionState.offset),
					Mtime:    versionMtime,
				},
				Extended: map[string][]byte{
					s3_constants.ExtETagKey: []byte(completionState.multipartETag),
				},
			}
			if amzAccountId != "" {
				versionEntryForCache.Extended[s3_constants.ExtAmzOwnerKey] = []byte(amzAccountId)
			}

			// objectTxnOnFiler needs an owner to route to or a filerClient to
			// pick a filer from; only the bootstrap fallback keeps the
			// mkFile + pointer-update sequence.
			if owner != "" || s3a.filerClient != nil {
				logTsNs, code := s3a.routedMultipartFinalize(context.WithoutCancel(r.Context()), owner, *input.Bucket, *input.Key, useInvertedFormat, versionDir, versionFileName, completionState.finalParts, decorateVersionEntry, *input.UploadId, cond, completionState.partEntries)
				if code != s3err.ErrNone {
					if code == s3err.ErrNoSuchUpload || code == s3err.ErrNoSuchBucket {
						return code
					}
					// Roll back only while the upload is still an active multipart
					// upload with surviving part entries: if the upload directory was
					// already removed (or recreated bare by a late UploadPart) or
					// DeleteFolderChildren already cleared its part entries, the
					// version file is the only record left and deleting it would
					// strand a committed version or make retry impossible.
					uploadEntry, entryErr := s3a.uploadFiler(*input.Bucket, *input.Key).getEntry(s3a.genUploadsFolder(*input.Bucket), *input.UploadId)
					if entryErr == nil && isMultipartUploadEntry(uploadEntry) {
						if remaining, listErr := s3a.listUploadEntries(*input.Bucket, *input.Key, uploadDirectory); listErr == nil && len(remaining) > 0 {
							if rollbackErr := s3a.rollbackMultipartVersion(versionDir, versionFileName); rollbackErr != nil {
								glog.Errorf("completeMultipartUpload: failed to rollback version %s for %s/%s after routed finalize error: %v", versionId, *input.Bucket, *input.Key, rollbackErr)
								completionState.manifestsReferenced = true
							}
						} else {
							completionState.manifestsReferenced = true
						}
					} else {
						completionState.manifestsReferenced = true
					}
					return code
				}
				completionState.uploadDirRemoved = true
				noteObjectCommit(r.Context(), logTsNs, completionState.offset)
			} else {
				if err := s3a.mkFile(context.WithoutCancel(r.Context()), versionDir, versionFileName, completionState.finalParts, decorateVersionEntry); err != nil {
					glog.Errorf("completeMultipartUpload: failed to create version %s: %v", versionId, err)
					return filerErrorToS3Error(err)
				}
				if err := s3a.updateLatestVersionInDirectory(context.WithoutCancel(r.Context()), *input.Bucket, *input.Key, versionId, versionFileName, versionEntryForCache); err != nil {
					if rollbackErr := s3a.rollbackMultipartVersion(versionDir, versionFileName); rollbackErr != nil {
						glog.Errorf("completeMultipartUpload: failed to rollback version %s for %s/%s after latest pointer update error: %v", versionId, *input.Bucket, *input.Key, rollbackErr)
						completionState.manifestsReferenced = true
					}
					glog.Errorf("completeMultipartUpload: failed to update latest version in directory: %v", err)
					if errors.Is(err, filer_pb.ErrBucketDeleted) {
						return s3err.ErrNoSuchBucket
					}
					return s3err.ErrInternalError
				}
				noteObjectCommit(r.Context(), 0, completionState.offset)
			}

			// For versioned buckets, all content is stored in .versions directory
			// The latest version information is tracked in the .versions directory metadata
			output = &CompleteMultipartUploadResult{
				Location:     aws.String(fmt.Sprintf("%s://%s/%s/%s", getRequestScheme(r), r.Host, url.PathEscape(*input.Bucket), urlPathEscape(*input.Key))),
				Bucket:       input.Bucket,
				ETag:         aws.String(etagQuote),
				Key:          objectKey(input.Key),
				VersionId:    aws.String(versionId),
				ChecksumType: completionState.checksumType,
				SSE:          s3a.completedObjectSSE(completedEntry),
			}
			s3a.setCompletedChecksum(r, output, completedEntry, completionState.checksumHeaderName, completionState.checksumValue)
			return s3err.ErrNone
		}

		if versioningState == s3_constants.VersioningSuspended {
			// For suspended versioning, add "null" version ID metadata and return "null" version ID
			removal, err := s3a.routedUploadRemoval(owner, uploadDirectory, *input.Bucket, *input.UploadId, completionState.partEntries)
			if err != nil {
				glog.Errorf("completeMultipartUpload %s upload %s prepare removal: %v", *input.Bucket, *input.UploadId, err)
				return s3err.ErrInternalError
			}
			// The condition is checked on the current version, the entry the
			// gateway's conditional check resolves.
			versionsDir := dirName + "/" + entryName + s3_constants.VersionsFolder
			var finalize []*filer_pb.ObjectMutation
			if owner != "" {
				finalize = s3a.suspendedNullFinalize(*input.Bucket, normalizedKey)
			}
			displacedVersion, err := s3a.latestVersionFileName(*input.Bucket, normalizedKey)
			if err != nil {
				glog.Errorf("completeMultipartUpload %s/%s: read the latest version pointer: %v", *input.Bucket, normalizedKey, err)
				return s3err.ErrInternalError
			}
			logTsNs, err := s3a.writeMultipartObject(context.WithoutCancel(r.Context()), owner, routeKey, dirName, entryName, completionState.finalParts, func(entry *filer_pb.Entry) {
				if entry.Extended == nil {
					entry.Extended = make(map[string][]byte)
				}
				entry.Extended[s3_constants.ExtVersionIdKey] = []byte("null")
				entry.Extended[s3_constants.SeaweedFSUploadId] = []byte(*input.UploadId)
				// Store parts count for x-amz-mp-parts-count header
				entry.Extended[s3_constants.SeaweedFSMultipartPartsCount] = []byte(fmt.Sprintf("%d", len(completedPartNumbers)))
				// Store part boundaries for GetObject with PartNumber
				if partBoundariesJSON, jsonErr := json.Marshal(completionState.partBoundaries); jsonErr == nil {
					entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = partBoundariesJSON
				}

				// Set object owner for suspended versioning multipart objects
				amzAccountId := r.Header.Get(s3_constants.AmzAccountId)
				if amzAccountId != "" {
					entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(amzAccountId)
				}

				for k, v := range completionState.pentry.Extended {
					if !isUploadOnlyKey(k) {
						entry.Extended[k] = v
					}
				}
				if displacedVersion != "" {
					entry.Extended[s3_constants.ExtMultipartDisplacedVersionKey] = []byte(displacedVersion)
				}

				// Preserve ALL SSE metadata from the first part (if any)
				// SSE metadata is stored in individual parts, not the upload directory
				if len(completedPartNumbers) > 0 && len(completionState.partEntries[completedPartNumbers[0]]) > 0 {
					firstPartEntry := completionState.partEntries[completedPartNumbers[0]][0]
					copySSEHeadersFromFirstPart(entry, firstPartEntry, "suspended versioning")
				}
				applyMultipartSSES3HeadersFromUploadEntry(entry, completionState.sses3Info)
				// Persist ETag to ensure subsequent HEAD/GET uses the same value
				entry.Extended[s3_constants.ExtETagKey] = []byte(completionState.multipartETag)
				// Store the object checksum computed from per-part checksums
				if completionState.checksumHeaderName != "" && completionState.checksumValue != "" {
					entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(completionState.checksumHeaderName)
					entry.Extended[s3_constants.ExtChecksumValue] = []byte(completionState.checksumValue)
					if completionState.checksumType != "" {
						entry.Extended[s3_constants.ExtChecksumType] = []byte(completionState.checksumType)
					}
				}
				setContentType(entry, *input.Key, completionState.mime)
				entry.Attributes.FileMode = s3a.resolveMultipartFileMode(completionState.pentry)
				entry.Attributes.FileSize = uint64(completionState.offset)
				completedEntry = entry
			}, removal, cond, versionsDir, finalize)
			if err != nil {
				if errors.Is(err, errUploadRemoved) {
					return s3err.ErrNoSuchUpload
				}
				if errors.Is(err, errObjectPrecondition) {
					return s3err.ErrPreconditionFailed
				}
				if errors.Is(err, filer_pb.ErrReadOnly) {
					return s3err.ErrAccessDenied
				}
				if errors.Is(err, filer_pb.ErrEntryNameTooLong) {
					return s3err.ErrKeyTooLongError
				}
				if errors.Is(err, filer_pb.ErrBucketDeleted) {
					return s3err.ErrNoSuchBucket
				}
				if errors.Is(err, filer_pb.ErrExistingIsDirectory) {
					return s3err.ErrExistingObjectIsDirectory
				}
				// The object may be stored, and reference the manifests, unless
				// the request was never sent. Another filer may not know it yet.
				completionState.manifestsReferenced = !errors.Is(err, errFilerConnNotReady)
				glog.Errorf("completeMultipartUpload: failed to create suspended versioning object: %v", err)
				return s3err.ErrInternalError
			}
			completionState.uploadDirRemoved = removal != nil
			noteObjectCommit(r.Context(), logTsNs, completionState.offset)

			// A routed write finalized in its transaction. Off the ring a failed
			// finalize leaves the key reading as deleted, so fail rather than
			// return 200 — a non-ErrNone finalize keeps the upload directory, so
			// the caller's retry replays.
			if owner == "" {
				if err := s3a.finalizeSuspendedNullWrite(context.WithoutCancel(r.Context()), "", *input.Bucket, normalizedKey, s3_constants.SeaweedFSUploadId, *input.UploadId); err != nil {
					completionState.manifestsReferenced = true
					glog.Errorf("completeMultipartUpload: failed to retire the null delete marker for %s/%s: %v", *input.Bucket, normalizedKey, err)
					return s3err.ErrInternalError
				}
			}

			// Note: Suspended versioning should NOT return VersionId field according to AWS S3 spec
			output = &CompleteMultipartUploadResult{
				Location:     aws.String(fmt.Sprintf("%s://%s/%s/%s", getRequestScheme(r), r.Host, url.PathEscape(*input.Bucket), urlPathEscape(*input.Key))),
				Bucket:       input.Bucket,
				ETag:         aws.String(etagQuote),
				Key:          objectKey(input.Key),
				ChecksumType: completionState.checksumType,
				SSE:          s3a.completedObjectSSE(completedEntry),
				// VersionId field intentionally omitted for suspended versioning
			}
			s3a.setCompletedChecksum(r, output, completedEntry, completionState.checksumHeaderName, completionState.checksumValue)
			return s3err.ErrNone
		}

		// For non-versioned buckets, create main object file
		removal, err := s3a.routedUploadRemoval(owner, uploadDirectory, *input.Bucket, *input.UploadId, completionState.partEntries)
		if err != nil {
			glog.Errorf("completeMultipartUpload %s upload %s prepare removal: %v", *input.Bucket, *input.UploadId, err)
			return s3err.ErrInternalError
		}
		logTsNs, err := s3a.writeMultipartObject(context.WithoutCancel(r.Context()), owner, routeKey, dirName, entryName, completionState.finalParts, func(entry *filer_pb.Entry) {
			if entry.Extended == nil {
				entry.Extended = make(map[string][]byte)
			}
			entry.Extended[s3_constants.SeaweedFSUploadId] = []byte(*input.UploadId)
			// Store parts count for x-amz-mp-parts-count header
			entry.Extended[s3_constants.SeaweedFSMultipartPartsCount] = []byte(fmt.Sprintf("%d", len(completedPartNumbers)))
			// Store part boundaries for GetObject with PartNumber
			if partBoundariesJSON, err := json.Marshal(completionState.partBoundaries); err == nil {
				entry.Extended[s3_constants.SeaweedFSMultipartPartBoundaries] = partBoundariesJSON
			}

			// Set object owner for non-versioned multipart objects
			amzAccountId := r.Header.Get(s3_constants.AmzAccountId)
			if amzAccountId != "" {
				entry.Extended[s3_constants.ExtAmzOwnerKey] = []byte(amzAccountId)
			}

			for k, v := range completionState.pentry.Extended {
				if !isUploadOnlyKey(k) {
					entry.Extended[k] = v
				}
			}

			// Preserve ALL SSE metadata from the first part (if any)
			// SSE metadata is stored in individual parts, not the upload directory
			if len(completedPartNumbers) > 0 && len(completionState.partEntries[completedPartNumbers[0]]) > 0 {
				firstPartEntry := completionState.partEntries[completedPartNumbers[0]][0]
				copySSEHeadersFromFirstPart(entry, firstPartEntry, "non-versioned")
			}
			applyMultipartSSES3HeadersFromUploadEntry(entry, completionState.sses3Info)
			// Persist ETag to ensure subsequent HEAD/GET uses the same value
			entry.Extended[s3_constants.ExtETagKey] = []byte(completionState.multipartETag)
			// Store the object checksum computed from per-part checksums
			if completionState.checksumHeaderName != "" && completionState.checksumValue != "" {
				entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte(completionState.checksumHeaderName)
				entry.Extended[s3_constants.ExtChecksumValue] = []byte(completionState.checksumValue)
				if completionState.checksumType != "" {
					entry.Extended[s3_constants.ExtChecksumType] = []byte(completionState.checksumType)
				}
			}
			setContentType(entry, *input.Key, completionState.mime)
			entry.Attributes.FileMode = s3a.resolveMultipartFileMode(completionState.pentry)
			entry.Attributes.FileSize = uint64(completionState.offset)
			// Set TTL-based S3 expiry (modification time)
			if completionState.entityWithTtl {
				entry.Extended[s3_constants.SeaweedFSExpiresS3] = []byte("true")
			}
			s3a.markNotVersion(*input.Key, entry)
			completedEntry = entry
		}, removal, cond, "", nil)
		if err != nil {
			if errors.Is(err, errUploadRemoved) {
				return s3err.ErrNoSuchUpload
			}
			if errors.Is(err, errObjectPrecondition) {
				return s3err.ErrPreconditionFailed
			}
			if errors.Is(err, filer_pb.ErrReadOnly) {
				return s3err.ErrAccessDenied
			}
			if errors.Is(err, filer_pb.ErrEntryNameTooLong) {
				return s3err.ErrKeyTooLongError
			}
			if errors.Is(err, filer_pb.ErrBucketDeleted) {
				return s3err.ErrNoSuchBucket
			}
			if errors.Is(err, filer_pb.ErrExistingIsDirectory) {
				return s3err.ErrExistingObjectIsDirectory
			}
			// The object may be stored, and reference the manifests, unless
			// the request was never sent. Another filer may not know it yet.
			completionState.manifestsReferenced = !errors.Is(err, errFilerConnNotReady)
			glog.Errorf("completeMultipartUpload %s/%s error: %v", dirName, entryName, err)
			return s3err.ErrInternalError
		}
		completionState.uploadDirRemoved = removal != nil
		noteObjectCommit(r.Context(), logTsNs, completionState.offset)

		// For non-versioned buckets, return response without VersionId
		output = &CompleteMultipartUploadResult{
			Location:     aws.String(fmt.Sprintf("%s://%s/%s/%s", getRequestScheme(r), r.Host, url.PathEscape(*input.Bucket), urlPathEscape(*input.Key))),
			Bucket:       input.Bucket,
			ETag:         aws.String(etagQuote),
			Key:          objectKey(input.Key),
			ChecksumType: completionState.checksumType,
			SSE:          s3a.completedObjectSSE(completedEntry),
		}
		s3a.setCompletedChecksum(r, output, completedEntry, completionState.checksumHeaderName, completionState.checksumValue)
		return s3err.ErrNone
	}
	var finalizeCode s3err.ErrorCode
	if owner != "" && reducible {
		if code := s3a.checkConditionalHeaders(r, *input.Bucket, *input.Key); code != s3err.ErrNone {
			finalizeCode = code
		} else {
			finalizeCode = completionBody()
		}
	} else {
		finalizeCode = s3a.withObjectWriteLock(*input.Bucket, *input.Key, func() s3err.ErrorCode {
			return s3a.checkConditionalHeaders(r, *input.Bucket, *input.Key)
		}, completionBody)
	}
	var parentErr error
	if finalizeCode != s3err.ErrNone {
		// A finalize can fail after its commit, and it finds no upload when the
		// client gave up waiting, sent the completion again, and the other
		// request was faster. When the key now holds this upload's object,
		// answer as a retry would.
		var committed *CompleteMultipartUploadResult
		var committedEntry *filer_pb.Entry
		overtaken := finalizeCode == s3err.ErrNoSuchUpload
		if overtaken || completionState != nil && completionState.manifestsReferenced {
			committed, committedEntry = s3a.committedCompletion(r, input)
		}
		// this attempt's manifests are orphans unless a failed rollback left an entry holding them
		if completionState != nil && !completionState.manifestsReferenced && len(completionState.newManifestChunks) > 0 {
			s3a.deleteOrphanedChunks(context.Background(), completionState.newManifestChunks)
		}
		if committed == nil {
			return nil, finalizeCode
		}
		glog.Warningf("completeMultipartUpload %s/%s upload %s: committed despite %s", *input.Bucket, *input.Key, *input.UploadId, s3err.GetAPIError(finalizeCode).Code)
		if overtaken {
			// the request that committed cleans up
			completionState, finalizeCode = nil, s3err.ErrInternalError
		}
		// Another attempt of this upload may own the commit, and its parts can
		// include ones this attempt counts as unused.
		ownCommit := completionState != nil && sameFileChunks(committedEntry.GetChunks(), completionState.finalParts)
		if !ownCommit && completionState != nil {
			completionState.metadataOnlyCleanup = true
			// On routed writes, leave upload removal to the winning attempt so a
			// racing loser cannot strip the directory metadata-only before the
			// winner's recovery reclaims unused part attempts.
			if owner != "" {
				completionState.uploadDirRemoved = true
			}
		}
		parentCtx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
		parentErr = s3a.ensureObjectParent(parentCtx, *input.Bucket, dirName)
		cancel()
		if parentErr != nil {
			glog.Errorf("completeMultipartUpload %s/%s upload %s: committed object's directory %s is missing: %v", *input.Bucket, *input.Key, *input.UploadId, dirName, parentErr)
		} else {
			output = committed
			// a retry is answered as a replay, so this is the commit's only chance at its
			// event; the entry's commit stamp is the committing filer's log stamp, kept
			// by peers that replicate it, and 0 from filers that predate it
			if ownCommit {
				noteObjectCommit(r.Context(), committedEntry.GetCommitTsNs(), completionState.offset)
			}
		}
	}

	if completionState != nil {
		uploadDirGone := completionState.uploadDirRemoved
		if !uploadDirGone && owner != "" {
			// A replay can observe the PUT while the owner is still removing
			// the upload. Serialize cleanup with that removal so it cannot take
			// the entries out from under the owner's listing.
			if parentErr == nil {
				lockKey := dirName + "/" + entryName
				if output != nil && output.VersionId != nil && *output.VersionId != "null" {
					lockKey = s3a.toFilerPath(*input.Bucket, *input.Key)
				}
				uploadDirGone = s3a.recoverUploadRemoval(owner, routeKey, lockKey, *input.Bucket, *input.UploadId, completionState)
			}
		} else if !completionState.uploadDirRemoved {
			// The object is already committed and the client is still waiting, so the
			// cleanup below runs on its own context but spends one allowance between
			// all of it rather than a retry backoff per unused entry.
			cleanupCtx := withFilerRetryBudget(context.Background(), filerRetryRequestBudget)
			// Keep the directory when an entry delete failed so its metadata
			// still references the chunks; removing it metadata-only orphans them.
			if err := s3a.deleteUnusedPartEntries(cleanupCtx, uploadDirectory, *input.Bucket, *input.Key, *input.UploadId, completionState); err != nil {
				glog.V(1).Infof("completeMultipartUpload cleanup %s upload %s: %v", *input.Bucket, *input.UploadId, err)
			} else if parentErr == nil {
				// Otherwise the upload stays for the retry that creates the directory.
				if err := s3a.uploadFiler(*input.Bucket, *input.Key).rm(cleanupCtx, s3a.genUploadsFolder(*input.Bucket), *input.UploadId, false, true); err != nil {
					glog.V(1).Infof("completeMultipartUpload cleanup %s upload %s: %v", *input.Bucket, *input.UploadId, err)
				} else {
					uploadDirGone = true
				}
			}
		}
		// Removing the upload directory metadata-only leaves the data of the
		// parts the request did not name; free it by file id. Under another
		// attempt's commit (metadataOnlyCleanup) they can be that object's parts.
		if uploadDirGone && !completionState.metadataOnlyCleanup {
			s3a.deleteUnrequestedParts(owner, *input.Bucket, *input.UploadId, completionState)
		}
		if len(completionState.supersededPartManifests) > 0 {
			s3a.deleteOrphanedChunks(context.Background(), completionState.supersededPartManifests)
		}
	}
	if parentErr != nil {
		return nil, finalizeCode
	}

	return
}

// deleteUnusedPartEntries cleans up after a commit without a transactional
// directory removal, or a replay or recovery that can still find entries.
func (s3a *S3ApiServer) deleteUnusedPartEntries(ctx context.Context, uploadDirectory, bucket, object, uploadId string, completionState *multipartCompletionState) error {
	var lastErr error
	for _, deleteEntry := range completionState.deleteEntries {
		if err := s3a.uploadFiler(bucket, object).rm(ctx, uploadDirectory, deleteEntry.Name, !completionState.metadataOnlyCleanup, true); err != nil {
			glog.Warningf("completeMultipartUpload cleanup %s upload %s unused %s : %v", bucket, uploadId, deleteEntry.Name, err)
			lastErr = err
		}
	}
	return lastErr
}

// unrequestedPartsCleanupTimeout bounds the whole cleanup of the parts a
// completion did not name: the client is waiting for the completion it
// already committed.
var unrequestedPartsCleanupTimeout = 10 * time.Second

// deleteUnrequestedParts frees the chunks of the part entries a completion did
// not name. It runs once the object is committed and the upload directory is
// gone, so no completion can list them again, and only while this completion's
// object is still where it wrote it: a completion without a ring owner commits
// without the upload-directory precondition, so another completion of the
// upload can commit after it with a list that names them. The client is
// waiting, so the check and the deletes share one deadline: the chunks of the
// parts without manifests go first, then the manifests are resolved part by
// part while it lasts. The chunks it does not reach, and those of a part whose
// manifests cannot be resolved, stay.
func (s3a *S3ApiServer) deleteUnrequestedParts(owner pb.ServerAddress, bucket, uploadId string, state *multipartCompletionState) {
	entries := state.unrequestedParts
	if len(entries) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), unrequestedPartsCleanupTimeout)
	defer cancel()
	if !s3a.holdsCompletedObject(ctx, owner, state.objectDir, state.objectName, uploadId, state.finalParts) {
		glog.Warningf("completeMultipartUpload %s upload %s: %s/%s is not this completion's object, %d unrequested parts keep their chunks", bucket, uploadId, state.objectDir, state.objectName, len(entries))
		return
	}

	var plainChunks []*filer_pb.FileChunk
	var withManifests []*filer_pb.Entry
	for _, entry := range entries {
		if filer.HasChunkManifest(entry.GetChunks()) {
			withManifests = append(withManifests, entry)
		} else {
			plainChunks = append(plainChunks, entry.GetChunks()...)
		}
	}
	s3a.deleteOrphanedChunks(ctx, plainChunks)

	// each resolved part is deleted before the next manifest is read, so a
	// read that runs out the deadline does not strand the parts before it
	for i, entry := range withManifests {
		if ctx.Err() != nil {
			glog.Warningf("completeMultipartUpload %s upload %s: cleanup deadline passed, %d unrequested parts with manifests keep their chunks", bucket, uploadId, len(withManifests)-i)
			break
		}
		dataChunks, manifestChunks, err := filer.ResolveChunkManifest(ctx, s3a.createLookupFileIdFunction(), entry.GetChunks(), 0, math.MaxInt64, s3a.filerClient, false)
		if err != nil {
			glog.Warningf("completeMultipartUpload %s upload %s: resolve the manifests of unrequested part %s: %v", bucket, uploadId, entry.Name, err)
			continue
		}
		s3a.deleteOrphanedChunks(ctx, append(dataChunks, manifestChunks...))
	}
}

// holdsCompletedObject reports whether dir/name is still this upload's object
// with exactly chunks, read from the owner the commit went to when there is one.
func (s3a *S3ApiServer) holdsCompletedObject(ctx context.Context, owner pb.ServerAddress, dir, name, uploadId string, chunks []*filer_pb.FileChunk) bool {
	var entry *filer_pb.Entry
	var err error
	if owner != "" {
		entry, err = s3a.lookupEntryOnFiler(ctx, owner, dir, name)
	} else {
		// withFilerClient so the deadline running out is not booked against the filer
		err = s3a.withFilerClient(ctx, false, func(client filer_pb.SeaweedFilerClient) error {
			resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			if lookupErr != nil {
				return lookupErr
			}
			entry = resp.Entry
			return nil
		})
	}
	if err != nil || entry == nil {
		return false
	}
	return string(entry.Extended[s3_constants.SeaweedFSUploadId]) == uploadId && sameFileChunks(entry.GetChunks(), chunks)
}

// committedCompletion returns this upload's completion result, and the object
// entry, when the key's current object is the one the upload committed.
func (s3a *S3ApiServer) committedCompletion(r *http.Request, input *s3.CompleteMultipartUploadInput) (*CompleteMultipartUploadResult, *filer_pb.Entry) {
	entry, err := s3a.resolveObjectEntry(*input.Bucket, *input.Key, "")
	if err != nil || entry == nil || entry.Extended == nil {
		return nil, nil
	}
	if uploadId, ok := entry.Extended[s3_constants.SeaweedFSUploadId]; !ok || string(uploadId) != *input.UploadId {
		return nil, nil
	}
	return s3a.completeMultipartResult(r, input, getEtagFromEntry(entry), entry), entry
}

// matchCommittedPartEntries identifies which attempt of each part in entries
// owns chunks in committed. Used during post-commit recovery and replay so
// superseded and late attempts of committed parts are still reclaimed without
// freeing any chunk referenced by committed.
func (s3a *S3ApiServer) matchCommittedPartEntries(ctx context.Context, committed *filer_pb.Entry, entries []*filer_pb.Entry) (selected map[int][]*filer_pb.Entry, unmatched []*filer_pb.Entry, ok bool) {
	if committed == nil || len(entries) == 0 {
		return nil, nil, true
	}
	committedChunks := committed.GetChunks()
	if filer.HasChunkManifest(committedChunks) {
		var err error
		committedChunks, _, err = filer.ResolveChunkManifest(ctx, s3a.createLookupFileIdFunction(), committedChunks, 0, math.MaxInt64, s3a.filerClient, false)
		if err != nil {
			return nil, nil, false
		}
	}
	committedFids := make(map[string]struct{}, len(committedChunks))
	for _, chunk := range committedChunks {
		committedFids[chunk.GetFileIdString()] = struct{}{}
	}
	selected = make(map[int][]*filer_pb.Entry)
	ambiguous := make(map[int]bool)
	for _, entry := range entries {
		if entry.IsDirectory || !strings.HasSuffix(entry.Name, multipartExt) {
			continue
		}
		partNum, err := filer.ParseMultipartPartNumber(entry.Name)
		if err != nil {
			continue
		}
		chunks := entry.GetChunks()
		if len(chunks) == 0 {
			continue
		}
		if filer.HasChunkManifest(chunks) {
			chunks, _, err = filer.ResolveChunkManifest(ctx, s3a.createLookupFileIdFunction(), chunks, 0, math.MaxInt64, s3a.filerClient, false)
			if err != nil {
				ambiguous[partNum] = true
				continue
			}
		}
		matched := false
		for _, chunk := range chunks {
			if _, exists := committedFids[chunk.GetFileIdString()]; exists {
				matched = true
				break
			}
		}
		if matched {
			if len(selected[partNum]) > 0 {
				ambiguous[partNum] = true
			} else {
				selected[partNum] = []*filer_pb.Entry{entry}
			}
		} else {
			unmatched = append(unmatched, entry)
		}
	}
	for partNum := range ambiguous {
		delete(selected, partNum)
	}
	return selected, unmatched, true
}

// resumePendingSuspendedUpload finishes a routed suspended-versioning upload
// whose null-slot PUT already landed before upload removal failed. Removing
// the upload against the committed entry's chunks reclaims superseded and late
// attempts before retiring the stale .versions pointer.
func (s3a *S3ApiServer) resumePendingSuspendedUpload(r *http.Request, input *s3.CompleteMultipartUploadInput, owner pb.ServerAddress, dirName, entryName string, entries []*filer_pb.Entry) (*multipartCompletionState, *CompleteMultipartUploadResult, s3err.ErrorCode, bool) {
	current, err := s3a.getObjectScopedEntryRoutedByKey(*input.Bucket, *input.Key, dirName, entryName)
	if err != nil {
		if isFilerNotFound(err) {
			return nil, nil, s3err.ErrNone, false
		}
		return nil, nil, s3err.ErrInternalError, true
	}
	if current == nil || string(current.Extended[s3_constants.SeaweedFSUploadId]) != *input.UploadId || string(current.Extended[s3_constants.ExtVersionIdKey]) != "null" {
		return nil, nil, s3err.ErrNone, false
	}
	if code := s3a.checkSuspendedCommitCurrent(input, current); code != s3err.ErrNone {
		return nil, nil, code, true
	}
	if owner == "" {
		return nil, nil, s3err.ErrNone, false // the caller writes the object again from its parts
	}
	parentCtx, cancel := context.WithTimeout(context.Background(), createLookupTimeout)
	parentErr := s3a.ensureObjectParent(parentCtx, *input.Bucket, dirName)
	cancel()
	if parentErr != nil {
		glog.Errorf("completeMultipartUpload %s/%s: committed object's directory %s is missing: %v", *input.Bucket, *input.Key, dirName, parentErr)
		return nil, nil, s3err.ErrInternalError, true
	}
	selected, unmatched, ok := s3a.matchCommittedPartEntries(r.Context(), current, entries)
	if !ok {
		return nil, nil, s3err.ErrInternalError, true
	}
	var unrequested []*filer_pb.Entry
	for _, entry := range unmatched {
		partNum, parseErr := filer.ParseMultipartPartNumber(entry.Name)
		if parseErr != nil {
			continue
		}
		if _, inSelected := selected[partNum]; !inSelected {
			unrequested = append(unrequested, entry)
		}
	}
	state := &multipartCompletionState{
		objectDir:        dirName,
		objectName:       entryName,
		finalParts:       current.Chunks,
		partEntries:      selected,
		unrequestedParts: unrequested,
	}
	routeKey := s3a.objectRouteKey(*input.Bucket, *input.Key)
	if !s3a.recoverUploadRemoval(owner, routeKey, dirName+"/"+entryName, *input.Bucket, *input.UploadId, state) {
		return nil, nil, s3err.ErrInternalError, true
	}
	state.uploadDirRemoved = true
	if err := s3a.finalizeSuspendedNullWrite(context.WithoutCancel(r.Context()), owner, *input.Bucket, s3_constants.NormalizeObjectKey(*input.Key), s3_constants.SeaweedFSUploadId, *input.UploadId); err != nil {
		glog.Errorf("completeMultipartUpload: failed to retire the null delete marker for %s/%s: %v", *input.Bucket, *input.Key, err)
		return nil, nil, s3err.ErrInternalError, true
	}
	noteObjectCommit(r.Context(), current.GetCommitTsNs(), int64(filer.FileSize(current)))
	return state, s3a.completeMultipartResult(r, input, getEtagFromEntry(current), current), s3err.ErrNone, true
}

// resumeCommittedObject finds an entry this upload already committed at the
// regular path when the upload directory is gone or empty. Suspended versioning
// can leave such an entry hidden behind a delete marker or prior version the
// finalize failed to retire, so re-running it repairs the key and lets the
// retry succeed. Under any other versioning state, or with a version that is not
// the one the commit displaced, a newer write owns the key and must not be demoted.
func (s3a *S3ApiServer) resumeCommittedObject(r *http.Request, input *s3.CompleteMultipartUploadInput, dirName, entryName string, uploadExists bool) (*CompleteMultipartUploadResult, s3err.ErrorCode) {
	entry, err := s3a.getEntry(dirName, entryName)
	if err != nil {
		if isFilerNotFound(err) {
			return nil, s3err.ErrNoSuchUpload
		}
		return nil, s3err.ErrInternalError
	}
	if entry == nil || string(entry.Extended[s3_constants.SeaweedFSUploadId]) != *input.UploadId {
		return nil, s3err.ErrNoSuchUpload
	}
	state, err := s3a.getVersioningState(*input.Bucket)
	if err != nil {
		return nil, s3err.ErrInternalError
	}
	if state != s3_constants.VersioningSuspended {
		return nil, s3err.ErrNoSuchUpload
	}
	if code := s3a.checkSuspendedCommitCurrent(input, entry); code != s3err.ErrNone {
		return nil, code
	}
	owner := s3a.objectWriteOwner(*input.Bucket, *input.Key)
	if uploadExists && owner != "" {
		// Remove the surviving empty upload directory before publishing the object.
		if !s3a.recoverUploadRemoval(owner, s3a.objectRouteKey(*input.Bucket, *input.Key), dirName+"/"+entryName, *input.Bucket, *input.UploadId, &multipartCompletionState{
			objectDir:  dirName,
			objectName: entryName,
			finalParts: entry.Chunks,
		}) {
			return nil, s3err.ErrInternalError
		}
	}
	if err := s3a.finalizeSuspendedNullWrite(context.WithoutCancel(r.Context()), owner, *input.Bucket, s3_constants.NormalizeObjectKey(*input.Key), s3_constants.SeaweedFSUploadId, *input.UploadId); err != nil {
		glog.Errorf("completeMultipartUpload: failed to retire the null delete marker for %s/%s: %v", *input.Bucket, *input.Key, err)
		return nil, s3err.ErrInternalError
	}
	return s3a.completeMultipartResult(r, input, getEtagFromEntry(entry), entry), s3err.ErrNone
}

// checkSuspendedCommitCurrent answers ErrNoSuchUpload when a later write or
// delete owns the key. The upload id stays on the null object for good, so it
// does not tell a completion to resume from one that was superseded since.
func (s3a *S3ApiServer) checkSuspendedCommitCurrent(input *s3.CompleteMultipartUploadInput, entry *filer_pb.Entry) s3err.ErrorCode {
	// A delete of a key with others below it leaves the directory and its attributes.
	if isBareDirectory(entry) {
		return s3err.ErrNoSuchUpload
	}
	latest, err := s3a.latestVersionFileName(*input.Bucket, s3_constants.NormalizeObjectKey(*input.Key))
	if err != nil {
		glog.Errorf("completeMultipartUpload %s/%s: read the latest version pointer: %v", *input.Bucket, *input.Key, err)
		return s3err.ErrInternalError
	}
	switch latest {
	case "", string(entry.Extended[s3_constants.ExtMultipartDisplacedVersionKey]):
		return s3err.ErrNone
	case s3a.getVersionFileName("null"):
		// A suspended delete removes the null object before it writes this
		// marker, so an object that is still there was stored after it.
		return s3err.ErrNone
	}
	return s3err.ErrNoSuchUpload
}

// latestVersionFileName returns the version file the latest pointer of an
// object names, or "" without a pointer.
func (s3a *S3ApiServer) latestVersionFileName(bucket, normalizedKey string) (string, error) {
	versionsEntry, err := s3a.getObjectScopedEntryRoutedByKey(bucket, normalizedKey, s3a.bucketDir(bucket), normalizedKey+s3_constants.VersionsFolder)
	if err != nil {
		if isObjectEntryMiss(err) {
			return "", nil
		}
		return "", err
	}
	return string(versionsEntry.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]), nil
}

// Metadata-only: the version file's chunks are the still-registered parts'
// chunks, which a retried completion needs.
func (s3a *S3ApiServer) rollbackMultipartVersion(versionDir, versionFileName string) error {
	return s3a.rmObject(context.Background(), versionDir, versionFileName, false, false)
}

// getEntryNameAndDir splits the path of an object. For "dir/" it returns dir/dir,
// where older gateways completed an upload of that key in a bucket without versioning.
func (s3a *S3ApiServer) getEntryNameAndDir(input *s3.CompleteMultipartUploadInput) (string, string) {
	entryName := path.Base(*input.Key)
	dirName := path.Dir(*input.Key)
	if dirName == "." {
		dirName = ""
	}
	dirName = strings.TrimPrefix(dirName, "/")
	dirName = fmt.Sprintf("%s/%s", s3a.bucketDir(*input.Bucket), dirName)

	// remove suffix '/'
	dirName = strings.TrimSuffix(dirName, "/")
	return entryName, dirName
}

func (s3a *S3ApiServer) abortMultipartUpload(input *s3.AbortMultipartUploadInput) (freed bool, code s3err.ErrorCode) {

	glog.V(2).Infof("abortMultipartUpload input %v", input)

	uploadsFolder := s3a.genUploadsFolder(*input.Bucket)
	uploadEntry, err := s3a.uploadFiler(*input.Bucket, aws.StringValue(input.Key)).getEntry(uploadsFolder, *input.UploadId)
	// complete and abort both remove .uploads/<id>; a missing record is an upload
	// that does not exist (NoSuchUpload on AWS), not one this call discarded
	if err != nil {
		if isFilerNotFound(err) {
			return false, s3err.ErrNoSuchUpload
		}
		glog.Errorf("bucket %s abort upload %s: %v", *input.Bucket, *input.UploadId, err)
		return false, s3err.ErrInternalError
	}
	if uploadEntry == nil {
		return false, s3err.ErrNoSuchUpload
	}

	object := string(uploadEntry.Extended[s3_constants.ExtMultipartObjectKey])
	if object == "" && input.Key != nil {
		object = *input.Key
	}
	code = s3a.withObjectWriteLock(*input.Bucket, object, nil, func() s3err.ErrorCode {
		var removeCode s3err.ErrorCode
		freed, removeCode = s3a.removeUploadDir(*input.Bucket, *input.UploadId, object)
		return removeCode
	})
	return freed, code
}

// removeUploadDir removes a leftover upload directory under the object write
// lock: a directory that outlived the object it completed into shares chunks
// with it and goes metadata-only; anything else frees the parts' chunks.
// freed reports the latter, an upload that was still open.
func (s3a *S3ApiServer) removeUploadDir(bucket, uploadId, object string) (freed bool, code s3err.ErrorCode) {
	completed, err := s3a.uploadCompleted(bucket, uploadId, object)
	if err != nil {
		glog.Errorf("bucket %s remove upload %s completed check: %v", bucket, uploadId, err)
		return false, s3err.ErrInternalError
	}
	if completed != nil {
		if err := s3a.uploadFiler(bucket, object).rm(context.Background(), s3a.genUploadsFolder(bucket), uploadId, false, true); err != nil {
			glog.V(1).Infof("bucket %s remove upload %s: %v", bucket, uploadId, err)
			return false, s3err.ErrInternalError
		}
		return false, s3err.ErrNone
	}
	return s3a.routedUploadDirDelete(bucket, uploadId, object)
}

// routedUploadDirDelete frees an open upload's chunks. The delete rides an
// ObjectTransaction on the object's lock key, so a racing routed commit either
// fails its upload-exists precondition afterwards or has already stamped the
// object — the condition then rejects the data delete and it falls back to
// metadata-only. With no owner there is no routed commit to exclude, and the
// caller's object write lock already serializes the mkFile fallback. An upload
// a concurrent abort already removed is not freed again.
func (s3a *S3ApiServer) routedUploadDirDelete(bucket, uploadId, object string) (freed bool, code s3err.ErrorCode) {
	uploadsFolder := s3a.genUploadsFolder(bucket)
	rmUploadDir := func(isDeleteData bool) (bool, s3err.ErrorCode) {
		if err := s3a.uploadFiler(bucket, object).rm(context.Background(), uploadsFolder, uploadId, isDeleteData, true); err != nil {
			glog.V(1).Infof("bucket %s remove upload %s: %v", bucket, uploadId, err)
			return false, s3err.ErrInternalError
		}
		return isDeleteData, s3err.ErrNone
	}
	var owner pb.ServerAddress
	if object != "" {
		owner = s3a.objectWriteOwner(bucket, object)
	}
	if owner == "" {
		entry, err := s3a.uploadFiler(bucket, object).getEntry(uploadsFolder, uploadId)
		if err != nil && !isFilerNotFound(err) {
			glog.Errorf("bucket %s abort upload %s: %v", bucket, uploadId, err)
			return false, s3err.ErrInternalError
		}
		if entry == nil {
			return false, s3err.ErrNone
		}
		return rmUploadDir(true)
	}
	commitPath, err := s3a.uploadCommitPath(bucket, object)
	if err != nil {
		glog.Errorf("bucket %s abort upload %s: %v", bucket, uploadId, err)
		return false, s3err.ErrInternalError
	}
	resp, err := s3a.objectTxnOnFiler(context.Background(), owner, &filer_pb.ObjectTransactionRequest{
		LockKey:      commitPath,
		RouteKey:     s3a.objectRouteKey(bucket, object),
		ConditionKey: commitPath,
		Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:     filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL,
			ExtKey:   s3_constants.SeaweedFSUploadId,
			ExtValue: uploadId,
		}}},
		Mutations: []*filer_pb.ObjectMutation{{
			Type:         filer_pb.ObjectMutation_DELETE,
			Directory:    uploadsFolder,
			Name:         uploadId,
			IsDeleteData: true,
			IsRecursive:  true,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXISTS,
			}}},
		}},
	})
	if err != nil {
		glog.Errorf("bucket %s abort upload %s transaction: %v", bucket, uploadId, err)
		return false, s3err.ErrInternalError
	}
	if resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED {
		if resp.FailedMutation != nil {
			return false, s3err.ErrNone
		}
		return rmUploadDir(false)
	}
	if resp.Error != "" {
		glog.Errorf("bucket %s abort upload %s transaction: %s", bucket, uploadId, resp.Error)
		return false, s3err.ErrInternalError
	}
	return true, s3err.ErrNone
}

// uploadCommitPath is the path a routed completion of object locks: the
// object path in a versioned bucket, else the entry it writes. For a
// trailing-slash key that is the one an older gateway writes.
func (s3a *S3ApiServer) uploadCommitPath(bucket, object string) (string, error) {
	versioningState, err := s3a.getVersioningState(bucket)
	if err != nil {
		return "", err
	}
	if versioningState == s3_constants.VersioningEnabled {
		return s3a.toFilerPath(bucket, object), nil
	}
	entryName, dirName := s3a.getEntryNameAndDir(&s3.CompleteMultipartUploadInput{Bucket: &bucket, Key: &object})
	return dirName + "/" + entryName, nil
}

// uploadCompleted returns the object the upload assembled into: the object
// entry, or the version file under <key>.versions, that still carries the
// upload id completion stamps on it; nil when there is none.
func (s3a *S3ApiServer) uploadCompleted(bucket, uploadId, objectKey string) (*filer_pb.Entry, error) {
	if objectKey == "" {
		return nil, nil
	}
	entry, err := s3a.getObjectEntryRoutedByKey(bucket, objectKey)
	if err != nil && !isFilerNotFound(err) {
		return nil, err
	}
	if entry != nil && string(entry.Extended[s3_constants.SeaweedFSUploadId]) == uploadId {
		return entry, nil
	}

	versionsDirs := []string{s3a.toFilerPath(bucket, objectKey+s3_constants.VersionsFolder)}
	if strings.HasSuffix(objectKey, "/") {
		// Older gateways stored the version of "dir/" as one of "dir/dir".
		entryName, dirName := s3a.getEntryNameAndDir(&s3.CompleteMultipartUploadInput{Bucket: &bucket, Key: &objectKey})
		versionsDirs = append(versionsDirs, dirName+"/"+entryName+s3_constants.VersionsFolder)
	}
	for _, versionsDir := range versionsDirs {
		versions, _, err := s3a.listObjectScopedEntriesRoutedByKey(bucket, objectKey, versionsDir, "", "", false, math.MaxInt32)
		if err != nil {
			if isFilerNotFound(err) {
				continue
			}
			return nil, err
		}
		for _, version := range versions {
			if string(version.Extended[s3_constants.SeaweedFSUploadId]) == uploadId {
				return version, nil
			}
		}
	}
	return nil, nil
}

type ListMultipartUploadsResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListMultipartUploadsResult"`

	// copied from s3.ListMultipartUploadsOutput, the Uploads is not converting to <Upload></Upload>
	Bucket             *string         `type:"string"`
	Delimiter          *string         `type:"string"`
	EncodingType       *string         `type:"string" enum:"EncodingType"`
	IsTruncated        *bool           `type:"boolean"`
	KeyMarker          *string         `type:"string"`
	MaxUploads         *int64          `type:"integer"`
	NextKeyMarker      *string         `type:"string"`
	NextUploadIdMarker *string         `type:"string"`
	Prefix             *string         `type:"string"`
	UploadIdMarker     *string         `type:"string"`
	Upload             []*ListedUpload `locationName:"Upload" type:"list" flattened:"true"`
	CommonPrefixes     []PrefixEntry   `xml:"CommonPrefixes,omitempty"`
}

// ListedUpload is one upload of a ListMultipartUploads result;
// s3.MultipartUpload has no ChecksumType, and writes Initiated in another format.
type ListedUpload struct {
	s3.MultipartUpload
	ChecksumType *string
	Initiated    *xsdDateTime
}

func (s3a *S3ApiServer) listMultipartUploads(input *s3.ListMultipartUploadsInput) (output *ListMultipartUploadsResult, code s3err.ErrorCode) {
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListMultipartUploads.html

	glog.V(2).Infof("listMultipartUploads input %v", input)

	uploadsFolder := s3a.genUploadsFolder(*input.Bucket)
	var page *multipartUploadPage
	err := listRetry(uploadsFolder, func() error {
		page = newMultipartUploadPage(input)
		page.accountName = s3a.iam.GetAccountNameById
		return filer_pb.List(context.Background(), s3a, uploadsFolder, "", func(entry *filer_pb.Entry, isLastEntry bool) error {
			page.add(entry)
			return nil
		}, "", false, math.MaxInt32)
	})
	if err != nil {
		// A missing .uploads folder normally lists as empty with no error; a
		// store that reports it as not-found still means an empty list.
		if isFilerNotFound(err) {
			return selectMultipartUploads(input, nil), s3err.ErrNone
		}
		// surface a real store error; a masked empty 200 makes a resuming client treat the upload as gone
		glog.Errorf("listMultipartUploads %s error: %v", *input.Bucket, err)
		return nil, s3err.ErrInternalError
	}

	return page.result(), s3err.ErrNone
}

// uploadStorageClass returns the storage class the upload's object will have.
func uploadStorageClass(upload *filer_pb.Entry) *string {
	if class := string(upload.Extended[s3_constants.AmzStorageClass]); class != "" {
		return &class
	}
	return aws.String("STANDARD")
}

// uploadOwner returns the account that will own the upload's object, and the one
// that started the upload: the upload does not record the user within it.
func uploadOwner(upload *filer_pb.Entry, accountName func(id string) string) (owner *s3.Owner, initiator *s3.Initiator) {
	displayName := func(id string) *string {
		if name := accountName(id); name != "" {
			return &name
		}
		return nil
	}
	if id := string(upload.Extended[s3_constants.ExtAmzOwnerKey]); id != "" {
		owner = &s3.Owner{ID: &id, DisplayName: displayName(id)}
	}
	// missing on an upload started before it was recorded; the owner may be another account
	if id := string(upload.Extended[s3_constants.ExtMultipartInitiator]); id != "" {
		initiator = &s3.Initiator{ID: &id, DisplayName: displayName(id)}
	}
	return owner, initiator
}

// selectMultipartUploads orders uploads by key, then by upload id, and resumes
// after the (key-marker, upload-id-marker) position, so an aborted marker
// upload does not hide the rest of its key.
func selectMultipartUploads(input *s3.ListMultipartUploadsInput, entries []*filer_pb.Entry) *ListMultipartUploadsResult {
	page := newMultipartUploadPage(input)
	for _, entry := range entries {
		page.add(entry)
	}
	return page.result()
}

// multipartUploadPage accumulates one page of a ListMultipartUploads result.
// Upload order is the object key kept in extended attributes, not the upload
// id the filer sorts by, so every entry has to be seen; keeping only the
// maxUploads smallest candidates bounds the heap by the page, not the folder.
// prefixes dedups common prefixes still in the page — an evicted one is
// unmarked; it could only lose again, so the map stays bounded by the heap.
type multipartUploadPage struct {
	input    *s3.ListMultipartUploadsInput
	limit    int
	top      candidateHeap
	more     bool
	prefixes map[string]bool

	accountName func(id string) string
}

// multipartCandidate is an upload, or with a nil entry a common prefix that
// groups the uploads whose keys continue past the delimiter.
type multipartCandidate struct {
	key   string
	entry *filer_pb.Entry
}

func (c multipartCandidate) uploadId() string {
	if c.entry == nil {
		return ""
	}
	return c.entry.Name
}

func compareMultipartCandidate(a, b multipartCandidate) int {
	return cmp.Or(strings.Compare(a.key, b.key), strings.Compare(a.uploadId(), b.uploadId()))
}

// candidateHeap is a max-heap on (key, upload id): the root sorts last of the
// candidates held, so popping it keeps the page's smallest entries.
type candidateHeap []multipartCandidate

func (h candidateHeap) Len() int { return len(h) }
func (h candidateHeap) Less(i, j int) bool {
	return compareMultipartCandidate(h[i], h[j]) > 0
}
func (h candidateHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *candidateHeap) Push(x any)   { *h = append(*h, x.(multipartCandidate)) }
func (h *candidateHeap) Pop() any {
	old := *h
	n := len(old)
	*h = old[:n-1]
	return old[n-1]
}

func newMultipartUploadPage(input *s3.ListMultipartUploadsInput) *multipartUploadPage {
	limit := maxUploadsList
	if *input.MaxUploads < int64(limit) {
		limit = int(*input.MaxUploads)
	}
	return &multipartUploadPage{input: input, limit: limit, prefixes: map[string]bool{}}
}

func (p *multipartUploadPage) add(entry *filer_pb.Entry) {
	if p.limit <= 0 || !isMultipartUploadEntry(entry) {
		return
	}
	input := p.input
	key := *objectKey(aws.String(string(entry.Extended[s3_constants.ExtMultipartObjectKey])))
	if *input.Prefix != "" && !strings.HasPrefix(key, *input.Prefix) {
		return
	}
	if *input.KeyMarker != "" && (key < *input.KeyMarker || key == *input.KeyMarker && (*input.UploadIdMarker == "" || entry.Name <= *input.UploadIdMarker)) {
		return
	}
	c := multipartCandidate{key: key, entry: entry}
	// with a delimiter, keys that go on past it after the prefix are listed
	// once as their common prefix, which counts toward max-uploads
	if delimiter := aws.StringValue(input.Delimiter); delimiter != "" {
		if i := strings.Index(key[len(*input.Prefix):], delimiter); i >= 0 {
			commonPrefix := key[:len(*input.Prefix)+i+len(delimiter)]
			if p.prefixes[commonPrefix] || *input.KeyMarker != "" && commonPrefix <= *input.KeyMarker {
				return
			}
			c = multipartCandidate{key: commonPrefix}
		}
	}
	if p.top.Len() >= p.limit {
		p.more = true
		if compareMultipartCandidate(c, p.top[0]) >= 0 {
			return
		}
		if evicted := heap.Pop(&p.top).(multipartCandidate); evicted.entry == nil {
			delete(p.prefixes, evicted.key)
		}
	}
	heap.Push(&p.top, c)
	if c.entry == nil {
		p.prefixes[c.key] = true
	}
}

func (p *multipartUploadPage) result() *ListMultipartUploadsResult {
	input := p.input
	output := &ListMultipartUploadsResult{
		Bucket:         input.Bucket,
		Delimiter:      input.Delimiter,
		KeyMarker:      input.KeyMarker,
		MaxUploads:     aws.Int64(int64(p.limit)),
		Prefix:         input.Prefix,
		UploadIdMarker: input.UploadIdMarker,
		IsTruncated:    aws.Bool(false),
	}
	candidates := make([]multipartCandidate, len(p.top))
	copy(candidates, p.top)
	slices.SortFunc(candidates, compareMultipartCandidate)
	for _, c := range candidates {
		if c.entry == nil {
			output.CommonPrefixes = append(output.CommonPrefixes, PrefixEntry{Prefix: c.key})
			continue
		}
		upload := &ListedUpload{MultipartUpload: s3.MultipartUpload{
			Key:          aws.String(c.key),
			UploadId:     aws.String(c.entry.Name),
			StorageClass: uploadStorageClass(c.entry),
		}}
		upload.Owner, upload.Initiator = uploadOwner(c.entry, p.accountName)
		if algorithm := checksumAlgorithmNameFromHeaderName(string(c.entry.Extended[s3_constants.ExtChecksumAlgorithm])); algorithm != "" {
			upload.ChecksumAlgorithm = aws.String(algorithm)
			if checksumType := string(c.entry.Extended[s3_constants.ExtChecksumType]); checksumType != "" {
				upload.ChecksumType = aws.String(checksumType)
			}
		}
		if c.entry.Attributes != nil {
			initiated := xsdDateTime(time.Unix(c.entry.Attributes.Crtime, int64(c.entry.Attributes.CrtimeNs)))
			upload.Initiated = &initiated
		}
		output.Upload = append(output.Upload, upload)
	}
	if p.more {
		last := candidates[len(candidates)-1]
		output.IsTruncated = aws.Bool(true)
		output.NextKeyMarker = aws.String(last.key)
		if last.entry != nil {
			output.NextUploadIdMarker = aws.String(last.entry.Name)
		}
	}
	if aws.StringValue(input.EncodingType) == s3.EncodingTypeUrl {
		// AWS url-encodes these key-named elements when encoding-type=url is
		// requested; without it XML 1.0 cannot carry the keys at all and the
		// encoder replaces their characters with U+FFFD.
		output.EncodingType = input.EncodingType
		output.Delimiter = encodeMultipartUploadURLField(output.Delimiter)
		output.Prefix = encodeMultipartUploadURLField(output.Prefix)
		output.KeyMarker = encodeMultipartUploadURLField(output.KeyMarker)
		output.NextKeyMarker = encodeMultipartUploadURLField(output.NextKeyMarker)
		for _, upload := range output.Upload {
			upload.Key = encodeMultipartUploadURLField(upload.Key)
		}
		for i := range output.CommonPrefixes {
			output.CommonPrefixes[i].Prefix = urlQueryEscape(output.CommonPrefixes[i].Prefix)
		}
	} else {
		output.KeyMarker = encodeListContinuationTokenField(output.KeyMarker)
		output.NextKeyMarker = encodeListContinuationTokenField(output.NextKeyMarker)
	}
	return output
}

// urlQueryEscape url-encodes key text per segment: every "/"-separated part is
// query-escaped and the separators are kept, so a client recovers the exact key
// with url.QueryUnescape.
func urlQueryEscape(key string) string {
	segments := strings.Split(key, "/")
	for i, segment := range segments {
		segments[i] = url.QueryEscape(segment)
	}
	return strings.Join(segments, "/")
}

func encodeMultipartUploadURLField(value *string) *string {
	if value == nil {
		return nil
	}
	return aws.String(urlQueryEscape(*value))
}

type ListPartsResult struct {
	XMLName xml.Name `xml:"http://s3.amazonaws.com/doc/2006-03-01/ ListPartsResult"`

	// copied from s3.ListPartsOutput, the Parts is not converting to <Part></Part>
	Bucket               *string          `type:"string"`
	IsTruncated          *bool            `type:"boolean"`
	Key                  *string          `min:"1" type:"string"`
	MaxParts             *int64           `type:"integer"`
	NextPartNumberMarker *int64           `type:"integer"`
	PartNumberMarker     *int64           `type:"integer"`
	Part                 []*ListPartsPart `locationName:"Part" type:"list" flattened:"true"`
	StorageClass         *string          `type:"string" enum:"StorageClass"`
	Owner                *s3.Owner        `type:"structure"`
	Initiator            *s3.Initiator    `type:"structure"`
	UploadId             *string          `type:"string"`
	ChecksumAlgorithm    string           `xml:"ChecksumAlgorithm,omitempty"`
	ChecksumType         string           `xml:"ChecksumType,omitempty"`
}

type ListPartsPart struct {
	ChecksumResult
	ETag         *string
	LastModified xsdDateTime
	PartNumber   *int64
	Size         *int64
}

func (s3a *S3ApiServer) listObjectParts(input *s3.ListPartsInput) (output *ListPartsResult, code s3err.ErrorCode) {
	// https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html

	glog.V(2).Infof("listObjectParts input %v", input)

	// complete/abort delete the upload directory, but most stores list a missing
	// directory as empty instead of erroring, so listing alone cannot tell a
	// completed upload (NoSuchUpload on AWS) from an open upload with no parts
	// yet (200 with an empty list). Probe the upload record instead.
	pentry, err := s3a.uploadFiler(*input.Bucket, *input.Key).getEntry(s3a.genUploadsFolder(*input.Bucket), *input.UploadId)
	if err != nil {
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil, s3err.ErrNoSuchUpload
		}
		glog.Errorf("listObjectParts %s %s error: %v", *input.Bucket, *input.UploadId, err)
		return nil, s3err.ErrInternalError
	}
	// only createMultipartUpload stamps the key; a directory a part write left behind is not an upload
	if !isMultipartUploadEntry(pentry) {
		return nil, s3err.ErrNoSuchUpload
	}

	output = &ListPartsResult{
		Bucket:           input.Bucket,
		Key:              objectKey(input.Key),
		UploadId:         input.UploadId,
		MaxParts:         input.MaxParts,         // the maximum number of parts to return.
		PartNumberMarker: input.PartNumberMarker, // the part number starts after this, exclusive
		StorageClass:     uploadStorageClass(pentry),
	}
	output.Owner, output.Initiator = uploadOwner(pentry, s3a.iam.GetAccountNameById)
	if pentry.Extended != nil {
		output.ChecksumAlgorithm = checksumAlgorithmNameFromHeaderName(string(pentry.Extended[s3_constants.ExtChecksumAlgorithm]))
		if output.ChecksumAlgorithm != "" {
			output.ChecksumType = string(pentry.Extended[s3_constants.ExtChecksumType])
		}
	}

	// part files are "%04d_<uuid>.part" (legacy "%04d.part"). '_' sorts after
	// '.', so an exclusive start at "%04d.part" still returns the marker part
	// and a page of max-parts=1 never advances. The next part number sorts
	// past both name shapes of the marker part.
	if *input.PartNumberMarker >= math.MaxInt64 {
		output.IsTruncated = aws.Bool(false)
		return output, s3err.ErrNone
	}
	numbers, latest, truncated, err := s3a.listPartAttempts(input)
	if err != nil {
		// A store that reports the missing upload directory as not-found means
		// the upload is gone (completed or aborted), not a store error.
		if isFilerNotFound(err) {
			return nil, s3err.ErrNoSuchUpload
		}
		glog.Errorf("listObjectParts %s %s error: %v", *input.Bucket, *input.UploadId, err)
		return nil, s3err.ErrInternalError
	}

	// Note: The upload directory is sort of a marker of the existence of an multipart upload request.
	// So can not just delete empty upload folders.

	output.IsTruncated = aws.Bool(truncated)

	for _, partNumber := range numbers {
		entry := latest[partNumber]
		partETag := getEtagFromEntry(entry)
		part := &ListPartsPart{
			PartNumber:   aws.Int64(int64(partNumber)),
			LastModified: xsdDateTime(time.Unix(entry.Attributes.Mtime, 0)),
			Size:         aws.Int64(int64(filer.FileSize(entry))),
			ETag:         aws.String(partETag),
		}
		// As in setCompletedChecksum; each part is encrypted with the key it came with.
		if !IsSSECEncrypted(entry.Extended) || string(entry.Extended[s3_constants.AmzServerSideEncryptionCustomerKeyMD5]) == aws.StringValue(input.SSECustomerKeyMD5) {
			part.SetChecksum(string(entry.Extended[s3_constants.ExtChecksumAlgorithm]), string(entry.Extended[s3_constants.ExtChecksumValue]))
		}
		output.Part = append(output.Part, part)
		glog.V(3).Infof("listObjectParts: Added part %d, size=%d, etag=%s",
			partNumber, filer.FileSize(entry), partETag)
		if truncated {
			output.NextPartNumberMarker = aws.Int64(int64(partNumber))
		}
	}

	// a page that surfaced no parts has no next page to claim
	if len(output.Part) == 0 {
		output.IsTruncated = aws.Bool(false)
		output.NextPartNumberMarker = nil
	}

	glog.V(2).Infof("listObjectParts: Returning %d parts for uploadId=%s", len(output.Part), *input.UploadId)
	return
}

// listPartAttempts returns the latest stored attempt of each of the next
// max-parts part numbers after the marker. Each UploadPart writes its own
// entry, so a part number uploaded twice has several, and they may straddle a
// listing page. Names sort as text, which puts the one five-digit part number
// between "1000.part" and "1000_<uuid>.part", so it is listed last, apart.
func (s3a *S3ApiServer) listPartAttempts(input *s3.ListPartsInput) (numbers []int, latest map[int]*filer_pb.Entry, truncated bool, err error) {
	marker := *input.PartNumberMarker
	maxParts := int(*input.MaxParts)
	lastPart := s3_constants.MaxS3MultipartParts
	latest = make(map[int]*filer_pb.Entry)
	visit := func(partNumber int, entry *filer_pb.Entry) (full bool) {
		prior, seen := latest[partNumber]
		if !seen {
			if maxParts > 0 && len(numbers) == maxParts {
				return true
			}
			numbers = append(numbers, partNumber)
		}
		if !seen || compareLatestPartAttempt(entry, prior) < 0 {
			latest[partNumber] = entry
		}
		return false
	}
	if marker+1 < int64(lastPart) {
		// the marker is exclusive even if a store ignores startFrom
		truncated, err = s3a.scanPartAttempts(input, "", fmt.Sprintf("%04d", marker+1), func(partNumber int) bool {
			return int64(partNumber) > marker && partNumber < lastPart
		}, visit)
		if err != nil || truncated {
			return numbers, latest, truncated, err
		}
	}
	if marker >= int64(lastPart) {
		return numbers, latest, false, nil
	}
	truncated, err = s3a.scanPartAttempts(input, strconv.Itoa(lastPart), strconv.Itoa(lastPart), func(partNumber int) bool {
		return partNumber == lastPart
	}, visit)
	return numbers, latest, truncated, err
}

// scanPartAttempts feeds the part entries named from startFrom on to visit, in
// name order, until visit reports the page full.
func (s3a *S3ApiServer) scanPartAttempts(input *s3.ListPartsInput, prefix, startFrom string, wanted func(int) bool, visit func(int, *filer_pb.Entry) bool) (full bool, err error) {
	uploadDirectory := s3a.genUploadsFolder(*input.Bucket) + "/" + *input.UploadId
	var batch uint32
	if *input.MaxParts > 0 {
		batch = uint32(*input.MaxParts) + 1
	}
	inclusive := true
	for {
		entries, isLast, listErr := s3a.uploadFiler(*input.Bucket, *input.Key).list(uploadDirectory, prefix, startFrom, inclusive, batch)
		if listErr != nil {
			return false, listErr
		}
		priorStart := startFrom
		for _, entry := range entries {
			startFrom, inclusive = entry.Name, false
			if entry.IsDirectory || !strings.HasSuffix(entry.Name, multipartExt) {
				continue
			}
			partNumber, parseErr := filer.ParseMultipartPartNumber(entry.Name)
			if parseErr != nil {
				glog.Errorf("listObjectParts %s %s parse %s: %v", *input.Bucket, *input.UploadId, entry.Name, parseErr)
				continue
			}
			if wanted(partNumber) && visit(partNumber, entry) {
				return true, nil
			}
		}
		if isLast || batch == 0 || startFrom == priorStart {
			return false, nil
		}
	}
}

// maxInt returns the maximum of two int values
func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// MultipartEncryptionConfig holds pre-prepared encryption configuration to avoid error handling in callbacks
type MultipartEncryptionConfig struct {
	// SSE-KMS configuration
	IsSSEKMS          bool
	KMSKeyID          string
	BucketKeyEnabled  bool
	EncryptionContext string
	KMSBaseIVEncoded  string

	// SSE-S3 configuration
	IsSSES3          bool
	S3BaseIVEncoded  string
	S3KeyDataEncoded string
}

// prepareMultipartEncryptionConfig prepares encryption configuration with proper error handling
// This eliminates the need for criticalError variable in callback functions
// Updated to support bucket-default encryption (matches putToFiler behavior)
func (s3a *S3ApiServer) prepareMultipartEncryptionConfig(r *http.Request, bucket string, uploadIdString string) (*MultipartEncryptionConfig, error) {
	config := &MultipartEncryptionConfig{}

	// Check for explicit encryption headers first (priority over bucket defaults)
	hasExplicitSSEKMS := IsSSEKMSRequest(r)
	hasExplicitSSES3 := IsSSES3RequestInternal(r)

	// Prepare SSE-KMS configuration (explicit request headers)
	if hasExplicitSSEKMS {
		config.IsSSEKMS = true
		config.KMSKeyID = sseKMSKeyIDOrDefault(r.Header.Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId))
		config.BucketKeyEnabled = strings.ToLower(r.Header.Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled)) == "true"
		config.EncryptionContext = r.Header.Get(s3_constants.AmzServerSideEncryptionContext)

		// Generate and encode base IV with proper error handling
		baseIV := make([]byte, s3_constants.AESBlockSize)
		n, err := rand.Read(baseIV)
		if err != nil || n != len(baseIV) {
			return nil, fmt.Errorf("failed to generate secure IV for SSE-KMS multipart upload: %v (read %d/%d bytes)", err, n, len(baseIV))
		}
		config.KMSBaseIVEncoded = base64.StdEncoding.EncodeToString(baseIV)
		glog.V(4).Infof("Generated base IV %x for explicit SSE-KMS multipart upload %s", baseIV[:8], uploadIdString)
	}

	// Prepare SSE-S3 configuration (explicit request headers)
	if hasExplicitSSES3 {
		config.IsSSES3 = true

		// Generate and encode base IV with proper error handling
		baseIV := make([]byte, s3_constants.AESBlockSize)
		n, err := rand.Read(baseIV)
		if err != nil || n != len(baseIV) {
			return nil, fmt.Errorf("failed to generate secure IV for SSE-S3 multipart upload: %v (read %d/%d bytes)", err, n, len(baseIV))
		}
		config.S3BaseIVEncoded = base64.StdEncoding.EncodeToString(baseIV)
		glog.V(4).Infof("Generated base IV %x for explicit SSE-S3 multipart upload %s", baseIV[:8], uploadIdString)

		// Generate and serialize SSE-S3 key with proper error handling
		keyManager := GetSSES3KeyManager()
		sseS3Key, err := keyManager.GetOrCreateKey("")
		if err != nil {
			return nil, fmt.Errorf("failed to generate SSE-S3 key for multipart upload: %v", err)
		}

		keyData, serErr := SerializeSSES3Metadata(sseS3Key)
		if serErr != nil {
			return nil, fmt.Errorf("failed to serialize SSE-S3 metadata for multipart upload: %w", serErr)
		}

		config.S3KeyDataEncoded = base64.StdEncoding.EncodeToString(keyData)

		// Store key in manager for later retrieval
		keyManager.StoreKey(sseS3Key)
		glog.V(4).Infof("Stored SSE-S3 key %s for explicit multipart upload %s", sseS3Key.KeyID, uploadIdString)
	}

	// If no explicit encryption headers, check bucket-default encryption
	// This matches AWS S3 behavior and putToFiler() implementation
	if !hasExplicitSSEKMS && !hasExplicitSSES3 && !hasSSECHeaders(r.Header) {
		encryptionConfig, err := s3a.GetBucketEncryptionConfig(bucket)
		if err != nil {
			// Check if this is just "no encryption configured" vs a real error
			if !errors.Is(err, ErrNoEncryptionConfig) {
				// Real error - propagate to prevent silent encryption bypass
				return nil, fmt.Errorf("failed to read bucket encryption config for multipart upload: %v", err)
			}
			// No default encryption configured, continue without encryption
		} else if encryptionConfig != nil && encryptionConfig.SseAlgorithm != "" {
			glog.V(3).Infof("prepareMultipartEncryptionConfig: applying bucket-default encryption %s for bucket %s, upload %s",
				encryptionConfig.SseAlgorithm, bucket, uploadIdString)

			switch encryptionConfig.SseAlgorithm {
			case EncryptionTypeKMS:
				// Apply SSE-KMS as bucket default
				config.IsSSEKMS = true
				config.KMSKeyID = sseKMSKeyIDOrDefault(encryptionConfig.KmsKeyId)
				config.BucketKeyEnabled = encryptionConfig.BucketKeyEnabled
				// No encryption context for bucket defaults

				// Generate and encode base IV
				baseIV := make([]byte, s3_constants.AESBlockSize)
				n, readErr := rand.Read(baseIV)
				if readErr != nil || n != len(baseIV) {
					return nil, fmt.Errorf("failed to generate secure IV for bucket-default SSE-KMS multipart upload: %v (read %d/%d bytes)", readErr, n, len(baseIV))
				}
				config.KMSBaseIVEncoded = base64.StdEncoding.EncodeToString(baseIV)
				glog.V(4).Infof("Generated base IV %x for bucket-default SSE-KMS multipart upload %s", baseIV[:8], uploadIdString)

			case EncryptionTypeAES256:
				// Apply SSE-S3 (AES256) as bucket default
				config.IsSSES3 = true

				// Generate and encode base IV
				baseIV := make([]byte, s3_constants.AESBlockSize)
				n, readErr := rand.Read(baseIV)
				if readErr != nil || n != len(baseIV) {
					return nil, fmt.Errorf("failed to generate secure IV for bucket-default SSE-S3 multipart upload: %v (read %d/%d bytes)", readErr, n, len(baseIV))
				}
				config.S3BaseIVEncoded = base64.StdEncoding.EncodeToString(baseIV)
				glog.V(4).Infof("Generated base IV %x for bucket-default SSE-S3 multipart upload %s", baseIV[:8], uploadIdString)

				// Generate and serialize SSE-S3 key
				keyManager := GetSSES3KeyManager()
				sseS3Key, keyErr := keyManager.GetOrCreateKey("")
				if keyErr != nil {
					return nil, fmt.Errorf("failed to generate SSE-S3 key for bucket-default multipart upload: %v", keyErr)
				}

				keyData, serErr := SerializeSSES3Metadata(sseS3Key)
				if serErr != nil {
					return nil, fmt.Errorf("failed to serialize SSE-S3 metadata for bucket-default multipart upload: %w", serErr)
				}

				config.S3KeyDataEncoded = base64.StdEncoding.EncodeToString(keyData)

				// Store key in manager for later retrieval
				keyManager.StoreKey(sseS3Key)
				glog.V(4).Infof("Stored SSE-S3 key %s for bucket-default multipart upload %s", sseS3Key.KeyID, uploadIdString)

			default:
				glog.V(3).Infof("prepareMultipartEncryptionConfig: unsupported bucket-default encryption algorithm %s for bucket %s",
					encryptionConfig.SseAlgorithm, bucket)
			}
		}
	}

	return config, nil
}

// checkMultipartKMSKey asks the KMS for a data key the way UploadPart will, so
// an upload under a key that can't encrypt fails at initiate, as on AWS.
func checkMultipartKMSKey(bucket, object string, config *MultipartEncryptionConfig) s3err.ErrorCode {
	encryptionContext, err := buildRequestEncryptionContext(bucket, object, config.BucketKeyEnabled, config.EncryptionContext)
	if err != nil {
		return s3err.ErrInvalidRequest
	}
	dataKey, err := generateKMSDataKey(context.Background(), config.KMSKeyID, encryptionContext)
	if err != nil {
		glog.V(2).Infof("createMultipartUpload: KMS key %q can't encrypt: %v", config.KMSKeyID, err)
		return MapKMSErrorToS3Error(err)
	}
	clearKMSDataKey(dataKey)
	return s3err.ErrNone
}

// applyMultipartEncryptionConfig applies pre-prepared encryption configuration to filer entry
// This function is guaranteed not to fail since all error-prone operations were done during preparation
func (s3a *S3ApiServer) applyMultipartEncryptionConfig(entry *filer_pb.Entry, config *MultipartEncryptionConfig) {
	// Apply SSE-KMS configuration
	if config.IsSSEKMS {
		entry.Extended[s3_constants.SeaweedFSSSEKMSKeyID] = []byte(config.KMSKeyID)
		if config.BucketKeyEnabled {
			entry.Extended[s3_constants.SeaweedFSSSEKMSBucketKeyEnabled] = []byte("true")
		}
		if config.EncryptionContext != "" {
			entry.Extended[s3_constants.SeaweedFSSSEKMSEncryptionContext] = []byte(config.EncryptionContext)
		}
		entry.Extended[s3_constants.SeaweedFSSSEKMSBaseIV] = []byte(config.KMSBaseIVEncoded)
		glog.V(3).Infof("applyMultipartEncryptionConfig: applied SSE-KMS settings with keyID %s", config.KMSKeyID)
	}

	// Apply SSE-S3 configuration
	if config.IsSSES3 {
		entry.Extended[s3_constants.SeaweedFSSSES3Encryption] = []byte(s3_constants.SSEAlgorithmAES256)
		entry.Extended[s3_constants.SeaweedFSSSES3BaseIV] = []byte(config.S3BaseIVEncoded)
		entry.Extended[s3_constants.SeaweedFSSSES3KeyData] = []byte(config.S3KeyDataEncoded)
		glog.V(3).Infof("applyMultipartEncryptionConfig: applied SSE-S3 settings")
	}
}

// sortEntriesByLatestChunk orders part attempts newest first: by the filer's
// commit stamp (unstamped entries predate it), then by the later of the first
// chunk's write time and the entry mtime, so a chunkless attempt still ranks.
func sortEntriesByLatestChunk(entries []*filer_pb.Entry) {
	slices.SortFunc(entries, compareLatestPartAttempt)
}

func compareLatestPartAttempt(a, b *filer_pb.Entry) int {
	if c := cmp.Compare(b.CommitTsNs, a.CommitTsNs); c != 0 {
		return c
	}
	return cmp.Compare(partAttemptTsNs(b), partAttemptTsNs(a))
}

func partAttemptTsNs(entry *filer_pb.Entry) int64 {
	var tsNs int64
	if len(entry.Chunks) > 0 {
		tsNs = entry.Chunks[0].ModifiedTsNs
	}
	if entry.Attributes != nil {
		tsNs = max(tsNs, entry.Attributes.Mtime*int64(time.Second)+int64(entry.Attributes.MtimeNs))
	}
	return tsNs
}

func calculateMultipartETag(partEntries map[int][]*filer_pb.Entry, completedPartNumbers []int) string {
	var etags []byte
	for _, partNumber := range completedPartNumbers {
		entries, ok := partEntries[partNumber]
		if !ok || len(entries) == 0 {
			continue
		}
		if len(entries) > 1 {
			sortEntriesByLatestChunk(entries)
		}
		entry := entries[0]
		etag := getEtagFromEntry(entry)
		glog.V(4).Infof("calculateMultipartETag: part %d, entry %s, getEtagFromEntry result: %s", partNumber, entry.Name, etag)
		etag = strings.Trim(etag, "\"")
		if before, _, found := strings.Cut(etag, "-"); found {
			etag = before
		}
		if etagBytes, err := hex.DecodeString(etag); err == nil {
			etags = append(etags, etagBytes...)
		} else {
			glog.Warningf("calculateMultipartETag: failed to decode etag '%s' for part %d: %v", etag, partNumber, err)
		}
	}
	return fmt.Sprintf("%x-%d", util.Md5(etags), len(completedPartNumbers))
}

func decodePartChecksum(partNumber int, entries []*filer_pb.Entry, checksumHeaderName string) ([]byte, *filer_pb.Entry, error) {
	if len(entries) == 0 {
		return nil, nil, fmt.Errorf("part %d not found", partNumber)
	}
	if len(entries) > 1 {
		sortEntriesByLatestChunk(entries)
	}
	entry := entries[0]
	if entry.Extended == nil {
		return nil, nil, fmt.Errorf("part %d missing checksum: upload initiated with %s but part was uploaded without a checksum", partNumber, checksumHeaderName)
	}
	// Validate the part's checksum algorithm matches the upload's expected algorithm
	partAlgo, ok := entry.Extended[s3_constants.ExtChecksumAlgorithm]
	if !ok || len(partAlgo) == 0 {
		return nil, nil, fmt.Errorf("part %d missing checksum: upload initiated with %s but part was uploaded without a checksum", partNumber, checksumHeaderName)
	}
	if string(partAlgo) != checksumHeaderName {
		return nil, nil, fmt.Errorf("part %d checksum algorithm mismatch: upload expects %s but part has %s", partNumber, checksumHeaderName, string(partAlgo))
	}
	partChecksumB64, ok := entry.Extended[s3_constants.ExtChecksumValue]
	if !ok || len(partChecksumB64) == 0 {
		return nil, nil, fmt.Errorf("part %d missing checksum value: upload initiated with %s but part has no checksum value", partNumber, checksumHeaderName)
	}
	raw, err := base64.StdEncoding.DecodeString(string(partChecksumB64))
	if err != nil {
		return nil, nil, fmt.Errorf("part %d has invalid checksum encoding: %w", partNumber, err)
	}
	return raw, entry, nil
}

// matchesObjectChecksum accepts the computed checksum verbatim or, for a
// composite checksum, its bare base64 form without the "-N" part-count suffix.
func matchesObjectChecksum(provided, computed string) bool {
	if provided == computed {
		return true
	}
	if i := strings.LastIndexByte(computed, '-'); i > 0 {
		return provided == computed[:i]
	}
	return false
}

// computeCompositeChecksum computes a composite checksum from per-part checksums.
// It concatenates the raw (decoded) per-part checksums, hashes the result with the
// same algorithm, and returns the value as "base64-N" where N is the part count.
// This follows the AWS S3 multipart checksum specification.
// Returns an error if a part is missing its checksum (the upload was initiated with
// a checksum algorithm, so all parts must have been uploaded with checksums).
func computeCompositeChecksum(checksumHeaderName string, partEntries map[int][]*filer_pb.Entry, completedPartNumbers []int) (string, error) {
	// Determine the algorithm from the header name
	algo := checksumAlgorithmFromHeaderName(checksumHeaderName)
	if algo == ChecksumAlgorithmNone {
		return "", fmt.Errorf("unknown checksum algorithm for header %q", checksumHeaderName)
	}

	// Collect raw per-part checksums
	var combined []byte
	for _, partNumber := range completedPartNumbers {
		raw, _, err := decodePartChecksum(partNumber, partEntries[partNumber], checksumHeaderName)
		if err != nil {
			return "", err
		}
		combined = append(combined, raw...)
	}

	// Hash the concatenated raw checksums
	h := getCheckSumWriter(algo)
	if h == nil {
		return "", fmt.Errorf("failed to create hash writer for %s", checksumHeaderName)
	}
	h.Write(combined)
	compositeRaw := h.Sum(nil)
	return fmt.Sprintf("%s-%d", base64.StdEncoding.EncodeToString(compositeRaw), len(completedPartNumbers)), nil
}

// computeFullObjectChecksum computes a FULL_OBJECT checksum from per-part checksums
// by combining the per-part CRCs into the CRC of the whole object. The result is the
// base64-encoded whole-object checksum with NO "-N" suffix (a full-object checksum
// is indistinguishable from a single-part upload's checksum). This is required for
// CRC64NVME, which AWS only supports as a full-object checksum.
func computeFullObjectChecksum(checksumHeaderName string, partEntries map[int][]*filer_pb.Entry, completedPartNumbers []int) (string, error) {
	algo := checksumAlgorithmFromHeaderName(checksumHeaderName)
	params, ok := crcCombineParams[algo]
	if !ok {
		return "", fmt.Errorf("full object checksum not supported for %s", checksumHeaderName)
	}

	checksumBytes := int(params.width / 8)

	var combined uint64
	for i, partNumber := range completedPartNumbers {
		raw, entry, err := decodePartChecksum(partNumber, partEntries[partNumber], checksumHeaderName)
		if err != nil {
			return "", err
		}
		if len(raw) != checksumBytes {
			return "", fmt.Errorf("part %d checksum has unexpected length %d for %s", partNumber, len(raw), checksumHeaderName)
		}

		crc := util.BytesToUint64(raw)

		if i == 0 {
			combined = crc
		} else {
			partLen := filer.FileSize(entry)
			combined = combineCRC(combined, crc, partLen, params)
		}
	}

	// Write the low checksumBytes bytes of the combined CRC big-endian. We can't
	// use util.Uint64toBytes here because it unconditionally writes 8 bytes, which
	// would panic for narrower CRCs (e.g. 4-byte CRC32/CRC32C).
	out := make([]byte, checksumBytes)
	for i := 0; i < checksumBytes; i++ {
		out[checksumBytes-1-i] = byte(combined >> (i * 8))
	}

	return base64.StdEncoding.EncodeToString(out), nil
}

// checksumAlgorithmFromHeaderName maps a canonical header name back to its algorithm.
func checksumAlgorithmFromHeaderName(headerName string) ChecksumAlgorithm {
	for _, entry := range checksumHeaders {
		if entry.name == headerName {
			return entry.alg
		}
	}
	return ChecksumAlgorithmNone
}

// hasUndeclaredChecksum reports whether a completion carries a checksum that
// S3 refuses for an upload created without an algorithm.
func hasUndeclaredChecksum(r *http.Request, query url.Values) bool {
	for _, entry := range checksumHeaders {
		if checksumTypeSupportByAlgo[entry.alg].declared && lookupHeaderOrQuery(r, query, entry.header) != "" {
			return true
		}
	}
	return false
}

func checksumAlgorithmNameFromHeaderName(headerName string) string {
	for name, entry := range checksumAlgorithmMapping {
		if entry.name == headerName {
			return name
		}
	}
	return ""
}

func getEtagFromEntry(entry *filer_pb.Entry) string {
	if entry.Extended != nil {
		if etagBytes, ok := entry.Extended[s3_constants.ExtETagKey]; ok {
			etag := string(etagBytes)
			if len(etag) > 0 {
				if !strings.HasPrefix(etag, "\"") {
					return "\"" + etag + "\""
				}
				return etag
			}
			// Empty stored ETag — fall through to filer.ETag calculation
		}
	}
	// Fallback to filer.ETag which handles Attributes.Md5 consistently
	etag := filer.ETag(entry)
	entryName := entry.Name
	if entryName == "" {
		entryName = "entry"
	}
	glog.V(4).Infof("getEtagFromEntry: fallback to filer.ETag for %s: %s, chunkCount: %d", entryName, etag, len(entry.Chunks))
	return "\"" + etag + "\""
}

func normalizeCompletePartETag(partETag string) string {
	return strings.Trim(strings.TrimSpace(partETag), `"`)
}

type checksumTypeSupport struct {
	composite  bool
	fullObject bool
	declared   bool // CompleteMultipartUpload refuses it unless CreateMultipartUpload named it
}

var checksumTypeSupportByAlgo = map[ChecksumAlgorithm]checksumTypeSupport{
	ChecksumAlgorithmCRC32:     {composite: true, fullObject: true},
	ChecksumAlgorithmCRC32C:    {composite: true, fullObject: true},
	ChecksumAlgorithmCRC64NVMe: {fullObject: true},
	ChecksumAlgorithmSHA1:      {composite: true}, // Technically, fullObject could be supported, but is not yet implemented
	ChecksumAlgorithmSHA256:    {composite: true}, // Technically, fullObject could be supported, but is not yet implemented
	ChecksumAlgorithmSHA512:    {composite: true, declared: true},
	ChecksumAlgorithmMD5:       {composite: true, declared: true},
	ChecksumAlgorithmXXHASH64:  {composite: true, declared: true},
	ChecksumAlgorithmXXHASH3:   {composite: true, declared: true},
	ChecksumAlgorithmXXHASH128: {composite: true, declared: true},
}

func resolveMultipartChecksumType(algo ChecksumAlgorithm, requested string) (string, error) {
	support, ok := checksumTypeSupportByAlgo[algo]
	if !ok {
		return "", fmt.Errorf("unsupported checksum algorithm %v", algo)
	}

	switch strings.ToUpper(strings.TrimSpace(requested)) {
	case "":
		if support.composite {
			return s3_constants.ChecksumTypeComposite, nil
		}
		return s3_constants.ChecksumTypeFullObject, nil
	case s3_constants.ChecksumTypeComposite:
		if !support.composite {
			return "", fmt.Errorf("checksum algorithm %v does not support %s checksums", algo, s3_constants.ChecksumTypeComposite)
		}
		return s3_constants.ChecksumTypeComposite, nil
	case s3_constants.ChecksumTypeFullObject:
		if !support.fullObject {
			return "", fmt.Errorf("checksum algorithm %v does not support %s checksums", algo, s3_constants.ChecksumTypeFullObject)
		}
		return s3_constants.ChecksumTypeFullObject, nil
	default:
		return "", fmt.Errorf("invalid checksum type %q", requested)
	}
}
