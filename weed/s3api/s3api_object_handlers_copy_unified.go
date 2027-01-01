package s3api

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
)

// executeUnifiedCopyStrategy executes the appropriate copy strategy based on encryption state
// Returns chunks and destination metadata that should be applied to the destination entry.
func (s3a *S3ApiServer) executeUnifiedCopyStrategy(entry *filer_pb.Entry, r *http.Request, srcBucket, dstBucket, srcObject, dstObject string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	// Per-chunk copy must see data chunks: a manifest chunk copied raw becomes
	// object data. Resolved manifests stay with the source.
	if _, err := s3a.flattenManifestChunks(r.Context(), entry); err != nil {
		return nil, nil, fmt.Errorf("resolve source manifest chunks: %w", err)
	}

	// Detect encryption state (using entry-aware detection for multipart objects)
	srcPath := fmt.Sprintf("%s/%s", s3a.bucketDir(srcBucket), srcObject)
	dstPath := fmt.Sprintf("%s/%s", s3a.bucketDir(dstBucket), dstObject)
	state := DetectEncryptionStateWithEntry(entry, r, srcPath, dstPath)

	// Debug logging for encryption state

	// Apply bucket default encryption if no explicit encryption specified
	s3a.applyCopyBucketDefaultEncryption(state, dstBucket)

	// Determine copy strategy
	strategy, err := determineEntryCopyStrategy(state, entry, r)
	if err != nil {
		return nil, nil, err
	}

	glog.V(2).Infof("Unified copy strategy for %s → %s: %v", srcPath, dstPath, strategy)

	// Calculate optimized sizes for the strategy
	sizeCalc := CalculateOptimizedSizes(entry, r, strategy)
	glog.V(2).Infof("Size calculation: src=%d, target=%d, actual=%d, overhead=%d, preallocate=%v",
		sizeCalc.SourceSize, sizeCalc.TargetSize, sizeCalc.ActualContentSize,
		sizeCalc.EncryptionOverhead, sizeCalc.CanPreallocate)

	// Execute strategy
	var dstChunks []*filer_pb.FileChunk
	var dstMetadata map[string][]byte
	switch strategy {
	case CopyStrategyDirect:
		dstChunks, err = s3a.copyChunks(r.Context(), entry, dstPath)

	case CopyStrategyKeyRotation, CopyStrategyReencrypt:
		dstChunks, dstMetadata, err = s3a.executeReencryptCopy(entry, r, state, dstBucket, dstPath)

	case CopyStrategyEncrypt:
		dstChunks, dstMetadata, err = s3a.executeEncryptCopy(entry, r, state, dstBucket, dstPath)

	case CopyStrategyDecrypt:
		dstChunks, dstMetadata, err = s3a.executeDecryptCopy(entry, r, state, dstPath)

	default:
		err = fmt.Errorf("unknown unified copy strategy: %v", strategy)
	}
	if err != nil {
		return nil, nil, err
	}
	keepChunkPrecedence(dstChunks, entry.GetChunks())
	return dstChunks, dstMetadata, nil
}

// determineEntryCopyStrategy is DetermineUnifiedCopyStrategy for an entry whose
// chunks may not all be encrypted alike. Copied as they are, or as the entry is
// encrypted, some would stay in plain in an encrypted object.
func determineEntryCopyStrategy(state *EncryptionState, entry *filer_pb.Entry, r *http.Request) (UnifiedCopyStrategy, error) {
	strategy, err := DetermineUnifiedCopyStrategy(state, entry.Extended, r)
	if err == nil && state.IsTargetEncrypted() && hasMixedSSEChunks(entry) {
		return CopyStrategyReencrypt, nil
	}
	return strategy, err
}

// hasMixedSSEChunks reports whether the data chunks of entry differ in their
// encryption type. Plain ones get beside encrypted ones by writes that do not
// go through S3: the filer appends to an object as it is.
func hasMixedSSEChunks(entry *filer_pb.Entry) bool {
	var first *filer_pb.FileChunk
	for _, chunk := range entry.GetChunks() {
		if chunk.IsChunkManifest {
			continue
		}
		if first == nil {
			first = chunk
		} else if chunk.GetSseType() != first.GetSseType() {
			return true
		}
	}
	return false
}

// isDirectCopy reports whether executeUnifiedCopyStrategy will copy the chunks as
// they are stored, under the data keys they have.
func (s3a *S3ApiServer) isDirectCopy(entry *filer_pb.Entry, r *http.Request, srcBucket, srcObject, dstBucket, dstObject string) bool {
	srcPath := fmt.Sprintf("%s/%s", s3a.bucketDir(srcBucket), srcObject)
	dstPath := fmt.Sprintf("%s/%s", s3a.bucketDir(dstBucket), dstObject)
	state := DetectEncryptionStateWithEntry(entry, r, srcPath, dstPath)
	s3a.applyCopyBucketDefaultEncryption(state, dstBucket)
	strategy, err := determineEntryCopyStrategy(state, entry, r)
	return err == nil && strategy == CopyStrategyDirect
}

// mapCopyErrorToS3Error maps various copy errors to appropriate S3 error codes
func (s3a *S3ApiServer) mapCopyErrorToS3Error(err error) s3err.ErrorCode {
	if err == nil {
		return s3err.ErrNone
	}

	if errors.Is(err, errCopyAbandoned) {
		return s3err.ErrClientDisconnected
	}

	if errors.Is(err, errCopySourceNotCached) {
		return s3err.ErrServiceUnavailable
	}

	if errors.Is(err, errCopySourceSparse) {
		return s3err.ErrEntityTooLarge
	}

	// Check for read-only errors (quota enforcement)
	// Uses errors.Is() to properly detect wrapped errors
	if errors.Is(err, weed_server.ErrReadOnly) {
		// Bucket is read-only due to quota enforcement or other configuration
		// Return 403 Forbidden per S3 semantics (similar to MinIO's quota enforcement)
		return s3err.ErrAccessDenied
	}

	// A destination volume short of upload budget, or a chunk write that
	// stalled through its retries, is load the client should back off from:
	// SlowDown, as for PutObject, not a 500 it cannot tell from a fault. A
	// streamed copy's POST carries the volume's refusal in its own error.
	var copyErr *copyUploadError
	if operation.IsUploadOverloaded(err) || errors.Is(err, operation.ErrUploadStalled) || errors.As(err, &copyErr) && copyErr.overloaded() {
		return s3err.ErrTooManyRequest
	}
	// So is a source the volume servers refused to read for load: a streamed
	// copy marks it itself, a buffered one (encrypted or rewritten chunks)
	// carries the volume servers' 429 or 503.
	if errors.Is(err, errCopyOverUploadBudget) || errors.Is(err, errCopySourceOverloaded) || isVolumeReadRefused(err) {
		return s3err.ErrTooManyRequest
	}
	// So is a cluster with no writable volume to offer the copy in time.
	if isAssignOutOfCapacity(err) {
		return s3err.ErrTooManyRequest
	}
	if operation.IsStorageFullError(err) {
		return s3err.ErrStorageFull
	}

	var kmsErr *kms.KMSError
	if errors.As(err, &kmsErr) || errors.Is(err, s3_sse.ErrEncryptionNotConfigured) {
		return MapKMSErrorToS3Error(err)
	}

	// Check for SSE-C errors
	if ssecErr := MapSSECErrorToS3Error(err); ssecErr != s3err.ErrInvalidRequest {
		return ssecErr
	}

	var validationErr *CopyValidationError
	if errors.As(err, &validationErr) {
		return validationErr.Code
	}

	// Default to internal error for unknown errors
	return s3err.ErrInternalError
}

// executeEncryptCopy handles plain → encrypted copies
func (s3a *S3ApiServer) executeEncryptCopy(entry *filer_pb.Entry, r *http.Request, state *EncryptionState, dstBucket, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	if state.DstSSEC {
		// Use existing SSE-C copy logic
		return s3a.copyChunksWithSSEC(entry, r, dstPath)
	}

	if state.DstSSEKMS {
		// Use existing SSE-KMS copy logic - metadata is now generated internally
		chunks, dstMetadata, err := s3a.copyChunksWithSSEKMS(entry, r, dstBucket, dstPath)
		return chunks, dstMetadata, err
	}

	if state.DstSSES3 {
		// Use chunk-by-chunk copy for SSE-S3 encryption (consistent with SSE-C and SSE-KMS)
		glog.V(2).Infof("Plain→SSE-S3 copy: using unified multipart encrypt copy")
		return s3a.copyMultipartCrossEncryption(entry, r, state, dstBucket, dstPath)
	}

	return nil, nil, fmt.Errorf("unknown target encryption type")
}

// executeDecryptCopy handles encrypted → plain copies
func (s3a *S3ApiServer) executeDecryptCopy(entry *filer_pb.Entry, r *http.Request, state *EncryptionState, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	// Use unified multipart-aware decrypt copy for all encryption types (consistent chunk-by-chunk)
	if state.SrcSSEC || state.SrcSSEKMS || state.SrcSSES3 {
		glog.V(2).Infof("Encrypted→Plain copy: using unified multipart decrypt copy")
		return s3a.copyMultipartCrossEncryption(entry, r, state, "", dstPath)
	}

	return nil, nil, fmt.Errorf("unknown source encryption type")
}

// executeReencryptCopy handles encrypted → encrypted copies with different keys/methods
func (s3a *S3ApiServer) executeReencryptCopy(entry *filer_pb.Entry, r *http.Request, state *EncryptionState, dstBucket, dstPath string) ([]*filer_pb.FileChunk, map[string][]byte, error) {
	// Use chunk-by-chunk approach for all cross-encryption scenarios (consistent behavior)
	mixed := hasMixedSSEChunks(entry)
	if state.SrcSSEC && state.DstSSEC && !mixed {
		return s3a.copyChunksWithSSEC(entry, r, dstPath)
	}

	if state.SrcSSEKMS && state.DstSSEKMS && !mixed {
		// Use existing SSE-KMS copy logic - metadata is now generated internally
		chunks, dstMetadata, err := s3a.copyChunksWithSSEKMS(entry, r, dstBucket, dstPath)
		return chunks, dstMetadata, err
	}

	// All other cross-encryption scenarios use unified multipart copy
	// This includes: SSE-C↔SSE-KMS, SSE-C↔SSE-S3, SSE-KMS↔SSE-S3, SSE-S3↔SSE-S3,
	// and a source with mixed chunks, each of which is read by its own type
	glog.V(2).Infof("Cross-encryption copy: using unified multipart copy")
	return s3a.copyMultipartCrossEncryption(entry, r, state, dstBucket, dstPath)
}

// applyCopyBucketDefaultEncryption applies the destination bucket's default encryption settings if no explicit encryption is specified
func (s3a *S3ApiServer) applyCopyBucketDefaultEncryption(state *EncryptionState, dstBucket string) {
	if !state.IsTargetEncrypted() {
		bucketMetadata, err := s3a.getBucketMetadata(dstBucket)
		if err == nil && bucketMetadata != nil && bucketMetadata.Encryption != nil {
			switch bucketMetadata.Encryption.SseAlgorithm {
			case "aws:kms":
				state.DstSSEKMS = true
			case "AES256":
				state.DstSSES3 = true
			}
		}
	}
}

// applyCopyBucketDefaultEncryptionHeaders surfaces a bucket's default
// encryption as request headers, so multi-chunk copy paths that only read
// request headers honor it too.
func applyCopyBucketDefaultEncryptionHeaders(r *http.Request, cfg *s3_pb.EncryptionConfiguration) {
	if cfg == nil {
		return
	}
	switch cfg.SseAlgorithm {
	case EncryptionTypeKMS:
		r.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
		r.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, sseKMSKeyIDOrDefault(cfg.KmsKeyId))
		if cfg.BucketKeyEnabled {
			r.Header.Set(s3_constants.AmzServerSideEncryptionBucketKeyEnabled, "true")
		}
	case EncryptionTypeAES256:
		r.Header.Set(s3_constants.AmzServerSideEncryption, "AES256")
	}
}
