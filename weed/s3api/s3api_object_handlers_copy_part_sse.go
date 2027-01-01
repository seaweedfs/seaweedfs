package s3api

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// isTransientFilerError reports whether an error talking to the filer is
// retryable from the client's perspective (filer briefly unreachable, leader
// election in flight, deadline exceeded, etc.). Such errors should map to a
// 503 ServiceUnavailable response so SDK retry logic engages, rather than a
// 500 InternalError which most clients treat as fatal.
func isTransientFilerError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || errors.Is(err, errFilerConnNotReady) {
		return true
	}
	if s, ok := status.FromError(err); ok {
		switch s.Code() {
		case codes.Unavailable, codes.Canceled, codes.DeadlineExceeded, codes.ResourceExhausted, codes.Aborted:
			return true
		}
	}
	return false
}

// uploadEntryHasSSE reports whether the destination multipart upload was created
// with any server-side encryption configured (SSE-S3 or SSE-KMS — explicit at
// CreateMultipartUpload time or applied as bucket default — or SSE-C). It is used
// to decide whether UploadPartCopy must re-encrypt source bytes for the
// destination, rather than copying them as raw bytes (the fast path).
func uploadEntryHasSSE(uploadEntry *filer_pb.Entry) bool {
	return uploadEntrySSEMethod(uploadEntry) != "" || IsSSECEncrypted(uploadEntry.GetExtended())
}

// uploadEntrySSEMethod returns the x-amz-server-side-encryption of an upload,
// requested or the default of the bucket, or "" if it has none.
func uploadEntrySSEMethod(uploadEntry *filer_pb.Entry) string {
	extended := uploadEntry.GetExtended()
	if _, ok := extended[s3_constants.SeaweedFSSSEKMSKeyID]; ok {
		return s3_constants.SSEAlgorithmKMS
	}
	if string(extended[s3_constants.SeaweedFSSSES3Encryption]) == s3_constants.SSEAlgorithmAES256 {
		return s3_constants.SSEAlgorithmAES256
	}
	return ""
}

// checkPartEncryption compares the encryption headers of a part with what the
// upload was initiated with. A part under another customer key, or under none,
// would complete into an object that no key reads. A part with another method
// would not be stored as policies see it, which is by the upload. The KMS
// options always come from the upload, so those of the part are dropped.
func checkPartEncryption(r *http.Request, uploadEntry *filer_pb.Entry) s3err.ErrorCode {
	customerKey, err := ParseSSECHeaders(r)
	if err != nil {
		return MapSSECErrorToS3Error(err)
	}
	method := r.Header.Get(s3_constants.AmzServerSideEncryption)
	if customerKey != nil || method != "" {
		// Together with another method, the part would be encrypted twice.
		if errCode := ValidateRequestEncryption(r.Header); errCode != s3err.ErrNone {
			return errCode
		}
	}
	if method != "" && method != uploadEntrySSEMethod(uploadEntry) {
		return s3err.ErrSSEEncryptionTypeMismatch
	}
	keyMD5 := ""
	if customerKey != nil {
		keyMD5 = customerKey.KeyMD5
	}
	if keyMD5 != string(uploadEntry.GetExtended()[s3_constants.AmzServerSideEncryptionCustomerKeyMD5]) {
		return s3err.ErrSSEEncryptionTypeMismatch
	}
	r.Header.Del(s3_constants.AmzServerSideEncryptionAwsKmsKeyId)
	r.Header.Del(s3_constants.AmzServerSideEncryptionContext)
	r.Header.Del(s3_constants.AmzServerSideEncryptionBucketKeyEnabled)
	return s3err.ErrNone
}

func uploadEntryHasChecksum(uploadEntry *filer_pb.Entry) bool {
	if uploadEntry == nil || uploadEntry.Extended == nil {
		return false
	}
	headerName := string(uploadEntry.Extended[s3_constants.ExtChecksumAlgorithm])
	return checksumAlgorithmFromHeaderName(headerName) != ChecksumAlgorithmNone
}

// sourceEntryIsEncrypted reports whether the source object's chunks are
// ciphertext on disk and therefore cannot be raw-copied — they must be
// decrypted on read. That is SSE, and also -encryptVolumeData, whose per-chunk
// key only ever decrypts a whole chunk and whose chunks carry no ETag for the
// copied part to report.
func sourceEntryIsEncrypted(srcEntry *filer_pb.Entry) bool {
	if srcEntry == nil {
		return false
	}
	for _, c := range srcEntry.GetChunks() {
		if c.GetSseType() != filer_pb.SSEType_NONE || len(c.GetCipherKey()) > 0 {
			return true
		}
	}
	if srcEntry.Extended != nil {
		if _, ok := srcEntry.Extended[s3_constants.SeaweedFSSSES3Key]; ok {
			return true
		}
		if _, ok := srcEntry.Extended[s3_constants.SeaweedFSSSEKMSKey]; ok {
			return true
		}
		if _, ok := srcEntry.Extended[s3_constants.AmzServerSideEncryptionCustomerAlgorithm]; ok {
			return true
		}
	}
	return false
}

// readCloserAdapter pairs an arbitrary io.Reader with an io.Closer so callers
// can release the original underlying source even when the inner Reader (e.g.
// cipher.StreamReader, io.LimitReader) does not implement io.Closer.
type readCloserAdapter struct {
	io.Reader
	closer io.Closer
}

func (r *readCloserAdapter) Close() error {
	if r.closer == nil {
		return nil
	}
	return r.closer.Close()
}

// errCopySourceNotCached marks a remote source whose cached data is gone, as
// after an eviction. The retry of the client caches it again.
var errCopySourceNotCached = errors.New("copy source is not cached")

// errCopySourceSparse marks a copy source with more of a hole than is read for
// a checksum: its size alone says nothing about the data it holds.
var errCopySourceSparse = errors.New("copy source has too large a hole to read")

// readCopySource writes the plaintext of a copy source to w.
func (s3a *S3ApiServer) readCopySource(r *http.Request, source *filer_pb.Entry, w io.Writer) error {
	size := int64(filer.FileSize(source))
	if len(source.GetChunks()) == 0 {
		if source.IsInRemoteOnly() && len(source.Content) == 0 {
			return errCopySourceNotCached
		}
		var data []byte
		if len(source.Content) > 0 {
			var err error
			data, err = s3a.decryptInlineContent(source, IsSSECEncrypted(source.Extended), IsSSEKMSEncrypted(source.Extended), IsSSES3EncryptedInternal(source.Extended), r)
			if err != nil {
				return err
			}
		}
		if _, err := w.Write(data); err != nil {
			return err
		}
		// A file that was grown reads as zeros past its data.
		hole := size - int64(len(data))
		if hole > s3_constants.S3MaxPartSize {
			return errCopySourceSparse
		}
		if err := writeZeroBytes(r.Context(), w, hole); err != nil {
			return cmp.Or(copyAbandoned(r.Context()), err)
		}
		return nil
	}
	// The SSE readers need the data chunks. An update in place keeps the
	// manifests of its source, so only a copy of the entry is flattened.
	flat := &filer_pb.Entry{Attributes: source.Attributes, Chunks: source.Chunks, Extended: source.Extended, RemoteEntry: source.RemoteEntry}
	if _, err := s3a.flattenManifestChunks(r.Context(), flat); err != nil {
		return cmp.Or(copyAbandoned(r.Context()), fmt.Errorf("resolve source manifest chunks: %w", err))
	}
	hole := size
	for _, chunk := range flat.GetChunks() {
		hole -= int64(chunk.GetSize())
	}
	if hole > s3_constants.S3MaxPartSize {
		return errCopySourceSparse
	}
	reader, err := s3a.openSourcePlaintextReader(r.Context(), flat, r.Header, 0, size-1)
	var written int64
	if err == nil {
		written, err = io.Copy(w, reader)
		reader.Close()
	}
	if err != nil {
		return cmp.Or(copyAbandoned(r.Context()), err)
	}
	if written != size {
		return fmt.Errorf("read %d of %d bytes of the copy source", written, size)
	}
	return nil
}

// openSourcePlaintextReader returns a reader yielding the source object's
// plaintext bytes for [startOffset, endOffset], applying any necessary SSE
// decryption based on the source entry's metadata. copyHeaders carry the
// customer key of an SSE-C source.
//
// Used by CopyObjectPartHandler when source or destination is SSE-encrypted:
// the fast raw-chunk-copy path leaves destination chunks SseType=NONE and
// completedMultipartChunk's NONE→SSE_S3 backfill (PR #9224) then writes
// destination-baseIV-derived metadata onto bytes that were actually encrypted
// with the source's key — producing deterministic byte corruption on GET (#8908).
func (s3a *S3ApiServer) openSourcePlaintextReader(
	ctx context.Context,
	srcEntry *filer_pb.Entry,
	copyHeaders http.Header,
	startOffset, endOffset int64,
) (io.ReadCloser, error) {
	if srcEntry == nil {
		return nil, fmt.Errorf("nil source entry")
	}
	if endOffset < startOffset {
		return io.NopCloser(io.LimitReader(emptyReader{}, 0)), nil
	}
	sliceLen := endOffset - startOffset + 1

	switch s3a.detectPrimarySSEType(srcEntry) {
	case s3_constants.SSETypeS3:
		return s3a.openSSES3SourcePlaintextReader(ctx, srcEntry, startOffset, sliceLen)
	case s3_constants.SSETypeKMS:
		return s3a.openSSEKMSSourcePlaintextReader(ctx, srcEntry, startOffset, sliceLen)
	case s3_constants.SSETypeC:
		return s3a.openSSECSourcePlaintextReader(ctx, srcEntry, copyHeaders, startOffset, sliceLen)
	default:
		// Plaintext or volume-encrypted source: the chunk stream seeks, so ask
		// it for the range rather than reading and discarding the prefix.
		raw, err := s3a.getEncryptedStreamFromVolumes(ctx, srcEntry, startOffset, sliceLen)
		if err != nil {
			return nil, fmt.Errorf("open source: %w", err)
		}
		return raw, nil
	}
}

// openSSES3SourcePlaintextReader builds a decrypted reader for an SSE-S3
// source. It reuses buildMultipartSSES3Reader, which decrypts each chunk
// independently using its per-chunk metadata — correct for both multipart-SSE
// objects (multiple SSE-S3 chunks) and single-part SSE-S3 objects whose single
// chunk also carries per-chunk metadata after PR #9211.
//
// For older single-part SSE-S3 objects whose chunks lack per-chunk metadata,
// this falls back to the entry-level SSE-S3 key + the entry's stored IV,
// matching the read path's single-part fallback.
func (s3a *S3ApiServer) openSSES3SourcePlaintextReader(
	ctx context.Context,
	srcEntry *filer_pb.Entry,
	startOffset, sliceLen int64,
) (io.ReadCloser, error) {
	chunks := srcEntry.GetChunks()
	hasPerChunkSSE := false
	for _, c := range chunks {
		if c.GetSseType() == filer_pb.SSEType_SSE_S3 && len(c.GetSseMetadata()) > 0 {
			hasPerChunkSSE = true
			break
		}
	}

	if hasPerChunkSSE {
		sortedChunks, skip := sourceChunksFrom(chunks, startOffset)
		decReader, err := buildMultipartSSES3Reader(
			sortedChunks,
			GetSSES3KeyManager(),
			func(c *filer_pb.FileChunk) (io.ReadCloser, error) {
				return s3a.createEncryptedChunkReader(ctx, c)
			},
		)
		if err != nil {
			return nil, fmt.Errorf("build SSE-S3 source reader: %w", err)
		}
		// buildMultipartSSES3Reader returns a *lazyMultipartChunkReader whose
		// Close() releases the live chunk body. Use it as the closer.
		var closer io.Closer
		if rc, ok := decReader.(io.Closer); ok {
			closer = rc
		}
		return applyRange(&readCloserAdapter{Reader: decReader, closer: closer}, skip, sliceLen)
	}

	// Legacy single-part fallback: entry-level SeaweedFSSSES3Key + entry IV.
	keyData, ok := srcEntry.Extended[s3_constants.SeaweedFSSSES3Key]
	if !ok || len(keyData) == 0 {
		return nil, fmt.Errorf("SSE-S3 source has no per-chunk metadata and no entry-level SSE-S3 key")
	}
	keyManager := GetSSES3KeyManager()
	sseS3Key, err := DeserializeSSES3Metadata(keyData, keyManager)
	if err != nil {
		return nil, fmt.Errorf("deserialize entry-level SSE-S3 key: %w", err)
	}
	iv, err := GetSSES3IV(srcEntry, sseS3Key, keyManager)
	if err != nil {
		return nil, fmt.Errorf("get SSE-S3 IV: %w", err)
	}
	encStream, err := s3a.getEncryptedStreamFromVolumes(ctx, srcEntry, 0, int64(filer.FileSize(srcEntry)))
	if err != nil {
		return nil, fmt.Errorf("open ciphertext source: %w", err)
	}
	dec, err := CreateSSES3DecryptedReader(encStream, sseS3Key, iv)
	if err != nil {
		encStream.Close()
		return nil, fmt.Errorf("create SSE-S3 decrypted reader: %w", err)
	}
	rc, ok := dec.(io.ReadCloser)
	if !ok {
		rc = &readCloserAdapter{Reader: dec, closer: encStream}
	}
	return applyRange(rc, startOffset, sliceLen)
}

// openSSEKMSSourcePlaintextReader decrypts an SSE-KMS source the way GET does:
// chunks carrying their own SSE-KMS metadata (single-part puts, multipart
// parts, copies) each decrypt with it, and a source without any falls back to
// the entry-level key.
func (s3a *S3ApiServer) openSSEKMSSourcePlaintextReader(
	ctx context.Context,
	srcEntry *filer_pb.Entry,
	startOffset, sliceLen int64,
) (io.ReadCloser, error) {
	hasPerChunkSSE := slices.ContainsFunc(srcEntry.GetChunks(), func(c *filer_pb.FileChunk) bool {
		return c.GetSseType() == filer_pb.SSEType_SSE_KMS && len(c.GetSseMetadata()) > 0
	})
	if hasPerChunkSSE {
		chunks, skip := sourceChunksFrom(srcEntry.GetChunks(), startOffset)
		if slices.ContainsFunc(chunks, func(c *filer_pb.FileChunk) bool {
			return c.GetSseType() != filer_pb.SSEType_SSE_KMS && c.GetSseType() != filer_pb.SSEType_NONE
		}) {
			return nil, fmt.Errorf("SSE-KMS source holds chunks under another SSE type")
		}
		decReader, err := buildMultipartSSEKMSReader(chunks, deserializeEntrySSEKMSKey(srcEntry.Extended), func(c *filer_pb.FileChunk) (io.ReadCloser, error) {
			return s3a.createEncryptedChunkReader(ctx, c)
		})
		if err != nil {
			return nil, fmt.Errorf("build SSE-KMS source reader: %w", err)
		}
		var closer io.Closer
		if rc, ok := decReader.(io.Closer); ok {
			closer = rc
		}
		return applyRange(&readCloserAdapter{Reader: decReader, closer: closer}, skip, sliceLen)
	}

	keyData := srcEntry.Extended[s3_constants.SeaweedFSSSEKMSKey]
	if len(keyData) == 0 {
		return nil, fmt.Errorf("SSE-KMS source has no per-chunk metadata and no entry-level SSE-KMS key")
	}
	sseKMSKey, err := DeserializeSSEKMSMetadata(keyData)
	if err != nil {
		return nil, fmt.Errorf("deserialize entry-level SSE-KMS key: %w", err)
	}
	encStream, err := s3a.getEncryptedStreamFromVolumes(ctx, srcEntry, 0, int64(filer.FileSize(srcEntry)))
	if err != nil {
		return nil, fmt.Errorf("open ciphertext source: %w", err)
	}
	dec, err := CreateSSEKMSDecryptedReader(encStream, sseKMSKey)
	if err != nil {
		encStream.Close()
		return nil, fmt.Errorf("create SSE-KMS decrypted reader: %w", err)
	}
	return applyRange(&readCloserAdapter{Reader: dec, closer: encStream}, startOffset, sliceLen)
}

// openSSECSourcePlaintextReader decrypts an SSE-C source with the key the copy
// source headers carry, taking the IVs as GET does: each chunk's own when
// several have one, the entry's otherwise.
func (s3a *S3ApiServer) openSSECSourcePlaintextReader(
	ctx context.Context,
	srcEntry *filer_pb.Entry,
	copyHeaders http.Header,
	startOffset, sliceLen int64,
) (io.ReadCloser, error) {
	customerKey, err := ParseSSECCopySourceHeaders(&http.Request{Header: copyHeaders})
	if err != nil {
		return nil, fmt.Errorf("SSE-C source key: %w", err)
	}
	if customerKey == nil {
		return nil, fmt.Errorf("SSE-C source without its customer key")
	}

	perChunkIVs := 0
	for _, c := range srcEntry.GetChunks() {
		if c.GetSseType() == filer_pb.SSEType_SSE_C && len(c.GetSseMetadata()) > 0 {
			perChunkIVs++
		}
	}
	if perChunkIVs > 1 {
		chunks, skip := sourceChunksFrom(srcEntry.GetChunks(), startOffset)
		decReader, err := s3a.createMultipartSSECDecryptedReaderDirect(ctx, nil, customerKey, &filer_pb.Entry{Chunks: chunks})
		if err != nil {
			return nil, fmt.Errorf("build SSE-C source reader: %w", err)
		}
		var closer io.Closer
		if rc, ok := decReader.(io.Closer); ok {
			closer = rc
		}
		return applyRange(&readCloserAdapter{Reader: decReader, closer: closer}, skip, sliceLen)
	}

	iv, err := GetSSECIVFromMetadata(srcEntry.Extended)
	if err != nil {
		return nil, fmt.Errorf("SSE-C source: %w", err)
	}
	encStream, err := s3a.getEncryptedStreamFromVolumes(ctx, srcEntry, 0, int64(filer.FileSize(srcEntry)))
	if err != nil {
		return nil, fmt.Errorf("open ciphertext source: %w", err)
	}
	dec, err := CreateSSECDecryptedReader(encStream, customerKey, iv)
	if err != nil {
		encStream.Close()
		return nil, fmt.Errorf("create SSE-C decrypted reader: %w", err)
	}
	return applyRange(&readCloserAdapter{Reader: dec, closer: encStream}, startOffset, sliceLen)
}

// sourceChunksFrom returns the chunks, by offset, from the one holding offset
// on, and how far into it offset falls. Every chunk decrypts on its own, so a
// part copied from deep in a large source doesn't have to fetch and decrypt
// all the chunks before it.
func sourceChunksFrom(chunks []*filer_pb.FileChunk, offset int64) ([]*filer_pb.FileChunk, int64) {
	sorted := slices.Clone(chunks)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i].GetOffset() < sorted[j].GetOffset()
	})
	for i, c := range sorted {
		if c.GetOffset()+int64(c.GetSize()) > offset {
			return sorted[i:], max(offset-c.GetOffset(), 0)
		}
	}
	return nil, 0
}

// applyRange skips startOffset bytes from src and limits the result to
// sliceLen bytes. The returned ReadCloser closes the underlying source.
func applyRange(src io.ReadCloser, startOffset, sliceLen int64) (io.ReadCloser, error) {
	if startOffset > 0 {
		if _, err := io.CopyN(io.Discard, src, startOffset); err != nil {
			src.Close()
			return nil, fmt.Errorf("skip to range start %d: %w", startOffset, err)
		}
	}
	if sliceLen <= 0 {
		return &readCloserAdapter{Reader: io.LimitReader(src, 0), closer: src}, nil
	}
	return &readCloserAdapter{Reader: io.LimitReader(src, sliceLen), closer: src}, nil
}

// emptyReader yields no bytes. Used for empty-range UploadPartCopy.
type emptyReader struct{}

func (emptyReader) Read([]byte) (int, error) { return 0, io.EOF }

// applyDestSSEHeadersToCopyRequest stages the destination's SSE setup on the
// (cloned) request so that putToFiler's existing handleAllSSEEncryption picks
// it up. The upload-entry markers (laid down at CreateMultipartUpload) bind
// every part of the upload to the same key+baseIV, matching PutObjectPart.
func (s3a *S3ApiServer) applyDestSSEHeadersToCopyRequest(
	r *http.Request, uploadEntry *filer_pb.Entry, uploadID string,
) error {
	if uploadEntry == nil || uploadEntry.Extended == nil {
		return nil
	}
	if r.Header.Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm) != "" {
		return nil // the request has the key, and it wins over a bucket default
	}

	if keyIDBytes, hasKMS := uploadEntry.Extended[s3_constants.SeaweedFSSSEKMSKeyID]; hasKMS {
		// Mirror the SSE-KMS branch of PutObjectPartHandler: stage
		// X-Amz-Server-Side-Encryption=aws:kms plus the key ID, encryption
		// context, bucket-key flag and base IV onto the request.
		keyID := string(keyIDBytes)

		bucketKeyEnabled := false
		if v, ok := uploadEntry.Extended[s3_constants.SeaweedFSSSEKMSBucketKeyEnabled]; ok && string(v) == "true" {
			bucketKeyEnabled = true
		}

		var encryptionContext map[string]string
		if cb, ok := uploadEntry.Extended[s3_constants.SeaweedFSSSEKMSEncryptionContext]; ok {
			var err error
			if encryptionContext, err = parseEncryptionContext(string(cb)); err != nil {
				glog.Errorf("UploadPartCopy: failed to parse SSE-KMS context for upload %s: %v", uploadID, err)
				encryptionContext = nil
			}
		}
		if len(encryptionContext) == 0 {
			// Bucket and object are populated on the cloned request; reuse
			// the same builder PutObjectPartHandler does.
			bucket, object := s3_constants.GetBucketAndObject(r)
			encryptionContext = BuildEncryptionContext(bucket, object, bucketKeyEnabled)
		}

		var baseIV []byte
		if ivBytes, ok := uploadEntry.Extended[s3_constants.SeaweedFSSSEKMSBaseIV]; ok {
			decoded, decErr := base64.StdEncoding.DecodeString(string(ivBytes))
			if decErr != nil || len(decoded) != s3_constants.AESBlockSize {
				return fmt.Errorf("invalid SSE-KMS base IV on upload %s", uploadID)
			}
			baseIV = decoded
		} else {
			return fmt.Errorf("no SSE-KMS base IV on upload %s", uploadID)
		}

		r.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
		r.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, keyID)
		if bucketKeyEnabled {
			r.Header.Set(s3_constants.AmzServerSideEncryptionBucketKeyEnabled, "true")
		}
		if len(encryptionContext) > 0 {
			if cj, err := json.Marshal(encryptionContext); err == nil {
				r.Header.Set(s3_constants.AmzServerSideEncryptionContext, base64.StdEncoding.EncodeToString(cj))
			}
		}
		r.Header.Set(s3_constants.SeaweedFSSSEKMSBaseIVHeader, base64.StdEncoding.EncodeToString(baseIV))
		return nil
	}

	// SSE-S3 path: reuse the existing PutObjectPart helper unchanged. It is
	// pure header manipulation on r and does not touch S3ApiServer state.
	return s3a.handleSSES3MultipartHeaders(r, uploadEntry, uploadID)
}

func applyDestChecksumHeaderToCopyRequest(r *http.Request, uploadEntry *filer_pb.Entry) {
	if uploadEntry == nil || uploadEntry.Extended == nil {
		return
	}
	headerName := string(uploadEntry.Extended[s3_constants.ExtChecksumAlgorithm])
	if algorithm := checksumAlgorithmNameFromHeaderName(headerName); algorithm != "" {
		// Drop any inherited sdk-checksum selector; it outranks the header we set.
		r.Header.Del(s3_constants.AmzSdkChecksumAlgorithm)
		r.Header.Set(s3_constants.AmzChecksumAlgorithm, algorithm)
	}
}

func fakeContentRequest(orig *http.Request, body io.ReadCloser, contentLength int64) *http.Request {
	cloned := orig.Clone(orig.Context())
	cloned.Body = body
	cloned.ContentLength = contentLength
	if cloned.Header == nil {
		cloned.Header = http.Header{}
	} else {
		cloned.Header = cloned.Header.Clone()
	}
	cloned.Header.Set("Content-Length", strconv.FormatInt(contentLength, 10))
	cloned.Header.Del("X-Amz-Copy-Source")
	cloned.Header.Del("X-Amz-Copy-Source-Range")
	cloned.Header.Del("X-Amz-Metadata-Directive")
	cloned.Header.Del("X-Amz-Tagging-Directive")
	// Content-Md5 cannot be reproduced from the source plaintext without
	// streaming it once first; clear it so putToFiler doesn't validate.
	cloned.Header.Del("Content-Md5")
	return cloned
}

// copyObjectPartViaReencryption is the UploadPartCopy slow path: it re-streams the
// source range through putToFiler so the destination's SSE re-encryption and/or
// requested checksum are produced on write. A raw chunk copy can't: it would leave
// dest chunks under the source key (corrupt GET) and parts with no checksum
// (completion fails).
func (s3a *S3ApiServer) copyObjectPartViaReencryption(
	r *http.Request,
	srcEntry *filer_pb.Entry,
	startOffset, endOffset int64,
	dstBucket, dstObject, uploadID string,
	partID int,
	uploadEntry *filer_pb.Entry,
) (etag string, sseMetadata SSEResponseMetadata, errCode s3err.ErrorCode) {
	// An encrypted upload stores an IV with an empty part too.
	if endOffset < startOffset && !uploadEntryHasChecksum(uploadEntry) && !uploadEntryHasSSE(uploadEntry) {
		tag, code := s3a.writeEmptyCopyPart(dstBucket, dstObject, uploadID, partID)
		return tag, SSEResponseMetadata{}, code
	}
	sliceLen := int64(0)
	if endOffset >= startOffset {
		sliceLen = endOffset - startOffset + 1
	}

	srcReader, err := s3a.openSourcePlaintextReader(r.Context(), srcEntry, r.Header, startOffset, endOffset)
	if err != nil {
		glog.Errorf("UploadPartCopy: open source plaintext reader: %v", err)
		if isVolumeReadRefused(err) {
			return "", SSEResponseMetadata{}, s3err.ErrTooManyRequest
		}
		return "", SSEResponseMetadata{}, MapKMSErrorToS3Error(err)
	}
	defer srcReader.Close()
	srcReader = &rc{Reader: &s3_sse.FullLengthReader{LimitedReader: io.LimitedReader{R: srcReader, N: sliceLen}}, Closer: srcReader}

	cloned := fakeContentRequest(r, srcReader, sliceLen)
	if err := s3a.applyDestSSEHeadersToCopyRequest(cloned, uploadEntry, uploadID); err != nil {
		glog.Errorf("UploadPartCopy: apply destination SSE headers: %v", err)
		return "", SSEResponseMetadata{}, s3err.ErrInternalError
	}
	applyDestChecksumHeaderToCopyRequest(cloned, uploadEntry)

	filePath := s3a.genPartUploadPath(dstBucket, uploadID, partID)
	tag, code, putSSE := s3a.putToFiler(withMultipartPart(cloned, s3a.uploadFiler(dstBucket, dstObject)), filePath, srcReader, dstBucket, "", partID, 0, nil, false, s3a.toFilerPath(dstBucket, dstObject))
	if code == s3err.ErrIncompleteBody {
		// The body that ended early is the source, not the client's.
		code = s3err.ErrInternalError
	}
	if code != s3err.ErrNone {
		return "", SSEResponseMetadata{}, code
	}
	return tag, putSSE, s3err.ErrNone
}

// writeEmptyCopyPart writes a 0-byte part entry for an empty UploadPartCopy
// range, mirroring the legacy fast path's handling of endOffset < startOffset.
func (s3a *S3ApiServer) writeEmptyCopyPart(dstBucket, dstObject, uploadID string, partID int) (string, s3err.ErrorCode) {
	uploadDir, partName := s3a.copyPartLocation(dstBucket, uploadID, partID)
	upload := s3a.uploadFiler(dstBucket, dstObject)
	emptyMd5 := util.Md5(nil)
	emptyETag := fmt.Sprintf("%x", emptyMd5)
	if err := upload.mkFile(uploadDir, partName, nil, func(e *filer_pb.Entry) {
		if e.Attributes == nil {
			e.Attributes = &filer_pb.FuseAttributes{}
		}
		e.Attributes.FileSize = 0
		e.Attributes.Md5 = emptyMd5
		if e.Extended == nil {
			e.Extended = map[string][]byte{}
		}
		e.Extended[s3_constants.ExtETagKey] = []byte(emptyETag)
	}); err != nil {
		return "", s3err.ErrInternalError
	}
	return emptyETag, s3err.ErrNone
}
