package s3api

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"fmt"
	"hash"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// maxRowsPayloadBytes bounds a PutRows body as received and again once
// expanded from gzip.
const maxRowsPayloadBytes = 50 << 20

const (
	rowsPayloadFormatHeader = "X-Amz-Payload-Format"
	rowsPayloadFormatJSON   = "JSON"
	rowsPayloadFormatAvro   = "AVRO"
)

var errRowsPayloadTooLarge = errors.New("payload exceeds 50 MiB")

var errRowsBodyTimeout = &rowsError{status: http.StatusRequestTimeout, code: "RequestTimeout", message: "the request body did not arrive in time"}

// rowsError is a refusal of PutRows or GetChannel in the S3 Tables error
// envelope. Its message never carries payload values.
type rowsError struct {
	status  int
	code    string
	message string
}

func (e *rowsError) Error() string { return e.code + ": " + e.message }

func badRowsRequest(format string, args ...interface{}) *rowsError {
	return &rowsError{status: http.StatusBadRequest, code: s3tables.ErrCodeBadRequestException, message: fmt.Sprintf(format, args...)}
}

// rowsPayloadSpec is what the headers of a put say about its body.
type rowsPayloadSpec struct {
	format string
	gzip   bool
	// checksum is the algorithm of an x-amz-checksum-* header and expected its
	// value; a trailer checksum is verified by the aws-chunked reader instead.
	checksum ChecksumAlgorithm
	expected []byte
}

// parseRowsPayloadHeaders checks the headers of a put before its body is read:
// the payload format, the content encoding, a declared size within the limit,
// and exactly one payload checksum, in a header or an aws-chunked trailer.
func parseRowsPayloadHeaders(r *http.Request) (rowsPayloadSpec, error) {
	var spec rowsPayloadSpec
	switch format := r.Header.Get(rowsPayloadFormatHeader); format {
	case rowsPayloadFormatJSON, rowsPayloadFormatAvro:
		spec.format = format
	case "":
		return spec, badRowsRequest("x-amz-payload-format is required")
	default:
		return spec, badRowsRequest("x-amz-payload-format must be JSON or AVRO")
	}

	chunked := isRowsAwsChunked(r)
	for _, v := range r.Header.Values("Content-Encoding") {
		for _, part := range strings.Split(v, ",") {
			switch strings.ToLower(strings.TrimSpace(part)) {
			case "", "identity":
			case "aws-chunked":
				if !chunked {
					return spec, badRowsRequest("Content-Encoding aws-chunked needs a streaming x-amz-content-sha256")
				}
			case "gzip":
				if spec.gzip {
					return spec, badRowsRequest("Content-Encoding must be identity or a single gzip")
				}
				spec.gzip = true
			default:
				return spec, badRowsRequest("Content-Encoding must be identity or gzip")
			}
		}
	}

	declared := r.ContentLength
	if decoded, ok := decodedContentLength(r); ok && chunked {
		declared = decoded
	}
	if declared > maxRowsPayloadBytes {
		return spec, badRowsRequest("%s", errRowsPayloadTooLarge)
	}

	sdkAlgorithm := ChecksumAlgorithmNone
	if vals := r.Header.Values(s3_constants.AmzSdkChecksumAlgorithm); len(vals) > 0 {
		m, ok := checksumAlgorithmMapping[strings.ToUpper(vals[0])]
		if len(vals) != 1 || !ok {
			return spec, badRowsRequest("x-amz-sdk-checksum-algorithm must be one of CRC32, CRC32C, CRC64NVME, SHA1, SHA256, SHA512, MD5, XXHASH64, XXHASH3 or XXHASH128")
		}
		sdkAlgorithm = m.alg
	}

	var rawValue string
	for _, entry := range checksumHeaders {
		vals := r.Header.Values(entry.header)
		if len(vals) == 0 {
			continue
		}
		if len(vals) != 1 || spec.checksum != ChecksumAlgorithmNone {
			return spec, badRowsRequest("send exactly one payload checksum")
		}
		spec.checksum, rawValue = entry.alg, vals[0]
	}

	trailer := ChecksumAlgorithmNone
	if v := r.Header.Get(s3_constants.AmzTrailer); v != "" {
		if !chunked {
			return spec, badRowsRequest("x-amz-trailer needs an aws-chunked body")
		}
		alg, err := extractChecksumAlgorithm(v)
		if err != nil || alg == ChecksumAlgorithmNone {
			return spec, badRowsRequest("x-amz-trailer must name one payload checksum")
		}
		trailer = alg
	}

	sent := spec.checksum
	switch {
	case sent != ChecksumAlgorithmNone && trailer != ChecksumAlgorithmNone:
		return spec, badRowsRequest("send exactly one payload checksum")
	case trailer != ChecksumAlgorithmNone:
		sent = trailer
	case sent == ChecksumAlgorithmNone:
		return spec, badRowsRequest("a payload checksum is required: x-amz-checksum-crc32, -crc32c, -crc64nvme, -sha1, -sha256, -sha512, -md5, -xxhash64, -xxhash3 or -xxhash128")
	}
	if sdkAlgorithm != ChecksumAlgorithmNone && sdkAlgorithm != sent {
		return spec, badRowsRequest("x-amz-sdk-checksum-algorithm does not match the payload checksum")
	}
	if sent.refusedByFips140() {
		return spec, badRowsRequest("%s payload checksums are not available in FIPS mode", strings.ToUpper(strings.TrimPrefix(sent.String(), "x-amz-checksum-")))
	}

	if spec.checksum != ChecksumAlgorithmNone {
		size := getCheckSumWriter(spec.checksum).Size()
		decoded, err := base64.StdEncoding.DecodeString(rawValue)
		if err != nil || len(decoded) != size || base64.StdEncoding.EncodeToString(decoded) != rawValue {
			return spec, badRowsRequest("%s is not a base64 %d-byte checksum", spec.checksum, size)
		}
		spec.expected = decoded
	}
	return spec, nil
}

// readRowsPayload reads the body parseRowsPayloadHeaders described, verifies it
// against its checksum, and expands it from gzip. Neither the bytes received
// nor the expanded payload may exceed maxRowsPayloadBytes, and no buffer is
// ever sized past that from what the request claims.
func (s3a *S3ApiServer) readRowsPayload(r *http.Request, spec rowsPayloadSpec) ([]byte, error) {
	dataReader, errCode := requestDataReader(s3a, r, isRowsAwsChunked(r))
	if errCode != s3err.ErrNone {
		return nil, rowsErrorFromS3(errCode)
	}
	var src io.Reader = dataReader
	var hasher hash.Hash
	if spec.checksum != ChecksumAlgorithmNone {
		hasher = getCheckSumWriter(spec.checksum)
		src = io.TeeReader(src, hasher)
	}
	received, err := readAtMost(src, maxRowsPayloadBytes, rowsDeclaredSize(r))
	if err != nil {
		return nil, rowsBodyError(err)
	}
	if hasher != nil && !bytes.Equal(hasher.Sum(nil), spec.expected) {
		return nil, badRowsRequest("%s", s3err.ErrMsgPayloadChecksumMismatch)
	}
	if !spec.gzip {
		return received, nil
	}

	zr, err := gzip.NewReader(bytes.NewReader(received))
	if err != nil {
		return nil, badRowsRequest("payload is not valid gzip")
	}
	expanded, err := readAtMost(zr, maxRowsPayloadBytes, int64(len(received)))
	if errors.Is(err, errRowsPayloadTooLarge) {
		return nil, badRowsRequest("expanded payload exceeds 50 MiB")
	}
	if err != nil {
		return nil, badRowsRequest("payload is not valid gzip")
	}
	return expanded, nil
}

// isRowsAwsChunked reports an aws-chunked body by its x-amz-content-sha256.
// isAwsChunkedUpload recognizes only a PUT, and PutRows is a POST.
func isRowsAwsChunked(r *http.Request) bool {
	switch r.Header.Get("X-Amz-Content-Sha256") {
	case streamingContentSHA256, streamingContentSHA256Trailer, streamingUnsignedPayload:
		return true
	}
	return false
}

// rowsDeclaredSize is declaredUploadSize for a put: Content-Length, else the
// decoded length an aws-chunked body declares, else -1.
func rowsDeclaredSize(r *http.Request) int64 {
	if r.ContentLength >= 0 {
		return r.ContentLength
	}
	if decoded, ok := decodedContentLength(r); ok && isRowsAwsChunked(r) {
		return decoded
	}
	return -1
}

// rowsRequestCharge is what a put counts against the circuit breaker: its
// declared size, or the most it may send when it declares none.
func rowsRequestCharge(r *http.Request) int64 {
	return util.CountedUploadSize(rowsDeclaredSize(r), maxRowsPayloadBytes)
}

// rowsFirstBufferBytes caps the buffer a declared size gets before any of its
// bytes arrive.
const rowsFirstBufferBytes = 1 << 20

// readAtMost reads r to the end into a buffer first sized to hint, at most
// rowsFirstBufferBytes, which never grows past limit+1 bytes, and fails with
// errRowsPayloadTooLarge as soon as r has more than limit.
func readAtMost(r io.Reader, limit, hint int64) ([]byte, error) {
	size := int64(512)
	if hint > size {
		size = hint
	}
	if size > rowsFirstBufferBytes {
		size = rowsFirstBufferBytes
	}
	if size > limit+1 {
		size = limit + 1
	}
	buf := make([]byte, 0, size)
	for {
		if int64(len(buf)) > limit {
			return nil, errRowsPayloadTooLarge
		}
		if len(buf) == cap(buf) {
			grown := make([]byte, len(buf), min(2*int64(cap(buf)), limit+1))
			copy(grown, buf)
			buf = grown
		}
		n, err := r.Read(buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err == io.EOF {
			if int64(len(buf)) > limit {
				return nil, errRowsPayloadTooLarge
			}
			return buf, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// rowsBodyError names the check a failed body read tripped. Every failure is
// the client's: the body is the only thing being read.
func rowsBodyError(err error) *rowsError {
	switch {
	case errors.Is(err, errRowsPayloadTooLarge), errors.Is(err, errRequestBodyTooLarge):
		return badRowsRequest("%s", errRowsPayloadTooLarge)
	case errors.Is(err, os.ErrDeadlineExceeded):
		return errRowsBodyTimeout
	case err.Error() == s3err.ErrMsgChunkSignatureMismatch:
		return &rowsError{status: http.StatusForbidden, code: s3tables.ErrCodeAccessDeniedException, message: s3err.ErrMsgChunkSignatureMismatch}
	case err.Error() == s3err.ErrMsgPayloadChecksumMismatch,
		err.Error() == s3err.ErrMsgChecksumAlgorithmMismatch,
		err.Error() == s3err.ErrMsgContentSha256Mismatch,
		errors.Is(err, errContentSha256Mismatch),
		errors.Is(err, errContentMd5Mismatch),
		errors.Is(err, errDecodedLengthExceeded):
		return badRowsRequest("%s", err)
	}
	return badRowsRequest("could not read the request body")
}

// rowsErrorFromS3 maps a gateway error code, from authentication, the circuit
// breaker or the body reader, onto the errors these operations model.
func rowsErrorFromS3(code s3err.ErrorCode) *rowsError {
	apiErr := s3err.GetAPIError(code)
	switch {
	case code == s3err.ErrTooManyRequest || code == s3err.ErrRequestBytesExceed:
		return &rowsError{status: http.StatusTooManyRequests, code: s3tables.ErrCodeTooManyRequestsException, message: apiErr.Description}
	case code == s3err.ErrEntityTooLarge:
		return badRowsRequest("%s", errRowsPayloadTooLarge)
	case apiErr.HTTPStatusCode == http.StatusForbidden:
		return &rowsError{status: http.StatusForbidden, code: s3tables.ErrCodeAccessDeniedException, message: apiErr.Description}
	case apiErr.HTTPStatusCode == http.StatusServiceUnavailable:
		return &rowsError{status: http.StatusServiceUnavailable, code: s3tables.ErrCodeServiceUnavailableException, message: apiErr.Description}
	case apiErr.HTTPStatusCode >= http.StatusInternalServerError:
		return &rowsError{status: http.StatusInternalServerError, code: s3tables.ErrCodeInternalServerErrorException, message: apiErr.Description}
	}
	return badRowsRequest("%s", apiErr.Description)
}
