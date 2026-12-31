package s3api

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"hash/crc32"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
)

// getDefaultTimestamp returns a current timestamp for tests
func getDefaultTimestamp() string {
	return time.Now().UTC().Format(iso8601Format)
}

const (
	defaultTimestamp       = "20130524T000000Z" // Legacy constant for reference
	defaultBucketName      = "examplebucket"
	defaultAccessKeyId     = UserAccessKeyPrefix + "IOSFODNN7EXAMPLE"
	defaultSecretAccessKey = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	defaultRegion          = "us-east-1"
)

func TestExtractChecksumAlgorithmIsCaseInsensitive(t *testing.T) {
	got, err := extractChecksumAlgorithm("X-Amz-Checksum-Crc32")
	if err != nil {
		t.Fatalf("extractChecksumAlgorithm returned error: %v", err)
	}
	if got != ChecksumAlgorithmCRC32 {
		t.Fatalf("extractChecksumAlgorithm() = %v, want %v", got, ChecksumAlgorithmCRC32)
	}
}

func generateStreamingUnsignedPayloadTrailerPayload(includeFinalCRLF bool) string {
	// This test will implement the following scenario:
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html

	chunk1 := "2000\r\n" + strings.Repeat("a", 8192) + "\r\n"
	chunk2 := "2000\r\n" + strings.Repeat("a", 8192) + "\r\n"
	chunk3 := "400\r\n" + strings.Repeat("a", 1024) + "\r\n"

	chunk4 := "0\r\n" /* the last chunk is empty */

	if includeFinalCRLF {
		// Some clients omit the final CRLF, so we need to test that case as well
		chunk4 += "\r\n"
	}

	data := strings.Repeat("a", 17408)
	writer := crc32.NewIEEE()
	_, err := writer.Write([]byte(data))

	if err != nil {
		fmt.Println("Error:", err)
	}
	checksum := writer.Sum(nil)
	base64EncodedChecksum := base64.StdEncoding.EncodeToString(checksum)
	trailer := "x-amz-checksum-crc32:" + base64EncodedChecksum + "\n\r\n\r\n\r\n"

	payload := chunk1 + chunk2 + chunk3 + chunk4 + trailer
	return payload
}

func NewRequestStreamingUnsignedPayloadTrailer(includeFinalCRLF bool) (*http.Request, error) {
	// This test will implement the following scenario:
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html

	payload := generateStreamingUnsignedPayloadTrailerPayload(includeFinalCRLF)
	req, err := http.NewRequest("PUT", "http://amzn-s3-demo-bucket/Key+", bytes.NewReader([]byte(payload)))
	if err != nil {
		return nil, err
	}

	req.Header.Set("Host", "amzn-s3-demo-bucket")
	req.Header.Set("x-amz-date", getDefaultTimestamp())
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", "17408")
	req.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
	req.Header.Set("x-amz-trailer", "x-amz-checksum-crc32")

	return req, nil
}

func TestNewSignV4ChunkedReaderStreamingUnsignedPayloadTrailer(t *testing.T) {
	// This test will implement the following scenario:
	// https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
	iam := setupIam()

	req, err := NewRequestStreamingUnsignedPayloadTrailer(true)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}
	// The expected payload a long string of 'a's
	expectedPayload := strings.Repeat("a", 17408)

	runWithRequest(iam, req, t, expectedPayload)

	req, err = NewRequestStreamingUnsignedPayloadTrailer(false)
	if err != nil {
		t.Fatalf("Failed to create request: %v", err)
	}
	runWithRequest(iam, req, t, expectedPayload)
}

func runWithRequest(iam *IdentityAccessManagement, req *http.Request, t *testing.T, expectedPayload string) {
	reader, errCode := iam.newChunkedReader(req)
	assert.NotNil(t, reader)
	assert.Equal(t, s3err.ErrNone, errCode)

	data, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("Failed to read data: %v", err)
	}

	assert.Equal(t, expectedPayload, string(data))
}

func setupIam() *IdentityAccessManagement {
	// Create an IdentityAccessManagement instance
	// Add default access keys and secrets

	iam := &IdentityAccessManagement{
		identities:        []*Identity{},
		accessKeyIdent:    map[string]*Identity{},
		accounts:          map[string]*Account{},
		emailAccount:      map[string]*Account{},
		hashes:            map[string]*sync.Pool{},
		hashCounters:      map[string]*int32{},
		identityAnonymous: nil,
		domain:            "",
		isAuthEnabled:     true,
	}

	iam.identities = append(iam.identities, &Identity{
		Name: "default",
		Credentials: []*Credential{
			{
				AccessKey: defaultAccessKeyId,
				SecretKey: defaultSecretAccessKey,
			},
		},
		Actions: []Action{
			"Read",
			"Write",
			"List",
		},
	})

	iam.accessKeyIdent[defaultAccessKeyId] = iam.identities[0]
	return iam
}

// TestSignedStreamingUpload tests streaming uploads with signed chunks
// This replaces the removed AWS example test with a dynamic signature generation approach
func TestSignedStreamingUpload(t *testing.T) {
	iam := setupIam()

	// Create a simple streaming upload with 2 chunks
	chunk1Data := strings.Repeat("a", 1024)
	chunk2Data := strings.Repeat("b", 512)

	// Use current time for signatures
	now := time.Now().UTC()
	amzDate := now.Format(iso8601Format)
	dateStamp := now.Format(yyyymmdd)

	// Calculate seed signature
	scope := dateStamp + "/" + defaultRegion + "/s3/aws4_request"

	// Build canonical request for seed signature
	hashedPayload := "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	canonicalHeaders := "content-encoding:aws-chunked\n" +
		"host:s3.amazonaws.com\n" +
		"x-amz-content-sha256:" + hashedPayload + "\n" +
		"x-amz-date:" + amzDate + "\n" +
		"x-amz-decoded-content-length:1536\n"
	signedHeaders := "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length"

	canonicalRequest := "PUT\n" +
		"/test-bucket/test-object\n" +
		"\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		hashedPayload

	canonicalRequestHash := getSHA256Hash([]byte(canonicalRequest))
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + canonicalRequestHash

	signingKey := getSigningKey(defaultSecretAccessKey, dateStamp, defaultRegion, "s3")
	seedSignature := getSignature(signingKey, stringToSign)

	// Calculate chunk signatures
	chunk1Hash := getSHA256Hash([]byte(chunk1Data))
	chunk1StringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		seedSignature + "\n" + emptySHA256 + "\n" + chunk1Hash
	chunk1Signature := getSignature(signingKey, chunk1StringToSign)

	chunk2Hash := getSHA256Hash([]byte(chunk2Data))
	chunk2StringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		chunk1Signature + "\n" + emptySHA256 + "\n" + chunk2Hash
	chunk2Signature := getSignature(signingKey, chunk2StringToSign)

	finalStringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		chunk2Signature + "\n" + emptySHA256 + "\n" + emptySHA256
	finalSignature := getSignature(signingKey, finalStringToSign)

	// Build the chunked payload
	payload := fmt.Sprintf("400;chunk-signature=%s\r\n%s\r\n", chunk1Signature, chunk1Data) +
		fmt.Sprintf("200;chunk-signature=%s\r\n%s\r\n", chunk2Signature, chunk2Data) +
		fmt.Sprintf("0;chunk-signature=%s\r\n\r\n", finalSignature)

	// Create the request
	req, err := http.NewRequest("PUT", "http://s3.amazonaws.com/test-bucket/test-object",
		bytes.NewReader([]byte(payload)))
	assert.NoError(t, err)

	req.Header.Set("Host", "s3.amazonaws.com")
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", hashedPayload)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", "1536")

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		defaultAccessKeyId, scope, signedHeaders, seedSignature)
	req.Header.Set("Authorization", authHeader)

	// Test the chunked reader
	reader, errCode := iam.newChunkedReader(req)
	assert.Equal(t, s3err.ErrNone, errCode)
	assert.NotNil(t, reader)

	// Read and verify the payload
	data, err := io.ReadAll(reader)
	assert.NoError(t, err)
	assert.Equal(t, chunk1Data+chunk2Data, string(data))
}

// createTrailerStreamingRequest creates a streaming upload request with trailer for testing.
// If useValidTrailerSignature is true, uses a correctly calculated trailer signature;
// otherwise uses an intentionally wrong signature for negative testing.
func createTrailerStreamingRequest(t *testing.T, useValidTrailerSignature bool) (*http.Request, string) {
	chunk1Data := "hello world\n"
	chunk1DataLen := len(chunk1Data)
	chunk1DataLenHex := fmt.Sprintf("%x", chunk1DataLen)

	// Use current time for signatures
	now := time.Now().UTC()
	amzDate := now.Format(iso8601Format)
	dateStamp := now.Format(yyyymmdd)

	// Calculate seed signature
	scope := dateStamp + "/" + defaultRegion + "/s3/aws4_request"

	// Build canonical request for seed signature
	hashedPayload := "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER"
	canonicalHeaders := "content-encoding:aws-chunked\n" +
		"host:s3.amazonaws.com\n" +
		"x-amz-content-sha256:" + hashedPayload + "\n" +
		"x-amz-date:" + amzDate + "\n" +
		fmt.Sprintf("x-amz-decoded-content-length:%d\n", chunk1DataLen) +
		"x-amz-trailer:x-amz-checksum-crc32\n"
	signedHeaders := "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length;x-amz-trailer"

	canonicalRequest := "PUT\n" +
		"/test-bucket/test-object\n" +
		"\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		hashedPayload

	canonicalRequestHash := getSHA256Hash([]byte(canonicalRequest))
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + canonicalRequestHash

	signingKey := getSigningKey(defaultSecretAccessKey, dateStamp, defaultRegion, "s3")
	seedSignature := getSignature(signingKey, stringToSign)

	// Calculate chunk signatures
	chunk1Hash := getSHA256Hash([]byte(chunk1Data))
	chunk1StringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		seedSignature + "\n" + emptySHA256 + "\n" + chunk1Hash
	chunk1Signature := getSignature(signingKey, chunk1StringToSign)

	// Final chunk (0 bytes)
	finalStringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		chunk1Signature + "\n" + emptySHA256 + "\n" + emptySHA256
	finalSignature := getSignature(signingKey, finalStringToSign)

	// Calculate CRC32 checksum for trailer
	crcWriter := crc32.NewIEEE()
	_, crcErr := crcWriter.Write([]byte(chunk1Data))
	assert.NoError(t, crcErr)
	checksum := crcWriter.Sum(nil)
	base64EncodedChecksum := base64.StdEncoding.EncodeToString(checksum)

	// The on-wire trailer format uses \r\n (HTTP/aws-chunked convention)
	trailerOnWire := "x-amz-checksum-crc32:" + base64EncodedChecksum + "\r\n"

	// Calculate or use wrong trailer signature
	var trailerSignature string
	if useValidTrailerSignature {
		// The canonical trailer content uses \n for signing (per AWS SigV4 spec)
		trailerCanonical := "x-amz-checksum-crc32:" + base64EncodedChecksum + "\n"
		trailerHash := getSHA256Hash([]byte(trailerCanonical))
		trailerStringToSign := "AWS4-HMAC-SHA256-TRAILER\n" + amzDate + "\n" + scope + "\n" +
			finalSignature + "\n" + trailerHash
		trailerSignature = getSignature(signingKey, trailerStringToSign)
	} else {
		// Intentionally wrong signature for negative testing
		trailerSignature = "0000000000000000000000000000000000000000000000000000000000000000"
	}

	// Build the chunked payload with trailer and trailer signature
	payload := fmt.Sprintf("%s;chunk-signature=%s\r\n%s\r\n", chunk1DataLenHex, chunk1Signature, chunk1Data) +
		fmt.Sprintf("0;chunk-signature=%s\r\n", finalSignature) +
		trailerOnWire +
		"x-amz-trailer-signature:" + trailerSignature + "\r\n" +
		"\r\n"

	// Create the request
	req, err := http.NewRequest("PUT", "http://s3.amazonaws.com/test-bucket/test-object",
		bytes.NewReader([]byte(payload)))
	assert.NoError(t, err)

	req.Header.Set("Host", "s3.amazonaws.com")
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", hashedPayload)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", fmt.Sprintf("%d", chunk1DataLen))
	req.Header.Set("x-amz-trailer", "x-amz-checksum-crc32")

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		defaultAccessKeyId, scope, signedHeaders, seedSignature)
	req.Header.Set("Authorization", authHeader)

	return req, chunk1Data
}

// TestSignedStreamingUploadWithTrailer tests streaming uploads with signed chunks and trailers
// This tests the STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER content-sha256 header value
// which is used by AWS SDK v2 when checksum validation is enabled
func TestSignedStreamingUploadWithTrailer(t *testing.T) {
	iam := setupIam()
	req, expectedData := createTrailerStreamingRequest(t, true)

	// Test the chunked reader
	reader, errCode := iam.newChunkedReader(req)
	assert.Equal(t, s3err.ErrNone, errCode)
	assert.NotNil(t, reader)

	// Read and verify the payload
	data, err := io.ReadAll(reader)
	assert.NoError(t, err)
	assert.Equal(t, expectedData, string(data))
}

func TestSignedStreamingUploadWithTrailerInvalidSignature(t *testing.T) {
	iam := setupIam()
	req, _ := createTrailerStreamingRequest(t, false)

	reader, errCode := iam.newChunkedReader(req)
	assert.Equal(t, s3err.ErrNone, errCode)

	_, err := io.ReadAll(reader)
	assert.ErrorContains(t, err, s3err.ErrMsgChunkSignatureMismatch)
}

// A signed stream read for a PutObject must carry every signature it signs:
// without them the body, or the trailer checksum, is not authenticated.
func TestSignedStreamingUploadRequiresSignatures(t *testing.T) {
	s3a := &S3ApiServer{iam: setupIam()}
	chunkSignature := regexp.MustCompile(`;chunk-signature=[0-9a-f]+`)
	trailerSignature := regexp.MustCompile(`x-amz-trailer-signature:[0-9a-f]+\r\n`)
	read := func(rewrite func(string) string) error {
		req, _ := createTrailerStreamingRequest(t, true)
		body, err := io.ReadAll(req.Body)
		assert.NoError(t, err)
		rewritten := rewrite(string(body))
		req.Body = io.NopCloser(strings.NewReader(rewritten))
		req.ContentLength = int64(len(rewritten))
		reader, errCode := getRequestDataReader(s3a, req)
		assert.Equal(t, s3err.ErrNone, errCode)
		_, err = io.ReadAll(reader)
		return err
	}

	assert.NoError(t, read(func(body string) string { return body }))
	assert.NoError(t, read(func(body string) string {
		return strings.Replace(body, "\r\nx-amz-trailer-signature:", "\n\r\nx-amz-trailer-signature:", 1)
	}), "minio-go ends the checksum line with \\n\\r\\n")
	assert.EqualError(t, read(func(body string) string {
		return chunkSignature.ReplaceAllString(body, "")
	}), s3err.ErrMsgChunkSignatureMismatch, "chunk signatures stripped")
	// A signed trailer is read up to its signature, so without one it ends early.
	assert.ErrorIs(t, read(func(body string) string {
		return trailerSignature.ReplaceAllString(body, "")
	}), io.ErrUnexpectedEOF, "trailer signature stripped")
	assert.EqualError(t, read(func(body string) string {
		final := chunkSignature.FindAllString(body, -1)[1]
		return strings.Replace(body, final, ";chunk-signature="+strings.Repeat("0", 64), 1)
	}), s3err.ErrMsgChunkSignatureMismatch, "final chunk signature wrong")

	// Substituted bytes with a recomputed checksum trailer and no signatures.
	forged := "HELLO WORLD\n"
	sum := crc32.ChecksumIEEE([]byte(forged))
	forgedChecksum := base64.StdEncoding.EncodeToString([]byte{byte(sum >> 24), byte(sum >> 16), byte(sum >> 8), byte(sum)})
	assert.EqualError(t, read(func(body string) string {
		body = trailerSignature.ReplaceAllString(chunkSignature.ReplaceAllString(body, ""), "")
		body = strings.Replace(body, "hello world\n", forged, 1)
		return regexp.MustCompile(`x-amz-checksum-crc32:[^\r]+`).ReplaceAllString(body, "x-amz-checksum-crc32:"+forgedChecksum)
	}), s3err.ErrMsgChunkSignatureMismatch, "forged body")
}

func rewriteRequestBody(t *testing.T, req *http.Request, rewrite func(string) string) {
	body, err := io.ReadAll(req.Body)
	assert.NoError(t, err)
	req.Body = io.NopCloser(strings.NewReader(rewrite(string(body))))
}

func TestSignedStreamingUploadWithTrailerLayouts(t *testing.T) {
	finalChunk := regexp.MustCompile(`0;chunk-signature=[0-9a-f]{64}`)
	trailerSignatureLine := regexp.MustCompile(`x-amz-trailer-signature:[0-9a-f]{64}\r\n`)
	tests := []struct {
		name    string
		rewrite func(string) string
		wantErr string
	}{
		{
			name: "empty line before the trailer signature",
			rewrite: func(body string) string {
				return strings.Replace(body, "\r\nx-amz-trailer-signature:", "\n\r\nx-amz-trailer-signature:", 1)
			},
		},
		{
			name: "missing trailer signature",
			rewrite: func(body string) string {
				return trailerSignatureLine.ReplaceAllString(body, "")
			},
			wantErr: io.ErrUnexpectedEOF.Error(),
		},
		{
			name: "oversized trailer",
			rewrite: func(body string) string {
				padding := strings.Repeat("x-amz-meta-pad:"+strings.Repeat("a", 100)+"\r\n", 64)
				return strings.Replace(body, "x-amz-trailer-signature:", padding+"x-amz-trailer-signature:", 1)
			},
			wantErr: errTrailerTooLong.Error(),
		},
		{
			name: "whitespace padding before the trailer signature",
			rewrite: func(body string) string {
				padding := strings.Repeat(strings.Repeat(" ", 1000)+"\r\n", 8)
				return strings.Replace(body, "x-amz-trailer-signature:", padding+"x-amz-trailer-signature:", 1)
			},
			wantErr: errTrailerTooLong.Error(),
		},
		{
			name: "tampered trailer checksum",
			rewrite: func(body string) string {
				return strings.Replace(body, "x-amz-checksum-crc32:", "x-amz-checksum-crc32:A", 1)
			},
			wantErr: s3err.ErrMsgChunkSignatureMismatch,
		},
		{
			name: "wrong final chunk signature",
			rewrite: func(body string) string {
				return finalChunk.ReplaceAllString(body, "0;chunk-signature="+strings.Repeat("0", 64))
			},
			wantErr: s3err.ErrMsgChunkSignatureMismatch,
		},
		{
			name: "final chunk without signature",
			rewrite: func(body string) string {
				return finalChunk.ReplaceAllString(body, "0")
			},
			wantErr: s3err.ErrMsgChunkSignatureMismatch,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			iam := setupIam()
			req, expectedData := createTrailerStreamingRequest(t, true)
			rewriteRequestBody(t, req, tt.rewrite)

			reader, errCode := iam.newChunkedReader(req)
			assert.Equal(t, s3err.ErrNone, errCode)

			data, err := io.ReadAll(reader)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				assert.Equal(t, expectedData, string(data))
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

// TestSignedStreamingUploadInvalidSignature tests that invalid chunk signatures are rejected
// This is a negative test case to ensure signature validation is actually working
func TestSignedStreamingUploadInvalidSignature(t *testing.T) {
	iam := setupIam()

	// Create a simple streaming upload with 1 chunk
	chunk1Data := strings.Repeat("a", 1024)

	// Use current time for signatures
	now := time.Now().UTC()
	amzDate := now.Format(iso8601Format)
	dateStamp := now.Format(yyyymmdd)

	// Calculate seed signature
	scope := dateStamp + "/" + defaultRegion + "/s3/aws4_request"

	// Build canonical request for seed signature
	hashedPayload := "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	canonicalHeaders := "content-encoding:aws-chunked\n" +
		"host:s3.amazonaws.com\n" +
		"x-amz-content-sha256:" + hashedPayload + "\n" +
		"x-amz-date:" + amzDate + "\n" +
		"x-amz-decoded-content-length:1024\n"
	signedHeaders := "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length"

	canonicalRequest := "PUT\n" +
		"/test-bucket/test-object\n" +
		"\n" +
		canonicalHeaders + "\n" +
		signedHeaders + "\n" +
		hashedPayload

	canonicalRequestHash := getSHA256Hash([]byte(canonicalRequest))
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + canonicalRequestHash

	signingKey := getSigningKey(defaultSecretAccessKey, dateStamp, defaultRegion, "s3")
	seedSignature := getSignature(signingKey, stringToSign)

	// Calculate chunk signature (correct)
	chunk1Hash := getSHA256Hash([]byte(chunk1Data))
	chunk1StringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		seedSignature + "\n" + emptySHA256 + "\n" + chunk1Hash
	chunk1Signature := getSignature(signingKey, chunk1StringToSign)

	// Calculate final signature (correct)
	finalStringToSign := "AWS4-HMAC-SHA256-PAYLOAD\n" + amzDate + "\n" + scope + "\n" +
		chunk1Signature + "\n" + emptySHA256 + "\n" + emptySHA256
	finalSignature := getSignature(signingKey, finalStringToSign)

	// Build the chunked payload with INTENTIONALLY WRONG chunk signature
	// We'll use a modified signature to simulate a tampered request
	wrongChunkSignatureBytes := []byte(chunk1Signature)
	if len(wrongChunkSignatureBytes) > 0 {
		// Flip the first hex character to guarantee a different signature
		if wrongChunkSignatureBytes[0] == '0' {
			wrongChunkSignatureBytes[0] = '1'
		} else {
			wrongChunkSignatureBytes[0] = '0'
		}
	}
	wrongChunkSignature := string(wrongChunkSignatureBytes)
	payload := fmt.Sprintf("400;chunk-signature=%s\r\n%s\r\n", wrongChunkSignature, chunk1Data) +
		fmt.Sprintf("0;chunk-signature=%s\r\n\r\n", finalSignature)

	// Create the request
	req, err := http.NewRequest("PUT", "http://s3.amazonaws.com/test-bucket/test-object",
		bytes.NewReader([]byte(payload)))
	assert.NoError(t, err)

	req.Header.Set("Host", "s3.amazonaws.com")
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", hashedPayload)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", "1024")

	authHeader := fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		defaultAccessKeyId, scope, signedHeaders, seedSignature)
	req.Header.Set("Authorization", authHeader)

	// Test the chunked reader - it should be created successfully
	reader, errCode := iam.newChunkedReader(req)
	assert.Equal(t, s3err.ErrNone, errCode)
	assert.NotNil(t, reader)

	// Try to read the payload - this should fail with signature validation error
	_, err = io.ReadAll(reader)
	assert.Error(t, err, "Expected error when reading chunk with invalid signature")
	assert.Contains(t, err.Error(), "chunk signature does not match", "Error should indicate chunk signature mismatch")
}

func TestSignedStreamingUploadRejectsUnsignedChunks(t *testing.T) {
	chunkSignature := regexp.MustCompile(`;chunk-signature=[0-9a-f]{64}`)
	tests := []struct {
		name    string
		rewrite func(string) string
	}{
		{
			name: "data chunk without signature",
			rewrite: func(body string) string {
				return strings.Replace(body, chunkSignature.FindString(body), "", 1)
			},
		},
		{
			name: "data chunk with an empty signature",
			rewrite: func(body string) string {
				return strings.Replace(body, chunkSignature.FindString(body), ";chunk-signature=", 1)
			},
		},
		{
			name: "every chunk without signature",
			rewrite: func(body string) string {
				return chunkSignature.ReplaceAllString(body, "")
			},
		},
		{
			name: "final chunk without signature",
			rewrite: func(body string) string {
				i := strings.LastIndex(body, "0;chunk-signature=")
				return body[:i] + "0\r\n\r\n"
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			iam := setupIam()
			req := createSignedStreamingRequest(t, strings.Repeat("a", 1024))
			rewriteRequestBody(t, req, tt.rewrite)

			reader, errCode := iam.newChunkedReader(req)
			assert.Equal(t, s3err.ErrNone, errCode)

			_, err := io.ReadAll(reader)
			assert.ErrorContains(t, err, s3err.ErrMsgChunkSignatureMismatch)
		})
	}
}

func TestSignedStreamingUploadRejectedChunkStaysRejected(t *testing.T) {
	iam := setupIam()
	req := createSignedStreamingRequest(t, "")
	rewriteRequestBody(t, req, func(body string) string {
		return "1\r\n" + body
	})

	reader, errCode := iam.newChunkedReader(req)
	assert.Equal(t, s3err.ErrNone, errCode)

	_, err := io.ReadAll(mimeDetect(req, reader))
	assert.ErrorContains(t, err, s3err.ErrMsgChunkSignatureMismatch)
}

func createSignedStreamingRequest(t *testing.T, chunkData string) *http.Request {
	now := time.Now().UTC()
	amzDate := now.Format(iso8601Format)
	dateStamp := now.Format(yyyymmdd)
	scope := dateStamp + "/" + defaultRegion + "/s3/aws4_request"

	hashedPayload := "STREAMING-AWS4-HMAC-SHA256-PAYLOAD"
	decodedLength := fmt.Sprintf("%d", len(chunkData))
	signedHeaders := "content-encoding;host;x-amz-content-sha256;x-amz-date;x-amz-decoded-content-length"
	canonicalRequest := "PUT\n/test-bucket/test-object\n\n" +
		"content-encoding:aws-chunked\n" +
		"host:s3.amazonaws.com\n" +
		"x-amz-content-sha256:" + hashedPayload + "\n" +
		"x-amz-date:" + amzDate + "\n" +
		"x-amz-decoded-content-length:" + decodedLength + "\n\n" +
		signedHeaders + "\n" + hashedPayload

	signingKey := getSigningKey(defaultSecretAccessKey, dateStamp, defaultRegion, "s3")
	seedSignature := getSignature(signingKey, "AWS4-HMAC-SHA256\n"+amzDate+"\n"+scope+"\n"+getSHA256Hash([]byte(canonicalRequest)))
	chunkSignature := func(previous string, data string) string {
		return getSignature(signingKey, "AWS4-HMAC-SHA256-PAYLOAD\n"+amzDate+"\n"+scope+"\n"+
			previous+"\n"+emptySHA256+"\n"+getSHA256Hash([]byte(data)))
	}
	dataSignature := chunkSignature(seedSignature, chunkData)
	finalSignature := chunkSignature(dataSignature, "")
	payload := fmt.Sprintf("%x;chunk-signature=%s\r\n%s\r\n", len(chunkData), dataSignature, chunkData) +
		fmt.Sprintf("0;chunk-signature=%s\r\n\r\n", finalSignature)

	req, err := http.NewRequest("PUT", "http://s3.amazonaws.com/test-bucket/test-object", strings.NewReader(payload))
	assert.NoError(t, err)
	req.Header.Set("Host", "s3.amazonaws.com")
	req.Header.Set("x-amz-date", amzDate)
	req.Header.Set("x-amz-content-sha256", hashedPayload)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", decodedLength)
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		defaultAccessKeyId, scope, signedHeaders, seedSignature))
	return req
}

// TestSignedStreamingUploadWithoutIAM verifies that signed streaming uploads
// (STREAMING-AWS4-HMAC-SHA256-PAYLOAD) are decoded rather than rejected when no
// credentials are configured. Trino and other AWS SDK v2 clients always send
// this payload type, so open gateways must accept it.
func TestSignedStreamingUploadWithoutIAM(t *testing.T) {
	iam := IdentityAccessManagement{
		identities:     []*Identity{},
		accessKeyIdent: map[string]*Identity{},
		isAuthEnabled:  false,
	}
	s3a := &S3ApiServer{iam: &iam}

	chunkData := strings.Repeat("a", 1024)
	payload := fmt.Sprintf("400;chunk-signature=%064x\r\n%s\r\n", 1, chunkData) +
		fmt.Sprintf("0;chunk-signature=%064x\r\n\r\n", 2)

	req, err := http.NewRequest(http.MethodPut, "http://localhost/test-bucket/test-object",
		bytes.NewReader([]byte(payload)))
	assert.NoError(t, err)
	req.Header.Set("x-amz-content-sha256", streamingContentSHA256)
	req.Header.Set("Content-Encoding", "aws-chunked")
	req.Header.Set("x-amz-decoded-content-length", "1024")
	req.Header.Set("Authorization", "AWS4-HMAC-SHA256 Credential=x/20261016/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=abc")

	reader, errCode := getRequestDataReader(s3a, req)
	assert.Equal(t, s3err.ErrNone, errCode)
	assert.NotNil(t, reader)

	data, err := io.ReadAll(reader)
	assert.NoError(t, err)
	assert.Equal(t, chunkData, string(data))
}

// TestTrailerStreamingUploadWithoutIAM verifies that the trailer variant
// (STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER) is also decoded when no
// credentials are configured, and that the checksum trailer is still honored.
func TestTrailerStreamingUploadWithoutIAM(t *testing.T) {
	iam := IdentityAccessManagement{
		identities:     []*Identity{},
		accessKeyIdent: map[string]*Identity{},
		isAuthEnabled:  false,
	}
	s3a := &S3ApiServer{iam: &iam}

	req, expectedData := createTrailerStreamingRequest(t, true)

	reader, errCode := getRequestDataReader(s3a, req)
	assert.Equal(t, s3err.ErrNone, errCode)
	assert.NotNil(t, reader)

	data, err := io.ReadAll(reader)
	assert.NoError(t, err)
	assert.Equal(t, expectedData, string(data))
}

// The trailer is bounded as a whole, for unsigned and signed streams alike:
// the decoded length does not count it.
func TestTrailerLengthIsBounded(t *testing.T) {
	s3a := &S3ApiServer{iam: setupIam()}
	padding := strings.Repeat("x-amz-meta-pad:"+strings.Repeat("p", 40)+"\r\n", 100)
	read := func(req *http.Request, rewrite func(string) string) error {
		body, err := io.ReadAll(req.Body)
		assert.NoError(t, err)
		rewritten := rewrite(string(body))
		req.Body = io.NopCloser(strings.NewReader(rewritten))
		req.ContentLength = int64(len(rewritten))
		reader, errCode := getRequestDataReader(s3a, req)
		assert.Equal(t, s3err.ErrNone, errCode)
		_, err = io.ReadAll(reader)
		return err
	}

	unsigned, err := NewRequestStreamingUnsignedPayloadTrailer(true)
	assert.NoError(t, err)
	assert.ErrorIs(t, read(unsigned, func(body string) string {
		return strings.Replace(body, "x-amz-checksum-crc32:", padding+"x-amz-checksum-crc32:", 1)
	}), errTrailerTooLong)

	signed, _ := createTrailerStreamingRequest(t, true)
	assert.ErrorIs(t, read(signed, func(body string) string {
		return strings.Replace(body, "x-amz-checksum-crc32:", padding+"x-amz-checksum-crc32:", 1)
	}), errTrailerTooLong)

	// Trailing whitespace is read too: 100 lines of "a" padded to 1 KiB.
	signed, _ = createTrailerStreamingRequest(t, true)
	assert.ErrorIs(t, read(signed, func(body string) string {
		return strings.Replace(body, "x-amz-checksum-crc32:", strings.Repeat("a"+strings.Repeat(" ", 1021)+"\r\n", 100)+"x-amz-checksum-crc32:", 1)
	}), errTrailerTooLong)

	signed, _ = createTrailerStreamingRequest(t, true)
	assert.NoError(t, read(signed, func(body string) string { return body }))
	signed, _ = createTrailerStreamingRequest(t, true)
	assert.NoError(t, read(signed, func(body string) string {
		return strings.Replace(body, "\r\nx-amz-trailer-signature:", "\n\r\nx-amz-trailer-signature:", 1)
	}), "the minio-go separator still passes")
}

// An unsigned body may come without a trailer. What is not chunked encoding is the
// client's error, not one of the server.
func TestUnsignedStreamingUploadFraming(t *testing.T) {
	const trailer = "x-amz-checksum-crc32:NhCmhg==\r\n\r\n"
	for _, tc := range []struct {
		name, body string
		trailer    bool
		want       error
	}{
		{"no trailer", "3\r\nhel\r\n2\r\nlo\r\n0\r\n\r\n", false, nil},
		{"a trailer", "3\r\nhel\r\n2\r\nlo\r\n0\r\n" + trailer, true, nil},
		{"a trailer that is not announced", "5\r\nhello\r\n0\r\n" + trailer, false, errMalformedEncoding},
		{"no line after the last chunk", "5\r\nhello\r\n0\r\n", false, errMalformedEncoding},
		{"no last chunk", "5\r\nhello\r\n", false, io.ErrUnexpectedEOF},
		{"an empty size line before the last chunk", "3\r\nhel\r\n\r\n\r\n2\r\nlo\r\n0\r\n\r\n", false, errMalformedEncoding},
		{"other bytes than CRLF after a chunk", "3\r\nhelXX2\r\nlo\r\n0\r\n\r\n", false, errMalformedEncoding},
		{"a chunk longer than its size, with a trailer", "3\r\nhello\r\n0\r\n" + trailer, true, errMalformedEncoding},
		{"a size that is no number", "five\r\nhello\r\n0\r\n\r\n", false, errMalformedEncoding},
		{"a negative size", "-5\r\nhello\r\n0\r\n\r\n", false, errMalformedEncoding},
		{"a size that is too large", "10000000000000005\r\nhello\r\n0\r\n\r\n", false, errMalformedEncoding},
		{"a size line that is too long", "5;" + strings.Repeat("a", maxLineLength) + "\r\nhello\r\n0\r\n\r\n", false, errMalformedEncoding},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPut, "/bucket/key", strings.NewReader(tc.body))
			req.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
			if tc.trailer {
				req.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc32")
			}
			reader, errCode := (&IdentityAccessManagement{}).newChunkedReader(req)
			assert.Equal(t, s3err.ErrNone, errCode)
			body, err := io.ReadAll(reader)
			assert.ErrorIs(t, err, tc.want)
			if tc.want == nil {
				assert.Equal(t, "hello", string(body))
			}
		})
	}
}
