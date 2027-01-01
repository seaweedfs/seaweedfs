package s3api

import (
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
)

func newMultipartInitiateSSETestServer(t *testing.T, bucketEncryption *s3_pb.EncryptionConfiguration) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	setSSES3SuperKeyForTest(t, testSuperKey(1))

	f := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
	f.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
	t.Cleanup(s3a.iam.Shutdown)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Encryption: bucketEncryption})
	return s3a, f
}

func initiateMultipartWithHeaders(s3a *S3ApiServer, headers map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "http://s3/b/o?uploads", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	s3a.NewMultipartUploadHandler(rr, req)
	return rr
}

func TestNewMultipartUploadReturnsSSEHeaders(t *testing.T) {
	t.Cleanup(SetupTestKMS(t).Cleanup)
	customerKey := make([]byte, 32)
	for i := range customerKey {
		customerKey[i] = byte(0x40 + i)
	}
	keySum := md5.Sum(customerKey)
	customerKeyB64 := base64.StdEncoding.EncodeToString(customerKey)
	customerKeyMD5 := base64.StdEncoding.EncodeToString(keySum[:])
	kmsContext := base64.StdEncoding.EncodeToString([]byte(`{"department":"finance"}`))

	sseHeaders := []string{
		s3_constants.AmzServerSideEncryption,
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
		s3_constants.AmzServerSideEncryptionContext,
		s3_constants.AmzServerSideEncryptionBucketKeyEnabled,
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
	}

	tests := []struct {
		name             string
		bucketEncryption *s3_pb.EncryptionConfiguration
		request          map[string]string
		want             map[string]string
	}{
		{
			name: "no encryption",
		},
		{
			name:    "explicit SSE-S3",
			request: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
			want:    map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
		},
		{
			name: "explicit SSE-KMS",
			request: map[string]string{
				s3_constants.AmzServerSideEncryption:                 "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      "mpu-key",
				s3_constants.AmzServerSideEncryptionContext:          kmsContext,
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
			},
			want: map[string]string{
				s3_constants.AmzServerSideEncryption:                 "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      "mpu-key",
				s3_constants.AmzServerSideEncryptionContext:          kmsContext,
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
			},
		},
		{
			name:             "bucket default SSE-S3",
			bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"},
			want:             map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
		},
		{
			name:             "bucket default SSE-KMS",
			bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: "bucket-key", BucketKeyEnabled: true},
			want: map[string]string{
				s3_constants.AmzServerSideEncryption:                 "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      "bucket-key",
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
			},
		},
		{
			name:             "SSE-C over a bucket default",
			bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"},
			request: map[string]string{
				s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
				s3_constants.AmzServerSideEncryptionCustomerKey:       customerKeyB64,
				s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    customerKeyMD5,
			},
			want: map[string]string{
				s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
				s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    customerKeyMD5,
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s3a, _ := newMultipartInitiateSSETestServer(t, tc.bucketEncryption)
			rr := initiateMultipartWithHeaders(s3a, tc.request)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			for _, header := range sseHeaders {
				require.Equal(t, tc.want[header], rr.Header().Get(header), header)
			}
			require.NotContains(t, rr.Body.String(), "ServerSideEncryption")
			require.NotContains(t, rr.Body.String(), "SSEKMS")
		})
	}
}

func TestNewMultipartUploadSSEHeadersMatchUploadEntry(t *testing.T) {
	t.Cleanup(SetupTestKMS(t).Cleanup)
	s3a, f := newMultipartInitiateSSETestServer(t, &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: "bucket-key"})
	rr := initiateMultipartWithHeaders(s3a, nil)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	f.mu.Lock()
	defer f.mu.Unlock()
	var uploadEntry *filer_pb.Entry
	for path, entry := range f.entries {
		if strings.HasPrefix(path, "/buckets/b/"+s3_constants.MultipartUploadsFolder+"/") {
			uploadEntry = entry
		}
	}
	require.NotNil(t, uploadEntry)
	require.Equal(t, string(uploadEntry.Extended[s3_constants.SeaweedFSSSEKMSKeyID]), rr.Header().Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId))
	require.Empty(t, rr.Header().Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled))
}

// AWS generates the upload's data key at initiate, so an unknown key fails
// there instead of at the first part.
func TestNewMultipartUploadWithAnUnknownKMSKey(t *testing.T) {
	setupKMSWithoutOnDemandKeys(t)
	for name, tc := range map[string]struct {
		bucketEncryption *s3_pb.EncryptionConfiguration
		request          map[string]string
	}{
		"explicit": {request: map[string]string{
			s3_constants.AmzServerSideEncryption:            "aws:kms",
			s3_constants.AmzServerSideEncryptionAwsKmsKeyId: "unknown",
		}},
		"bucket default": {bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: "unknown"}},
	} {
		t.Run(name, func(t *testing.T) {
			s3a, f := newMultipartInitiateSSETestServer(t, tc.bucketEncryption)
			rr := initiateMultipartWithHeaders(s3a, tc.request)
			require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Code>KMS.NotFoundException</Code>")
			f.mu.Lock()
			defer f.mu.Unlock()
			for path := range f.entries {
				require.False(t, strings.HasPrefix(path, "/buckets/b/"+s3_constants.MultipartUploadsFolder+"/"), path)
			}
		})
	}
}

// The parts of an SSE-C upload skip the bucket's default KMS key, so
// initiate must not need that key either.
func TestNewMultipartUploadWithSSECOverAnUnknownDefaultKMSKey(t *testing.T) {
	setupKMSWithoutOnDemandKeys(t)
	customerKey := make([]byte, 32)
	for i := range customerKey {
		customerKey[i] = byte(0x40 + i)
	}
	keySum := md5.Sum(customerKey)
	s3a, _ := newMultipartInitiateSSETestServer(t, &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: "unknown"})
	rr := initiateMultipartWithHeaders(s3a, map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(customerKey),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    base64.StdEncoding.EncodeToString(keySum[:]),
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Equal(t, "AES256", rr.Header().Get(s3_constants.AmzServerSideEncryptionCustomerAlgorithm))
	require.Empty(t, rr.Header().Get(s3_constants.AmzServerSideEncryption))
}

func TestNewMultipartUploadRejectsInvalidSSEHeaders(t *testing.T) {
	customerKey := make([]byte, 32)
	otherSum := md5.Sum([]byte("a different key"))

	tests := []struct {
		name    string
		request map[string]string
		code    string
	}{
		{
			name: "SSE-C key MD5 mismatch",
			request: map[string]string{
				s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
				s3_constants.AmzServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(customerKey),
				s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    base64.StdEncoding.EncodeToString(otherSum[:]),
			},
			code: "InvalidArgument",
		},
		{
			name: "SSE-C key missing",
			request: map[string]string{
				s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
			},
			code: "InvalidRequest",
		},
		{
			name: "KMS context not base64 JSON",
			request: map[string]string{
				s3_constants.AmzServerSideEncryption:        "aws:kms",
				s3_constants.AmzServerSideEncryptionContext: "not-json",
			},
			code: "InvalidRequest",
		},
		{
			name: "KMS context value with a control character",
			request: map[string]string{
				s3_constants.AmzServerSideEncryption:        "aws:kms",
				s3_constants.AmzServerSideEncryptionContext: base64.StdEncoding.EncodeToString([]byte(`{"department":"finance\nops"}`)),
			},
			code: "InvalidRequest",
		},
		{
			name: "KMS context whitespace-only key",
			request: map[string]string{
				s3_constants.AmzServerSideEncryption:        "aws:kms",
				s3_constants.AmzServerSideEncryptionContext: base64.StdEncoding.EncodeToString([]byte(`{" ":"finance"}`)),
			},
			code: "InvalidRequest",
		},
		{
			name: "KMS context with more pairs than the key service takes",
			request: map[string]string{
				s3_constants.AmzServerSideEncryption:        "aws:kms",
				s3_constants.AmzServerSideEncryptionContext: base64.StdEncoding.EncodeToString([]byte(`{"k0":"v","k1":"v","k2":"v","k3":"v","k4":"v","k5":"v","k6":"v","k7":"v","k8":"v","k9":"v"}`)),
			},
			code: "InvalidRequest",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s3a, f := newMultipartInitiateSSETestServer(t, nil)
			rr := initiateMultipartWithHeaders(s3a, tc.request)
			require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
			require.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>")
			f.mu.Lock()
			defer f.mu.Unlock()
			for path := range f.entries {
				require.False(t, strings.HasPrefix(path, "/buckets/b/"+s3_constants.MultipartUploadsFolder+"/"), path)
			}
		})
	}
}

func TestMultipartPartsUseInitiateEncryptionContext(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	s3a, f := newMultipartInitiateSSETestServer(t, nil)

	rr := initiateMultipartWithHeaders(s3a, map[string]string{
		s3_constants.AmzServerSideEncryption:            "aws:kms",
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId: kmsKey.KeyID,
		s3_constants.AmzServerSideEncryptionContext:     base64.StdEncoding.EncodeToString([]byte(`{"department":"finance","aws:s3:arn":"arn:aws:s3:::other/o"}`)),
	})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var initiated InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &initiated))
	uploadID := *initiated.UploadId

	req := httptest.NewRequest(http.MethodPut, "http://s3/b/o?partNumber=1&uploadId="+uploadID, strings.NewReader("multipart part data"))
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	rr = httptest.NewRecorder()
	s3a.PutObjectPartHandler(rr, req)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	f.mu.Lock()
	defer f.mu.Unlock()
	var part *filer_pb.Entry
	for path, entry := range f.entries {
		if strings.HasPrefix(path, "/buckets/b/"+s3_constants.MultipartUploadsFolder+"/"+uploadID+"/") && !entry.IsDirectory {
			part = entry
		}
	}
	require.NotNil(t, part)
	sseKey, err := DeserializeSSEKMSMetadata(part.Extended[s3_constants.SeaweedFSSSEKMSKey])
	require.NoError(t, err)
	require.Equal(t, "finance", sseKey.EncryptionContext["department"])
	require.Equal(t, "arn:aws:s3:::b/o", sseKey.EncryptionContext["aws:s3:arn"])
}

// customerKeyHeaders returns the SSE-C headers for a key made of one byte.
func customerKeyHeaders(b byte) map[string]string {
	key := bytes.Repeat([]byte{b}, 32)
	sum := md5.Sum(key)
	return map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(key),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    base64.StdEncoding.EncodeToString(sum[:]),
	}
}

// sendPart initiates an upload of b/o and sends its first part, either in the
// request or as a copy of b/src. It returns the answer and the stored part.
func sendPart(t *testing.T, bucketEncryption *s3_pb.EncryptionConfiguration, initiate, partHeaders map[string]string, body string, copied bool) (rr *httptest.ResponseRecorder, part *filer_pb.Entry) {
	t.Helper()
	s3a, f := newMultipartInitiateSSETestServer(t, bucketEncryption)
	f.volume.mu.Lock()
	f.volume.stored["3,0123456789"] = []byte(body)
	f.volume.mu.Unlock()
	f.entries["/buckets/b/src"] = &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(body))},
		Chunks: []*filer_pb.FileChunk{{FileId: "3,0123456789", Size: uint64(len(body)), ModifiedTsNs: 1, ETag: "x"}}}
	rr = initiateMultipartWithHeaders(s3a, initiate)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	var initiated InitiateMultipartUploadResult
	require.NoError(t, xml.Unmarshal(rr.Body.Bytes(), &initiated))
	uploadID := *initiated.UploadId

	req := httptest.NewRequest(http.MethodPut, "http://s3/b/o?partNumber=1&uploadId="+uploadID, strings.NewReader(body))
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	for name, value := range partHeaders {
		req.Header.Set(name, value)
	}
	rr = httptest.NewRecorder()
	if copied {
		req.Header.Set("X-Amz-Copy-Source", "/b/src")
		s3a.CopyObjectPartHandler(rr, req)
	} else {
		s3a.PutObjectPartHandler(rr, req)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	for path, entry := range f.entries {
		if strings.HasPrefix(path, "/buckets/b/"+s3_constants.MultipartUploadsFolder+"/"+uploadID+"/") && !entry.IsDirectory {
			part = entry
		}
	}
	return rr, part
}

// Every part, uploaded or copied, has to come with the customer key the upload
// was initiated with, and is stored encrypted with it.
func TestPartsUseTheCustomerKeyOfTheUpload(t *testing.T) {
	const body = "multipart part data"
	keyA, keyB := customerKeyHeaders(0x41), customerKeyHeaders(0x42)
	noMD5 := customerKeyHeaders(0x41)
	delete(noMD5, s3_constants.AmzServerSideEncryptionCustomerKeyMD5)
	twoMethods := customerKeyHeaders(0x41)
	twoMethods[s3_constants.AmzServerSideEncryption] = s3_constants.SSEAlgorithmAES256
	sseS3 := &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"}
	for _, tc := range []struct {
		name             string
		bucketEncryption *s3_pb.EncryptionConfiguration
		initiate, part   map[string]string
		want             string // error code
		sseType          filer_pb.SSEType
	}{
		{"same key", nil, keyA, keyA, "", filer_pb.SSEType_SSE_C},
		{"same key, bucket default encryption", sseS3, keyA, keyA, "", filer_pb.SSEType_SSE_C},
		{"no encryption", nil, nil, nil, "", filer_pb.SSEType_NONE},
		{"another key", nil, keyA, keyB, "InvalidRequest", 0},
		{"no key", nil, keyA, nil, "InvalidRequest", 0},
		{"incomplete headers", nil, keyA, noMD5, "InvalidRequest", 0},
		{"key for an upload without one", nil, nil, keyA, "InvalidRequest", 0},
		{"same key and another method", nil, keyA, twoMethods, "InvalidArgument", 0},
	} {
		for _, copied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/copied=%v", tc.name, copied), func(t *testing.T) {
				rr, part := sendPart(t, tc.bucketEncryption, tc.initiate, tc.part, body, copied)
				if tc.want != "" {
					require.Equal(t, http.StatusBadRequest, rr.Code)
					require.Contains(t, rr.Body.String(), "<Code>"+tc.want+"</Code>")
					require.Nil(t, part)
					return
				}
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.NotNil(t, part)
				require.NotEmpty(t, part.Chunks)
				for _, chunk := range part.Chunks {
					require.Equal(t, tc.sseType, chunk.SseType)
					require.Equal(t, tc.sseType == filer_pb.SSEType_SSE_C, len(chunk.SseMetadata) > 0)
				}
			})
		}
	}
}

// Parts are stored with the method, key and options of the upload, which are what
// policies see. A part that asks for another method is refused.
func TestPartsUseTheEncryptionMethodOfTheUpload(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	const body = "multipart part data"
	const sse, keyID = s3_constants.AmzServerSideEncryption, s3_constants.AmzServerSideEncryptionAwsKmsKeyId
	sseKMS := map[string]string{sse: "aws:kms", keyID: kmsKey.KeyID}
	sseS3 := map[string]string{sse: "AES256"}
	options := map[string]string{
		keyID: "another-key",
		s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
		s3_constants.AmzServerSideEncryptionContext:          base64.StdEncoding.EncodeToString([]byte(`{"department":"finance"}`)),
	}
	methodAndOptions := maps.Clone(options)
	methodAndOptions[sse] = "aws:kms"
	kmsDefault := &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: kmsKey.KeyID}
	for _, tc := range []struct {
		name             string
		bucketEncryption *s3_pb.EncryptionConfiguration
		initiate, part   map[string]string
		want             string // error code
		sseType          filer_pb.SSEType
	}{
		{"SSE-KMS", nil, sseKMS, nil, "", filer_pb.SSEType_SSE_KMS},
		{"SSE-KMS, same method", nil, sseKMS, sseKMS, "", filer_pb.SSEType_SSE_KMS},
		{"SSE-KMS, other options", nil, sseKMS, options, "", filer_pb.SSEType_SSE_KMS},
		{"SSE-KMS, same method and other options", nil, sseKMS, methodAndOptions, "", filer_pb.SSEType_SSE_KMS},
		{"SSE-KMS of the bucket, same method", kmsDefault, nil, sseKMS, "", filer_pb.SSEType_SSE_KMS},
		{"SSE-KMS of the bucket, SSE-S3 part", kmsDefault, nil, sseS3, "InvalidRequest", 0},
		{"SSE-KMS of the bucket, SSE-C part", kmsDefault, nil, customerKeyHeaders(0x41), "InvalidRequest", 0},
		{"SSE-KMS, SSE-S3 part", nil, sseKMS, sseS3, "InvalidRequest", 0},
		{"SSE-KMS, SSE-C part", nil, sseKMS, customerKeyHeaders(0x41), "InvalidRequest", 0},
		{"SSE-KMS, unknown method", nil, sseKMS, map[string]string{sse: "AWS:KMS"}, "InvalidArgument", 0},
		{"SSE-S3", nil, sseS3, nil, "", filer_pb.SSEType_SSE_S3},
		{"SSE-S3, same method", nil, sseS3, sseS3, "", filer_pb.SSEType_SSE_S3},
		{"SSE-S3, SSE-KMS part", nil, sseS3, sseKMS, "InvalidRequest", 0},
		{"none, SSE-KMS part", nil, nil, sseKMS, "InvalidRequest", 0},
		{"none, SSE-S3 part", nil, nil, sseS3, "InvalidRequest", 0},
		{"none, only options", nil, nil, options, "", filer_pb.SSEType_NONE},
	} {
		for _, copied := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/copied=%v", tc.name, copied), func(t *testing.T) {
				rr, part := sendPart(t, tc.bucketEncryption, tc.initiate, tc.part, body, copied)
				if tc.want != "" {
					require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
					require.Contains(t, rr.Body.String(), "<Code>"+tc.want+"</Code>")
					require.Nil(t, part)
					return
				}
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				require.NotNil(t, part)
				require.Len(t, part.Chunks, 1)
				require.Equal(t, tc.sseType, part.Chunks[0].SseType)
				require.Empty(t, rr.Header().Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled))
				if tc.sseType == filer_pb.SSEType_SSE_KMS {
					sseKey, err := DeserializeSSEKMSMetadata(part.Chunks[0].SseMetadata)
					require.NoError(t, err)
					require.Equal(t, kmsKey.KeyID, sseKey.KeyID)
					require.False(t, sseKey.BucketKeyEnabled)
					require.Equal(t, map[string]string{"aws:s3:arn": "arn:aws:s3:::b/o"}, sseKey.EncryptionContext)
				}
			})
		}
	}
}

func TestUploadPartCopyUsesInitiateEncryptionContext(t *testing.T) {
	uploadEntry := &filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.SeaweedFSSSEKMSKeyID:             []byte("mpu-key"),
		s3_constants.SeaweedFSSSEKMSEncryptionContext: []byte(base64.StdEncoding.EncodeToString([]byte(`{"department":"finance"}`))),
		s3_constants.SeaweedFSSSEKMSBaseIV:            []byte(base64.StdEncoding.EncodeToString(make([]byte, s3_constants.AESBlockSize))),
	}}
	req := httptest.NewRequest(http.MethodPut, "http://s3/b/o?partNumber=1&uploadId=u", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	require.NoError(t, (&S3ApiServer{}).applyDestSSEHeadersToCopyRequest(req, uploadEntry, "u"))
	encryptionContext, err := parseEncryptionContext(req.Header.Get(s3_constants.AmzServerSideEncryptionContext))
	require.NoError(t, err)
	require.Equal(t, map[string]string{"department": "finance"}, encryptionContext)

	// An empty SSE-C header in front of another one is no customer key.
	req = httptest.NewRequest(http.MethodPut, "http://s3/b/o?partNumber=1&uploadId=u", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	req.Header[s3_constants.AmzServerSideEncryptionCustomerAlgorithm] = []string{"", "AES256"}
	require.Equal(t, s3err.ErrNone, checkPartEncryption(req, uploadEntry))
	require.NoError(t, (&S3ApiServer{}).applyDestSSEHeadersToCopyRequest(req, uploadEntry, "u"))
	require.Equal(t, "aws:kms", req.Header.Get(s3_constants.AmzServerSideEncryption))
}

func TestHandleSSEKMSEncryptionRejectsContextTheKeyServiceRefuses(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	req := httptest.NewRequest(http.MethodPut, "http://s3/b/o", nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "o"})
	req.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
	req.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, kmsKey.KeyID)
	req.Header.Set(s3_constants.AmzServerSideEncryptionContext, base64.StdEncoding.EncodeToString([]byte(`{"department":"finance\tops"}`)))
	_, _, _, errCode := (&S3ApiServer{}).handleSSEKMSEncryption(req, strings.NewReader("data"), 0)
	require.Equal(t, s3err.ErrInvalidRequest, errCode)
}

func TestBuildRequestEncryptionContextKeepsDerivedARN(t *testing.T) {
	header := base64.StdEncoding.EncodeToString([]byte(`{"aws:s3:arn":"arn:aws:s3:::other","team":"a"}`))
	encryptionContext, err := buildRequestEncryptionContext("b", "o", false, header)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"aws:s3:arn": "arn:aws:s3:::b/o", "team": "a"}, encryptionContext)
	encryptionContext, err = buildRequestEncryptionContext("b", "o", true, header)
	require.NoError(t, err)
	require.Equal(t, map[string]string{"aws:s3:arn": "arn:aws:s3:::b", "team": "a"}, encryptionContext)
}

func TestNewMultipartUploadLockHeadersNeedObjectLock(t *testing.T) {
	s3a, f := newMultipartInitiateSSETestServer(t, nil)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: s3_constants.VersioningEnabled})

	rr := initiateMultipartWithHeaders(s3a, map[string]string{s3_constants.AmzObjectLockLegalHold: s3_constants.LegalHoldOn})
	require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
	for path := range f.entries {
		require.NotContains(t, path, s3_constants.MultipartUploadsFolder)
	}
}
