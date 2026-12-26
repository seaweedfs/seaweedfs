package s3api

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// setupKMSWithoutOnDemandKeys loads a local KMS that refuses key IDs it doesn't hold.
func setupKMSWithoutOnDemandKeys(t *testing.T) {
	t.Helper()
	config := viper.New()
	config.Set("enableOnDemandCreate", false)
	provider, err := local.NewLocalKMSProvider(config)
	require.NoError(t, err)
	kms.SetGlobalKMSProvider(provider)
	t.Cleanup(func() {
		kms.SetGlobalKMSProvider(nil)
		require.NoError(t, provider.Close())
	})
}

func TestSSEKMSPutWithAnUnknownKeyIsKMSKeyNotFound(t *testing.T) {
	setupKMSWithoutOnDemandKeys(t)
	util_http.InitGlobalHttpClient()
	filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.bucketConfigCache.Set("default", &BucketConfig{Name: "default",
		Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: "unknown"}})
	explicit := httptest.NewRequest(http.MethodPut, "/b/o", nil)
	explicit.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
	explicit.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, "unknown")

	for bucket, r := range map[string]*http.Request{
		"b":       explicit,
		"default": httptest.NewRequest(http.MethodPut, "/default/o", nil),
	} {
		r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": "o"})
		_, code, _ := s3a.putToFiler(r, "/buckets/"+bucket+"/o", strings.NewReader("data"), bucket, "o", 1, 0, nil, false, "")
		require.Equal(t, s3err.ErrKMSKeyNotFound, code, bucket)
	}
}

func TestSSEKMSPutWithAMalformedKeyIsKMSKeyNotFound(t *testing.T) {
	setupKMSWithoutOnDemandKeys(t)
	util_http.InitGlobalHttpClient()
	filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	for name, baseIV := range map[string]string{
		"single put":     "",
		"multipart part": base64.StdEncoding.EncodeToString(make([]byte, s3_constants.AESBlockSize)),
	} {
		for _, keyID := range []string{"bad key", " k", "k\t"} {
			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			r.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
			r.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, keyID)
			if baseIV != "" {
				r.Header.Set(s3_constants.SeaweedFSSSEKMSBaseIVHeader, baseIV)
			}
			r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
			_, code, _ := s3a.putToFiler(r, "/buckets/b/o", strings.NewReader("data"), "b", "o", 1, 0, nil, false, "")
			require.Equal(t, s3err.ErrKMSKeyNotFound, code, "%s with key ID %q", name, keyID)
		}
	}
}

func TestSSEKMSCreateMultipartUploadWithAMalformedKeyIsKMSKeyNotFound(t *testing.T) {
	s3a, filer := newMultipartInitiateSSETestServer(t, nil)
	rr := initiateMultipartWithHeaders(s3a, map[string]string{
		s3_constants.AmzServerSideEncryption:            "aws:kms",
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId: "bad key",
	})
	require.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
	require.Contains(t, rr.Body.String(), "KMS.NotFoundException")

	filer.mu.Lock()
	defer filer.mu.Unlock()
	for path := range filer.entries {
		require.NotContains(t, path, s3_constants.MultipartUploadsFolder, "upload %s was created", path)
	}
}

func TestSSEKMSCopyWithAnUnknownKeyIsKMSKeyNotFound(t *testing.T) {
	setupKMSWithoutOnDemandKeys(t)
	util_http.InitGlobalHttpClient()
	sourceFid := fmt.Sprintf("3,%016x%08x", 100, 100)
	for name, source := range map[string]*filer_pb.Entry{
		"chunked source": {Name: "source", Chunks: []*filer_pb.FileChunk{{FileId: sourceFid, Size: 4}},
			Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4}},
		"empty source": {Name: "source", Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode}},
	} {
		t.Run(name, func(t *testing.T) {
			volume := startFakeVolumeServer(t)
			volume.stored[sourceFid] = []byte("data")
			filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
			t.Cleanup(s3a.iam.Shutdown)
			filer.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
			filer.entries["/buckets/b/source"] = source

			req := httptest.NewRequest(http.MethodPut, "http://s3/b/destination", nil)
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "destination"})
			req.Header.Set("X-Amz-Copy-Source", "/b/source")
			req.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
			req.Header.Set(s3_constants.AmzServerSideEncryptionAwsKmsKeyId, "unknown")
			rr := httptest.NewRecorder()
			s3a.CopyObjectHandler(rr, req)

			require.Contains(t, rr.Body.String(), "<Code>KMS.NotFoundException</Code>")
			filer.mu.Lock()
			defer filer.mu.Unlock()
			require.Nil(t, filer.entries["/buckets/b/destination"])
		})
	}
}

func TestMapCopyErrorMapsKMSAndSSECErrors(t *testing.T) {
	s3a := &S3ApiServer{}
	for _, tt := range []struct {
		err  error
		want s3err.ErrorCode
	}{
		{fmt.Errorf("copy chunk: %w", &kms.KMSError{Code: kms.ErrCodeNotFoundException}), s3err.ErrKMSKeyNotFound},
		{fmt.Errorf("copy chunk: %w", &kms.KMSError{Code: kms.ErrCodeKeyUnavailable}), s3err.ErrKMSDisabled},
		{fmt.Errorf("copy chunk: %w", &kms.KMSError{Code: kms.ErrCodeKMSInternalFailure}), s3err.ErrInternalError},
		{ErrSSECustomerKeyMissing, s3err.ErrSSECustomerKeyMissing},
		{fmt.Errorf("failed to parse destination SSE-C headers: %w", ErrInvalidEncryptionKey), s3err.ErrInvalidEncryptionKey},
		{fmt.Errorf("copy chunk: failed"), s3err.ErrInternalError},
		{fmt.Errorf("copy chunk: %w", s3_sse.ErrEncryptionNotConfigured), s3err.ErrEncryptionNotConfigured},
		{fmt.Errorf("assign volume: %w", assignVolumeError(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))), s3err.ErrTooManyRequest},
		{fmt.Errorf("assign volume: %w", assignVolumeError(status.Error(codes.ResourceExhausted, "no writable volumes"))), s3err.ErrTooManyRequest},
		// the filer's own verdict arrives as text in its response
		{fmt.Errorf("chunk 2: assign volume: %w", assignVolumeError(errors.New("assign volume: context deadline exceeded"))), s3err.ErrTooManyRequest},
		{fmt.Errorf("chunk 2: assign volume: %w", assignVolumeError(errors.New("assign volume: rpc error: code = ResourceExhausted desc = no writable volumes for {}, volume growth in progress"))), s3err.ErrTooManyRequest},
		{fmt.Errorf("chunk 2: assign volume: %w", assignVolumeError(errors.New("assign volume: No writable volumes and no free volumes left for {}"))), s3err.ErrStorageFull},
		// a copied chunk's write cut by its deadline, then a reassign failing for another reason
		{fmt.Errorf("chunk 2: %w", fmt.Errorf("reassign volume after %w: %w", &copyUploadError{err: fmt.Errorf("POST: %w", context.DeadlineExceeded)}, assignVolumeError(errors.New("assign volume: filer store unavailable")))), s3err.ErrInternalError},
		// every holder of the source chunk refused the read for load
		{fmt.Errorf("stream chunk: %w", errors.Join(fmt.Errorf("source GET http://volume:8080/3,01: 503 Service Unavailable: %w", errCopySourceOverloaded))), s3err.ErrTooManyRequest},
	} {
		require.Equal(t, tt.want, s3a.mapCopyErrorToS3Error(tt.err), tt.err.Error())
	}
}

// A write asking for encryption the server has no key for is not a fault to retry.
func TestEncryptionWithoutKeysIsNotImplemented(t *testing.T) {
	kms.SetGlobalKMSProvider(nil)
	setSSES3SuperKeyForTest(t, nil)
	util_http.InitGlobalHttpClient()
	filer := &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))

	for _, algorithm := range []string{"aws:kms", "AES256"} {
		s3a.bucketConfigCache.Set(algorithm, &BucketConfig{Name: algorithm,
			Encryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: algorithm}})
		explicit := httptest.NewRequest(http.MethodPut, "/b/o", nil)
		explicit.Header.Set(s3_constants.AmzServerSideEncryption, algorithm)

		for bucket, r := range map[string]*http.Request{
			"b":       explicit,
			algorithm: httptest.NewRequest(http.MethodPut, "/b/o", nil),
		} {
			r = mux.SetURLVars(r, map[string]string{"bucket": bucket, "object": "o"})
			_, code, _ := s3a.putToFiler(r, "/buckets/"+bucket+"/o", strings.NewReader("data"), bucket, "o", 1, 0, nil, false, "")
			require.Equal(t, s3err.ErrEncryptionNotConfigured, code, "%s in bucket %s", algorithm, bucket)
		}

		upload, _ := newMultipartInitiateSSETestServer(t, nil)
		setSSES3SuperKeyForTest(t, nil) // the helper loads a key
		rr := initiateMultipartWithHeaders(upload, map[string]string{s3_constants.AmzServerSideEncryption: algorithm})
		require.Equal(t, http.StatusNotImplemented, rr.Code, rr.Body.String())
	}
}
