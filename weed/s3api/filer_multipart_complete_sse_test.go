package s3api

import (
	"crypto/md5"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
)

func TestCompleteMultipartUploadReturnsSSEHeaders(t *testing.T) {
	util_http.InitGlobalHttpClient()
	km := GetSSES3KeyManager()
	oldSuperKey := km.superKey
	km.superKey = make([]byte, 32)
	for i := range km.superKey {
		km.superKey[i] = byte(i + 1)
	}
	t.Cleanup(func() { km.superKey = oldSuperKey })
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)

	customerKey := make([]byte, 32)
	for i := range customerKey {
		customerKey[i] = byte(0x40 + i)
	}
	keySum := md5.Sum(customerKey)
	ssec := map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(customerKey),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    base64.StdEncoding.EncodeToString(keySum[:]),
	}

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
		initiate         map[string]string
		perRequest       map[string]string // sent on every request, as SSE-C needs
		want             map[string]string
	}{
		{
			name: "no encryption",
		},
		{
			name:     "SSE-S3",
			initiate: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
			want:     map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
		},
		{
			name:             "bucket default SSE-S3",
			bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"},
			want:             map[string]string{s3_constants.AmzServerSideEncryption: "AES256"},
		},
		{
			name: "SSE-KMS with bucket key",
			initiate: map[string]string{
				s3_constants.AmzServerSideEncryption:                 "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      kmsKey.KeyID,
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
			},
			want: map[string]string{
				s3_constants.AmzServerSideEncryption:                 "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      kmsKey.KeyID,
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
			},
		},
		{
			name:             "bucket default SSE-KMS",
			bucketEncryption: &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: kmsKey.KeyID},
			want: map[string]string{
				s3_constants.AmzServerSideEncryption:            "aws:kms",
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId: kmsKey.KeyID,
			},
		},
		{
			// AWS answers Complete for an SSE-C object without the customer headers.
			name:       "SSE-C",
			perRequest: ssec,
		},
	}

	for _, versioning := range []string{"", s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
		for _, routed := range []bool{true, false} {
			for _, tc := range tests {
				t.Run("versioning="+versioning+"/routed="+map[bool]string{true: "yes", false: "no"}[routed]+"/"+tc.name, func(t *testing.T) {
					filerImpl := newStampingFiler(t)
					addr := startFakeFiler(t, filerImpl)
					s3a := newPutTestServer(t, addr)
					s3a.iam = &IdentityAccessManagement{}
					if routed {
						s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
						s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
					}
					s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning, Ownership: s3_constants.OwnershipObjectWriter, Encryption: tc.bucketEncryption})

					withHeaders := func(r *http.Request, headers ...map[string]string) *http.Request {
						for _, h := range headers {
							for k, v := range h {
								r.Header.Set(k, v)
							}
						}
						return r
					}
					out, code := s3a.createMultipartUpload(withHeaders(objectRequest(http.MethodPost, "mp", "uploads", ""), tc.initiate, tc.perRequest),
						&s3.CreateMultipartUploadInput{Bucket: aws.String("b"), Key: aws.String("mp")})
					require.Equal(t, s3err.ErrNone, code)
					w := httptest.NewRecorder()
					s3a.PutObjectPartHandler(w, withHeaders(objectRequest(http.MethodPut, "mp", "partNumber=1&uploadId="+*out.UploadId, "multipart body"), tc.perRequest))
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					require.Len(t, w.Header()["ETag"], 1)

					// SSE-KMS headers on Complete say nothing about the object and are not echoed.
					stray := map[string]string{
						s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      "not-the-object-key",
						s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
					}
					body := `<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>` + w.Header()["ETag"][0] + `</ETag></Part></CompleteMultipartUpload>`
					complete := func() *httptest.ResponseRecorder {
						w := httptest.NewRecorder()
						s3a.CompleteMultipartUploadHandler(w, withHeaders(objectRequest(http.MethodPost, "mp", "uploadId="+*out.UploadId, body), tc.perRequest, stray))
						require.Equal(t, http.StatusOK, w.Code, w.Body.String())
						return w
					}
					first := complete()
					for _, header := range sseHeaders {
						require.Equal(t, tc.want[header], first.Header().Get(header), header)
					}
					require.NotContains(t, first.Body.String(), "ServerSideEncryption")
					require.NotContains(t, first.Body.String(), "SSEKMS")

					// A retry is answered from the committed object, with the same headers.
					retry := complete()
					for _, header := range sseHeaders {
						require.Equal(t, tc.want[header], retry.Header().Get(header), "retry "+header)
					}
				})
			}
		}
	}
}
