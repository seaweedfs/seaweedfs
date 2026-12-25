package s3api

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// Multi-chunk copy paths read SSE settings from request headers only, so the
// destination bucket default must be synthesized into headers to reach them.
func TestApplyCopyBucketDefaultEncryptionHeaders(t *testing.T) {
	tests := []struct {
		name       string
		cfg        *s3_pb.EncryptionConfiguration
		wantSse    string
		wantKmsKey string
		wantBktKey string
	}{
		{name: "nil config", cfg: nil},
		{
			name: "kms with key and bucket key",
			cfg: &s3_pb.EncryptionConfiguration{
				SseAlgorithm:     "aws:kms",
				KmsKeyId:         "arn:aws:kms:us-east-1:123:key/abc",
				BucketKeyEnabled: true,
			},
			wantSse:    "aws:kms",
			wantKmsKey: "arn:aws:kms:us-east-1:123:key/abc",
			wantBktKey: "true",
		},
		{
			name: "kms without key resolves the aws/s3 default",
			cfg: &s3_pb.EncryptionConfiguration{
				SseAlgorithm: "aws:kms",
			},
			wantSse:    "aws:kms",
			wantKmsKey: "alias/aws/s3",
		},
		{
			name:    "aes256",
			cfg:     &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"},
			wantSse: "AES256",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r, _ := http.NewRequest("PUT", "/dst", nil)
			applyCopyBucketDefaultEncryptionHeaders(r, tt.cfg)
			if got := r.Header.Get(s3_constants.AmzServerSideEncryption); got != tt.wantSse {
				t.Fatalf("SSE header = %q, want %q", got, tt.wantSse)
			}
			if got := r.Header.Get(s3_constants.AmzServerSideEncryptionAwsKmsKeyId); got != tt.wantKmsKey {
				t.Fatalf("KMS key header = %q, want %q", got, tt.wantKmsKey)
			}
			if got := r.Header.Get(s3_constants.AmzServerSideEncryptionBucketKeyEnabled); got != tt.wantBktKey {
				t.Fatalf("bucket-key header = %q, want %q", got, tt.wantBktKey)
			}
		})
	}
}

// The client's encryption headers must validate before bucket defaults are
// synthesized: a KMS option without aws:kms, or a repeated header, would
// otherwise be laundered into an accepted request by the default headers.
func TestCopyObjectHandlerRejectsMalformedEncryptionBeforeDefaults(t *testing.T) {
	for _, tt := range []struct {
		name    string
		headers map[string][]string
	}{
		{
			name: "kms key id without algorithm",
			headers: map[string][]string{
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId: {"arn:aws:kms:us-east-1:123:key/abc"},
			},
		},
		{
			name: "repeated algorithm header",
			headers: map[string][]string{
				s3_constants.AmzServerSideEncryption: {"AES256", "aws:kms"},
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s3a := newHeadBucketTestServer(t, &fakeLookupFiler{})
			r, _ := http.NewRequest(http.MethodPut, "/dst-b/o", nil)
			r = mux.SetURLVars(r, map[string]string{"bucket": "dst-b", "object": "o"})
			r.Header.Set("X-Amz-Copy-Source", "/src-b/k")
			for name, values := range tt.headers {
				for _, v := range values {
					r.Header.Add(name, v)
				}
			}
			w := httptest.NewRecorder()
			s3a.CopyObjectHandler(w, r)
			if w.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400; body: %s", w.Code, w.Body.String())
			}
		})
	}
}

// CopyObject answers with the encryption of the object it wrote, as HEAD does,
// whether the request or the bucket default asked for it.
func TestCopyObjectAnswersTheDestinationEncryption(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	t.Cleanup(kmsKey.Cleanup)
	initSSES3KeyManagerForTest(t)
	customerKey := testSSECKey(1)

	sses3 := map[string]string{s3_constants.AmzServerSideEncryption: "AES256"}
	ssekms := map[string]string{
		s3_constants.AmzServerSideEncryption:            "aws:kms",
		s3_constants.AmzServerSideEncryptionAwsKmsKeyId: kmsKey.KeyID,
	}
	ssec := map[string]string{
		s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
		s3_constants.AmzServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(customerKey.Key),
		s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    customerKey.KeyMD5,
	}

	for name, tc := range map[string]struct {
		inline        bool // the source keeps its bytes in the entry
		request       map[string]string
		bucketDefault *s3_pb.EncryptionConfiguration
		destination   string
		want          map[string]string
	}{
		"not encrypted": {},
		"SSE-S3":        {request: sses3, want: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"}},
		"SSE-S3 in place": {request: sses3, destination: "source",
			want: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"}},
		"SSE-KMS": {request: ssekms, want: ssekms},
		// a copy encrypts under a data key of its own
		"SSE-KMS asking for a bucket key": {inline: true, want: ssekms, request: map[string]string{
			s3_constants.AmzServerSideEncryption:                 "aws:kms",
			s3_constants.AmzServerSideEncryptionAwsKmsKeyId:      kmsKey.KeyID,
			s3_constants.AmzServerSideEncryptionBucketKeyEnabled: "true",
		}},
		"SSE-C": {request: ssec, want: map[string]string{
			s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256",
			s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    customerKey.KeyMD5,
		}},
		"bucket default SSE-S3": {bucketDefault: &s3_pb.EncryptionConfiguration{SseAlgorithm: "AES256"},
			want: map[string]string{s3_constants.AmzServerSideEncryption: "AES256"}},
		"bucket default SSE-KMS with a bucket key": {want: ssekms,
			bucketDefault: &s3_pb.EncryptionConfiguration{SseAlgorithm: "aws:kms", KmsKeyId: kmsKey.KeyID, BucketKeyEnabled: true}},
	} {
		t.Run(name, func(t *testing.T) {
			source := &filer_pb.Entry{Name: "source",
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"},
				Chunks:     []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%016x%08x", 100, 100), Size: 4}}}
			if tc.inline {
				source.Chunks, source.Content = nil, []byte("data")
			}
			s3a, _ := newCopyKMSContextTestServer(t, source, tc.bucketDefault)
			destination := tc.destination
			if destination == "" {
				destination = "destination"
			}

			rr := copyToDestination(s3a, destination, tc.request)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

			for _, header := range []string{
				s3_constants.AmzServerSideEncryption,
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId,
				s3_constants.AmzServerSideEncryptionBucketKeyEnabled,
				s3_constants.AmzServerSideEncryptionCustomerAlgorithm,
				s3_constants.AmzServerSideEncryptionCustomerKeyMD5,
			} {
				require.Equal(t, tc.want[header], rr.Header().Get(header), header)
			}
		})
	}
}

// A copy of an encrypted object onto itself that only replaces metadata keeps
// the stored encryption, and says so.
func TestCopyObjectReplacingMetadataAnswersTheStoredEncryption(t *testing.T) {
	source := &filer_pb.Entry{Name: "source",
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"},
		Chunks:     []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%016x%08x", 100, 100), Size: 4}},
		Extended:   map[string][]byte{s3_constants.AmzServerSideEncryption: []byte("AES256")}}
	s3a, _ := newCopyKMSContextTestServer(t, source, nil)

	rr := copyToDestination(s3a, "source", map[string]string{s3_constants.AmzUserMetaDirective: DirectiveReplace})

	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.Equal(t, "AES256", rr.Header().Get(s3_constants.AmzServerSideEncryption))
}
