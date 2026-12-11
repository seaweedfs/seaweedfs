package filer_pb

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestEntrySSEType(t *testing.T) {
	for _, c := range []struct {
		name     string
		extended map[string]string
		chunks   []SSEType
		want     SSEType
	}{
		{name: "plain", want: SSEType_NONE},
		{name: "unrelated metadata", extended: map[string]string{"X-Amz-Meta-A": "b"}, want: SSEType_NONE},
		{name: "SSE-S3", extended: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, s3_constants.SeaweedFSSSES3Key: "k"}, want: SSEType_SSE_S3},
		{name: "SSE-KMS", extended: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmKMS, s3_constants.SeaweedFSSSEKMSKey: "k"}, want: SSEType_SSE_KMS},
		{name: "SSE-C", extended: map[string]string{s3_constants.AmzServerSideEncryptionCustomerAlgorithm: "AES256", s3_constants.SeaweedFSSSEIV: "iv"}, want: SSEType_SSE_C},
		{name: "stale algorithm header", extended: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256}, want: SSEType_NONE},
		{name: "stale kms header", extended: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmKMS}, want: SSEType_NONE},
		{name: "chunk only", chunks: []SSEType{SSEType_NONE, SSEType_SSE_KMS}, want: SSEType_SSE_KMS},
		{name: "SSE-S3 object with an SSE-C chunk", extended: map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, s3_constants.SeaweedFSSSES3Key: "k"}, chunks: []SSEType{SSEType_SSE_C}, want: SSEType_SSE_C},
	} {
		t.Run(c.name, func(t *testing.T) {
			entry := &Entry{Extended: map[string][]byte{}}
			for k, v := range c.extended {
				entry.Extended[k] = []byte(v)
			}
			for _, sse := range c.chunks {
				entry.Chunks = append(entry.Chunks, &FileChunk{SseType: sse})
			}
			if got := entry.SSEType(); got != c.want {
				t.Fatalf("SSEType() = %v, want %v", got, c.want)
			}
			if len(c.chunks) == 0 {
				entry.ClearSSE()
				if got := entry.SSEType(); got != SSEType_NONE {
					t.Fatalf("after ClearSSE, SSEType() = %v", got)
				}
			}
		})
	}
}
