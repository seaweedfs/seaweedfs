package s3api

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// AWS re-encrypts an object by copying it onto itself with the COPY directive
// and new SSE headers, which is how objects move to a new KMS key.
func TestCopyObjectToItselfChangingEncryption(t *testing.T) {
	keyA := SetupTestKMS(t)
	t.Cleanup(keyA.Cleanup)
	keyB, err := kms.GetGlobalKMS().(*local.LocalKMSProvider).CreateKey("second key", nil)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		sourceKey string
		destKey   string
	}{
		"plain to SSE-KMS":     {destKey: keyA.KeyID},
		"SSE-KMS to a new key": {sourceKey: keyA.KeyID, destKey: keyB.KeyID},
	} {
		t.Run(name, func(t *testing.T) {
			fid := fmt.Sprintf("3,%016x%08x", 100, 100)
			source := &filer_pb.Entry{Name: "source",
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"},
				Chunks:     []*filer_pb.FileChunk{{FileId: fid, Size: 4}},
				Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("kept")}}
			var ciphertext []byte
			if tc.sourceKey != "" {
				encrypted, sseKey, err := CreateSSEKMSEncryptedReaderWithBucketKey(bytes.NewReader([]byte("data")), tc.sourceKey, BuildEncryptionContext("b", "source", false), false)
				require.NoError(t, err)
				ciphertext, err = io.ReadAll(encrypted)
				require.NoError(t, err)
				metadata, err := SerializeSSEKMSMetadata(sseKey)
				require.NoError(t, err)
				source.Chunks[0].SseType = filer_pb.SSEType_SSE_KMS
				source.Chunks[0].SseMetadata = metadata
				source.Extended[s3_constants.AmzServerSideEncryption] = []byte(s3_constants.SSEAlgorithmKMS)
				source.Extended[s3_constants.AmzServerSideEncryptionAwsKmsKeyId] = []byte(tc.sourceKey)
				source.Extended[s3_constants.SeaweedFSSSEKMSKey] = metadata
			}
			s3a, filer := newCopyKMSContextTestServer(t, source, nil)
			if ciphertext != nil {
				filer.volume.mu.Lock()
				filer.volume.stored[fid] = ciphertext
				filer.volume.mu.Unlock()
			}

			rr := copyToDestination(s3a, "source", map[string]string{
				s3_constants.AmzServerSideEncryption:            s3_constants.SSEAlgorithmKMS,
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId: tc.destKey,
			})
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

			filer.mu.Lock()
			stored := filer.entries["/buckets/b/source"]
			filer.mu.Unlock()
			require.Equal(t, "kept", string(stored.Extended["X-Amz-Meta-Owner"]))
			sseKey, err := DeserializeSSEKMSMetadata(stored.Extended[s3_constants.SeaweedFSSSEKMSKey])
			require.NoError(t, err)
			require.Equal(t, tc.destKey, sseKey.KeyID)

			require.Len(t, stored.GetChunks(), 1)
			chunk := stored.GetChunks()[0]
			chunkKey, err := DeserializeSSEKMSMetadata(chunk.GetSseMetadata())
			require.NoError(t, err)
			require.Equal(t, tc.destKey, chunkKey.KeyID)
			newFid := chunk.GetFid()
			filer.volume.mu.Lock()
			body := filer.volume.stored[fmt.Sprintf("%d,%016x%08x", newFid.GetVolumeId(), newFid.GetFileKey(), newFid.GetCookie())]
			filer.volume.mu.Unlock()
			// The fake volume server keeps the raw multipart upload body.
			boundary, _, _ := bytes.Cut(bytes.TrimPrefix(body, []byte("--")), []byte("\r\n"))
			requireSSEKMSPlaintext(t, uploadedFile("multipart/form-data; boundary="+string(boundary), body), chunkKey, "data")
		})
	}
}
