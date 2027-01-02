package s3api

import (
	"bytes"
	"context"
	"encoding/base64"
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

func copiedChunkBody(filer *copyACLFiler, chunk *filer_pb.FileChunk) []byte {
	fid := chunk.GetFid()
	filer.volume.mu.Lock()
	body := filer.volume.stored[fmt.Sprintf("%d,%016x%08x", fid.GetVolumeId(), fid.GetFileKey(), fid.GetCookie())]
	filer.volume.mu.Unlock()
	// The fake volume server keeps the raw multipart upload body.
	boundary, _, _ := bytes.Cut(bytes.TrimPrefix(body, []byte("--")), []byte("\r\n"))
	return uploadedFile("multipart/form-data; boundary="+string(boundary), body)
}

func storedObject(filer *copyACLFiler, name string) *filer_pb.Entry {
	filer.mu.Lock()
	defer filer.mu.Unlock()
	return filer.entries["/buckets/b/"+name]
}

// AWS re-encrypts an object by copying it onto itself with the COPY directive
// and new SSE headers, which is how objects move to a new KMS key.
func TestCopyObjectChangingSSEKMSSettings(t *testing.T) {
	keyA := SetupTestKMS(t)
	t.Cleanup(keyA.Cleanup)
	keyB, err := kms.GetGlobalKMS().(*local.LocalKMSProvider).CreateKey("second key", nil)
	require.NoError(t, err)

	for name, tc := range map[string]struct {
		sourceKey    string
		destKey      string
		context      bool
		destination  string
		storageClass string
	}{
		"plain to SSE-KMS in place":                     {destKey: keyA.KeyID, destination: "source"},
		"SSE-KMS to a new key in place":                 {sourceKey: keyA.KeyID, destKey: keyB.KeyID, destination: "source"},
		"same key with a new context in place":          {sourceKey: keyA.KeyID, destKey: keyA.KeyID, context: true, destination: "source"},
		"same key with a new context to another object": {sourceKey: keyA.KeyID, destKey: keyA.KeyID, context: true, destination: "destination"},
		"SSE-KMS to a new key and storage class in place": {sourceKey: keyA.KeyID, destKey: keyB.KeyID, destination: "source",
			storageClass: "STANDARD_IA"},
		"same key with a new context and storage class in place": {sourceKey: keyA.KeyID, destKey: keyA.KeyID, context: true,
			destination: "source", storageClass: "STANDARD_IA"},
	} {
		t.Run(name, func(t *testing.T) {
			fid := fmt.Sprintf("3,%016x%08x", 100, 100)
			source := &filer_pb.Entry{Name: "source",
				Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"},
				Chunks:     []*filer_pb.FileChunk{{FileId: fid, Size: 4}},
				Extended:   map[string][]byte{"X-Amz-Meta-Owner": []byte("kept")}}
			var ciphertext []byte
			if tc.sourceKey != "" {
				encrypted, sseKey, err := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader([]byte("data")), tc.sourceKey, BuildEncryptionContext("b", "source", false), false)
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

			headers := map[string]string{
				s3_constants.AmzServerSideEncryption:            s3_constants.SSEAlgorithmKMS,
				s3_constants.AmzServerSideEncryptionAwsKmsKeyId: tc.destKey,
			}
			wantContext := map[string]string{"aws:s3:arn": "arn:aws:s3:::b/" + tc.destination}
			if tc.context {
				headers[s3_constants.AmzServerSideEncryptionContext] = base64.StdEncoding.EncodeToString([]byte(`{"team":"a"}`))
				wantContext["team"] = "a"
			}
			if tc.storageClass != "" {
				headers[s3_constants.AmzStorageClass] = tc.storageClass
			}
			rr := copyToDestination(s3a, tc.destination, headers)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

			stored := storedObject(filer, tc.destination)
			require.Equal(t, "kept", string(stored.Extended["X-Amz-Meta-Owner"]))
			require.Equal(t, tc.storageClass, string(stored.Extended[s3_constants.AmzStorageClass]))
			sseKey, err := DeserializeSSEKMSMetadata(stored.Extended[s3_constants.SeaweedFSSSEKMSKey])
			require.NoError(t, err)
			require.Equal(t, tc.destKey, sseKey.KeyID)
			require.Equal(t, wantContext, sseKey.EncryptionContext)

			require.Len(t, stored.GetChunks(), 1)
			chunk := stored.GetChunks()[0]
			chunkKey, err := DeserializeSSEKMSMetadata(chunk.GetSseMetadata())
			require.NoError(t, err)
			require.Equal(t, tc.destKey, chunkKey.KeyID)
			require.Equal(t, wantContext, chunkKey.EncryptionContext)
			requireSSEKMSPlaintext(t, copiedChunkBody(filer, chunk), chunkKey, "data")
		})
	}
}

func TestCopyObjectToItselfEncryptingWithSSES3(t *testing.T) {
	keyManager := initSSES3KeyManagerForTest(t)
	source := &filer_pb.Entry{Name: "source",
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4, Mime: "text/plain"},
		Chunks:     []*filer_pb.FileChunk{{FileId: fmt.Sprintf("3,%016x%08x", 100, 100), Size: 4}}}
	s3a, filer := newCopyKMSContextTestServer(t, source, nil)

	rr := copyToDestination(s3a, "source", map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256})
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	stored := storedObject(filer, "source")
	require.Len(t, stored.GetChunks(), 1)
	chunk := stored.GetChunks()[0]
	require.Equal(t, filer_pb.SSEType_SSE_S3, chunk.GetSseType())
	sseKey, err := DeserializeSSES3Metadata(chunk.GetSseMetadata(), keyManager)
	require.NoError(t, err)
	decrypted, err := CreateSSES3DecryptedReader(bytes.NewReader(copiedChunkBody(filer, chunk)), sseKey, sseKey.IV)
	require.NoError(t, err)
	plaintext, err := io.ReadAll(decrypted)
	require.NoError(t, err)
	require.Equal(t, "data", string(plaintext))
}

func TestCopyObjectToItselfRotatingTheCustomerKey(t *testing.T) {
	oldKey, newKey, wrongKey := testSSECKey(1), testSSECKey(2), testSSECKey(3)
	for _, chunks := range []int{1, 2} {
		for name, copySourceKey := range map[string]*SSECustomerKey{"stored key": oldKey, "wrong key": wrongKey} {
			t.Run(fmt.Sprintf("%d chunks with the %s", chunks, name), func(t *testing.T) {
				source := &filer_pb.Entry{Name: "source",
					Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: uint64(4 * chunks), Mime: "text/plain"},
					Extended: map[string][]byte{
						s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte(s3_constants.SSEAlgorithmAES256),
						s3_constants.AmzServerSideEncryptionCustomerKeyMD5:    []byte(oldKey.KeyMD5),
					}}
				ciphertexts := map[string][]byte{}
				for i := 0; i < chunks; i++ {
					sealed, iv := sealSSEC(t, []byte(fmt.Sprintf("dat%d", i)), oldKey)
					metadata, err := SerializeSSECMetadata(iv, oldKey.KeyMD5, 0)
					require.NoError(t, err)
					fid := fmt.Sprintf("3,%016x%08x", 100+i, 100)
					source.Chunks = append(source.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(4 * i), Size: 4,
						SseType: filer_pb.SSEType_SSE_C, SseMetadata: metadata})
					ciphertexts[fid] = sealed
					if i == 0 {
						StoreSSECIVInMetadata(source.Extended, iv)
					}
				}
				s3a, filer := newCopyKMSContextTestServer(t, source, nil)
				filer.volume.mu.Lock()
				for fid, sealed := range ciphertexts {
					filer.volume.stored[fid] = sealed
				}
				filer.volume.mu.Unlock()

				rr := copyToDestination(s3a, "source", map[string]string{
					s3_constants.AmzCopySourceServerSideEncryptionCustomerAlgorithm: s3_constants.SSEAlgorithmAES256,
					s3_constants.AmzCopySourceServerSideEncryptionCustomerKey:       base64.StdEncoding.EncodeToString(copySourceKey.Key),
					s3_constants.AmzCopySourceServerSideEncryptionCustomerKeyMD5:    copySourceKey.KeyMD5,
					s3_constants.AmzServerSideEncryptionCustomerAlgorithm:           s3_constants.SSEAlgorithmAES256,
					s3_constants.AmzServerSideEncryptionCustomerKey:                 base64.StdEncoding.EncodeToString(newKey.Key),
					s3_constants.AmzServerSideEncryptionCustomerKeyMD5:              newKey.KeyMD5,
				})
				stored := storedObject(filer, "source")

				if copySourceKey == wrongKey {
					require.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
					require.Contains(t, rr.Body.String(), "<Code>AccessDenied</Code>")
					require.Equal(t, oldKey.KeyMD5, string(stored.Extended[s3_constants.AmzServerSideEncryptionCustomerKeyMD5]))
					require.Equal(t, source.GetChunks(), stored.GetChunks())
					return
				}
				require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
				// Reads check the customer key against this MD5, so the old key stops working.
				require.Equal(t, newKey.KeyMD5, string(stored.Extended[s3_constants.AmzServerSideEncryptionCustomerKeyMD5]))
				require.Len(t, stored.GetChunks(), chunks)
				for i, chunk := range stored.GetChunks() {
					require.Equal(t, int64(4*i), chunk.GetOffset())
					require.Equal(t, fmt.Sprintf("dat%d", i), string(openSSEC(t, copiedChunkBody(filer, chunk), chunk, newKey)))
				}
			})
		}
	}
}
