package s3api

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// An encrypted object can hold plain chunks, which the filer or a mount wrote to
// it. A copy that asks for encryption encrypts them as well.
func TestCopyEncryptsPlainChunksOfEncryptedSource(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	defer kmsKey.Cleanup()
	otherKMSKey, err := kms.GetGlobalKMS().(*local.LocalKMSProvider).CreateKey("other", nil)
	require.NoError(t, err)

	type setup func(*http.Request)
	customer := func(seed byte) setup {
		return func(r *http.Request) { SetupTestSSECHeaders(r, GenerateTestSSECKey(seed)) }
	}
	underKMS := func(keyID string) setup { return func(r *http.Request) { SetupTestSSEKMSHeaders(r, keyID) } }
	underS3 := func(r *http.Request) { r.Header.Set(s3_constants.AmzServerSideEncryption, "AES256") }
	from := func(object string) setup {
		return func(r *http.Request) { r.Header.Set("X-Amz-Copy-Source", "/b/"+object) }
	}
	sourceKey := func(r *http.Request) { SetupTestSSECCopyHeaders(r, GenerateTestSSECKey(1)) }
	none := func(*http.Request) {}

	for name, tt := range map[string]struct {
		source, sourceKey, target, read setup
		sseType                         filer_pb.SSEType
		keyOnEntryOnly                  bool // as in objects of old versions
		bucketDefault                   *s3_pb.EncryptionConfiguration
	}{
		"SSE-KMS, same key":  {underKMS(kmsKey.KeyID), none, underKMS(kmsKey.KeyID), none, filer_pb.SSEType_SSE_KMS, false, nil},
		"SSE-KMS, other key": {underKMS(kmsKey.KeyID), none, underKMS(otherKMSKey.KeyID), none, filer_pb.SSEType_SSE_KMS, false, nil},
		"SSE-KMS, old":       {underKMS(kmsKey.KeyID), none, underKMS(otherKMSKey.KeyID), none, filer_pb.SSEType_SSE_KMS, true, nil},
		"SSE-C, same key":    {customer(1), sourceKey, customer(1), customer(1), filer_pb.SSEType_SSE_C, false, nil},
		"SSE-C, other key":   {customer(1), sourceKey, customer(2), customer(2), filer_pb.SSEType_SSE_C, false, nil},
		"SSE-S3":             {underS3, none, underS3, none, filer_pb.SSEType_SSE_S3, false, nil},
		"SSE-C to SSE-KMS":   {customer(1), sourceKey, underKMS(kmsKey.KeyID), none, filer_pb.SSEType_SSE_KMS, false, nil},
		"SSE-KMS of the bucket": {underKMS(kmsKey.KeyID), none, none, none, filer_pb.SSEType_SSE_KMS, false,
			&s3_pb.EncryptionConfiguration{SseAlgorithm: EncryptionTypeKMS, KmsKeyId: kmsKey.KeyID}},
		"SSE-S3 of the bucket": {underS3, none, none, none, filer_pb.SSEType_SSE_S3, false,
			&s3_pb.EncryptionConfiguration{SseAlgorithm: EncryptionTypeAES256}},
	} {
		for _, encryptedChunks := range []int{1, 2} {
			if tt.keyOnEntryOnly && encryptedChunks > 1 {
				continue // the key of the entry holds the IV of one chunk
			}
			for _, to := range []struct {
				target   string
				manifest bool // holds the chunks of the source
			}{{"dst", false}, {"src", false}, {"dst", true}, {"src", true}} {
				target := to.target
				t.Run(fmt.Sprintf("%s, %d encrypted chunks, to %s, manifest %t", name, encryptedChunks, target, to.manifest), func(t *testing.T) {
					m := newSSES3MultipartTest(t)
					send := func(handler http.HandlerFunc, method, object string, setups ...setup) *httptest.ResponseRecorder {
						r := mux.SetURLVars(httptest.NewRequest(method, "/b/"+object, nil), map[string]string{"bucket": "b", "object": object})
						for _, set := range setups {
							set(r)
						}
						w := httptest.NewRecorder()
						handler(w, r)
						m.settleUploads()
						return w
					}
					var want []byte
					plain := map[string][]byte{}
					// add appends a plain chunk to the file of an object.
					add := func(object string) {
						data := makeRandomPlaintext(t, 4096)
						fid := needle.NewFileId(4, uint64(len(plain)+1), 0xff).String()
						plain[fid] = data
						m.settleUploads()
						m.volume.mu.Lock()
						m.volume.stored[fid], m.settled[fid] = data, true
						m.volume.mu.Unlock()
						m.filer.mu.Lock()
						defer m.filer.mu.Unlock()
						path := "/buckets/b/" + object
						entry := m.filer.entries[path]
						if entry == nil {
							entry = &filer_pb.Entry{Name: object, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
							m.filer.entries[path] = entry
						}
						entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: int64(len(want)), Size: uint64(len(data)), ModifiedTsNs: int64(len(plain))})
						want = append(want, data...)
						entry.Attributes.FileSize = uint64(len(want))
					}
					for range encryptedChunks {
						add("file")
					}
					w := send(m.s3a.CopyObjectHandler, http.MethodPut, "src", from("file"), tt.source)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					if tt.keyOnEntryOnly {
						m.filer.mu.Lock()
						src := m.filer.entries["/buckets/b/src"]
						require.NotEmpty(t, src.Extended[s3_constants.SeaweedFSSSEKMSKey])
						src.Chunks[0].SseMetadata = nil
						m.filer.mu.Unlock()
					}
					add("src")
					add("src")
					if to.manifest {
						src := m.entry("/buckets/b/src")
						manifest := foldChunks(t, m.volume, src.Chunks)
						m.settled[manifest.FileId] = true
						m.filer.mu.Lock()
						src.Chunks = []*filer_pb.FileChunk{manifest}
						m.filer.mu.Unlock()
					}

					change := func(r *http.Request) { r.Header.Set("X-Amz-Metadata-Directive", "REPLACE") }
					if tt.bucketDefault != nil {
						m.s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Encryption: tt.bucketDefault})
						change = func(r *http.Request) { r.Header.Set(s3_constants.AmzStorageClass, "STANDARD_IA") }
					}
					w = send(m.s3a.CopyObjectHandler, http.MethodPut, target, from("src"), tt.sourceKey, tt.target, change)
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())

					chunks := m.entry("/buckets/b/" + target).GetChunks()
					require.Len(t, chunks, encryptedChunks+2)
					for i, chunk := range chunks {
						require.Equal(t, tt.sseType, chunk.GetSseType(), "chunk %d", i)
						m.volume.mu.Lock()
						stored := m.volume.stored[chunk.GetFileIdString()]
						m.volume.mu.Unlock()
						require.Len(t, stored, 4096)
						require.False(t, bytes.Equal(want[i*4096:(i+1)*4096], stored), "chunk %d is stored in plain", i)
					}
					for _, read := range []setup{none, func(r *http.Request) { r.Header.Set("Range", fmt.Sprintf("bytes=0-%d", len(want)-1)) }} {
						w = send(m.s3a.GetObjectHandler, http.MethodGet, target, tt.read, read)
						require.Less(t, w.Code, 300, w.Body.String())
						require.True(t, bytes.Equal(want, w.Body.Bytes()), "%d of %d bytes, differs at byte %d", w.Body.Len(), len(want), firstMismatch(want, w.Body.Bytes()))
					}
				})
			}
		}
	}
}
