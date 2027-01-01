package s3api

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

// storePlainObject puts an unencrypted object under /b/key whose chunks start at
// the given offsets, as a file that was written through a mount.
func (m *sseS3MultipartTest) storePlainObject(key string, offsets []int64, chunks [][]byte) {
	m.t.Helper()
	entry := &filer_pb.Entry{Name: key, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
	m.volume.mu.Lock()
	for i, data := range chunks {
		fid := needle.NewFileId(3, uint64(0xa00+i), 0xff).String()
		m.volume.stored[fid] = data
		if m.settled == nil {
			m.settled = map[string]bool{}
		}
		m.settled[fid] = true
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fid, Offset: offsets[i], Size: uint64(len(data)), ModifiedTsNs: int64(i + 1)})
		entry.Attributes.FileSize = max(entry.Attributes.FileSize, uint64(offsets[i])+uint64(len(data)))
	}
	m.volume.mu.Unlock()
	m.filer.mu.Lock()
	m.filer.entries["/buckets/b/"+key] = entry
	m.filer.mu.Unlock()
}

func (m *sseS3MultipartTest) storedChunk(chunk *filer_pb.FileChunk) []byte {
	m.volume.mu.Lock()
	defer m.volume.mu.Unlock()
	return m.volume.stored[chunk.GetFileIdString()]
}

func (m *sseS3MultipartTest) request(method, key string, setup ...func(*http.Request)) *httptest.ResponseRecorder {
	m.t.Helper()
	r := mux.SetURLVars(httptest.NewRequest(method, "/b/"+key, nil), map[string]string{"bucket": "b", "object": key})
	for _, f := range setup {
		f(r)
	}
	w := httptest.NewRecorder()
	if method == http.MethodGet {
		m.s3a.GetObjectHandler(w, r)
	} else {
		m.s3a.CopyObjectHandler(w, r)
		m.settleUploads()
	}
	return w
}

func copyFrom(source string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("X-Amz-Copy-Source", "/b/"+source) }
}

func withRange(value string) func(*http.Request) {
	return func(r *http.Request) { r.Header.Set("Range", value) }
}

func withCustomerKey(key *TestKeyPair) func(*http.Request) {
	return func(r *http.Request) { SetupTestSSECHeaders(r, key) }
}

// A file that was written in place has chunks that overlap. Its encrypted copy
// keeps them all, so they must not share a keystream where they overlap.
func TestCopyEncryptsOverlappingChunksWithDistinctKeystreams(t *testing.T) {
	kmsKey := SetupTestKMS(t)
	defer kmsKey.Cleanup()
	customerKey := withCustomerKey(GenerateTestSSECKey(1))
	none := func(*http.Request) {}
	for name, tt := range map[string]struct{ put, get func(*http.Request) }{
		"SSE-C": {customerKey, customerKey},
		"SSE-S3": {func(r *http.Request) {
			r.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
		}, none},
		"SSE-KMS": {func(r *http.Request) { SetupTestSSEKMSHeaders(r, kmsKey.KeyID) }, none},
	} {
		t.Run(name, func(t *testing.T) {
			m := newSSES3MultipartTest(t)
			older, newer := makeRandomPlaintext(t, 4096), makeRandomPlaintext(t, 4096)
			m.storePlainObject("src", []int64{0, 1024}, [][]byte{older, newer})

			w := m.request(http.MethodPut, "dst", copyFrom("src"), tt.put)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			chunks := m.entry("/buckets/b/dst").GetChunks()
			require.Len(t, chunks, 2)
			requireDistinctKeystreams(t, "overlapping chunks", m.storedChunk(chunks[0])[1024:], older[1024:], m.storedChunk(chunks[1])[:3072], newer[:3072])

			w = m.request(http.MethodGet, "dst", tt.get, withRange("bytes=1000-5000"))
			require.Equal(t, http.StatusPartialContent, w.Code, w.Body.String())
			want := append(bytes.Clone(older[:1024]), newer...)
			require.True(t, bytes.Equal(want[1000:5001], w.Body.Bytes()), "differs at byte %d", firstMismatch(want[1000:5001], w.Body.Bytes()))
		})
	}
}

func TestCopyIntoSSECReadsBack(t *testing.T) {
	key, other := GenerateTestSSECKey(1), GenerateTestSSECKey(2)
	first, second := makeRandomPlaintext(t, 4096+5), makeRandomPlaintext(t, 4096)
	for name, chunks := range map[string][][]byte{"one chunk": {first}, "two chunks": {first, second}} {
		// Copies made before each chunk had an IV of its own share the object's.
		for _, sharedIV := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, shared IV %v", name, sharedIV), func(t *testing.T) {
				m := newSSES3MultipartTest(t)
				want := bytes.Join(chunks, nil)
				m.storePlainObject("src", []int64{0, int64(len(first))}, chunks)
				check := func(object string, key *TestKeyPair) {
					w := m.request(http.MethodGet, object, withCustomerKey(key))
					require.Equal(t, http.StatusOK, w.Code, w.Body.String())
					require.True(t, bytes.Equal(want, w.Body.Bytes()), "differs at byte %d", firstMismatch(want, w.Body.Bytes()))
					w = m.request(http.MethodGet, object, withCustomerKey(key), withRange("bytes=4000-4100"))
					require.True(t, bytes.Equal(want[4000:4101], w.Body.Bytes()), "differs at byte %d", firstMismatch(want[4000:4101], w.Body.Bytes()))
				}
				w := m.request(http.MethodPut, "dst", copyFrom("src"), withCustomerKey(key))
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				if sharedIV {
					m.encryptWithSharedIV("/buckets/b/dst", key, chunks)
				}
				check("dst", key)

				w = m.request(http.MethodPut, "again", copyFrom("dst"), withCustomerKey(other),
					func(r *http.Request) { SetupTestSSECCopyHeaders(r, key) })
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				check("again", other)
			})
		}
	}
}

// encryptWithSharedIV rewrites the chunks of an SSE-C copy the way earlier
// versions stored them: one IV, with the counter at the chunk's offset.
func (m *sseS3MultipartTest) encryptWithSharedIV(path string, key *TestKeyPair, chunks [][]byte) {
	m.t.Helper()
	entry := m.entry(path)
	iv := entry.Extended[s3_constants.SeaweedFSSSEIV]
	stream := cipherStream(m.t, key.Key, iv)
	m.volume.mu.Lock()
	defer m.volume.mu.Unlock()
	for i, chunk := range entry.GetChunks() {
		ciphertext := make([]byte, len(chunks[i]))
		stream.XORKeyStream(ciphertext, chunks[i])
		m.volume.stored[chunk.GetFileIdString()] = ciphertext
		metadata, err := SerializeSSECMetadata(iv, key.KeyMD5, chunk.Offset)
		require.NoError(m.t, err)
		chunk.SseMetadata = metadata
	}
}

func cipherStream(t *testing.T, key, iv []byte) cipher.Stream {
	block, err := aes.NewCipher(key)
	require.NoError(t, err)
	return cipher.NewCTR(block, iv)
}
