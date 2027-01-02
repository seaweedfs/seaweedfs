package s3api

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/kms/local"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSSEKMSReadWithAMissingKeyIsKMSKeyNotFound(t *testing.T) {
	writer, err := local.NewLocalKMSProvider(nil)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, writer.Close()) })
	key, err := writer.(*local.LocalKMSProvider).CreateKey("deleted later", nil)
	require.NoError(t, err)
	kms.SetGlobalKMSProvider(writer)

	plaintext := make([]byte, 300)
	_, err = rand.Read(plaintext)
	require.NoError(t, err)
	encReader, sseKey, err := CreateSSEKMSEncryptedReaderWithBucketKey(context.Background(), bytes.NewReader(plaintext), key.KeyID, BuildEncryptionContext("b", "o", false), false)
	require.NoError(t, err)
	ciphertext, err := io.ReadAll(encReader)
	require.NoError(t, err)
	keyData, err := SerializeSSEKMSMetadata(sseKey)
	require.NoError(t, err)

	// the KMS reading the object no longer holds its key
	setupKMSWithoutOnDemandKeys(t)

	util_http.InitGlobalHttpClient()
	volume := startFakeVolumeServer(t)
	s3a := newPutTestServer(t, startFakeFiler(t, &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}}))

	newEntry := func() *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "o",
			Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(plaintext))},
			Extended: map[string][]byte{
				s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS),
				s3_constants.SeaweedFSSSEKMSKey:      keyData,
			},
		}
	}
	inline := newEntry()
	inline.Content = ciphertext

	chunked := newEntry()
	for i, off := range []int{0, 150} {
		chunkKey := *sseKey
		chunkKey.ChunkOffset = int64(off)
		metadata, err := SerializeSSEKMSMetadata(&chunkKey)
		require.NoError(t, err)
		fid := fmt.Sprintf("5,%016x%08x", i+1, 1)
		volume.mu.Lock()
		volume.stored[fid] = ciphertext[off : off+150]
		volume.mu.Unlock()
		chunked.Chunks = append(chunked.Chunks, &filer_pb.FileChunk{
			FileId:      fid,
			Offset:      int64(off),
			Size:        150,
			SseType:     filer_pb.SSEType_SSE_KMS,
			SseMetadata: metadata,
		})
	}

	for _, tc := range []struct {
		name  string
		entry *filer_pb.Entry
		rng   string
	}{
		{"single part", inline, ""},
		{"per-chunk keys", chunked, ""},
		{"range", chunked, "bytes=10-200"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/b/o", nil)
			if tc.rng != "" {
				r.Header.Set("Range", tc.rng)
			}
			w := httptest.NewRecorder()
			err := s3a.streamFromVolumeServersWithSSE(w, r, tc.entry, s3_constants.SSETypeKMS, "b", "o", "")
			require.Error(t, err)
			writeStreamErrorResponse(w, r, err)
			assert.Equal(t, http.StatusBadRequest, w.Code)
			assert.Contains(t, w.Body.String(), "KMS.NotFoundException")
		})
	}

	t.Run("directory content", func(t *testing.T) {
		_, code := s3a.decryptDirectoryContent(httptest.NewRequest(http.MethodGet, "/b/o/", nil), inline, s3_constants.SSETypeKMS)
		assert.Equal(t, s3err.ErrKMSKeyNotFound, code)
	})
}
