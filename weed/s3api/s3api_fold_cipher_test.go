package s3api

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// A gateway that does not encrypt can rename or complete an object whose chunks
// another gateway encrypted. It must not fold their keys into a manifest in the
// clear.
func TestS3FoldKeepsChunkKeysEncrypted(t *testing.T) {
	for _, encrypted := range []bool{true, false} {
		t.Run(map[bool]string{true: "encrypted", false: "plain"}[encrypted], func(t *testing.T) {
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusCreated)
				_, _ = io.WriteString(w, `{"size":5}`)
			}))
			defer volume.Close()
			s3a := newPutTestServer(t, startFakeFiler(t, &contentLocationCopyFiler{dst: strings.TrimPrefix(volume.URL, "http://")}))
			var chunks []*filer_pb.FileChunk
			for i := range filer.SmallChunkManifestBatch {
				chunk := &filer_pb.FileChunk{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: uint64(1000 + i), Cookie: 1}, Offset: int64(i) * 4, Size: 4, ModifiedTsNs: 1}
				if encrypted {
					chunk.CipherKey = util.GenCipherKey()
				}
				chunks = append(chunks, chunk)
			}
			folded := s3a.manifestizeChunks("/buckets/b/o", "b", 0, chunks)
			require.Len(t, folded, 1)
			require.True(t, folded[0].IsChunkManifest)
			require.Equal(t, encrypted, len(folded[0].CipherKey) > 0, "manifest is encrypted")
		})
	}
}
