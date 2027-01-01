package s3api

import (
	"maps"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/stretchr/testify/require"
)

// A copy onto itself starts the age of an object again. The chunks of one with a
// TTL expire by when they were written, so the copy needs chunks of its own.
func TestSelfCopyOfObjectWithTtlOutlivesItsOldChunks(t *testing.T) {
	for name, change := range map[string]func(*http.Request){
		"new metadata": func(r *http.Request) {
			r.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
		},
		"new storage class": func(r *http.Request) {
			r.Header.Set(s3_constants.AmzStorageClass, "STANDARD_IA")
		},
	} {
		t.Run(name, func(t *testing.T) {
			m := newSSES3MultipartTest(t)
			m.s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), m.s3a.filerClient.GetLookupFileIdFunction(), m.s3a.filerClient)
			data := makeRandomPlaintext(t, 4096)
			m.storePlainObject("o", []int64{0}, [][]byte{data})
			entry := m.entry("/buckets/b/o")
			entry.Attributes.TtlSec = 86400
			entry.Extended[s3_constants.SeaweedFSExpiresS3] = []byte("true")
			m.volume.mu.Lock()
			old := maps.Clone(m.volume.stored)
			m.volume.mu.Unlock()

			w := m.request(http.MethodPut, "o", copyFrom("o"), change)
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())

			m.volume.mu.Lock()
			for fid := range old {
				delete(m.volume.stored, fid)
			}
			m.volume.mu.Unlock()
			w = m.request(http.MethodGet, "o")
			require.Equal(t, http.StatusOK, w.Code, w.Body.String())
			require.Equal(t, data, w.Body.Bytes())
		})
	}
}
