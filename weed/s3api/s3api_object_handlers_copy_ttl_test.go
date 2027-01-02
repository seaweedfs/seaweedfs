package s3api

import (
	"fmt"
	"maps"
	"net/http"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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

// A copy of an object onto itself that moves the data takes long if the object is
// large. What another client stores meanwhile is not replaced by the old data.
func TestSelfCopyThatMovesDataKeepsALaterWrite(t *testing.T) {
	for name, setup := range map[string]func(*http.Request, *filer_pb.Entry){
		"ttl": func(r *http.Request, entry *filer_pb.Entry) {
			entry.Attributes.TtlSec = 86400
			r.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
		},
		"encryption": func(r *http.Request, _ *filer_pb.Entry) {
			r.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
		},
	} {
		for _, routed := range []bool{true, false} {
			for _, prefixObject := range []bool{true, false} {
				for _, overwrite := range []bool{true, false} {
					t.Run(fmt.Sprintf("%s routed=%v prefix=%v overwrite=%v", name, routed, prefixObject, overwrite), func(t *testing.T) {
						m := newSSES3MultipartTest(t)
						m.storePlainObject("o", []int64{0}, [][]byte{makeRandomPlaintext(t, 4096)})
						if prefixObject {
							m.entry("/buckets/b/o").MarkPrefixObject()
						}
						source := m.entry("/buckets/b/o").Chunks[0].FileId
						var kept *filer_pb.Entry
						changeStored(m.s3a, m.filer, atCommit, "", routed, func() {
							if overwrite {
								m.filer.entries["/buckets/b/o"] = storedObjectEntry("o")
								kept = proto.Clone(m.filer.entries["/buckets/b/o"]).(*filer_pb.Entry)
							}
						})

						w := m.request(http.MethodPut, "o", copyFrom("o"), func(r *http.Request) { setup(r, m.entry("/buckets/b/o")) })

						if !overwrite {
							require.Equal(t, http.StatusOK, w.Code, w.Body.String())
							return
						}
						requireS3Error(t, w, s3err.ErrConditionalRequestConflict)
						requireEntryKept(t, m.filer, "/buckets/b/o", kept)
						m.s3a.orphanCleanups.Wait(time.Minute)
						require.NotEmpty(t, m.volume.deleted(), "the chunks of the copy are left")
						require.NotContains(t, m.volume.deleted(), source)
					})
				}
			}
		}
	}
}
