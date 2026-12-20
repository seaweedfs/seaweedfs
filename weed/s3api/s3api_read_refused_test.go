package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A GetObject whose first chunk every volume server refuses for now (429 over
// the download budget, 503 near the memory limit) is answered SlowDown, which
// S3 clients retry, not InternalError.
func TestGetObjectAnswersSlowDownWhenVolumeServersRefuseTheRead(t *testing.T) {
	util_http.InitGlobalHttpClient()
	content := []byte("0123456789")
	for _, tt := range []struct {
		name         string
		volumeStatus int
		wantStatus   int
		wantCode     string
	}{
		{"near its memory limit", http.StatusServiceUnavailable, http.StatusServiceUnavailable, "SlowDown"},
		{"over its download budget", http.StatusTooManyRequests, http.StatusServiceUnavailable, "SlowDown"},
		{"a failure stays a failure", http.StatusInternalServerError, http.StatusInternalServerError, "InternalError"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var asked atomic.Int32
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				asked.Add(1)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tt.volumeStatus)
				w.Write([]byte(`{"error":"refused"}`))
			}))
			defer volume.Close()

			s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-refused-"+strings.ReplaceAll(tt.name, " ", "-"), nil))
			lookup := func(ctx context.Context, fileId string) ([]string, error) {
				return []string{volume.URL + "/" + fileId}, nil
			}
			s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), lookup, s3a.filerClient)
			entry := &filer_pb.Entry{
				Name:       "obj.bin",
				Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content))},
				Chunks:     []*filer_pb.FileChunk{{FileId: "1,0123456789ab", Size: uint64(len(content)), Offset: 0}},
			}
			w := httptest.NewRecorder()
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil).WithContext(ctx)

			err := s3a.streamFromVolumeServers(w, r, entry, "", "mybucket", "dir/obj.bin", "")

			require.Error(t, err)
			require.Positive(t, asked.Load(), "the volume server was never asked")
			assert.Equal(t, tt.wantStatus, w.Code)
			assert.Contains(t, w.Body.String(), "<Code>"+tt.wantCode+"</Code>")
		})
	}
}
