package s3api

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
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

// An encrypted object's chunks are fetched by another path than a plain one's.
func TestEncryptedGetAnswersSlowDownWhenVolumeServersRefuseTheRead(t *testing.T) {
	util_http.InitGlobalHttpClient()
	key := bytes.Repeat([]byte("k"), 32)
	sum := md5.Sum(key)
	keyMD5 := base64.StdEncoding.EncodeToString(sum[:])
	iv := bytes.Repeat([]byte("i"), s3_constants.AESBlockSize)
	chunkMetadata, err := SerializeSSECMetadata(iv, keyMD5, 0)
	require.NoError(t, err)

	for _, refused := range []struct {
		status     int
		wantStatus int
		wantCode   string
	}{
		{http.StatusServiceUnavailable, http.StatusServiceUnavailable, "SlowDown"},
		{http.StatusTooManyRequests, http.StatusServiceUnavailable, "SlowDown"},
		{http.StatusInternalServerError, http.StatusInternalServerError, "InternalError"},
	} {
		volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(refused.status)
		}))
		defer volume.Close()
		s3a := newPutTestServer(t, startFakeFiler(t, &volumeLookupFiler{volumeServer: strings.TrimPrefix(volume.URL, "http://")}))

		for _, read := range []struct {
			name   string
			chunks int
			ranged string
		}{
			{"single part", 1, ""},
			{"multipart", 2, ""},
			{"range", 1, "bytes=2-5"},
		} {
			t.Run(http.StatusText(refused.status)+"/"+read.name, func(t *testing.T) {
				entry := &filer_pb.Entry{
					Name:       "obj.bin",
					Attributes: &filer_pb.FuseAttributes{FileSize: uint64(10 * read.chunks)},
					Extended: map[string][]byte{
						s3_constants.AmzServerSideEncryptionCustomerKeyMD5: []byte(keyMD5),
						s3_constants.SeaweedFSSSEIV:                        iv,
					},
				}
				for i := range read.chunks {
					entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{
						FileId: "1,0123456789ab", Offset: int64(10 * i), Size: 10, ModifiedTsNs: int64(i + 1),
						SseType: filer_pb.SSEType_SSE_C, SseMetadata: chunkMetadata,
					})
				}
				r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)
				r.Header.Set(s3_constants.AmzServerSideEncryptionCustomerAlgorithm, s3_constants.SSEAlgorithmAES256)
				r.Header.Set(s3_constants.AmzServerSideEncryptionCustomerKey, base64.StdEncoding.EncodeToString(key))
				r.Header.Set(s3_constants.AmzServerSideEncryptionCustomerKeyMD5, keyMD5)
				if read.ranged != "" {
					r.Header.Set("Range", read.ranged)
				}
				w := httptest.NewRecorder()

				err := s3a.streamFromVolumeServersWithSSE(w, r, entry, s3_constants.SSETypeC, "mybucket", "dir/obj.bin", "")
				require.Error(t, err)
				writeStreamErrorResponse(w, r, err)

				assert.Equal(t, refused.wantStatus, w.Code)
				assert.Contains(t, w.Body.String(), "<Code>"+refused.wantCode+"</Code>")
			})
		}
	}
}

// A part copy that re-encrypts reads its source while it uploads the part.
func TestPartCopyAnswersSlowDownWhenVolumeServersRefuseTheRead(t *testing.T) {
	util_http.InitGlobalHttpClient()
	for status, want := range map[int]s3err.ErrorCode{
		http.StatusServiceUnavailable:  s3err.ErrTooManyRequest,
		http.StatusTooManyRequests:     s3err.ErrTooManyRequest,
		http.StatusInternalServerError: s3err.ErrInternalError,
	} {
		volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
		}))
		defer volume.Close()
		s3a := newPutTestServer(t, startFakeFiler(t, &volumeLookupFiler{volumeServer: strings.TrimPrefix(volume.URL, "http://")}))
		_, err := s3a.createEncryptedChunkReader(context.Background(), &filer_pb.FileChunk{FileId: "1,0123456789ab", Size: 10})
		require.Error(t, err)
		err = fmt.Errorf("read chunk at offset 0 (got 0 bytes): %w", err)
		assert.Equal(t, want, mapChunkedUploadErrorToS3Error(context.Background(), err), "volume status %d", status)
	}
}

// The probe ahead of the remote fallback gives up before a slow or refused read
// does. With no remote to serve the object, the read's own outcome is the answer.
func TestRemoteMountedGetAnswersTheReadOutcomeWhenTheRemoteIsUnavailable(t *testing.T) {
	util_http.InitGlobalHttpClient()
	content := []byte("0123456789")
	remote_storage.RemoteStorageClientMakers["faketest"] = &fakeStreamRemoteMaker{client: &fakeStreamRemoteClient{openErr: errors.New("remote is down")}}
	for _, tt := range []struct {
		name         string
		volumeStatus int
		delay        time.Duration
		wantStatus   int
		wantBody     string
	}{
		{"near its memory limit", http.StatusServiceUnavailable, 0, http.StatusServiceUnavailable, "<Code>SlowDown</Code>"},
		{"a failure stays a failure", http.StatusInternalServerError, 0, http.StatusInternalServerError, "<Code>InternalError</Code>"},
		{"slower than the probe", http.StatusOK, localReadProbeTimeout + 500*time.Millisecond, http.StatusOK, string(content)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				time.Sleep(tt.delay)
				w.WriteHeader(tt.volumeStatus)
				w.Write(content)
			}))
			defer volume.Close()

			s3a := newLocalReadFallbackServer(t, startStreamThroughFiler(t, "faketest-probe-"+strings.ReplaceAll(tt.name, " ", "-"), nil))
			lookup := func(ctx context.Context, fileId string) ([]string, error) {
				return []string{volume.URL + "/" + fileId}, nil
			}
			s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), lookup, s3a.filerClient)
			w := httptest.NewRecorder()
			r := httptest.NewRequest(http.MethodGet, "/mybucket/dir/obj.bin", nil)

			s3a.streamFromVolumeServers(w, r, cachedEntry(content), "", "mybucket", "dir/obj.bin", "")

			assert.Equal(t, tt.wantStatus, w.Code)
			assert.Contains(t, w.Body.String(), tt.wantBody)
		})
	}
}
