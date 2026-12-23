package s3api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
)

// plainPutFiler stores what a regular S3 PUT creates.
type plainPutFiler struct{ *sseS3RoundTripFiler }

func (f plainPutFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[strings.TrimSuffix(req.Directory, "/")+"/"+req.Entry.Name] = proto.Clone(req.Entry).(*filer_pb.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

// startPlainVolume stores uploads like a volume server, without the fsync
// that only mount writes ask for, and serves them with Range support.
func startPlainVolume(t *testing.T) *sseS3RoundTripVolume {
	v := &sseS3RoundTripVolume{chunks: map[string][]byte{}}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		if r.Method == http.MethodGet {
			v.mu.Lock()
			data, ok := v.chunks[fid]
			v.mu.Unlock()
			if !ok {
				http.NotFound(w, r)
				return
			}
			http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(data))
			return
		}
		var payload []byte
		if strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/") {
			mr, err := r.MultipartReader()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			part, err := mr.NextPart()
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			payload, _ = io.ReadAll(part)
		} else {
			payload, _ = io.ReadAll(r.Body)
		}
		v.mu.Lock()
		v.chunks[fid] = payload
		v.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		fmt.Fprintf(w, `{"size":%d}`, len(payload))
	}))
	t.Cleanup(v.server.Close)
	v.addr = strings.TrimPrefix(v.server.URL, "http://")
	return v
}

// Objects the S3 gateway PUTs with SSE-S3 read back, whole and in ranges,
// through the ReaderAt that SFTP and WebDAV use, exactly as S3 GET serves
// them: the gateways share S3's wire format.
func TestSSES3PutReadsBackThroughGatewayReaderAt(t *testing.T) {
	useSSES3KeyManagerForTest(t, testSuperKey(11))
	vol := startPlainVolume(t)
	fake := plainPutFiler{newSSES3RoundTripFiler(vol, "")}
	s3a := newPutTestServer(t, startFakeFiler(t, fake))
	s3a.option.MaxMB = 1
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)

	for _, size := range []int{0, 100, 2<<20 + 12345} {
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			object := fmt.Sprintf("o%d", size)
			plain := make([]byte, size)
			for i := range plain {
				plain[i] = byte(i*7 + i/251)
			}
			r := httptest.NewRequest(http.MethodPut, "/b/"+object, nil)
			r.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
			if _, code, _ := s3a.putToFiler(r, "/buckets/b/"+object, bytes.NewReader(plain), "b", object, 1, 0, nil, false, ""); code != s3err.ErrNone {
				t.Fatalf("PUT: %v", code)
			}
			entry := fake.entry("/buckets/b/" + object)
			if entry.SSEType() != filer_pb.SSEType_SSE_S3 {
				t.Fatalf("stored SSE type %v", entry.SSEType())
			}
			for _, c := range entry.GetChunks() {
				if stored := vol.stored(c.GetFileIdString()); bytes.Contains(plain, stored[:min(len(stored), 64)]) {
					t.Fatal("the volume holds plaintext")
				}
			}

			lookup := s3a.filerClient.GetLookupFileIdFunction()
			chunks, _, err := filer.ResolveChunkManifest(context.Background(), lookup, entry.GetChunks(), 0, math.MaxInt64, s3a.filerClient, true)
			if err != nil {
				t.Fatal(err)
			}
			if size > 1<<20 && len(chunks) < 3 {
				t.Fatalf("%d bytes stored in %d chunks, want one per MiB", size, len(chunks))
			}
			var stored io.ReaderAt
			if len(chunks) > 0 {
				group, err := filer.NewChunkGroup(lookup, (*chunk_cache.TieredChunkCache)(nil), chunks, 0, s3a.filerClient, nil)
				if err != nil {
					t.Fatal(err)
				}
				defer group.Close()
				stored = groupReaderAt{group, int64(size)}
			}
			gatewayKM := s3_sse.NewSSES3KeyManager()
			gatewayKM.SetSuperKeyForTest(testSuperKey(11))
			ra, err := s3_sse.NewReaderAt(entry, chunks, stored, gatewayKM)
			if err != nil {
				t.Fatal(err)
			}
			got := make([]byte, size)
			if n, err := ra.ReadAt(got, 0); n != size || err != nil && err != io.EOF || !bytes.Equal(got, plain) {
				t.Fatalf("ReaderAt read %d bytes (err %v), plaintext equal: %v", n, err, bytes.Equal(got, plain))
			}
			for _, rg := range [][2]int{{1, 30}, {(1 << 20) - 5, (1 << 20) + 20}, {(2 << 20) + 3, size - 1}} {
				if rg[0] > rg[1] || rg[1] >= size {
					continue
				}
				buf := make([]byte, rg[1]-rg[0]+1)
				if n, err := ra.ReadAt(buf, int64(rg[0])); n != len(buf) || err != nil || !bytes.Equal(buf, plain[rg[0]:rg[1]+1]) {
					t.Fatalf("ReaderAt range %v: %d bytes, %v", rg, n, err)
				}
				// and S3 GET serves the same bytes
				req := httptest.NewRequest(http.MethodGet, "/b/"+object, nil)
				req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
				req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", rg[0], rg[1]))
				rec := httptest.NewRecorder()
				s3a.GetObjectHandler(rec, req)
				if rec.Code != http.StatusPartialContent || !bytes.Equal(rec.Body.Bytes(), buf) {
					t.Fatalf("S3 GET range %v = %d, %d bytes, differs from the gateway read", rg, rec.Code, rec.Body.Len())
				}
			}
		})
	}
}

type groupReaderAt struct {
	group *filer.ChunkGroup
	size  int64
}

func (g groupReaderAt) ReadAt(p []byte, off int64) (int, error) {
	n, _, err := g.group.ReadDataAt(context.Background(), g.size, p, off)
	return n, err
}
