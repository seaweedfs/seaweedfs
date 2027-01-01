package s3api

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
)

// bucketInodeFiler refuses a write for another bucket than the one it has, as a
// filer does, and numbers the buckets made on it.
type bucketInodeFiler struct{ *ambiguousPutFiler }

func (f bucketInodeFiler) wrongBucket(ctx context.Context, p string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	bucket := "/buckets/" + strings.Split(p, "/")[2]
	sent := metadata.ValueFromIncomingContext(ctx, filer_pb.BucketInodeKey)
	return len(sent) == 1 && sent[0] != fmt.Sprint(f.entries[bucket].GetAttributes().GetInode())
}

func (f bucketInodeFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if req.Directory == "/buckets" {
		req.Entry.Attributes.Inode = 3
	} else if f.wrongBucket(ctx, req.Directory) {
		return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrBucketDeleted.Error(), ErrorCode: filer_pb.FilerError_BUCKET_DELETED}, nil
	}
	return f.ambiguousPutFiler.CreateEntry(ctx, req)
}

func (f bucketInodeFiler) ObjectTransaction(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	if f.wrongBucket(ctx, req.LockKey) {
		return &filer_pb.ObjectTransactionResponse{Error: filer_pb.ErrBucketDeleted.Error(), ErrorCode: filer_pb.FilerError_BUCKET_DELETED, FailedMutation: new(int32)}, nil
	}
	return f.ambiguousPutFiler.ObjectTransaction(ctx, req)
}

func newRequestBucketServer(t *testing.T, routed bool) (*S3ApiServer, bucketInodeFiler, *fakeVolumeServer, http.Handler) {
	util_http.InitGlobalHttpClient()
	volume := startFakeVolumeServer(t)
	f := bucketInodeFiler{&ambiguousPutFiler{volume: volume, apply: true, entries: map[string]*filer_pb.Entry{}}}
	addr := startFakeFiler(t, f)
	s3a := newPutTestServer(t, addr)
	s3a.iam = &IdentityAccessManagement{}
	s3a.cb = &CircuitBreaker{s3a: s3a}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	if routed {
		s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, addr)
		s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{addr}, 1)
	}
	router := mux.NewRouter().SkipClean(true)
	s3a.registerRouter(router)
	return s3a, f, volume, router
}

func (f bucketInodeFiler) putDirectory(p string, inode uint64, extended map[string][]byte) {
	f.entries[p] = &filer_pb.Entry{Name: p[len("/buckets/"):], IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Inode: inode}, Extended: extended}
}

// heldRequest sends a request whose body ends when the test lets it.
func heldRequest(router http.Handler, r *http.Request, body []byte, meanwhile func()) *httptest.ResponseRecorder {
	reader, writer := io.Pipe()
	r.Body, r.ContentLength = reader, int64(len(body))
	answer, done := httptest.NewRecorder(), make(chan struct{})
	go func() {
		defer close(done)
		router.ServeHTTP(answer, r)
		reader.Close()
	}()
	writer.Write(body[:1]) // returns when the handler reads
	meanwhile()
	writer.Write(body[1:])
	writer.Close()
	<-done
	return answer
}

// A write is stored in the bucket that it was decided for, and not in one that took
// the name of that bucket while the data arrived.
func TestWriteStaysWithItsBucket(t *testing.T) {
	put := func(target string) func(*testing.T, http.Handler, *fakeVolumeServer, func()) *httptest.ResponseRecorder {
		return func(t *testing.T, router http.Handler, _ *fakeVolumeServer, meanwhile func()) *httptest.ResponseRecorder {
			return heldRequest(router, httptest.NewRequest(http.MethodPut, target, nil), []byte("hello"), meanwhile)
		}
	}
	for _, tc := range []struct {
		name, versioning string
		chunks           int
		send             func(t *testing.T, router http.Handler, volume *fakeVolumeServer, meanwhile func()) *httptest.ResponseRecorder
	}{
		{"put", "", 1, put("/b/hr/payroll")},
		{"put over a directory", "", 1, put("/b/hr")},
		{"put of a marker", "", 0, put("/b/hr/")},
		{"put of a version", s3_constants.VersioningEnabled, 1, put("/b/hr/payroll")},
		{"put of a null version", s3_constants.VersioningSuspended, 1, put("/b/hr/payroll")},
		{"form", "", 1, func(t *testing.T, router http.Handler, _ *fakeVolumeServer, meanwhile func()) *httptest.ResponseRecorder {
			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			require.NoError(t, form.WriteField("key", "hr/payroll"))
			file, err := form.CreateFormFile("file", "payroll")
			require.NoError(t, err)
			file.Write([]byte("hello"))
			require.NoError(t, form.Close())
			r := httptest.NewRequest(http.MethodPost, "/b", nil)
			r.Header.Set("Content-Type", form.FormDataContentType())
			return heldRequest(router, r, body.Bytes(), meanwhile)
		}},
		{"copy", "", 1, func(t *testing.T, router http.Handler, volume *fakeVolumeServer, meanwhile func()) *httptest.ResponseRecorder {
			volume.beforeRead = func(string) { meanwhile() }
			r := httptest.NewRequest(http.MethodPut, "/b/hr/payroll", nil)
			r.Header.Set("X-Amz-Copy-Source", "/b2/source")
			answer := httptest.NewRecorder()
			router.ServeHTTP(answer, r)
			return answer
		}},
	} {
		for _, routed := range []bool{false, true} {
			if !routed && tc.versioning != "" {
				continue // takes the lock of the object from the filer, which is not here
			}
			for _, remade := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s,routed=%v,remade=%v", tc.name, routed, remade), func(t *testing.T) {
					s3a, f, volume, router := newRequestBucketServer(t, routed)
					f.putDirectory("/buckets/b", 1, map[string][]byte{s3_constants.ExtVersioningKey: []byte(tc.versioning)})
					f.putDirectory("/buckets/b2", 9, nil)
					source := httptest.NewRecorder()
					router.ServeHTTP(source, httptest.NewRequest(http.MethodPut, "/b2/source", bytes.NewReader([]byte("hello"))))
					require.Equal(t, http.StatusOK, source.Code, source.Body.String())
					volume.stored[f.entries["/buckets/b2/source"].Chunks[0].GetFileIdString()] = []byte("hello")

					var before map[string]*filer_pb.Entry
					answer := tc.send(t, router, volume, func() {
						if !remade {
							return
						}
						f.mu.Lock()
						defer f.mu.Unlock()
						f.putDirectory("/buckets/b", 2, nil)
						if tc.name != "form" { // which is decided on when all of it is there
							f.entries["/buckets/b"].Extended = map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}
						}
						f.putDirectory("/buckets/b/hr", 4, map[string][]byte{s3tables.ExtendedKeyMetadata: []byte("namespace")})
						f.putDirectory("/buckets/b/hr/payroll", 5, map[string][]byte{s3tables.ExtendedKeyMetadata: []byte("table")})
						// The gateway knows of the new bucket by now.
						s3a.bucketConfigCache.Set("b", s3a.newBucketConfigFromEntry("b", f.entries["/buckets/b"]))
						before = maps.Clone(f.entries)
					})
					s3a.orphanCleanups.Wait(time.Minute)
					if !remade {
						require.Less(t, answer.Code, 300, answer.Body.String())
						require.Empty(t, volume.deleted())
						return
					}
					require.Equal(t, http.StatusNotFound, answer.Code, answer.Body.String())
					require.Contains(t, answer.Body.String(), "<Code>NoSuchBucket</Code>")
					f.mu.Lock()
					defer f.mu.Unlock()
					require.Equal(t, before, f.entries)
					require.Len(t, volume.deleted(), tc.chunks, "chunks of the refused write")
				})
			}
		}
	}
}

// The bucket that a write makes is the one it is for.
func TestWriteIntoTheBucketItMakes(t *testing.T) {
	for _, key := range []string{"k", "dir/"} {
		s3a, f, _, router := newRequestBucketServer(t, false)
		s3a.option.AutoCreateBucket = true
		admin := &Identity{Name: "admin", Actions: []Action{s3_constants.ACTION_ADMIN}}
		send := func() *httptest.ResponseRecorder {
			r := httptest.NewRequest(http.MethodPut, "/made/"+key, bytes.NewReader([]byte("hello")))
			answer := httptest.NewRecorder()
			router.ServeHTTP(answer, r.WithContext(s3_constants.SetIdentityInContext(r.Context(), admin)))
			return answer
		}
		for range 2 {
			answer := send()
			require.Equal(t, http.StatusOK, answer.Code, answer.Body.String())
		}
		require.EqualValues(t, 3, f.entries["/buckets/made"].Attributes.Inode)
	}
}

// What was decided without a bucket is decided again for one that someone else made
// since.
func TestCheckNewBucket(t *testing.T) {
	s3a, f, _, _ := newRequestBucketServer(t, false)
	r := httptest.NewRequest(http.MethodPut, "/b/hr", nil)
	b := &requestBucket{s3a: s3a, name: "b"}
	require.Equal(t, s3err.ErrNone, b.look())
	r = r.WithContext(context.WithValue(r.Context(), requestBucketKey{}, b))
	require.Equal(t, s3err.ErrNone, s3a.checkNewBucket(r, "hr"))
	require.Equal(t, uint64(noBucketInode), b.inode)

	f.putDirectory("/buckets/b", 2, map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")})
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	require.Equal(t, s3err.ErrAccessDenied, s3a.checkNewBucket(r, "hr"))
	require.EqualValues(t, 2, b.inode)
}
