package s3api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func TestMountSSES3CollectionAssertion(t *testing.T) {
	for _, tc := range []struct {
		want, assigned string
		ok             bool
	}{
		{"", "shared", true},
		{"tenant-a", "tenant-a", true},
		{"tenant-a", "tenant-b", false},
		{"tenant-a", "shared-bucket", false},
		{"tenant-a", "", false},
	} {
		err := verifyMountSSES3Collection(tc.want, tc.assigned)
		if (err == nil) != tc.ok {
			t.Errorf("wanted %q assigned %q: %v", tc.want, tc.assigned, err)
		}
		if !tc.ok && (!errors.Is(err, errMountSSES3Placement) || mapChunkedUploadErrorToS3Error(context.Background(), err) != s3err.ErrAccessDenied) {
			t.Errorf("assignment not rejected: %v", err)
		}
	}
}

func TestMountSSES3RequiresFileAndSinglePrecondition(t *testing.T) {
	for key, want := range map[string]bool{"alice/data": true, "/alice/data": true, "root": false, "alice/": false, "alice//data": false, "alice/../bob/data": false, "../bob/data": false, "//alice/data": false} {
		if got := validMountSSES3Object(key); got != want {
			t.Errorf("path %q: got %v", key, got)
		}
	}
	for _, tc := range []struct {
		match, absent []string
		ok            bool
	}{
		{nil, []string{"*"}, true}, {[]string{`"abc"`}, nil, true}, {nil, nil, false},
		{[]string{"*"}, nil, false}, {[]string{`W/"abc"`}, nil, false},
		{[]string{`"abc","def"`}, nil, false}, {[]string{`"abc"`, `"def"`}, nil, false},
		{[]string{`"abc"`}, []string{"*"}, false},
	} {
		h := http.Header{"If-Match": tc.match, "If-None-Match": tc.absent}
		if got := validMountSSES3Condition(h); got != tc.ok {
			t.Errorf("match %v absent %v: got %v", tc.match, tc.absent, got)
		}
	}
}

func TestMountSSES3PreservesPOSIXAttributes(t *testing.T) {
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{
		Uid: 1000, Gid: 100, Inode: 123, FileMode: 0o106640, Crtime: 1, CrtimeNs: 2, Atime: 3, AtimeNs: 4,
	}, Extended: map[string][]byte{"xattr-user.label": []byte("data"), "xattr-security.capability": []byte("old capability")}}
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 5, MtimeNs: 123456789, FileSize: 67}, Extended: map[string][]byte{"new": []byte("value")}}
	preserveMountSSES3Attributes(nil, entry, base)
	a := entry.Attributes
	if a.Uid != 1000 || a.Gid != 100 || a.Inode != 123 || a.FileMode != 0o100640 || a.Crtime != 1 ||
		a.CrtimeNs != 2 || a.Atime != 3 || a.AtimeNs != 4 || a.Ctime != 5 || a.MtimeNs != 123456789 || a.CtimeNs != 123456789 || a.FileSize != 67 ||
		string(entry.Extended["xattr-user.label"]) != "data" || entry.Extended["xattr-security.capability"] != nil {
		t.Fatalf("incorrect attributes: %+v", a)
	}
	pre := withMountSSES3Precondition(nil, base)
	if len(pre.Clauses) != 1 || pre.Clauses[0].GetExpectedEntry() != base || pre.Clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		t.Fatalf("missing entry match condition: %+v", pre)
	}
}

func TestMountSSES3KeepsObjectTags(t *testing.T) {
	tag := s3_constants.AmzObjectTaggingPrefix
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{tag + "team": []byte("a"), tag + "env": []byte("prod")}}
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
	preserveMountSSES3Attributes(nil, entry, base)
	if string(entry.Extended[tag+"team"]) != "a" || string(entry.Extended[tag+"env"]) != "prod" {
		t.Fatalf("mount write dropped the object tags: %v", entry.Extended)
	}
	entry = &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{tag + "team": []byte("b")}}
	preserveMountSSES3Attributes(nil, entry, base)
	if string(entry.Extended[tag+"team"]) != "b" || entry.Extended[tag+"env"] != nil {
		t.Fatalf("request tags did not replace the object tags: %v", entry.Extended)
	}
	entry = &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
	preserveMountSSES3Attributes(http.Header{s3_constants.AmzObjectTagging: {""}}, entry, base)
	if hasExtendedPrefix(entry, tag) {
		t.Fatalf("an empty X-Amz-Tagging kept the object tags: %v", entry.Extended)
	}
}

func TestMountSSES3KeepsUserMetadata(t *testing.T) {
	meta := s3_constants.AmzUserMetaPrefix
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{meta + "Owner": []byte("a"), meta + "Stage": []byte("raw"), "x-amz-meta-legacy": []byte("old")}}
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{}}
	preserveMountSSES3Attributes(nil, entry, base)
	if string(entry.Extended[meta+"Owner"]) != "a" || string(entry.Extended[meta+"Stage"]) != "raw" || string(entry.Extended["x-amz-meta-legacy"]) != "old" {
		t.Fatalf("mount write dropped the user metadata: %v", entry.Extended)
	}
	entry = &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{meta + "Owner": []byte("b")}}
	preserveMountSSES3Attributes(nil, entry, base)
	if string(entry.Extended[meta+"Owner"]) != "b" || entry.Extended[meta+"Stage"] != nil || entry.Extended["x-amz-meta-legacy"] != nil {
		t.Fatalf("request metadata did not replace the user metadata: %v", entry.Extended)
	}
}

func TestMountSSES3RegularBaseRejectsNonSSES3(t *testing.T) {
	for _, tc := range []struct {
		name string
		ext  map[string][]byte
		sse  filer_pb.SSEType
		want bool
	}{
		{"plain", nil, filer_pb.SSEType_NONE, true},
		{"sse-s3", map[string][]byte{s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256)}, filer_pb.SSEType_SSE_S3, true},
		{"sse-kms", map[string][]byte{s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS)}, filer_pb.SSEType_SSE_KMS, false},
		{"sse-c", map[string][]byte{s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte(s3_constants.SSEAlgorithmAES256)}, filer_pb.SSEType_SSE_C, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entry := &filer_pb.Entry{
				Attributes: &filer_pb.FuseAttributes{FileMode: 0o100644},
				Extended:   tc.ext,
			}
			if tc.sse != filer_pb.SSEType_NONE {
				entry.Chunks = []*filer_pb.FileChunk{{SseType: tc.sse}}
			}
			if got := regularMountSSES3Base(entry); got != tc.want {
				t.Fatalf("regularMountSSES3Base(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestMountReadNeedsGrantOnSelectedRevision(t *testing.T) {
	s3a := &S3ApiServer{policyEngine: NewBucketPolicyEngine()}
	if err := s3a.policyEngine.engine.SetBucketPolicy("bucket", `{
	  "Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*",
	  "Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*",
	  "Condition":{"StringEquals":{"s3:ExistingObjectTag/status":["public"]}}}]}`); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/bucket/alice/file", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), &Identity{Name: "writer"}))
	req = req.WithContext(context.WithValue(req.Context(), mountSSES3NeedsReadGrant{}, true))
	for status, want := range map[string]s3err.ErrorCode{"public": s3err.ErrNone, "private": s3err.ErrAccessDenied} {
		entry := map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "status": []byte(status)}
		if got := s3a.recheckMountRead(req, "bucket", "alice/file", entry); got != want {
			t.Fatalf("status %q: got %v, want %v", status, got, want)
		}
	}
}

func TestPutMountSSES3ObjectValidation(t *testing.T) {
	s3a := &S3ApiServer{option: &S3ApiServerOption{FilerGroup: "fg"}}
	authUser := &Identity{Name: "csi-writer"}
	anonUser := &Identity{Name: s3_constants.AccountAnonymousId}

	for _, tc := range []struct {
		name       string
		target     string
		identity   *Identity
		headers    map[string]string
		wantStatus int
	}{
		{
			name:       "unauthenticated",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a",
			identity:   nil,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "anonymous",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a",
			identity:   anonUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "bucket default collection rejected",
			target:     "/b/alice/f?weed-mount-sse-s3=b",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "grouped bucket collection rejected",
			target:     "/b/alice/f?weed-mount-sse-s3=fg_b",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "missing AES256 header",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a",
			identity:   authUser,
			headers:    map[string]string{"If-None-Match": "*"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "extra query parameter",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&uploads=",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "inode without If-Match",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&weed-mount-inode=42",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-None-Match": "*"},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "If-Match without revision",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&weed-mount-inode=42",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-Match": `"abc"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "If-Match without inode",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&weed-mount-revision=17",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-Match": `"abc"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "non-canonical revision",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&weed-mount-inode=42&weed-mount-revision=017",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-Match": `"abc"`},
			wantStatus: http.StatusBadRequest,
		},
		{
			name:       "signed revision",
			target:     "/b/alice/f?weed-mount-sse-s3=tenant-a&weed-mount-inode=42&weed-mount-revision=%2B17",
			identity:   authUser,
			headers:    map[string]string{s3_constants.AmzServerSideEncryption: s3_constants.SSEAlgorithmAES256, "If-Match": `"abc"`},
			wantStatus: http.StatusBadRequest,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, tc.target, nil)
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "alice/f"})
			for k, v := range tc.headers {
				req.Header.Set(k, v)
			}
			if tc.identity != nil {
				req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), tc.identity))
			}
			rec := httptest.NewRecorder()
			s3a.putMountSSES3Object(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d (body=%s)", rec.Code, tc.wantStatus, rec.Body.String())
			}
		})
	}
}

type mountSSES3CollectionFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	assignedCollection string
	assignCalls        atomic.Int32
	createCalls        atomic.Int32
}

func (f *mountSSES3CollectionFiler) AssignVolume(ctx context.Context, _ *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.assignCalls.Add(1)
	if v := metadata.ValueFromIncomingContext(ctx, filer_pb.PlacementOnlyKey); len(v) != 1 || v[0] != "true" {
		return nil, status.Error(codes.InvalidArgument, "empty upload allocated a volume")
	}
	return &filer_pb.AssignVolumeResponse{
		FileId:     "1,01",
		Count:      1,
		Location:   &filer_pb.Location{Url: "127.0.0.1:8080", PublicUrl: "127.0.0.1:8080"},
		Collection: f.assignedCollection,
	}, nil
}

func (f *mountSSES3CollectionFiler) LookupDirectoryEntry(_ context.Context, _ *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{}, nil
}

func (f *mountSSES3CollectionFiler) CreateEntry(_ context.Context, _ *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.createCalls.Add(1)
	return &filer_pb.CreateEntryResponse{}, nil
}

func TestMountSSES3ZeroByteVerifiesCollection(t *testing.T) {
	prevKeyManager := globalSSES3KeyManager
	globalSSES3KeyManager = NewSSES3KeyManager()
	globalSSES3KeyManager.superKey = make([]byte, 32)
	for i := range globalSSES3KeyManager.superKey {
		globalSSES3KeyManager.superKey[i] = byte(i + 1)
	}
	t.Cleanup(func() {
		globalSSES3KeyManager = prevKeyManager
	})

	for _, tc := range []struct {
		name               string
		assignedCollection string
		wantCode           s3err.ErrorCode
		wantCreates        int32
	}{
		{"mismatched collection rejected before create", "other-collection", s3err.ErrAccessDenied, 0},
		{"matching collection allowed", "tenant-a", s3err.ErrNone, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &mountSSES3CollectionFiler{assignedCollection: tc.assignedCollection}
			s3a := newPutTestServer(t, startFakeFiler(t, fake))

			req := httptest.NewRequest(http.MethodPost, "/b/alice/empty?weed-mount-sse-s3=tenant-a", bytes.NewReader(nil))
			req.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
			req.Header.Set("If-None-Match", "*")
			ctx := context.WithValue(req.Context(), mountSSES3CollectionKey{}, "tenant-a")
			req = req.WithContext(ctx)

			_, code, _ := s3a.putToFiler(req, "/buckets/b/alice/empty", bytes.NewReader(nil), "b", "alice/empty", 1, 0, nil, false, "")
			if code != tc.wantCode {
				t.Fatalf("putToFiler(0 bytes) = %v, want %v", code, tc.wantCode)
			}
			if fake.assignCalls.Load() != 1 {
				t.Fatalf("AssignVolume calls = %d, want 1", fake.assignCalls.Load())
			}
			if fake.createCalls.Load() != tc.wantCreates {
				t.Fatalf("CreateEntry calls = %d, want %d", fake.createCalls.Load(), tc.wantCreates)
			}
		})
	}
}

type sseS3RoundTripVolume struct {
	server *httptest.Server
	addr   string
	mu     sync.Mutex
	chunks map[string][]byte
}

func startSSES3RoundTripVolume(t *testing.T) *sseS3RoundTripVolume {
	t.Helper()
	v := &sseS3RoundTripVolume{chunks: map[string][]byte{}}
	v.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fid := strings.TrimPrefix(r.URL.Path, "/")
		switch r.Method {
		case http.MethodPost, http.MethodPut:
			if r.URL.Query().Get("fsync") != "true" {
				t.Error("volume write omitted fsync")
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
				payload, err = io.ReadAll(part)
				if err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			} else {
				var err error
				payload, err = io.ReadAll(r.Body)
				if err != nil {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
			}
			v.mu.Lock()
			v.chunks[fid] = payload
			v.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"size":%d}`, len(payload))
		case http.MethodGet:
			v.mu.Lock()
			data, ok := v.chunks[fid]
			v.mu.Unlock()
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if rg := r.Header.Get("Range"); rg != "" {
				var start, end int
				if _, err := fmt.Sscanf(rg, "bytes=%d-%d", &start, &end); err == nil {
					if start < 0 || start >= len(data) {
						w.WriteHeader(http.StatusRequestedRangeNotSatisfiable)
						return
					}
					if end >= len(data) {
						end = len(data) - 1
					}
					slice := data[start : end+1]
					w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(data)))
					w.Header().Set("Content-Length", strconv.Itoa(len(slice)))
					w.WriteHeader(http.StatusPartialContent)
					_, _ = w.Write(slice)
					return
				}
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		case http.MethodDelete:
			v.mu.Lock()
			delete(v.chunks, fid)
			v.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(v.server.Close)
	v.addr = strings.TrimPrefix(v.server.URL, "http://")
	return v
}

func (v *sseS3RoundTripVolume) stored(fid string) []byte {
	v.mu.Lock()
	defer v.mu.Unlock()
	return bytes.Clone(v.chunks[fid])
}

type sseS3RoundTripFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume             *sseS3RoundTripVolume
	assignedCollection string
	deletePort         uint32
	ttlSec             int32
	ttlAtCommit        bool
	mu                 sync.Mutex
	entries            map[string]*filer_pb.Entry
	nextKey            uint64
	wrongCollectionAt  uint64
	revision           int64
	assignBarrier      chan struct{}
	barrierRemaining   int
	beforeCommit       func(*filer_pb.Entry)
}

func newSSES3RoundTripFiler(vol *sseS3RoundTripVolume, collection string) *sseS3RoundTripFiler {
	return &sseS3RoundTripFiler{
		volume:             vol,
		assignedCollection: collection,
		entries: map[string]*filer_pb.Entry{
			"/buckets/b": {Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: 0o40755}},
		},
	}
}

func (f *sseS3RoundTripFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	if req.RequireNoTtl && f.ttlSec != 0 && !f.ttlAtCommit {
		f.mu.Unlock()
		return &filer_pb.AssignVolumeResponse{Error: filer_pb.ErrTtlNotAllowed.Error(), ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
	}
	f.nextKey++
	fid := fmt.Sprintf("3,%08x01", f.nextKey)
	collection := f.assignedCollection
	if f.nextKey == f.wrongCollectionAt {
		collection = "other-tenant"
	}
	barrier := f.assignBarrier
	if barrier != nil {
		f.barrierRemaining--
	}
	if barrier != nil && f.barrierRemaining == 0 {
		close(barrier)
		f.assignBarrier = nil
	}
	f.mu.Unlock()
	if barrier != nil {
		select {
		case <-barrier:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &filer_pb.AssignVolumeResponse{
		FileId:     fid,
		Count:      1,
		Location:   &filer_pb.Location{Url: f.volume.addr, PublicUrl: f.volume.addr},
		Collection: collection,
	}, nil
}

func (f *sseS3RoundTripFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	locs := make(map[string]*filer_pb.Locations, len(req.VolumeIds))
	for _, vid := range req.VolumeIds {
		locs[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume.addr, PublicUrl: f.volume.addr, GrpcPort: f.deletePort}}}
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locs}, nil
}

func (f *sseS3RoundTripFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	full := path.Join(req.Directory, req.Name)
	e := f.entries[full]
	if e == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: proto.Clone(e).(*filer_pb.Entry)}, nil
}

func (f *sseS3RoundTripFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	full := path.Join(req.Directory, req.Entry.Name)
	if req.ExpectedCollection != f.assignedCollection {
		return nil, status.Error(codes.FailedPrecondition, "missing collection guard")
	}
	if !req.Fsync {
		return nil, status.Error(codes.FailedPrecondition, "missing metadata fsync")
	}
	stored := f.entries[full]
	// Retained chunks must never carry over into a TTL'd revision.
	for _, c := range req.Entry.Chunks {
		for _, old := range stored.GetChunks() {
			if !req.RequireNoTtl && c.GetFileIdString() == old.GetFileIdString() {
				return nil, status.Error(codes.FailedPrecondition, "missing TTL guard")
			}
		}
	}
	if req.RequireNoTtl && f.ttlSec != 0 {
		return &filer_pb.CreateEntryResponse{Error: filer_pb.ErrTtlNotAllowed.Error(), ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
	}
	if f.beforeCommit != nil {
		f.beforeCommit(stored)
		f.beforeCommit = nil
	}
	for _, c := range req.GetCondition().GetClauses() {
		switch c.Kind {
		case filer_pb.WriteCondition_IF_NOT_EXISTS:
			if stored != nil {
				return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
			}
		case filer_pb.WriteCondition_IF_ENTRY_EQUAL:
			if !proto.Equal(c.ExpectedEntry, stored) {
				return &filer_pb.CreateEntryResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
			}
		}
	}
	f.entries[full] = proto.Clone(req.Entry).(*filer_pb.Entry)
	if f.ttlSec != 0 {
		f.entries[full].Attributes.TtlSec = f.ttlSec
	}
	f.revision++
	f.entries[full].CommitTsNs = 1<<50 + f.revision
	return &filer_pb.CreateEntryResponse{LogTsNs: f.entries[full].CommitTsNs}, nil
}

func (f *sseS3RoundTripFiler) entry(fullPath string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e := f.entries[fullPath]; e != nil {
		return proto.Clone(e).(*filer_pb.Entry)
	}
	return nil
}

func (f *sseS3RoundTripFiler) seed(fullPath string, e *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[fullPath] = proto.Clone(e).(*filer_pb.Entry)
}

func responseETag(h http.Header) string {
	if v := h.Get("ETag"); v != "" {
		return v
	}
	if vals := h["ETag"]; len(vals) > 0 {
		return vals[0]
	}
	return ""
}

func TestMountSSES3UploadDownloadRoundTrip(t *testing.T) {
	prevKeyManager := globalSSES3KeyManager
	globalSSES3KeyManager = NewSSES3KeyManager()
	globalSSES3KeyManager.superKey = make([]byte, 32)
	for i := range globalSSES3KeyManager.superKey {
		globalSSES3KeyManager.superKey[i] = byte(i + 7)
	}
	t.Cleanup(func() {
		globalSSES3KeyManager = prevKeyManager
	})

	vol := startSSES3RoundTripVolume(t)
	fakeFiler := newSSES3RoundTripFiler(vol, "tenant-a")
	deletes := startFakeVolumeServer(t)
	fakeFiler.deletePort = deletes.grpcPort
	s3a := newPutTestServer(t, startFakeFiler(t, fakeFiler))
	s3a.option.MaxMB = 1
	s3a.iam = &IdentityAccessManagement{}
	s3a.readerCache = filer.NewReaderCache(8, (*chunk_cache.TieredChunkCache)(nil), s3a.filerClient.GetLookupFileIdFunction(), s3a.filerClient)
	authUser := &Identity{Name: "csi-writer", Account: &AccountAdmin}

	doMountUpload := func(object string, body []byte, ifMatch string, inode uint64, extra ...string) *httptest.ResponseRecorder {
		target := "/b/" + object + "?weed-mount-sse-s3=tenant-a"
		if inode != 0 {
			target += "&weed-mount-inode=" + strconv.FormatUint(inode, 10)
		}
		for _, param := range extra {
			target += "&" + param
		}
		req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(body))
		req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
		req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), authUser))
		req.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
		sum := sha256.Sum256(body)
		req.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
		if ifMatch == "" {
			req.Header.Set("If-None-Match", "*")
		} else {
			req.Header.Set("If-Match", ifMatch)
		}
		rec := httptest.NewRecorder()
		s3a.putMountSSES3Object(rec, req)
		return rec
	}

	doGet := func(object, rangeHeader string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "/b/"+object, nil)
		req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
		if rangeHeader != "" {
			req.Header.Set("Range", rangeHeader)
		}
		rec := httptest.NewRecorder()
		s3a.GetObjectHandler(rec, req)
		return rec
	}

	doHead := func(object string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodHead, "/b/"+object, nil)
		req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
		rec := httptest.NewRecorder()
		s3a.HeadObjectHandler(rec, req)
		return rec
	}

	t.Run("signed mount POST through router", func(t *testing.T) {
		// Use a real tracked revision so a blanket rejection cannot pass the test.
		const full = "/buckets/b/alice/append"
		fakeFiler.seed(full, &filer_pb.Entry{Name: "append", Attributes: &filer_pb.FuseAttributes{Inode: 42, FileMode: 0100644}})
		initial := fakeFiler.entry(full)
		if seed := doMountUpload("alice/append", []byte("data"), objectETag(initial), initial.Attributes.Inode,
			"weed-mount-revision=0", "weed-mount-upload="+uuid.NewString(), "weed-mount-ranges=full"); seed.Code != http.StatusOK {
			t.Fatalf("seed: %d", seed.Code)
		}
		base := fakeFiler.entry(full)
		if !mount_write.Eligible(base, "tenant-a") {
			t.Fatal("untracked append base")
		}

		orig := s3a.iam
		defer func() { s3a.iam = orig }()
		s3a.iam = setupRoutingTestServer(t).iam
		defer s3a.iam.Shutdown()
		identity := s3a.iam.accessKeyIdent[routingTestAccessKey]
		identity.Account = &Account{Id: "mount-test"}
		identity.Actions = []Action{"Write:b/alice/*"}
		s3a.cb = &CircuitBreaker{s3a: s3a}
		router := mux.NewRouter()
		s3a.registerRouter(router)
		req := httptest.NewRequest(http.MethodPost, "/b/alice/routed?weed-mount-sse-s3=tenant-a", strings.NewReader("data"))
		req.Header.Set("If-None-Match", "*")
		req.Header.Set(s3_constants.AmzServerSideEncryption, "AES256")
		signRoutingTestRequest(t, req, "data", "s3")
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		if rr.Code != http.StatusOK || fakeFiler.entry("/buckets/b/alice/routed") == nil {
			t.Fatalf("signed mount POST: %d", rr.Code)
		}
		url := fmt.Sprintf("/b/alice/append?weed-mount-sse-s3=tenant-a&weed-mount-inode=%d&weed-mount-revision=%d&weed-mount-ranges=4-5&weed-mount-upload=%s",
			base.Attributes.Inode, base.CommitTsNs, uuid.NewString())
		post := func() int {
			req := httptest.NewRequest(http.MethodPost, url, strings.NewReader("x"))
			req.Header.Set("If-Match", objectETag(base))
			req.Header.Set(s3_constants.AmzServerSideEncryption, "AES256")
			sum := sha256.Sum256([]byte("x"))
			req.Header.Set(s3_constants.AmzChecksumSHA256, base64.StdEncoding.EncodeToString(sum[:]))
			signRoutingTestRequest(t, req, "x", "s3")
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, req)
			return rr.Code
		}
		if code := post(); code != http.StatusForbidden || !proto.Equal(fakeFiler.entry(full), base) {
			t.Fatalf("write-only append status %d or changed base", code)
		}
		identity.Actions = append(identity.Actions, "Read:b/alice/*")
		if code := post(); code != http.StatusOK || fakeFiler.entry(full).Attributes.FileSize != 5 {
			t.Fatalf("read/write append status %d or wrong size", code)
		}
	})
	t.Run("literal name", func(t *testing.T) {
		if rec := doMountUpload("alice/report\\final", nil, "", 0); rec.Code != http.StatusBadRequest {
			t.Errorf("normalized path status %d", rec.Code)
		}
	})
	t.Run("an aws-chunked body is refused", func(t *testing.T) {
		sig := ";chunk-signature=" + strings.Repeat("0", 64) + "\r\n"
		for _, header := range []http.Header{
			{"X-Amz-Content-Sha256": {streamingContentSHA256}},
			{"X-Amz-Content-Sha256": {streamingUnsignedPayload}},
			{"X-Amz-Content-Sha256": {unsignedPayload, streamingContentSHA256Trailer}},
			{"Content-Encoding": {"aws-chunked"}},
		} {
			req := httptest.NewRequest(http.MethodPost, "/b/alice/chunked?weed-mount-sse-s3=tenant-a", strings.NewReader("4"+sig+"data\r\n0"+sig+"\r\n"))
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": "alice/chunked"})
			req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), authUser))
			req.Header.Set(s3_constants.AmzServerSideEncryption, s3_constants.SSEAlgorithmAES256)
			req.Header.Set("If-None-Match", "*")
			req.Header.Set("X-Amz-Decoded-Content-Length", "4")
			maps.Copy(req.Header, header)
			rec := httptest.NewRecorder()
			s3a.putMountSSES3Object(rec, req)
			if rec.Code != http.StatusBadRequest || fakeFiler.entry("/buckets/b/alice/chunked") != nil {
				t.Fatalf("%v: status %d, GET %q", header, rec.Code, doGet("alice/chunked", "").Body.String())
			}
		}
	})
	t.Run("all-hole file", func(t *testing.T) {
		base := &filer_pb.Entry{Name: "hole", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileSize: 20}}
		fakeFiler.seed("/buckets/b/alice/hole", base)
		resized := &filer_pb.Entry{Name: "hole", Attributes: &filer_pb.FuseAttributes{Inode: 43, FileSize: 40}, CommitTsNs: 5}
		fakeFiler.seed("/buckets/b/alice/hole", resized)
		if objectETag(resized) != objectETag(base) {
			t.Fatalf("all-hole ETags differ: %s %s", objectETag(resized), objectETag(base))
		}
		if rec := doMountUpload("alice/hole", []byte("updated"), objectETag(base), 43, "weed-mount-revision=0"); rec.Code != http.StatusPreconditionFailed {
			t.Errorf("resized all-hole status %d", rec.Code)
		}
		fakeFiler.seed("/buckets/b/alice/hole", base)
		if rec := doMountUpload("alice/hole", []byte("updated"), objectETag(base), 43, "weed-mount-revision=0"); rec.Code != http.StatusOK {
			t.Errorf("all-hole status %d", rec.Code)
		}
	})
	for _, tc := range []struct {
		name       string
		object     string
		size       int
		wantChunks int
		rangeStart int
		rangeEnd   int
	}{
		{"empty object", "alice/empty.bin", 0, 0, -1, -1},
		{"single chunk encrypted", "alice/small.bin", 4096, 1, 17, 512},
		{"multi chunk encrypted across 1MiB boundary", "alice/multi.bin", 17<<20 + 65537, 18, 1<<20 - 128, 1<<20 + 127},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plaintext := make([]byte, tc.size)
			if tc.size > 0 {
				if _, err := rand.Read(plaintext); err != nil {
					t.Fatal(err)
				}
			}

			if tc.wantChunks >= 4 {
				// Release four concurrent assignments together to exercise the
				// gateway callback under the race detector.
				fakeFiler.mu.Lock()
				fakeFiler.assignBarrier = make(chan struct{})
				fakeFiler.barrierRemaining = 4
				fakeFiler.mu.Unlock()
			}
			putRec := doMountUpload(tc.object, plaintext, "", 0)
			if putRec.Code != http.StatusOK {
				t.Fatalf("mount upload status = %d, want 200 (body=%s)", putRec.Code, putRec.Body.String())
			}
			etag := responseETag(putRec.Header())
			if etag == "" || putRec.Header().Get(s3_constants.AmzServerSideEncryption) != s3_constants.SSEAlgorithmAES256 {
				t.Fatalf("unexpected upload headers: ETag=%q SSE=%q", etag, putRec.Header().Get(s3_constants.AmzServerSideEncryption))
			}

			storedEntry := fakeFiler.entry("/buckets/b/" + tc.object)
			if storedEntry == nil {
				t.Fatal("uploaded entry missing from filer")
			}
			if len(storedEntry.Chunks) != tc.wantChunks {
				t.Fatalf("chunk count = %d, want %d", len(storedEntry.Chunks), tc.wantChunks)
			}
			for _, ch := range storedEntry.Chunks {
				if ch.SseType != filer_pb.SSEType_SSE_S3 || len(ch.SseMetadata) == 0 {
					t.Fatalf("chunk %s missing SSE-S3 metadata: type=%v", ch.GetFileIdString(), ch.SseType)
				}
				cipherBytes := vol.stored(ch.GetFileIdString())
				plainSlice := plaintext[ch.Offset : ch.Offset+int64(ch.Size)]
				if len(cipherBytes) != len(plainSlice) {
					t.Fatalf("chunk %s ciphertext len = %d, want %d", ch.GetFileIdString(), len(cipherBytes), len(plainSlice))
				}
				if len(plainSlice) > 0 && bytes.Equal(cipherBytes, plainSlice) {
					t.Fatalf("chunk %s stored plaintext instead of SSE-S3 ciphertext", ch.GetFileIdString())
				}
			}

			headRec := doHead(tc.object)
			if headRec.Code != http.StatusOK ||
				responseETag(headRec.Header()) != etag ||
				headRec.Header().Get(s3_constants.AmzServerSideEncryption) != s3_constants.SSEAlgorithmAES256 ||
				headRec.Header().Get("Content-Length") != strconv.Itoa(tc.size) {
				t.Fatalf("HEAD mismatch: status=%d ETag=%q SSE=%q len=%q",
					headRec.Code, responseETag(headRec.Header()), headRec.Header().Get(s3_constants.AmzServerSideEncryption), headRec.Header().Get("Content-Length"))
			}

			getRec := doGet(tc.object, "")
			if getRec.Code != http.StatusOK {
				t.Fatalf("GET status = %d, want 200 (body=%s)", getRec.Code, getRec.Body.String())
			}
			if getRec.Header().Get(s3_constants.AmzServerSideEncryption) != s3_constants.SSEAlgorithmAES256 || responseETag(getRec.Header()) != etag {
				t.Fatalf("GET headers mismatch: SSE=%q ETag=%q", getRec.Header().Get(s3_constants.AmzServerSideEncryption), responseETag(getRec.Header()))
			}
			if !bytes.Equal(getRec.Body.Bytes(), plaintext) {
				t.Fatalf("decrypted full GET mismatch: got %d bytes, want %d", getRec.Body.Len(), len(plaintext))
			}

			if tc.rangeStart >= 0 {
				rangeHdr := fmt.Sprintf("bytes=%d-%d", tc.rangeStart, tc.rangeEnd)
				rangeRec := doGet(tc.object, rangeHdr)
				if rangeRec.Code != http.StatusPartialContent {
					t.Fatalf("Range GET (%s) status = %d, want 206 (body=%s)", rangeHdr, rangeRec.Code, rangeRec.Body.String())
				}
				wantSlice := plaintext[tc.rangeStart : tc.rangeEnd+1]
				if !bytes.Equal(rangeRec.Body.Bytes(), wantSlice) {
					t.Fatalf("decrypted Range GET (%s) mismatch: got %d bytes, want %d", rangeHdr, rangeRec.Body.Len(), len(wantSlice))
				}
			}
		})
	}

	t.Run("peer chmod between lookup and commit", func(t *testing.T) {
		const name = "alice/peer"
		const path = "/buckets/b/" + name
		base := &filer_pb.Entry{Name: "peer", Attributes: &filer_pb.FuseAttributes{Inode: 45, FileMode: 0644}}
		fakeFiler.seed(path, base)
		fakeFiler.mu.Lock()
		fakeFiler.beforeCommit = func(e *filer_pb.Entry) { e.Attributes.FileMode = 0600; e.CommitTsNs++ }
		fakeFiler.mu.Unlock()
		rec := doMountUpload(name, []byte("changed"), objectETag(base), 45, "weed-mount-revision=0")
		if rec.Code != http.StatusPreconditionFailed || fakeFiler.entry(path).Attributes.FileMode != 0600 {
			t.Fatalf("peer change lost: %d", rec.Code)
		}
	})
	t.Run("incremental SSE-S3 reuses only clean chunks", func(t *testing.T) {
		const object = "alice/incremental.bin"
		const full = "/buckets/b/" + object
		const mb = 1 << 20
		seed := &filer_pb.Entry{Name: "incremental.bin", Attributes: &filer_pb.FuseAttributes{Inode: 77, FileMode: 0100640, Uid: 1000, Gid: 100}}
		fakeFiler.seed(full, seed)
		data := make([]byte, 5*mb+31)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		post := func(old *filer_pb.Entry, body []byte, wire string) *httptest.ResponseRecorder {
			args := []string{fmt.Sprintf("weed-mount-revision=%d", old.CommitTsNs), "weed-mount-upload=" + uuid.NewString()}
			if wire != "" {
				args = append(args, "weed-mount-ranges="+wire)
			}
			return doMountUpload(object, body, objectETag(old), 77, args...)
		}
		if rec := post(seed, data, "full"); rec.Code != 200 {
			t.Fatalf("seed POST %d", rec.Code)
		}
		old := fakeFiler.entry(full)
		if len(old.Chunks) != 6 {
			t.Fatalf("seed chunks: %d", len(old.Chunks))
		}
		check := func(e *filer_pb.Entry, expected []byte) {
			t.Helper()
			if e.Attributes.Uid != 1000 || e.Attributes.Gid != 100 || e.Attributes.Inode != 77 || e.Attributes.FileMode != 0100640 ||
				e.Attributes.FileSize != uint64(len(expected)) {
				t.Fatal("POSIX identity or size changed")
			}
			if len(e.Attributes.Md5) != 0 || len(e.Extended[s3_constants.ExtChecksumValue]) != 0 ||
				len(e.Extended[s3_constants.ExtChecksumAlgorithm]) != 0 || len(e.Extended[s3_constants.ExtChecksumType]) != 0 {
				t.Fatal("published a patch checksum as the object checksum")
			}
			if head := doHead(object); head.Code != 200 || responseETag(head.Header()) != objectETag(e) || head.Header().Get("Content-Length") != strconv.Itoa(len(expected)) {
				t.Fatalf("HEAD status=%d etag=%s size=%s", head.Code, responseETag(head.Header()), head.Header().Get("Content-Length"))
			}
			if get := doGet(object, ""); get.Code != 200 || get.Header().Get(s3_constants.MountSSES3LayoutKey) != "" || sha256.Sum256(get.Body.Bytes()) != sha256.Sum256(expected) {
				t.Fatalf("full GET mismatch: status=%d bytes=%d", get.Code, get.Body.Len())
			}
			lo, hi := mb-11, len(expected)-3
			get := doGet(object, fmt.Sprintf("bytes=%d-%d", lo, hi))
			if get.Code != 206 || !bytes.Equal(get.Body.Bytes(), expected[lo:hi+1]) || responseETag(get.Header()) != objectETag(e) {
				t.Fatalf("Range GET mismatch: status=%d bytes=%d etag=%s", get.Code, get.Body.Len(), responseETag(get.Header()))
			}
		}
		// Two separated edits exercise packed IV offsets distinct from
		// both logical positions. Only two new needles may be assigned.
		next := bytes.Clone(data)
		copy(next[mb+31:], bytes.Repeat([]byte{0x7f}, 4096))
		copy(next[3*mb+12:], bytes.Repeat([]byte{0x2f}, 4096))
		wire := fmt.Sprintf("%d-%d,%d-%d", mb, 2*mb, 3*mb, 4*mb)
		packed := append(bytes.Clone(next[mb:2*mb]), next[3*mb:4*mb]...)
		t.Run("second range loses collection placement", func(t *testing.T) {
			// The first replacement is already on the volume when the Filer
			// assigns the second to a different collection.
			fakeFiler.mu.Lock()
			first := fakeFiler.nextKey + 1
			fakeFiler.wrongCollectionAt = first + 1
			fakeFiler.mu.Unlock()
			s3a.orphanCleanups.Wait(time.Minute)
			before := len(deletes.deleted())
			if got := post(old, packed, wire); got.Code != http.StatusForbidden {
				t.Fatalf("second range refusal: %d", got.Code)
			}
			// a failed upload's chunks are deleted after the answer
			s3a.orphanCleanups.Wait(time.Minute)
			removed := deletes.deleted()[before:]
			fid := fmt.Sprintf("3,%08x01", first)
			if len(vol.stored(fid)) != mb || len(removed) != 1 || removed[0] != fid {
				t.Fatal("expected cleanup of only the first replacement")
			}
			if !proto.Equal(fakeFiler.entry(full), old) || len(vol.stored(fmt.Sprintf("3,%08x01", first+1))) != 0 {
				t.Fatal("changed the original entry or uploaded into the wrong collection")
			}
			if got := doGet(object, ""); got.Code != http.StatusOK || !bytes.Equal(got.Body.Bytes(), data) {
				t.Fatal("failed second range changed the original object")
			}
		})
		fakeFiler.mu.Lock()
		before := fakeFiler.nextKey
		fakeFiler.mu.Unlock()
		rec := post(old, packed, wire)
		fakeFiler.mu.Lock()
		assigned := fakeFiler.nextKey - before
		fakeFiler.mu.Unlock()
		if assigned != 2 {
			t.Fatalf("assigned %d chunks for two replacements", assigned)
		}
		if rec.Code != 200 {
			t.Fatalf("patch POST %d %s", rec.Code, rec.Body)
		}
		patched := fakeFiler.entry(full)
		if len(patched.Chunks) != len(old.Chunks) || objectETag(patched) == objectETag(old) || responseETag(rec.Header()) != objectETag(patched) {
			t.Fatal("bad edit validator or chunk count")
		}
		for i, c := range patched.Chunks {
			if i != 1 && i != 3 {
				if !proto.Equal(c, old.Chunks[i]) {
					t.Fatalf("clean chunk %d changed", i)
				}
				continue
			}
			if c.GetFileIdString() == old.Chunks[i].GetFileIdString() || bytes.Equal(c.SseMetadata, old.Chunks[i].SseMetadata) ||
				bytes.Equal(vol.stored(c.GetFileIdString()), next[i*mb:(i+1)*mb]) {
				t.Fatalf("chunk %d was not freshly encrypted", i)
			}
		}
		check(patched, next)
		// A ResponseRecorder does not enforce HTTP header framing.
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s3a.GetObjectHandler(w, mux.SetURLVars(r, map[string]string{"bucket": "b", "object": object}))
		}))
		defer server.Close()
		response, err := server.Client().Get(server.URL + "/b/" + object)
		if err != nil {
			t.Fatal(err)
		}
		digest := sha256.New()
		_, err = io.Copy(digest, response.Body)
		response.Body.Close()
		want := sha256.Sum256(next)
		if err != nil || !bytes.Equal(digest.Sum(nil), want[:]) || response.Header.Get(s3_constants.MountSSES3LayoutKey) != "" {
			t.Fatalf("invalid GET over HTTP: %v", err)
		}
		originalKey, err := DeserializeSSES3Metadata(old.Chunks[1].SseMetadata, globalSSES3KeyManager)
		if err != nil {
			t.Fatal(err)
		}
		freshKey, err := DeserializeSSES3Metadata(patched.Chunks[1].SseMetadata, globalSSES3KeyManager)
		if err != nil || bytes.Equal(originalKey.Key, freshKey.Key) {
			t.Fatal("no fresh data key")
		}
		second, err := DeserializeSSES3Metadata(patched.Chunks[3].SseMetadata, globalSSES3KeyManager)
		if err != nil || bytes.Equal(freshKey.IV, second.IV) {
			t.Fatal("overlapping replacement IVs")
		}
		if stale := post(old, packed, wire); stale.Code != 412 {
			t.Fatalf("stale POST: %d", stale.Code)
		}
		if bad := post(patched, packed[1:], wire); bad.Code != 400 {
			t.Fatalf("short POST: %d", bad.Code)
		}
		if bad := post(patched, []byte{1}, "1-2"); bad.Code != 400 {
			t.Fatalf("partial chunk POST: %d", bad.Code)
		}
		tail := []byte("a short append")
		appendRange := fmt.Sprintf("%d-%d", len(next), len(next)+len(tail))
		if rec := post(patched, tail, appendRange); rec.Code != 200 {
			t.Fatalf("append POST %d", rec.Code)
		}
		appended := fakeFiler.entry(full)
		if len(appended.Chunks) != 7 {
			t.Fatal("append replaced the prefix")
		}
		for i, c := range patched.Chunks {
			if !proto.Equal(c, appended.Chunks[i]) {
				t.Fatalf("append changed chunk %d", i)
			}
		}
		expected := append(next, tail...)
		check(appended, expected)
		t.Run("same plaintext as a full mount upload", func(t *testing.T) {
			const legacy = "alice/full-reference.bin"
			if rec := doMountUpload(legacy, expected, "", 0); rec.Code != http.StatusOK {
				t.Fatalf("legacy POST: %d", rec.Code)
			}
			for _, rg := range []string{"", fmt.Sprintf("bytes=%d-%d", mb-7, len(expected)-2)} {
				a, b := doGet(legacy, rg), doGet(object, rg)
				want := expected
				status := http.StatusOK
				if rg != "" {
					want = expected[mb-7 : len(expected)-1]
					status = http.StatusPartialContent
				}
				if a.Code != status || b.Code != status || !bytes.Equal(a.Body.Bytes(), want) || !bytes.Equal(a.Body.Bytes(), b.Body.Bytes()) {
					t.Fatalf("decrypted GET %q differs between full and incremental uploads", rg)
				}
			}
		})
		fakeFiler.mu.Lock()
		firstRejected := fakeFiler.nextKey + 1
		s3a.orphanCleanups.Wait(time.Minute)
		beforeDeletes := len(deletes.deleted())
		fakeFiler.beforeCommit = func(e *filer_pb.Entry) { e.CommitTsNs++; e.Attributes.Ctime++ }
		fakeFiler.mu.Unlock()
		if conflict := post(appended, packed, wire); conflict.Code != 412 {
			t.Fatalf("CAS conflict: %d", conflict.Code)
		}
		s3a.orphanCleanups.Wait(time.Minute)
		reclaimed := deletes.deleted()[beforeDeletes:]
		if len(reclaimed) != 2 {
			t.Fatalf("got %d orphan deletes, want 2", len(reclaimed))
		}
		for _, fid := range reclaimed {
			if fid != fmt.Sprintf("3,%08x01", firstRejected) && fid != fmt.Sprintf("3,%08x01", firstRejected+1) {
				t.Fatal("attempted to reclaim a retained chunk")
			}
		}
		if reclaimed[0] == reclaimed[1] {
			t.Fatal("duplicate orphan deletion")
		}
		winner := fakeFiler.entry(full)
		if winner.Attributes.Ctime != appended.Attributes.Ctime+1 || objectETag(winner) != objectETag(appended) {
			t.Fatal("concurrent metadata lost")
		}
		for _, c := range winner.Chunks {
			if len(vol.stored(c.GetFileIdString())) == 0 {
				t.Fatal("failed publication reclaimed a live chunk")
			}
		}
		check(winner, expected)
	})
	t.Run("a TTL rule added later refuses only partial publication", func(t *testing.T) {
		const object = "alice/ttl.bin"
		const full = "/buckets/b/" + object
		fakeFiler.seed(full, &filer_pb.Entry{Name: "ttl.bin", Attributes: &filer_pb.FuseAttributes{Inode: 78, FileMode: 0100640, Uid: 1000, Gid: 100}})
		post := func(old *filer_pb.Entry, body []byte, wire string) *httptest.ResponseRecorder {
			return doMountUpload(object, body, objectETag(old), 78, fmt.Sprintf("weed-mount-revision=%d", old.CommitTsNs),
				"weed-mount-upload="+uuid.NewString(), "weed-mount-ranges="+wire)
		}
		data := make([]byte, 2<<20+7)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		if rec := post(fakeFiler.entry(full), data, "full"); rec.Code != 200 {
			t.Fatalf("seed POST %d", rec.Code)
		}
		base := fakeFiler.entry(full)
		setTTL := func(sec int32) {
			fakeFiler.mu.Lock()
			fakeFiler.ttlSec = sec
			fakeFiler.mu.Unlock()
		}
		setTTL(3600)
		defer setTTL(0)
		for _, atCommit := range []bool{false, true} {
			fakeFiler.mu.Lock()
			fakeFiler.ttlAtCommit = atCommit
			fresh := fmt.Sprintf("3,%08x01", fakeFiler.nextKey+1)
			fakeFiler.mu.Unlock()
			s3a.orphanCleanups.Wait(time.Minute)
			beforeDeletes := len(deletes.deleted())
			rec := post(base, data[:1<<20], fmt.Sprintf("0-%d", 1<<20))
			if rec.Code != http.StatusPreconditionFailed || !bytes.Contains(rec.Body.Bytes(), []byte("<Code>MountFullUploadRequired</Code>")) {
				t.Errorf("TTL at commit=%t: expected a definite full-upload refusal, got HTTP %d", atCommit, rec.Code)
			}
			s3a.orphanCleanups.Wait(time.Minute)
			got := deletes.deleted()[beforeDeletes:]
			if atCommit {
				if len(got) != 1 || got[0] != fresh {
					t.Fatalf("commit refusal deleted %v, want only %s", got, fresh)
				}
			} else if len(got) != 0 {
				t.Fatalf("assignment refusal deleted %v", got)
			}
		}
		if !proto.Equal(fakeFiler.entry(full), base) {
			t.Fatal("refused partial publication changed the entry")
		}
		for _, c := range base.Chunks {
			if len(vol.stored(c.GetFileIdString())) == 0 {
				t.Fatal("refused partial publication reclaimed a retained chunk")
			}
		}
		if rec := post(base, data, "full"); rec.Code != 200 {
			t.Fatalf("full publication under a TTL rule: %d %s", rec.Code, rec.Body)
		}
		if e := fakeFiler.entry(full); e.Attributes.TtlSec != 3600 || mount_write.Eligible(e, "tenant-a") {
			t.Fatal("a TTL'd revision must not be eligible for chunk reuse")
		}
		// The rule is removed after its chunks were assigned to TTL volumes.
		fakeFiler.mu.Lock()
		fakeFiler.ttlAtCommit = false
		fakeFiler.beforeCommit = func(*filer_pb.Entry) { fakeFiler.ttlSec = 0 }
		fakeFiler.mu.Unlock()
		if rec := post(fakeFiler.entry(full), data, "full"); rec.Code != 200 {
			t.Fatalf("full publication across a TTL rule removal: %d %s", rec.Code, rec.Body)
		}
		if e := fakeFiler.entry(full); e.Attributes.TtlSec != 0 || mount_write.Eligible(e, "tenant-a") {
			t.Fatal("chunks assigned under a TTL rule must not be eligible for reuse")
		}
	})
	t.Run("a size-filtered lifecycle rule sees the resulting object size", func(t *testing.T) {
		const object = "alice/sized.bin"
		const full = "/buckets/b/" + object
		fakeFiler.seed(full, &filer_pb.Entry{Name: "sized.bin", Attributes: &filer_pb.FuseAttributes{Inode: 79, FileMode: 0100640, Uid: 1000, Gid: 100}})
		post := func(old *filer_pb.Entry, body []byte, wire string) *httptest.ResponseRecorder {
			return doMountUpload(object, body, objectETag(old), 79, fmt.Sprintf("weed-mount-revision=%d", old.CommitTsNs),
				"weed-mount-upload="+uuid.NewString(), "weed-mount-ranges="+wire)
		}
		data := make([]byte, 2<<20)
		if _, err := rand.Read(data); err != nil {
			t.Fatal(err)
		}
		if rec := post(fakeFiler.entry(full), data, "full"); rec.Code != 200 {
			t.Fatalf("seed POST %d", rec.Code)
		}
		base := fakeFiler.entry(full)
		cfg, errCode := s3a.getBucketConfig("b")
		if errCode != s3err.ErrNone {
			t.Fatal(errCode)
		}
		defer func() { cfg.LifecycleTTL = nil }()
		// Only the body matches this filter. Replacing the first chunk
		// leaves the rest of the object in place.
		short := enabledRule("", 1)
		short.FilterSizeLessThan = 2 << 20
		cfg.LifecycleTTL = mustResolver(t, short)
		if rec := post(base, data[:1<<20], "0-1048576"); rec.Code != http.StatusOK {
			t.Fatalf("replacement with a smaller body: %d", rec.Code)
		}
		base = fakeFiler.entry(full)
		if base.Attributes.FileSize != uint64(len(data)) || !mount_write.Eligible(base, "tenant-a") {
			t.Fatal("replacement did not retain the TTL-free tail")
		}
		rule := enabledRule("", 1)
		rule.FilterSizeGreaterThan = 2 << 20
		cfg.LifecycleTTL = mustResolver(t, rule)
		tail := []byte("sixteen byte end")
		if rec := post(base, tail, fmt.Sprintf("%d-%d", len(data), len(data)+len(tail))); rec.Code != http.StatusPreconditionFailed || !bytes.Contains(rec.Body.Bytes(), []byte("<Code>MountFullUploadRequired</Code>")) {
			t.Fatalf("append past a size filter: %d", rec.Code)
		}
		if !proto.Equal(fakeFiler.entry(full), base) {
			t.Fatal("refused append changed the entry")
		}
		// A lifecycle TTL disables layout tracking, never body verification.
		for header, value := range map[string]string{
			s3_constants.AmzSdkChecksumAlgorithm: "CRC32",
			"X-Amz-Content-Sha256":               "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
		} {
			target := fmt.Sprintf("/b/%s?weed-mount-sse-s3=tenant-a&weed-mount-inode=79&weed-mount-revision=%d&weed-mount-upload=%s&weed-mount-ranges=full", object, base.CommitTsNs, uuid.NewString())
			req := httptest.NewRequest(http.MethodPost, target, bytes.NewReader(append(bytes.Clone(data), tail...)))
			req = mux.SetURLVars(req, map[string]string{"bucket": "b", "object": object})
			req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), authUser))
			req.Header.Set("If-Match", objectETag(base))
			req.Header.Set(s3_constants.AmzServerSideEncryption, "AES256")
			req.Header.Set(s3_constants.AmzChecksumSHA256, "invalid")
			req.Header.Set(header, value)
			rec := httptest.NewRecorder()
			s3a.putMountSSES3Object(rec, req)
			if rec.Code != http.StatusBadRequest || !proto.Equal(fakeFiler.entry(full), base) {
				t.Fatalf("invalid full upload with %s: HTTP %d or changed base", header, rec.Code)
			}
		}
		if rec := post(base, append(bytes.Clone(data), tail...), "full"); rec.Code != 200 {
			t.Fatalf("full publication: %d", rec.Code)
		}
		if e := fakeFiler.entry(full); e.Attributes.TtlSec != 86400 || mount_write.Eligible(e, "tenant-a") {
			t.Fatalf("lifecycle TTL %d", e.Attributes.TtlSec)
		}
	})
	t.Run("conditional replacement preserves POSIX attributes and decrypts new bytes", func(t *testing.T) {
		const object = "alice/posix.bin"
		const fullPath = "/buckets/b/" + object
		seedEntry := &filer_pb.Entry{
			Name: "posix.bin",
			Attributes: &filer_pb.FuseAttributes{
				Uid: 1000, Gid: 100, Inode: 42, FileMode: 0o106640, Crtime: 111, CrtimeNs: 222,
			},
			Extended: map[string][]byte{
				"xattr-user.label":          []byte("keep-me"),
				"xattr-security.capability": []byte("strip-me"),
			},
		}
		fakeFiler.seed(fullPath, seedEntry)
		initialETag := objectETag(seedEntry)

		// Wrong inode must be rejected with 412.
		if rec := doMountUpload(object, []byte("bad-inode"), initialETag, 99, "weed-mount-revision=0"); rec.Code != http.StatusPreconditionFailed {
			t.Fatalf("wrong inode status = %d, want 412", rec.Code)
		}

		if rec := doMountUpload(object, []byte("stale"), initialETag, 42, "weed-mount-revision=17"); rec.Code != http.StatusPreconditionFailed {
			t.Errorf("stale revision: %d", rec.Code)
		}
		v1 := []byte("first encrypted revision")
		const uploadID = "a689e123-923c-4a5e-8b6a-835d38870909"
		rec1 := doMountUpload(object, v1, initialETag, 42, "weed-mount-revision=0", "weed-mount-upload="+uploadID)
		if rec1.Code != http.StatusOK {
			t.Fatalf("v1 replacement status = %d (body=%s)", rec1.Code, rec1.Body.String())
		}
		etag1 := responseETag(rec1.Header())

		// Stale ETag must be rejected with 412.
		before := fakeFiler.entry(fullPath)
		revision1 := "weed-mount-revision=" + strconv.FormatInt(before.GetCommitTsNs(), 10)
		if rec := doMountUpload(object, []byte("stale"), initialETag, 42, revision1); rec.Code != http.StatusPreconditionFailed {
			t.Fatalf("stale If-Match status = %d, want 412", rec.Code)
		}

		if !proto.Equal(before, fakeFiler.entry(fullPath)) || string(before.Extended[s3_constants.MountSSES3UploadKey]) != uploadID || before.Attributes.CtimeNs != before.Attributes.MtimeNs {
			t.Fatal("stale replacement changed the entry or publication lost timestamp precision")
		}
		v2 := []byte("second encrypted revision with different length")
		rec2 := doMountUpload(object, v2, etag1, 42, revision1, "weed-mount-mtime=2000-01-01T00:00:00.000000123Z")
		if rec2.Code != http.StatusOK {
			t.Fatalf("v2 replacement status = %d (body=%s)", rec2.Code, rec2.Body.String())
		}
		if a := fakeFiler.entry(fullPath).Attributes; a.Mtime != 946684800 || a.MtimeNs != 123 {
			t.Fatalf("replacement mtime = %d.%d", a.Mtime, a.MtimeNs)
		}

		getRec := doGet(object, "")
		if getRec.Code != http.StatusOK || !bytes.Equal(getRec.Body.Bytes(), v2) {
			t.Fatalf("GET after replacement: status=%d body=%q, want %q", getRec.Code, getRec.Body.String(), v2)
		}

		updated := fakeFiler.entry(fullPath)
		a := updated.GetAttributes()
		if a.GetUid() != 1000 || a.GetGid() != 100 || a.GetInode() != 42 ||
			a.GetFileMode() != 0o100640 || a.GetCrtime() != 111 || a.GetCrtimeNs() != 222 ||
			string(updated.Extended["xattr-user.label"]) != "keep-me" ||
			updated.Extended["xattr-security.capability"] != nil {
			t.Fatalf("POSIX attributes not preserved correctly: attrs=%+v ext=%v", a, updated.Extended)
		}
	})
}

func TestMountSSES3GoModes(t *testing.T) {
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
	for _, m := range []os.FileMode{os.ModeNamedPipe, os.ModeSocket, os.ModeDevice, os.ModeSymlink, os.ModeDir} {
		base.Attributes.FileMode = uint32(m) | 0640
		if regularMountSSES3Base(base) {
			t.Errorf("accepted %s", m)
		}
	}
	base.Attributes.FileMode = uint32(os.ModeSetuid|os.ModeSetgid) | 06640
	dst := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
	preserveMountSSES3Attributes(nil, dst, base)
	if dst.Attributes.FileMode != 0640 {
		t.Errorf("stored mode %o", dst.Attributes.FileMode)
	}
}

func TestMountSSES3CreateRefusals(t *testing.T) {
	for _, err := range []error{filer_pb.ErrEntryNameTooLong, filer_pb.ErrReadOnly} {
		if !mountCreateRefused(fmt.Errorf("create: %w", err)) {
			t.Errorf("did not reclaim after %v", err)
		}
	}
	for _, err := range []error{nil, context.DeadlineExceeded, status.Error(codes.Unavailable, "lost reply"), errors.New("read only")} {
		if mountCreateRefused(err) {
			t.Errorf("unsafe cleanup after %v", err)
		}
	}
}

func TestMountSSES3ResponseMetadata(t *testing.T) {
	owner, acl := s3_constants.ExtAmzOwnerKey, s3_constants.ExtAmzAclKey
	base := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mime: "application/example"}, Extended: map[string][]byte{owner: []byte("original"), acl: []byte("grant"), "Content-Disposition": []byte("attachment"), "Content-Language": []byte("fr")}}
	for _, preserve := range []bool{true, false} {
		r := httptest.NewRequest(http.MethodPost, "/bucket/a", nil)
		r = r.WithContext(context.WithValue(r.Context(), putObjectACLContextKey{}, putObjectACLMetadata{preserveMountACL: preserve}))
		e := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{owner: []byte("writer"), acl: []byte("private"), "Content-Language": []byte("en")}}
		preserveMountResponseMetadata(r, e, base)
		if e.Attributes.Mime != "application/example" || string(e.Extended["Content-Disposition"]) != "attachment" || string(e.Extended["Content-Language"]) != "en" {
			t.Fatal("response metadata")
		}
		r.Header.Set("Content-Type", "application/octet-stream")
		e.Attributes.Mime = "application/octet-stream"
		preserveMountResponseMetadata(r, e, base)
		if e.Attributes.Mime != "application/octet-stream" {
			t.Fatalf("explicit Content-Type replaced by %q", e.Attributes.Mime)
		}
		if preserve && (string(e.Extended[owner]) != "writer" || string(e.Extended[acl]) != "private") {
			t.Fatal("kept another account's ACL")
		}
		base.Extended[owner] = []byte("writer")
		e.Extended[owner], e.Extended[acl] = []byte("writer"), []byte("private")
		preserveMountResponseMetadata(r, e, base)
		base.Extended[owner] = []byte("original")
		if preserve && string(e.Extended[acl]) != "grant" {
			t.Fatal("changed the writer's own ACL")
		}
		if !preserve && (string(e.Extended[owner]) != "writer" || string(e.Extended[acl]) != "private") {
			t.Fatal("overrode authorized ACL")
		}
		sc := s3_constants.AmzStorageClass
		base.Extended[sc] = []byte("STANDARD_IA")
		e.Extended[sc] = []byte("STANDARD")
		preserveMountResponseMetadata(r, e, base)
		if string(e.Extended[sc]) != "STANDARD_IA" {
			t.Fatalf("storage class %q replaced the stored class", e.Extended[sc])
		}
		r.Header.Set(sc, "GLACIER")
		e.Extended[sc] = []byte("GLACIER")
		preserveMountResponseMetadata(r, e, base)
		if string(e.Extended[sc]) != "GLACIER" {
			t.Fatalf("explicit storage class replaced by %q", e.Extended[sc])
		}
		r.Header.Del(sc)
		delete(base.Extended, sc)
		native := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{}}
		e.Extended = map[string][]byte{owner: []byte("writer"), acl: []byte("private"), sc: []byte("STANDARD")}
		preserveMountResponseMetadata(r, e, native)
		if _, stored := e.Extended[owner]; stored == preserve {
			t.Fatalf("owner stored %v over an ownerless base, preserve %v", stored, preserve)
		}
		if _, stored := e.Extended[acl]; stored == preserve {
			t.Fatalf("ACL stored %v over an ownerless base, preserve %v", stored, preserve)
		}
		if _, stored := e.Extended[sc]; stored {
			t.Fatal("bucket default storage class stored over a base without one")
		}
	}
}

func TestMountSSES3CommitStamp(t *testing.T) {
	r := &filer_pb.CreateEntryResponse{LogTsNs: 10}
	if mountCommitTime(r) != 10 {
		t.Fatal("missing fallback")
	}
	r.MetadataEvent = &filer_pb.SubscribeMetadataResponse{TsNs: 30, MutationTsNs: 20}
	if mountCommitTime(r) != 20 {
		t.Fatal("did not use the mutation stamp")
	}
}
