package s3api

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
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
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 5, FileSize: 67}, Extended: map[string][]byte{"new": []byte("value")}}
	preserveMountSSES3Attributes(entry, base)
	a := entry.Attributes
	if a.Uid != 1000 || a.Gid != 100 || a.Inode != 123 || a.FileMode != 0o100640 || a.Crtime != 1 ||
		a.CrtimeNs != 2 || a.Atime != 3 || a.AtimeNs != 4 || a.Ctime != 5 || a.FileSize != 67 ||
		string(entry.Extended["xattr-user.label"]) != "data" || entry.Extended["xattr-security.capability"] != nil {
		t.Fatalf("incorrect attributes: %+v", a)
	}
	pre := withMountSSES3Precondition(nil, base)
	if len(pre.Clauses) != 1 || pre.Clauses[0].GetExpectedEntry() != base || pre.Clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		t.Fatalf("missing entry match condition: %+v", pre)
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

func (f *mountSSES3CollectionFiler) AssignVolume(_ context.Context, _ *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.assignCalls.Add(1)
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
