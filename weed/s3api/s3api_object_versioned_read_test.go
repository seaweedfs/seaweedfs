package s3api

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"path"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

const (
	readVersionsDir = "/buckets/b/o.versions"
	readOldVersion  = "672a75d526ef29c79fe6b5680cad4a0d"
	readNewVersion  = "672a75d526ef29c79fe6b5680cad4a0e"
)

func versionedReadEntry(versionId, body string) *filer_pb.Entry {
	entry := &filer_pb.Entry{
		Name:       "v_" + versionId,
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(body)), Mtime: 1700000000, Mime: "text/plain"},
		Content:    []byte(body),
		Extended:   map[string][]byte{s3_constants.ExtETagKey: []byte("etag-" + body)},
	}
	if versionId != "" {
		entry.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
	}
	return entry
}

func versionedReadPointer(versionId string) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:        "o.versions",
		IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + versionId),
		},
	}
}

func newVersionedReadServer(t *testing.T, versioning string, f filer_pb.SeaweedFilerServer) *S3ApiServer {
	t.Helper()
	s3a := newPutTestServer(t, startFakeFiler(t, f))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Versioning: versioning})
	return s3a
}

func serveVersionedRead(s3a *S3ApiServer, method, query string, headers map[string]string) *httptest.ResponseRecorder {
	httpMethod, handler := method, s3a.GetObjectHandler
	switch method {
	case http.MethodHead:
		handler = s3a.HeadObjectHandler
	case "attributes":
		httpMethod, handler = http.MethodGet, s3a.GetObjectAttributesHandler
	}
	r := httptest.NewRequest(httpMethod, "/b/o?"+query, nil)
	if method == "attributes" {
		r.Header.Set(s3_constants.AmzObjectAttributes, "ETag")
	}
	for name, value := range headers {
		r.Header.Set(name, value)
	}
	r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "o"})
	w := httptest.NewRecorder()
	handler(w, r)
	return w
}

// What a versioned read answers, with and without conditions.
func TestVersionedReadAnswers(t *testing.T) {
	oldFile, newFile := readVersionsDir+"/v_"+readOldVersion, readVersionsDir+"/v_"+readNewVersion
	versions := map[string]*filer_pb.Entry{
		readVersionsDir: versionedReadPointer(readNewVersion),
		oldFile:         versionedReadEntry(readOldVersion, "old"),
		newFile:         versionedReadEntry(readNewVersion, "new"),
	}
	null := map[string]*filer_pb.Entry{"/buckets/b/o": versionedReadEntry("", "null")}
	marker := versionedReadEntry(readNewVersion, "")
	marker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	deleted := map[string]*filer_pb.Entry{readVersionsDir: versionedReadPointer(readNewVersion), oldFile: versions[oldFile], newFile: marker}
	ifMatch := func(body string) map[string]string {
		return map[string]string{s3_constants.IfMatch: `"etag-` + body + `"`}
	}
	ifNoneMatch := func(body string) map[string]string {
		return map[string]string{s3_constants.IfNoneMatch: `"etag-` + body + `"`}
	}

	for _, tc := range []struct {
		name      string
		entries   map[string]*filer_pb.Entry
		query     string
		headers   map[string]string
		status    int
		versionId string
		body      string
	}{
		{"latest version", versions, "", nil, 200, readNewVersion, "new"},
		{"latest version, if-match", versions, "", ifMatch("new"), 200, readNewVersion, "new"},
		{"latest version, if-none-match", versions, "", ifNoneMatch("old"), 200, readNewVersion, "new"},
		{"latest version, precondition fails", versions, "", ifMatch("old"), 412, "", ""},
		{"latest version, not modified", versions, "", ifNoneMatch("new"), 304, "", ""},
		{"named version", versions, "versionId=" + readOldVersion, nil, 200, readOldVersion, "old"},
		{"named version, if-match", versions, "versionId=" + readOldVersion, ifMatch("old"), 200, readOldVersion, "old"},
		{"named version missing, if-none-match", null, "versionId=" + readOldVersion, ifNoneMatch("old"), 404, "", ""},
		{"null version", null, "", nil, 200, "null", "null"},
		{"null version, if-match", null, "", ifMatch("null"), 200, "null", "null"},
		{"named null version, if-match", null, "versionId=null", ifMatch("null"), 200, "null", "null"},
		{"delete marker", deleted, "", nil, 404, readNewVersion, ""},
		{"delete marker, if-match", deleted, "", ifMatch("old"), 404, readNewVersion, ""},
		{"delete marker, if-none-match", deleted, "", ifNoneMatch("old"), 404, readNewVersion, ""},
		{"missing key", nil, "", nil, 404, "", ""},
		{"missing key, if-none-match", nil, "", ifNoneMatch("old"), 404, "", ""},
	} {
		for _, versioning := range []string{s3_constants.VersioningEnabled, s3_constants.VersioningSuspended} {
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				t.Run(tc.name+"/"+versioning+"/"+method, func(t *testing.T) {
					w := serveVersionedRead(newVersionedReadServer(t, versioning, &anonymousReadFiler{entries: tc.entries}), method, tc.query, tc.headers)
					require.Equal(t, tc.status, w.Code, w.Body.String())
					require.Equal(t, tc.versionId, w.Header().Get("x-amz-version-id"))
					require.Equal(t, tc.versionId != "" && tc.status == http.StatusNotFound, w.Header().Get(s3_constants.AmzDeleteMarker) == "true")
					if tc.status == http.StatusOK && method == http.MethodGet {
						require.Equal(t, tc.body, w.Body.String())
					}
				})
			}
		}
	}
}

// failingOnceFiler fails the first lookup of failPath and applies the repairs
// of a .versions pointer.
type failingOnceFiler struct {
	*healPointerFiler
	failPath string
	failCode codes.Code
}

func (f *failingOnceFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.failPath == path.Join(req.Directory, req.Name) {
		f.failPath = ""
		return nil, status.Error(f.failCode, "region unavailable")
	}
	return f.healPointerFiler.LookupDirectoryEntry(ctx, req)
}

// With versioning suspended, the null version can be the current one while older
// versions remain. A failed lookup of it must neither answer an older version nor
// make that one current.
func TestFailedNullVersionLookupKeepsItCurrent(t *testing.T) {
	for name, versions := range map[string]map[string]*filer_pb.Entry{
		"older version":    {readVersionsDir + "/v_" + readOldVersion: versionedReadEntry(readOldVersion, "old")},
		"no other version": {},
	} {
		for _, tc := range []struct {
			method   string
			headers  map[string]string
			failCode codes.Code
		}{
			{http.MethodGet, nil, codes.DeadlineExceeded},
			// gRPC answers Canceled when another request closed the shared connection.
			{http.MethodGet, nil, codes.Canceled},
			{http.MethodGet, map[string]string{s3_constants.IfMatch: "*"}, codes.DeadlineExceeded},
			{http.MethodHead, nil, codes.DeadlineExceeded},
			{http.MethodHead, map[string]string{s3_constants.IfMatch: "*"}, codes.DeadlineExceeded},
			{"attributes", nil, codes.DeadlineExceeded},
		} {
			t.Run(name+"/"+tc.method+tc.headers[s3_constants.IfMatch]+"/"+tc.failCode.String(), func(t *testing.T) {
				entries := map[string]*filer_pb.Entry{
					readVersionsDir: {Name: "o.versions", IsDirectory: true, Extended: map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}},
					"/buckets/b/o":  versionedReadEntry("null", "null"),
				}
				maps.Copy(entries, versions)
				f := &failingOnceFiler{healPointerFiler: &healPointerFiler{anonymousReadFiler: &anonymousReadFiler{entries: entries}}, failPath: "/buckets/b/o", failCode: tc.failCode}
				s3a := newVersionedReadServer(t, s3_constants.VersioningSuspended, f)

				w := serveVersionedRead(s3a, tc.method, "", tc.headers)
				assert.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
				assert.Empty(t, f.updates, "the read changed the current version")
				assert.Empty(t, f.deletes)

				w = serveVersionedRead(s3a, tc.method, "", tc.headers)
				assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
				assert.Equal(t, "null", w.Header().Get("x-amz-version-id"))
				if tc.method == http.MethodGet {
					assert.Equal(t, "null", w.Body.String())
				}
			})
		}
	}
}

// A conditional delete tells a missing object from a failed lookup, whatever the
// object key says.
func TestConditionalDeleteOfFailedLookup(t *testing.T) {
	for _, key := range []string{"o", "not found.txt"} {
		file, versionsDir := "/buckets/b/"+key, "/buckets/b/"+key+".versions"
		current := versionedReadEntry("null", "null")
		pointer := &filer_pb.Entry{Name: key + ".versions", IsDirectory: true, Extended: map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}}
		for _, tc := range []struct {
			name      string
			entries   map[string]*filer_pb.Entry
			failPath  string
			versionId string
			want      s3err.ErrorCode
		}{
			{"object is there", map[string]*filer_pb.Entry{file: current}, "", "", s3err.ErrNone},
			{"object is missing", nil, "", "", s3err.ErrPreconditionFailed},
			{"named version is missing", map[string]*filer_pb.Entry{file: current}, "", readOldVersion, s3err.ErrPreconditionFailed},
			{"invalid version", nil, "", "not/valid", s3err.ErrInternalError},
			{"null version lookup fails", map[string]*filer_pb.Entry{versionsDir: pointer, file: current}, file, "", s3err.ErrInternalError},
			{"object lookup fails", map[string]*filer_pb.Entry{file: current}, file, "", s3err.ErrInternalError},
		} {
			t.Run(key+"/"+tc.name, func(t *testing.T) {
				f := &failingOnceFiler{healPointerFiler: &healPointerFiler{anonymousReadFiler: &anonymousReadFiler{entries: tc.entries}}, failPath: tc.failPath, failCode: codes.PermissionDenied}
				s3a := newVersionedReadServer(t, s3_constants.VersioningEnabled, f)
				got := s3a.checkDeleteIfMatch("b", key, tc.versionId, s3_constants.VersioningEnabled, `"etag-null"`, s3err.ErrPreconditionFailed)
				assert.Equal(t, tc.want, got)
			})
		}
	}
}

// The error text can hold the object key, so it must not tell a missing object.
func TestMissingDeleteConditionTargetIgnoresErrorText(t *testing.T) {
	inKey := func(err error) error {
		return fmt.Errorf("failed to get null version of b/%s: %w", filer_pb.ErrNotFound.Error(), err)
	}
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{"no error", nil, false},
		{"failure without a status", inKey(errors.New("connection not ready")), false},
		{"failure with a status", inKey(status.Error(codes.Unknown, "disk error")), false},
		{"missing", inKey(filer_pb.ErrNotFound), true},
		{"missing with a status", inKey(status.Error(codes.NotFound, "missing")), true},
		{"delete marker", inKey(ErrDeleteMarker), true},
	} {
		assert.Equal(t, tc.want, isMissingDeleteConditionTarget(tc.err), tc.name)
	}
}
