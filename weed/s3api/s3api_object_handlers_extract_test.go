package s3api

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func makeZipArchive(t *testing.T, members map[string]string) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw := zip.NewWriter(&buf)
	for name, content := range members {
		w, err := zw.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write([]byte(content)); err != nil {
			t.Fatal(err)
		}
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func newExtractTestServer(t *testing.T) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	volume := startFakeVolumeServer(t)
	filerImpl := &ambiguousPutFiler{volume: volume, entries: map[string]*filer_pb.Entry{}, apply: true}
	s3a := newPutTestServer(t, startFakeFiler(t, filerImpl))
	s3a.iam = NewIdentityAccessManagementWithStore(s3a.option, nil, "memory")
	t.Cleanup(s3a.iam.Shutdown)
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b"})
	return s3a, filerImpl
}

func TestIsExtractZip(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(r *http.Request)
		want  bool
	}{
		{"none", func(r *http.Request) {}, false},
		{"query", func(r *http.Request) {
			q := r.URL.Query()
			q.Set("extract", "zip")
			r.URL.RawQuery = q.Encode()
		}, true},
		{"seaweed header", func(r *http.Request) {
			r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
		}, true},
		{"snowball header", func(r *http.Request) {
			r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
		}, true},
		{"snowball false", func(r *http.Request) {
			r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "false")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, "/b/o", nil)
			tc.setup(r)
			if got := isExtractZip(r); got != tc.want {
				t.Fatalf("isExtractZip = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestExtractZipPutObject(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	body := makeZipArchive(t, map[string]string{
		"a.txt":     "hello",
		"sub/b.txt": "world!",
	})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get(s3_constants.SeaweedFSExtractedCount); got != "2" {
		t.Fatalf("extracted count = %q, want 2", got)
	}
	var result extractZipResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Errors) != 0 {
		t.Fatalf("unexpected member errors: %v", result.Errors)
	}
	for _, want := range []string{"/buckets/b/dir/a.txt", "/buckets/b/dir/sub/b.txt"} {
		entry, ok := filerImpl.entries[want]
		if !ok {
			t.Fatalf("member %s was not created; entries: %v", want, filerImpl.entries)
		}
		if entry.IsDirectory {
			t.Fatalf("member %s stored as directory", want)
		}
	}
	if _, ok := filerImpl.entries["/buckets/b/dir/archive.zip"]; ok {
		t.Fatal("archive object itself should not be stored")
	}
}

// A snowball upload is a PutObject to its client, also with a zip: it answers
// with the archive's ETag and no body, and a member that fails fails the request
// unless errors are ignored.
func TestExtractSnowballZipAnswersAsPutObject(t *testing.T) {
	refused := map[string]string{"a.txt": "hello", "../b": "x"}
	for _, tc := range []struct {
		name         string
		members      map[string]string
		ignoreErrors bool
		status       int
		byName       string // a selector that asks for the report
	}{
		{"all members written", map[string]string{"a.txt": "hello"}, false, http.StatusOK, ""},
		{"a member refused", refused, false, http.StatusBadRequest, ""},
		{"errors ignored", refused, true, http.StatusOK, ""},
		{"report asked for by header", refused, false, http.StatusOK, "header"},
		{"report asked for by query", refused, false, http.StatusOK, "query"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filerImpl := newExtractTestServer(t)
			body := makeZipArchive(t, tc.members)
			r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
			r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
			if tc.ignoreErrors {
				r.Header.Set(s3_constants.AmzMetaSnowballIgnoreErrors, "true")
			}
			switch tc.byName {
			case "header":
				r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
			case "query":
				r.URL.RawQuery = "extract=zip"
			}
			rec := httptest.NewRecorder()
			s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d; body: %s", rec.Code, tc.status, rec.Body.String())
			}
			if tc.byName != "" {
				var result extractZipResult
				if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || len(result.Errors) != 1 {
					t.Fatalf("report = %v %v, want the refused member; body: %s", result.Errors, err, rec.Body.String())
				}
			} else if tc.status == http.StatusOK {
				wantETag := []string{fmt.Sprintf("\"%x\"", md5.Sum(body))}
				if rec.Body.Len() != 0 || !reflect.DeepEqual(rec.Header()["ETag"], wantETag) {
					t.Fatalf("ETag = %v, want %v; body: %s", rec.Header()["ETag"], wantETag, rec.Body.String())
				}
			} else if !strings.Contains(rec.Body.String(), "<Code>InvalidRequest</Code>") {
				t.Fatalf("body = %s, want an InvalidRequest error", rec.Body.String())
			}
			if _, ok := filerImpl.entries["/buckets/b/dir/a.txt"]; !ok {
				t.Fatalf("the good member was not written; entries: %v", filerImpl.entries)
			}
		})
	}
}

func TestExtractZipMembersStoreTags(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	body := makeZipArchive(t, map[string]string{"sub/": "", "sub/b.txt": "world!"})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
	r.Header.Set(s3_constants.AmzObjectTagging, "env=prod")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", rec.Code, rec.Body.String())
	}
	for _, want := range []string{"/buckets/b/dir/sub", "/buckets/b/dir/sub/b.txt"} {
		entry, ok := filerImpl.entries[want]
		if !ok {
			t.Fatalf("member %s was not created; entries: %v", want, filerImpl.entries)
		}
		if got := string(entry.Extended[S3TAG_PREFIX+"env"]); got != "prod" {
			t.Fatalf("member %s tag env = %q, want prod", want, got)
		}
	}
}

func TestExtractZipDirectoryMemberIsAuthorizedAsItsMarkerKey(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	engine := NewBucketPolicyEngine()
	if err := engine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[`+
		`{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/dir/sub/"}]}`); err != nil {
		t.Fatal(err)
	}
	s3a.policyEngine = engine

	body := makeZipArchive(t, map[string]string{"sub/": "", "other/": ""})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.AmzMetaSnowballAutoExtract, "true")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403; body: %s", rec.Code, rec.Body.String())
	}
	if _, ok := filerImpl.entries["/buckets/b/dir/sub"]; ok {
		t.Fatalf("a Deny on dir/sub/ let the extracted marker through; body: %s", rec.Body.String())
	}
	if _, ok := filerImpl.entries["/buckets/b/dir/other"]; !ok {
		t.Fatalf("marker dir/other/ was not created; body: %s", rec.Body.String())
	}
}

func TestExtractZipPutObjectArchiveChecksum(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	body := makeZipArchive(t, map[string]string{"a.txt": "hello"})
	md5sum := md5.Sum(body)

	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(md5sum[:]))
	r.Header.Set(s3_constants.AmzChecksumSHA256, base64.StdEncoding.EncodeToString([]byte("not-the-sha256")))
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if len(filerImpl.entries) != 0 {
		t.Fatalf("entries created despite checksum mismatch: %v", filerImpl.entries)
	}
}

func TestExtractZipPutObjectGoodArchiveMd5(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	body := makeZipArchive(t, map[string]string{"a.txt": "hello"})
	md5sum := md5.Sum(body)

	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	r.Header.Set("Content-Md5", base64.StdEncoding.EncodeToString(md5sum[:]))
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body: %s", rec.Code, rec.Body.String())
	}
	if _, ok := filerImpl.entries["/buckets/b/dir/a.txt"]; !ok {
		t.Fatalf("member not created; entries: %v", filerImpl.entries)
	}
}

// A policy sees the headers of the upload for every member, also those that
// describe the archive and so are not applied to the members.
func TestExtractPolicySeesArchiveChecksumHeaders(t *testing.T) {
	for _, tc := range []struct{ header, value string }{
		{"x-amz-content-sha256", "UNSIGNED-PAYLOAD"},
		{"x-amz-sdk-checksum-algorithm", "CRC32"},
		{"x-amz-trailer", "x-amz-checksum-crc32"},
	} {
		for _, kind := range []string{"zip", "tar"} {
			t.Run(tc.header+" "+kind, func(t *testing.T) {
				s3a, filerImpl := newExtractTestServer(t)
				s3a.policyEngine = NewBucketPolicyEngine()
				if err := s3a.policyEngine.engine.SetBucketPolicy("b", `{"Version":"2012-10-17","Statement":[
					{"Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/audit/*",
					 "Condition":{"StringEquals":{"s3:`+tc.header+`":"`+tc.value+`"}}}]}`); err != nil {
					t.Fatal(err)
				}
				body := makeZipArchive(t, map[string]string{"a.txt": "hello", "audit/log.txt": "x", "audit/dir/": ""})
				headers := []string{tc.header, tc.value, "Content-Encoding", "gzip", s3_constants.AmzMetaSnowballIgnoreErrors, "true"}
				if kind == "tar" {
					body = makeTarArchive(t,
						&tar.Header{Name: "audit/log.txt"},
						&tar.Header{Name: "audit/dir/", Typeflag: tar.TypeDir},
						&tar.Header{Name: "a.txt"})
				}
				extractSnowball(t, s3a, filerImpl, body, headers...)

				entry := filerImpl.entries["/buckets/b/a.txt"]
				if len(filerImpl.entries) != 1 || entry == nil {
					t.Fatalf("entries = %v, want a.txt only", filerImpl.entries)
				}
				if got := string(entry.Extended[s3_constants.ExtChecksumAlgorithm]); got != s3_constants.AmzChecksumCRC64NVME {
					t.Errorf("checksum algorithm of the member = %q, want the default", got)
				}
				if got, found := entry.Extended["Content-Encoding"]; found {
					t.Errorf("the member has the archive's Content-Encoding %q", got)
				}
			})
		}
	}
}

func TestExtractZipPutObjectNotAZip(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader([]byte("not a zip")))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if len(filerImpl.entries) != 0 {
		t.Fatalf("entries created for invalid zip: %v", filerImpl.entries)
	}
}

func TestExtractZipPutObjectDamagedBody(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	archive := string(makeZipArchive(t, map[string]string{"a.txt": "hello"}))
	chunk := fmt.Sprintf("%x\r\n%s\r\n", len(archive), archive)
	for _, tc := range []struct{ name, body, trailer, want string }{
		{"no last chunk", chunk, "", "<Code>IncompleteBody</Code>"},
		{"a size that is no number", "zip\r\n" + chunk, "", "<Code>IncompleteBody</Code>"},
		{"wrong checksum", chunk + "0\r\nx-amz-checksum-crc32:AAAAAA==\r\n\r\n", "x-amz-checksum-crc32", "<Code>BadDigest</Code>"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", strings.NewReader(tc.body))
			r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
			r.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
			if tc.trailer != "" {
				r.Header.Set("X-Amz-Trailer", tc.trailer)
			}
			dataReader, errCode := getRequestDataReader(s3a, r)
			if errCode != s3err.ErrNone {
				t.Fatalf("getRequestDataReader: %v", errCode)
			}
			rec := httptest.NewRecorder()
			s3a.extractZipObject(rec, r, "b", "dir/archive.zip", dataReader)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), tc.want) {
				t.Fatalf("answer = %d %s, want 400 with %s", rec.Code, rec.Body.String(), tc.want)
			}
			if len(filerImpl.entries) != 0 {
				t.Fatalf("entries created from a damaged body: %v", filerImpl.entries)
			}
		})
	}
}

func TestExtractZipPutObjectRejectsExplicitSSE(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)

	body := makeZipArchive(t, map[string]string{"a.txt": "hello"})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	r.Header.Set(s3_constants.AmzServerSideEncryption, "aws:kms")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", rec.Code)
	}
	if len(filerImpl.entries) != 0 {
		t.Fatalf("entries created despite explicit SSE headers: %v", filerImpl.entries)
	}
}

func TestExtractZipOverLockedMarkerFailsClosedOnLookupError(t *testing.T) {
	for _, tc := range []struct {
		name      string
		absent    bool
		lookupErr error
		wantErr   []string
	}{
		{name: "absent", absent: true},
		{name: "locked", wantErr: []string{"zipdir: AccessDenied"}},
		{name: "lookup error", lookupErr: status.Error(codes.Unavailable, "filer unavailable"), wantErr: []string{"zipdir: InternalError"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filerImpl := newExtractTestServer(t)
			s3a.bucketConfigCache.Set("b", &BucketConfig{
				Name:             "b",
				Versioning:       s3_constants.VersioningEnabled,
				ObjectLockConfig: &ObjectLockConfiguration{ObjectLockEnabled: s3_constants.ObjectLockEnabled},
			})
			locked := &filer_pb.Entry{
				Name:        "zipdir",
				IsDirectory: true,
				Attributes:  &filer_pb.FuseAttributes{Mime: "locked"},
				Extended:    map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)},
			}
			if !tc.absent {
				filerImpl.entries["/buckets/b/zipdir"] = locked
			}
			filerImpl.lookupErr, filerImpl.lookupFailKey = tc.lookupErr, "/buckets/b/zipdir"

			body := makeZipArchive(t, map[string]string{"zipdir/": ""})
			r := httptest.NewRequest(http.MethodPut, "/b/upload.zip", bytes.NewReader(body))
			r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
			rec := httptest.NewRecorder()
			s3a.extractZipObject(rec, r, "b", "upload.zip", r.Body)

			if rec.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200; body: %s", rec.Code, rec.Body.String())
			}
			var result extractZipResult
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(result.Errors, tc.wantErr) {
				t.Fatalf("errors = %v, want %v", result.Errors, tc.wantErr)
			}
			filerImpl.mu.Lock()
			defer filerImpl.mu.Unlock()
			entry := filerImpl.entries["/buckets/b/zipdir"]
			if entry == nil || !entry.IsDirectory {
				t.Fatalf("marker missing: %+v", entry)
			}
			if !tc.absent && (entry.Attributes.Mime != "locked" || string(entry.Extended[s3_constants.ExtLegalHoldKey]) != s3_constants.LegalHoldOn) {
				t.Fatalf("locked marker replaced: %+v", entry)
			}
		})
	}
}

func TestExtractZipMembersStayOutOfReservedFolders(t *testing.T) {
	for _, tc := range []struct {
		name    string
		path    string
		member  string
		entry   *filer_pb.Entry
		wantErr string
	}{
		{
			name:    "upload folder",
			path:    "/buckets/b/.uploads/abc",
			member:  ".uploads/abc/",
			entry:   &filer_pb.Entry{Name: "abc", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte("target.bin")}},
			wantErr: ".uploads/abc: InvalidRequest",
		},
		{
			name:    "upload part",
			path:    "/buckets/b/.uploads/abc/0001_x.part",
			member:  ".uploads/abc/0001_x.part",
			wantErr: ".uploads/abc/0001_x.part: InvalidRequest",
		},
		{
			name:    "version folder",
			path:    "/buckets/b/photo.jpg" + s3_constants.VersionsFolder,
			member:  "photo.jpg" + s3_constants.VersionsFolder + "/",
			entry:   &filer_pb.Entry{Name: "photo.jpg" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtLatestVersionIdKey: []byte("v1")}},
			wantErr: "photo.jpg" + s3_constants.VersionsFolder + ": ExistingObjectIsDirectory",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3a, filerImpl := newExtractTestServer(t)
			if tc.entry != nil {
				filerImpl.entries[tc.path] = tc.entry
			}

			content := "x"
			if strings.HasSuffix(tc.member, "/") {
				content = ""
			}
			body := makeZipArchive(t, map[string]string{tc.member: content, "payload/hello.txt": "hello"})
			r := httptest.NewRequest(http.MethodPut, "/b/archive.zip", bytes.NewReader(body))
			r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
			rec := httptest.NewRecorder()
			s3a.extractZipObject(rec, r, "b", "archive.zip", r.Body)

			var result extractZipResult
			if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
				t.Fatalf("status %d: %v; body: %s", rec.Code, err, rec.Body.String())
			}
			if !reflect.DeepEqual(result.Errors, []string{tc.wantErr}) {
				t.Fatalf("errors = %v, want [%s]", result.Errors, tc.wantErr)
			}
			filerImpl.mu.Lock()
			defer filerImpl.mu.Unlock()
			entry := filerImpl.entries[tc.path]
			if tc.entry == nil {
				if entry != nil {
					t.Fatalf("member %s was written: %+v", tc.member, entry)
				}
				return
			}
			if !reflect.DeepEqual(entry.Extended, tc.entry.Extended) {
				t.Fatalf("%s replaced: %+v", tc.path, entry)
			}
		})
	}
}

// The ACL of an archive's request is set on each member, so each needs s3:PutObjectAcl
// for its own key, as a PutObject of that key with the ACL does.
func TestExtractZipMembersNeedPermissionForTheirACL(t *testing.T) {
	const keepPrivate = `{"Effect":"Deny","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::b/dir/private*"}`
	const keepPrivateWrites = `{"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::b/dir/private*","Condition":{"StringEquals":{"s3:x-amz-acl":"public-read"}}}`
	const keepUntagged = `{"Effect":"Deny","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::b/dir/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/class":"public"}}}`
	const keepTagged = `{"Effect":"Deny","Action":"s3:PutObjectAcl","Resource":"arn:aws:s3:::b/dir/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/class":"private"}}}`
	publicTags := map[string]string{"open.txt": "public", "opened": "public", "private.txt": "private", "privates": "private", "archive.zip": "public"}
	allow := func(actions string) string {
		return `{"Effect":"Allow","Action":[` + actions + `],"Resource":"arn:aws:s3:::b/*"}`
	}
	writes := allow(`"s3:PutObject","s3:PutObjectAcl"`)
	document := func(statements string) string { return `{"Version":"2012-10-17","Statement":[` + statements + `]}` }

	for _, tc := range []struct {
		name, userPolicy, bucketPolicy string
		actions                        []Action
		authOff                        bool
		stored                         map[string]string
	}{
		{name: "user policy", userPolicy: writes + "," + keepPrivate},
		{name: "condition of a user policy", userPolicy: writes + "," + keepPrivateWrites},
		{name: "ACL allowed elsewhere only", userPolicy: allow(`"s3:PutObject"`) + `,{"Effect":"Allow","Action":"s3:PutObjectAcl","Resource":["arn:aws:s3:::b/dir/archive.zip","arn:aws:s3:::b/dir/open*"]}`},
		{name: "bucket policy", actions: []Action{"Write:b", "WriteAcp:b"}, bucketPolicy: keepPrivate},
		{name: "bucket policy for an administrator", actions: []Action{s3_constants.ACTION_ADMIN}, bucketPolicy: keepPrivate},
		{name: "bucket policy, authentication off", authOff: true, bucketPolicy: keepPrivate},
		{name: "tags of the stored objects", actions: []Action{"Write:b", "WriteAcp:b"}, bucketPolicy: keepUntagged, stored: publicTags},
		{name: "denied tag of the stored objects", actions: []Action{"Write:b", "WriteAcp:b"}, bucketPolicy: keepTagged, stored: publicTags},
		{name: "tags of the stored objects for an administrator", actions: []Action{s3_constants.ACTION_ADMIN}, bucketPolicy: keepUntagged, stored: publicTags},
		{name: "tags of the stored objects, authentication off", authOff: true, bucketPolicy: keepUntagged, stored: publicTags},
		{name: "actions", actions: []Action{"Write:b", "WriteAcp:b/dir/archive*", "WriteAcp:b/dir/open*"}},
	} {
		for _, acl := range []string{"none", "header", "query"} {
			t.Run(tc.name+"/"+acl, func(t *testing.T) {
				s3a, filerImpl := newExtractTestServer(t)
				s3a.policyEngine = NewBucketPolicyEngine()
				s3a.iam.policyEngine = s3a.policyEngine
				s3a.iam.objectEntryForPolicy = s3a.objectEntryForPolicy
				before := map[string]*filer_pb.Entry{}
				for name, class := range tc.stored {
					marker := !strings.Contains(name, ".")
					entry := &filer_pb.Entry{Name: name, IsDirectory: marker, Attributes: &filer_pb.FuseAttributes{},
						Extended: map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "class": []byte(class)}}
					if marker {
						entry.Attributes.Mime = s3_constants.FolderMimeType
					}
					filerImpl.entries["/buckets/b/dir/"+name] = entry
					before[name] = proto.Clone(entry).(*filer_pb.Entry)
				}
				if tc.bucketPolicy != "" {
					statement := strings.Replace(tc.bucketPolicy, `{"Effect"`, `{"Principal":"*","Effect"`, 1)
					require.NoError(t, s3a.policyEngine.engine.SetBucketPolicy("b", document(statement)))
				}
				account := &Account{Id: "archiver", DisplayName: "archiver"}
				identity := &Identity{Name: "archiver", Account: account, IsStatic: true, Actions: tc.actions,
					Credentials: []*Credential{{AccessKey: routingTestAccessKey, SecretKey: routingTestSecretKey}}}
				if tc.userPolicy != "" {
					require.NoError(t, s3a.iam.PutPolicy("archive", document(tc.userPolicy)))
					identity.PolicyNames = []string{"archive"}
				}
				s3a.iam.accounts[account.Id] = account
				s3a.iam.accessKeyIdent[routingTestAccessKey] = identity
				s3a.iam.nameToIdentity[identity.Name] = identity
				s3a.iam.isAuthEnabled = !tc.authOff
				s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", Owner: account.Id, Ownership: s3_constants.OwnershipObjectWriter})

				body := makeZipArchive(t, map[string]string{"open.txt": "1", "opened/": "", "private.txt": "2", "privates/": ""})
				r := httptest.NewRequest(http.MethodPut, "http://s3/b/dir/archive.zip", bytes.NewReader(body))
				r = mux.SetURLVars(r, map[string]string{"bucket": "b", "object": "dir/archive.zip"})
				r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
				switch acl {
				case "header":
					r.Header.Set(s3_constants.AmzCannedAcl, "public-read")
				case "query":
					r.URL.RawQuery = "x-amz-acl=public-read"
				}
				signRoutingTestRequest(t, r, string(body), "s3")
				rec := httptest.NewRecorder()
				s3a.iam.Auth(s3a.PutObjectHandler, s3_constants.ACTION_WRITE)(rec, r)

				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				for key, written := range map[string]bool{"open.txt": true, "opened": true, "private.txt": acl == "none", "privates": acl == "none"} {
					entry := filerImpl.entries["/buckets/b/dir/"+key]
					if written {
						// It replaces what was stored before, and has no tags.
						require.NotNil(t, entry, "%s: %s", key, rec.Body.String())
						require.NotContains(t, entry.Extended, s3_constants.AmzObjectTaggingPrefix+"class", key)
					} else {
						require.True(t, proto.Equal(before[key], entry), "%s changed to %v: %s", key, entry, rec.Body.String())
					}
				}
			})
		}
	}
}
