package s3api

import (
	"crypto/md5"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// CopyObject reports the source version it read in x-amz-copy-source-version-id.
func TestCopyObjectReportsSourceVersionId(t *testing.T) {
	const src, dst, object, versionId = "versioned-src", "plain-dst", "object", "3a8f2c1d9e7b4a6f"
	filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Versioning: s3_constants.VersioningEnabled, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
	filer.entries["/buckets/"+src+"/"+object+s3_constants.VersionsFolder+"/v_"+versionId] = &filer_pb.Entry{
		Name: "v_" + versionId, Content: []byte("data"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)},
	}

	req := httptest.NewRequest(http.MethodPut, "/"+dst+"/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": dst, "object": object})
	req.Header.Set("X-Amz-Copy-Source", "/"+src+"/"+object+"?versionId="+versionId)
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d; body: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("x-amz-copy-source-version-id"); got != versionId {
		t.Fatalf("x-amz-copy-source-version-id = %q, want %q", got, versionId)
	}
}

func versionedCopyFixture(src, object, versionId string, filer *copyACLFiler) {
	filer.entries["/buckets/"+src+"/"+object+s3_constants.VersionsFolder] = &filer_pb.Entry{
		Name: object + s3_constants.VersionsFolder, IsDirectory: true,
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte(versionId),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + versionId),
		},
	}
	filer.entries["/buckets/"+src+"/"+object+s3_constants.VersionsFolder+"/v_"+versionId] = &filer_pb.Entry{
		Name: "v_" + versionId, Content: []byte("data"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)},
	}
}

// A copy naming no version reads the latest one, resolved from the .versions
// pointer, and still reports it in x-amz-copy-source-version-id — even when the
// version file predates the version-id attribute.
func TestCopyObjectReportsLatestSourceVersionId(t *testing.T) {
	const src, dst, object, versionId = "versioned-src", "plain-dst", "object", "3a8f2c1d9e7b4a6f"
	filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Versioning: s3_constants.VersioningEnabled, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
	versionedCopyFixture(src, object, versionId, filer)
	delete(filer.entries["/buckets/"+src+"/"+object+s3_constants.VersionsFolder+"/v_"+versionId].Extended, s3_constants.ExtVersionIdKey)

	req := httptest.NewRequest(http.MethodPut, "/"+dst+"/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": dst, "object": object})
	req.Header.Set("X-Amz-Copy-Source", "/"+src+"/"+object)
	rr := httptest.NewRecorder()
	s3a.CopyObjectHandler(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d; body: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("x-amz-copy-source-version-id"); got != versionId {
		t.Fatalf("x-amz-copy-source-version-id = %q, want %q", got, versionId)
	}
}

// UploadPartCopy answers with the same header for a versioned source.
func TestCopyObjectPartReportsSourceVersionId(t *testing.T) {
	const src, dst, object, versionId = "versioned-src", "plain-dst", "object", "3a8f2c1d9e7b4a6f"
	filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Versioning: s3_constants.VersioningEnabled, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
	util_http.InitGlobalHttpClient()
	versionedCopyFixture(src, object, versionId, filer)
	delete(filer.entries["/buckets/"+src+"/"+object+s3_constants.VersionsFolder+"/v_"+versionId].Extended, s3_constants.ExtVersionIdKey)

	uploadID := s3a.generateUploadID(object)
	filer.entries["/buckets/"+dst+"/.uploads/"+uploadID] = &filer_pb.Entry{
		Name:        uploadID,
		IsDirectory: true,
		Extended:    map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte(object)},
	}

	req := httptest.NewRequest(http.MethodPut, "/"+dst+"/"+object+"?partNumber=1&uploadId="+uploadID, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": dst, "object": object})
	req.Header.Set("X-Amz-Copy-Source", "/"+src+"/"+object)
	rr := httptest.NewRecorder()
	s3a.CopyObjectPartHandler(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d; body: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("x-amz-copy-source-version-id"); got != versionId {
		t.Fatalf("x-amz-copy-source-version-id = %q, want %q", got, versionId)
	}
}

// A copy whose source is the null version — a regular-path object in a
// versioning-configured bucket — reports it as AWS does: "null".
func TestCopyObjectReportsNullSourceVersionId(t *testing.T) {
	const src, dst, object = "suspended-src", "plain-dst", "object"
	filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Versioning: s3_constants.VersioningSuspended, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
	filer.entries["/buckets/"+src+"/"+object] = &filer_pb.Entry{
		Name: object, Content: []byte("data"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
	}

	for _, copySource := range []string{"/" + src + "/" + object, "/" + src + "/" + object + "?versionId=null"} {
		rr := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPut, "/"+dst+"/"+object, nil)
		req = mux.SetURLVars(req, map[string]string{"bucket": dst, "object": object})
		req.Header.Set("X-Amz-Copy-Source", copySource)
		s3a.CopyObjectHandler(rr, req)
		if rr.Code != http.StatusOK {
			t.Fatalf("copySource %q: status = %d; body: %s", copySource, rr.Code, rr.Body.String())
		}
		if got := rr.Header().Get("x-amz-copy-source-version-id"); got != "null" {
			t.Fatalf("copySource %q: x-amz-copy-source-version-id = %q, want %q", copySource, got, "null")
		}
	}
}

// An unversioned source reports no copy-source version header at all.
func TestCopyObjectOmitsSourceVersionIdWhenUnversioned(t *testing.T) {
	const src, dst, object = "plain-src", "plain-dst", "object"
	filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
	s3a := newPutTestServer(t, startFakeFiler(t, filer))
	s3a.iam = &IdentityAccessManagement{}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Ownership: s3_constants.OwnershipObjectWriter})
	s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
	filer.entries["/buckets/"+src+"/"+object] = &filer_pb.Entry{
		Name: object, Content: []byte("data"),
		Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
	}

	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPut, "/"+dst+"/"+object, nil)
	req = mux.SetURLVars(req, map[string]string{"bucket": dst, "object": object})
	req.Header.Set("X-Amz-Copy-Source", "/"+src+"/"+object)
	s3a.CopyObjectHandler(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d; body: %s", rr.Code, rr.Body.String())
	}
	if got := rr.Header().Get("x-amz-copy-source-version-id"); got != "" {
		t.Fatalf("x-amz-copy-source-version-id = %q, want empty", got)
	}
}

// Copying a version onto its own key is how S3 restores it, in a suspended
// bucket too. A copy that names no version and changes nothing stays refused.
func TestCopyObjectOntoItselfRestoresANamedVersion(t *testing.T) {
	const bucket, object, old, latest = "b", "object", "3a8f2c1d9e7b4a6f", "2a8f2c1d9e7b4a6f"
	for _, tc := range []struct {
		versioning, versionId string
		want                  int
	}{
		{s3_constants.VersioningEnabled, old, http.StatusOK},
		{s3_constants.VersioningSuspended, old, http.StatusOK},
		{s3_constants.VersioningSuspended, "null", http.StatusOK},
		{s3_constants.VersioningSuspended, "", http.StatusBadRequest},
		{"", "", http.StatusBadRequest},
		{"", "null", http.StatusBadRequest},
	} {
		t.Run(tc.versioning+"/versionId="+tc.versionId, func(t *testing.T) {
			filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}}
			s3a := newPutTestServer(t, startFakeFiler(t, filer))
			s3a.iam = &IdentityAccessManagement{}
			s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
			s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, Versioning: tc.versioning, Ownership: s3_constants.OwnershipObjectWriter})
			if tc.versioning != "" {
				versionedCopyFixture(bucket, object, latest, filer)
				filer.entries["/buckets/"+bucket+"/"+object+s3_constants.VersionsFolder+"/v_"+old] = &filer_pb.Entry{
					Name: "v_" + old, Content: []byte("old!"),
					Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
					Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(old)},
				}
			}
			if tc.versioning != s3_constants.VersioningEnabled {
				filer.entries["/buckets/"+bucket+"/"+object] = &filer_pb.Entry{
					Name: object, Content: []byte("null"),
					Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4},
					Extended:   map[string][]byte{},
				}
			}

			copySource := "/" + bucket + "/" + object
			if tc.versionId != "" {
				copySource += "?versionId=" + tc.versionId
			}
			req := httptest.NewRequest(http.MethodPut, "/"+bucket+"/"+object, nil)
			req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
			req.Header.Set("X-Amz-Copy-Source", copySource)
			rr := httptest.NewRecorder()
			s3a.CopyObjectHandler(rr, req)
			if rr.Code != tc.want {
				t.Fatalf("status = %d, want %d; body: %s", rr.Code, tc.want, rr.Body.String())
			}
			if tc.versioning != s3_constants.VersioningSuspended || tc.want != http.StatusOK {
				return
			}
			wantContent := "old!"
			if tc.versionId == "null" {
				wantContent = "null"
			}
			filer.mu.Lock()
			defer filer.mu.Unlock()
			if got := string(filer.entries["/buckets/"+bucket+"/"+object].GetContent()); got != wantContent {
				t.Fatalf("null version = %q, want %q", got, wantContent)
			}
			// the fixture's pointer named the newer version
			pointer := filer.entries["/buckets/"+bucket+"/"+object+s3_constants.VersionsFolder].Extended
			for _, key := range []string{s3_constants.ExtLatestVersionIdKey, s3_constants.ExtLatestVersionFileNameKey} {
				if value, set := pointer[key]; set {
					t.Fatalf("%s still names %q, so the null version is not current", key, value)
				}
			}
		})
	}
}

// Suspending the versioning of a bucket leaves the current version of a key where
// it is, so the object at the key's own path can be an older null version, or none
// at all. A copy took that one whatever was current: old data, or NoSuchKey for a
// key that GET serves.
func TestCopyFromASuspendedBucketReadsTheCurrentVersion(t *testing.T) {
	const src, dst, object, latest = "suspended", "plain-dst", "object", "3a8f2c1d9e7b4a6f"
	path := "/buckets/" + src + "/" + object
	nullObject := func(extended map[string][]byte) *filer_pb.Entry {
		return &filer_pb.Entry{Name: object, Content: []byte("null"), Extended: extended,
			Attributes: &filer_pb.FuseAttributes{FileMode: defaultFileMode, FileSize: 4}}
	}
	for _, tc := range []struct {
		name    string
		arrange func(entries map[string]*filer_pb.Entry)
		want    string // the version, none for NoSuchKey
		body    string
	}{
		{"version written after the null object", func(entries map[string]*filer_pb.Entry) {
			entries[path] = nullObject(nil)
		}, latest, "data"},
		{"version of a key that has keys below it", func(entries map[string]*filer_pb.Entry) {
			entries[path] = &filer_pb.Entry{Name: object, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}
			entries[path+"/child"] = &filer_pb.Entry{Name: "child"}
		}, latest, "data"},
		{"null object written last", func(entries map[string]*filer_pb.Entry) {
			entries[path] = nullObject(map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")})
			entries[path+s3_constants.VersionsFolder].Extended = map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}
		}, "null", "null"},
		{"deleted after the null object was written", func(entries map[string]*filer_pb.Entry) {
			entries[path] = nullObject(nil)
			entries[path+s3_constants.VersionsFolder+"/v_"+latest].Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
		}, "", ""},
	} {
		for _, request := range []string{"CopyObject", "UploadPartCopy", "CopyObject onto itself"} {
			t.Run(request+"/"+tc.name, func(t *testing.T) {
				util_http.InitGlobalHttpClient()
				filer := &copyACLFiler{ambiguousPutFiler: &ambiguousPutFiler{volume: startFakeVolumeServer(t), apply: true, entries: map[string]*filer_pb.Entry{}}}
				s3a := newPutTestServer(t, startFakeFiler(t, filer))
				s3a.iam = &IdentityAccessManagement{}
				s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
				s3a.bucketConfigCache.Set(src, &BucketConfig{Name: src, Versioning: s3_constants.VersioningSuspended, Ownership: s3_constants.OwnershipObjectWriter})
				s3a.bucketConfigCache.Set(dst, &BucketConfig{Name: dst, Ownership: s3_constants.OwnershipObjectWriter})
				versionedCopyFixture(src, object, latest, filer)
				tc.arrange(filer.entries)

				bucket, handler, query := dst, s3a.CopyObjectHandler, ""
				switch request {
				case "UploadPartCopy":
					uploadID := s3a.generateUploadID(object)
					filer.entries["/buckets/"+dst+"/.uploads/"+uploadID] = &filer_pb.Entry{Name: uploadID, IsDirectory: true,
						Extended: map[string][]byte{s3_constants.ExtMultipartObjectKey: []byte(object)}}
					handler, query = s3a.CopyObjectPartHandler, "?partNumber=1&uploadId="+uploadID
				case "CopyObject onto itself":
					bucket = src
				}
				req := httptest.NewRequest(http.MethodPut, "/"+bucket+"/"+object+query, nil)
				req = mux.SetURLVars(req, map[string]string{"bucket": bucket, "object": object})
				req.Header.Set("X-Amz-Copy-Source", "/"+src+"/"+object)
				req.Header.Set(s3_constants.AmzUserMetaDirective, DirectiveReplace)
				rr := httptest.NewRecorder()
				handler(rr, req)

				if tc.want == "" {
					if rr.Code != http.StatusNotFound {
						t.Fatalf("status = %d, want 404; body: %s", rr.Code, rr.Body.String())
					}
					return
				}
				if rr.Code != http.StatusOK {
					t.Fatalf("status = %d; body: %s", rr.Code, rr.Body.String())
				}
				if got := rr.Header().Get("x-amz-copy-source-version-id"); got != tc.want {
					t.Errorf("copied version %q, want %q", got, tc.want)
				}
				if request == "UploadPartCopy" {
					if etag := fmt.Sprintf("%x", md5.Sum([]byte(tc.body))); !strings.Contains(rr.Body.String(), etag) {
						t.Errorf("the part is not a copy of %q, whose ETag is %s: %s", tc.body, etag, rr.Body.String())
					}
					return
				}
				filer.mu.Lock()
				defer filer.mu.Unlock()
				if got := string(filer.entries["/buckets/"+bucket+"/"+object].GetContent()); got != tc.body {
					t.Errorf("the copy holds %q, want %q", got, tc.body)
				}
			})
		}
	}
}
