package s3vectors

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// These tests pin how a vector request reads its bucket: the answers a
// missing, damaged or foreign bucket entry gives, and the catalog's own
// rules the read still honours.

// startReadBucket creates vec-bucket and returns its filer entry location.
func startReadBucket(t *testing.T) (*s3tablestest.MemFiler, *Server, string, string) {
	t.Helper()
	fs := s3tablestest.Start(t)
	s := NewServer(s3tables.NewManagerClient(fs.Client), allowAllAuth{}, newFakeVectors(0))
	if w := postJSONAs(t, "", s.handleCreateVectorBucket, &CreateVectorBucketRequest{VectorBucketName: "vec-bucket"}); w.Code != http.StatusOK {
		t.Fatalf("create bucket: %d %s", w.Code, w.Body.String())
	}
	dir, name := splitEntryPath(s3tables.GetTableBucketPath("vec-bucket"))
	return fs, s, dir, name
}

// editBucket rewrites the bucket entry's attributes.
func editBucket(fs *s3tablestest.MemFiler, dir, name string, edit func(ext map[string][]byte)) {
	ext := fs.Get(dir, name).Extended
	edit(ext)
	fs.Put(dir, name, ext)
}

func setBucketMetadata(t *testing.T, key string, value interface{}) func(ext map[string][]byte) {
	return func(ext map[string][]byte) {
		var meta map[string]interface{}
		if err := json.Unmarshal(ext[s3tables.ExtendedKeyMetadata], &meta); err != nil {
			t.Fatalf("decode bucket metadata: %v", err)
		}
		meta[key] = value
		data, err := json.Marshal(meta)
		if err != nil {
			t.Fatal(err)
		}
		ext[s3tables.ExtendedKeyMetadata] = data
	}
}

const (
	catalogDenyGetBucket  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:GetTableBucket","Resource":"*"}]}`
	catalogAllowGetBucket = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTableBucket","Resource":"*"}]}`
)

func TestVectorBucketReadAnswers(t *testing.T) {
	for _, tc := range []struct {
		name     string
		bucket   string
		edit     func(t *testing.T) func(ext map[string][]byte)
		identity string
		want     int
		wantType string
	}{
		{name: "intact", want: http.StatusOK},
		{name: "absent", bucket: "nope", want: http.StatusNotFound, wantType: "NotFoundException"},
		{name: "no metadata", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) { delete(ext, s3tables.ExtendedKeyMetadata) }
		}, want: http.StatusNotFound, wantType: "NotFoundException"},
		{name: "damaged metadata", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) { ext[s3tables.ExtendedKeyMetadata] = []byte("{bad") }
		}, want: http.StatusInternalServerError, wantType: "InternalFailure"},
		// The catalog's record check reads no bucket marker.
		{name: "no bucket marker", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) { delete(ext, s3tables.ExtendedKeyTableBucket) }
		}, want: http.StatusOK},
		{name: "damaged tags", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) { ext[s3tables.ExtendedKeyTags] = []byte("{bad") }
		}, want: http.StatusInternalServerError, wantType: "InternalFailure"},
		{name: "damaged tags under a catalog policy", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) {
				ext[s3tables.ExtendedKeyTags] = []byte("{bad")
				ext[s3tables.ExtendedKeyPolicy] = []byte(catalogAllowGetBucket)
			}
		}, want: http.StatusInternalServerError, wantType: "InternalFailure"},
		// The record is read through the catalog's GetTableBucket, so a deny
		// of that action in the shared policy slot hides the bucket.
		{name: "catalog deny of GetTableBucket", edit: func(t *testing.T) func(map[string][]byte) {
			return func(ext map[string][]byte) { ext[s3tables.ExtendedKeyPolicy] = []byte(catalogDenyGetBucket) }
		}, want: http.StatusNotFound, wantType: "NotFoundException"},
		// The permission check comes before the format check, so a caller
		// that may not read the bucket does not learn it is no vector bucket.
		{name: "iceberg bucket", edit: func(t *testing.T) func(map[string][]byte) {
			return setBucketMetadata(t, "format", s3tables.FormatIceberg)
		}, want: http.StatusNotFound, wantType: "NotFoundException"},
		{name: "iceberg bucket, foreign caller", edit: func(t *testing.T) func(map[string][]byte) {
			return setBucketMetadata(t, "format", s3tables.FormatIceberg)
		}, identity: "stranger", want: http.StatusForbidden, wantType: "AccessDeniedException"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, s, dir, name := startReadBucket(t)
			if tc.edit != nil {
				editBucket(fs, dir, name, tc.edit(t))
			}
			bucket := tc.bucket
			if bucket == "" {
				bucket = "vec-bucket"
			}
			w := postJSONAs(t, tc.identity, s.handleGetVectorBucket, &GetVectorBucketRequest{VectorBucketName: bucket})
			if w.Code != tc.want {
				t.Fatalf("GetVectorBucket = %d %s, want %d", w.Code, w.Body.String(), tc.want)
			}
			if tc.wantType != "" {
				var body struct {
					Type string `json:"__type"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil || body.Type != tc.wantType {
					t.Fatalf("GetVectorBucket error = %s, want %s", w.Body.String(), tc.wantType)
				}
			}
		})
	}
}

// The policy GetVectorBucketPolicy returns is the bucket's s3vectors policy:
// the dedicated key, else a shared-slot document naming vector actions, and
// none for a bucket without either.
func TestGetVectorBucketPolicyAnswers(t *testing.T) {
	const vectorPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3vectors:GetVectorBucketPolicy","Resource":"*"}]}`
	for _, tc := range []struct {
		name string
		edit func(ext map[string][]byte)
		want int
		body string
	}{
		{"none", func(map[string][]byte) {}, http.StatusNotFound, ""},
		{"dedicated key", func(ext map[string][]byte) { ext[vectorPolicyKey] = []byte(vectorPolicy) }, http.StatusOK, vectorPolicy},
		{"legacy shared slot", func(ext map[string][]byte) { ext[s3tables.ExtendedKeyPolicy] = []byte(vectorPolicy) }, http.StatusOK, vectorPolicy},
		{"catalog-only shared slot", func(ext map[string][]byte) { ext[s3tables.ExtendedKeyPolicy] = []byte(catalogAllowGetBucket) }, http.StatusNotFound, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, s, dir, name := startReadBucket(t)
			editBucket(fs, dir, name, tc.edit)
			w := postJSONAs(t, "", s.handleGetVectorBucketPolicy, &GetVectorBucketPolicyRequest{VectorBucketName: "vec-bucket"})
			if w.Code != tc.want {
				t.Fatalf("GetVectorBucketPolicy = %d %s, want %d", w.Code, w.Body.String(), tc.want)
			}
			if tc.body == "" {
				return
			}
			var resp GetVectorBucketPolicyResponse
			if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || resp.Policy != tc.body {
				t.Fatalf("GetVectorBucketPolicy = %s, want policy %s", w.Body.String(), tc.body)
			}
		})
	}
}
