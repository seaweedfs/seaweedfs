package s3api

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRouting_BucketDefaultStorageClass(t *testing.T) {
	const bucket = "default-class-bucket"
	configFile := filepath.Join(t.TempDir(), "s3.json")
	require.NoError(t, os.WriteFile(configFile, []byte(`{
  "identities": [
    {"name":"writer","credentials":[{"accessKey":"WRITERKEY","secretKey":"writersecret"}],"actions":["Read:`+bucket+`","Write:`+bucket+`"]},
    {"name":"bucketadmin","credentials":[{"accessKey":"BUCKETADMINKEY","secretKey":"bucketadminsecret"}],"actions":["Admin:`+bucket+`"]}
  ]
}`), 0600))
	s3a := setupRoutingTestServer(t)
	s3a.iam = NewIdentityAccessManagementWithStore(&S3ApiServerOption{Config: configFile}, nil, "memory")
	require.True(t, s3a.iam.isEnabled())
	s3a.cb = &CircuitBreaker{s3a: s3a}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	router := mux.NewRouter()
	s3a.registerRouter(router)

	sendAs := func(accessKey, secretKey, method, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "http://localhost:8333/"+bucket+"?default-storage-class", strings.NewReader(body))
		creds := credentials.NewStaticCredentials(accessKey, secretKey, "")
		_, err := v4.NewSigner(creds).Sign(req, strings.NewReader(body), "s3", "us-east-1", time.Now())
		require.NoError(t, err)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, req)
		return rr
	}
	send := func(method, body string) *httptest.ResponseRecorder {
		return sendAs("BUCKETADMINKEY", "bucketadminsecret", method, body)
	}

	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket})
	rr := send(http.MethodGet, "")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<DefaultStorageClass>STANDARD</DefaultStorageClass>")

	s3a.bucketConfigCache.Set(bucket, &BucketConfig{Name: bucket, DefaultStorageClass: "INTELLIGENT_TIERING"})
	rr = send(http.MethodGet, "")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	assert.Contains(t, rr.Body.String(), "<DefaultStorageClassConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><DefaultStorageClass>INTELLIGENT_TIERING</DefaultStorageClass>")

	for _, tc := range []struct {
		body, code string
	}{
		{`<DefaultStorageClassConfiguration><DefaultStorageClass>GLACIER</DefaultStorageClass></DefaultStorageClassConfiguration>`, "InvalidStorageClass"},
		{`<DefaultStorageClassConfiguration></DefaultStorageClassConfiguration>`, "InvalidStorageClass"},
		{`<DefaultStorageClassConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><DefaultStorageClass>standard</DefaultStorageClass></DefaultStorageClassConfiguration>`, "InvalidStorageClass"},
		{`<DefaultStorageClassConfiguration><DefaultStorageClass>`, "MalformedXML"},
		{"", "MalformedXML"},
		{`<DefaultStorageClassConfiguration><DefaultStorageClass>STANDARD</DefaultStorageClass></DefaultStorageClassConfiguration><DefaultStorageClassConfiguration/>`, "MalformedXML"},
		{`<DefaultStorageClassConfiguration><DefaultStorageClass>STANDARD</DefaultStorageClass></DefaultStorageClassConfiguration>junk`, "MalformedXML"},
		{`<DefaultStorageClassConfiguration><DefaultStorageClass>STANDARD</DefaultStorageClass></DefaultStorageClassConfiguration>` + strings.Repeat(" ", maxDefaultStorageClassBodySize), "MalformedXML"},
	} {
		rr := send(http.MethodPut, tc.body)
		assert.Equal(t, http.StatusBadRequest, rr.Code, tc.body)
		assert.Contains(t, rr.Body.String(), "<Code>"+tc.code+"</Code>", tc.body)
	}

	rr = sendAs("WRITERKEY", "writersecret", http.MethodPut, `<DefaultStorageClassConfiguration><DefaultStorageClass>STANDARD</DefaultStorageClass></DefaultStorageClassConfiguration>`)
	assert.Equal(t, http.StatusForbidden, rr.Code, rr.Body.String())
	rr = sendAs("WRITERKEY", "writersecret", http.MethodGet, "")
	assert.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
}

func TestApplyBucketDefaultStorageClass(t *testing.T) {
	s3a := &S3ApiServer{bucketConfigCache: NewBucketConfigCache(time.Minute)}
	s3a.bucketConfigCache.Set("tiered", &BucketConfig{Name: "tiered", DefaultStorageClass: "INTELLIGENT_TIERING"})
	s3a.bucketConfigCache.Set("plain", &BucketConfig{Name: "plain"})

	metadata := map[string][]byte{}
	s3a.applyBucketDefaultStorageClass(http.Header{}, "tiered", metadata)
	assert.Equal(t, "INTELLIGENT_TIERING", string(metadata[s3_constants.AmzStorageClass]))

	explicit := http.Header{}
	explicit.Set(s3_constants.AmzStorageClass, "STANDARD_IA")
	metadata = map[string][]byte{s3_constants.AmzStorageClass: []byte("STANDARD_IA")}
	s3a.applyBucketDefaultStorageClass(explicit, "tiered", metadata)
	assert.Equal(t, "STANDARD_IA", string(metadata[s3_constants.AmzStorageClass]))

	metadata = map[string][]byte{}
	s3a.applyBucketDefaultStorageClass(http.Header{}, "plain", metadata)
	assert.NotContains(t, metadata, s3_constants.AmzStorageClass)

	s3a.bucketConfigCache.SetNegativeCache("missing")
	assert.Equal(t, s3err.ErrNoSuchBucket, s3a.applyBucketDefaultStorageClass(http.Header{}, "missing", map[string][]byte{}))
	assert.Equal(t, s3err.ErrNone, s3a.applyBucketDefaultStorageClass(explicit, "missing", map[string][]byte{}))
}

func TestBucketDefaultStorageClassPersists(t *testing.T) {
	s3a := &S3ApiServer{}
	ext := map[string][]byte{}
	require.NoError(t, applyBucketConfigToExtended(&BucketConfig{DefaultStorageClass: "INTELLIGENT_TIERING"}, ext))
	assert.Equal(t, "INTELLIGENT_TIERING", string(ext[s3_constants.ExtDefaultStorageClassKey]))
	assert.Equal(t, "INTELLIGENT_TIERING", s3a.newBucketConfigFromEntry("b", &filer_pb.Entry{Extended: ext}).DefaultStorageClass)

	require.NoError(t, applyBucketConfigToExtended(&BucketConfig{}, ext))
	assert.NotContains(t, ext, s3_constants.ExtDefaultStorageClassKey)
	assert.Empty(t, s3a.newBucketConfigFromEntry("b", &filer_pb.Entry{Extended: ext}).DefaultStorageClass)
}

func TestExtractZipMembersTakeBucketDefaultStorageClass(t *testing.T) {
	s3a, filerImpl := newExtractTestServer(t)
	s3a.bucketConfigCache.Set("b", &BucketConfig{Name: "b", DefaultStorageClass: "INTELLIGENT_TIERING"})

	body := makeZipArchive(t, map[string]string{"sub/": "", "sub/a.txt": "hello"})
	r := httptest.NewRequest(http.MethodPut, "/b/dir/archive.zip", bytes.NewReader(body))
	r.Header.Set(s3_constants.SeaweedFSExtract, "zip")
	rec := httptest.NewRecorder()
	s3a.extractZipObject(rec, r, "b", "dir/archive.zip", r.Body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	for _, p := range []string{"/buckets/b/dir/sub", "/buckets/b/dir/sub/a.txt"} {
		entry, ok := filerImpl.entries[p]
		require.True(t, ok, "missing %s; entries: %v", p, filerImpl.entries)
		assert.Equal(t, "INTELLIGENT_TIERING", string(entry.Extended[s3_constants.AmzStorageClass]), p)
	}
}
