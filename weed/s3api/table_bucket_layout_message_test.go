package s3api

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const layoutMessageBucket = "iceberg-tables"

func newLayoutMessageServer(t *testing.T, policy string) *S3ApiServer {
	t.Helper()
	s3a := &S3ApiServer{option: &S3ApiServerOption{BucketsPath: "/buckets"}, iam: &IdentityAccessManagement{}}
	if policy != "" {
		policyEngine := NewBucketPolicyEngine()
		require.NoError(t, policyEngine.engine.SetBucketPolicy(layoutMessageBucket, policy))
		s3a.policyEngine = policyEngine
	}
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: layoutMessageBucket, IsTableBucket: true})
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set(layoutMessageBucket, &BucketConfig{Name: layoutMessageBucket, Ownership: s3_constants.OwnershipObjectWriter})
	return s3a
}

func layoutMessageRequest(method, key, query string) *http.Request {
	req := httptest.NewRequest(method, "/"+layoutMessageBucket+"/"+key+query, strings.NewReader("x"))
	return mux.SetURLVars(req, map[string]string{"bucket": layoutMessageBucket, "object": key})
}

func layoutAnswer(t *testing.T, s3a *S3ApiServer, handler func(*S3ApiServer) http.HandlerFunc, req *http.Request) (int, s3err.RESTErrorResponse) {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(s3a)(rec, req)
	var resp s3err.RESTErrorResponse
	require.NoError(t, xml.Unmarshal(rec.Body.Bytes(), &resp), rec.Body.String())
	return rec.Code, resp
}

// A write the table bucket layout refuses says why (PUT, copy, multipart
// initiation), so a client that put a plain file in a table bucket learns
// where it belongs instead of reading a bare AccessDenied.
func TestTableBucketLayoutRefusalExplainsItself(t *testing.T) {
	s3a := newLayoutMessageServer(t, "")
	put := func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }
	code, resp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/notes.txt", ""))
	assert.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, "AccessDenied", resp.Code)
	assert.Equal(t, tableBucketLayoutMessage, resp.Message)

	cp := layoutMessageRequest(http.MethodPut, "ns/t/data/notes.txt", "")
	cp.Header.Set("X-Amz-Copy-Source", "/"+layoutMessageBucket+"/ns/t/data/part-00000.parquet")
	code, resp = layoutAnswer(t, s3a, func(s *S3ApiServer) http.HandlerFunc { return s.CopyObjectHandler }, cp)
	assert.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, tableBucketLayoutMessage, resp.Message, "CopyObject")

	code, resp = layoutAnswer(t, s3a, func(s *S3ApiServer) http.HandlerFunc { return s.NewMultipartUploadHandler },
		layoutMessageRequest(http.MethodPost, "ns/t/data/notes.txt", "?uploads"))
	assert.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, tableBucketLayoutMessage, resp.Message, "CreateMultipartUpload")
}

// The explanation says the bucket is a table bucket, so it goes only to a
// caller the bucket policy lets write there. Anyone else gets the policy's own
// bare refusal, the same as for a key the layout would accept.
func TestTableBucketLayoutRefusalIsBareWhenPolicyDenies(t *testing.T) {
	s3a := newLayoutMessageServer(t, `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Deny",
			"Principal": "*",
			"Action": ["s3:PutObject"],
			"Resource": ["arn:aws:s3:::`+layoutMessageBucket+`/*"]
		}]
	}`)
	put := func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }
	code, resp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/notes.txt", ""))
	require.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, "AccessDenied", resp.Code)
	assert.Equal(t, s3err.GetAPIError(s3err.ErrAccessDenied).Description, resp.Message)
	// positive control with the same key shape: a key the layout accepts,
	// refused by the same policy, answers exactly the same, so the refusal does
	// not tell a table bucket from any other
	validCode, validResp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/part-00000.parquet", ""))
	assert.Equal(t, validCode, code)
	assert.Equal(t, validResp.Code, resp.Code)
	assert.Equal(t, validResp.Message, resp.Message)
}

// A verification key the layout accepts but whose PUT is refused for its age or
// headers is not a layout refusal: it keeps the bare AccessDenied.
func TestTableBucketVerifyRefusalIsNotALayoutRefusal(t *testing.T) {
	s3a := newLayoutMessageServer(t, "")
	prev := volumeVerifyLookup
	volumeVerifyLookup = func(*S3ApiServer, string, string) (*filer_pb.Entry, error) { return nil, filer_pb.ErrNotFound }
	t.Cleanup(func() { volumeVerifyLookup = prev })
	stale := "verify_1000000000000_1" // a verification key, far outside the one-hour window
	code, resp := layoutAnswer(t, s3a, func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler },
		layoutMessageRequest(http.MethodPut, stale, ""))
	assert.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, "AccessDenied", resp.Code)
	assert.NotEqual(t, tableBucketLayoutMessage, resp.Message)
}

func newColdLayoutMessageServer(t *testing.T, policy string) (*S3ApiServer, *ambiguousPutFiler) {
	t.Helper()
	bucketEntry := &filer_pb.Entry{
		Name:        layoutMessageBucket,
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{},
		Extended: map[string][]byte{
			s3_constants.ExtAmzOwnerKey:     []byte("000000000000"),
			s3tables.ExtendedKeyTableBucket: []byte("{}"),
			BUCKET_POLICY_METADATA_KEY:      []byte(policy),
		},
	}
	filer := &ambiguousPutFiler{
		volume:  startFakeVolumeServer(t),
		entries: map[string]*filer_pb.Entry{"/buckets/" + layoutMessageBucket: bucketEntry},
	}
	s3a := newPostAutoCreateServer(t, filer)
	s3a.iam = &IdentityAccessManagement{}
	s3a.policyEngine = NewBucketPolicyEngine()
	s3a.bucketRegistry = NewBucketRegistry(s3a)
	return s3a, filer
}

// With authentication off nothing loads the bucket before the handler, so the
// refusal loads it itself: a stored Deny keeps the answer bare on the first
// request after a restart.
func TestTableBucketLayoutRefusalLoadsTheBucketPolicy(t *testing.T) {
	s3a, _ := newColdLayoutMessageServer(t, `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Deny",
			"Principal": "*",
			"Action": ["s3:PutObject"],
			"Resource": ["arn:aws:s3:::`+layoutMessageBucket+`/*"]
		}]
	}`)
	put := func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }
	code, resp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/notes.txt", ""))
	require.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, s3err.GetAPIError(s3err.ErrAccessDenied).Description, resp.Message)
}

// A Deny on the existing object's tags governs a layout-refused key the same
// as a layout-accepted one, so the explanation does not reach that caller.
func TestTableBucketLayoutRefusalAppliesExistingObjectTagDeny(t *testing.T) {
	s3a, filer := newColdLayoutMessageServer(t, `{
		"Version": "2012-10-17",
		"Statement": [{
			"Effect": "Deny",
			"Principal": "*",
			"Action": ["s3:PutObject"],
			"Resource": ["arn:aws:s3:::`+layoutMessageBucket+`/*"],
			"Condition": {"StringEquals": {"s3:ExistingObjectTag/team": "locked"}}
		}]
	}`)
	dir := "/buckets/" + layoutMessageBucket + "/ns/t/data"
	for _, name := range []string{"notes.txt", "part-00000.parquet"} {
		filer.entries[dir+"/"+name] = &filer_pb.Entry{
			Name:       name,
			Attributes: &filer_pb.FuseAttributes{},
			Extended:   map[string][]byte{s3_constants.AmzObjectTaggingPrefix + "team": []byte("locked")},
		}
	}
	put := func(s *S3ApiServer) http.HandlerFunc { return s.PutObjectHandler }
	code, resp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/notes.txt", ""))
	require.Equal(t, http.StatusForbidden, code)
	assert.Equal(t, s3err.GetAPIError(s3err.ErrAccessDenied).Description, resp.Message)
	validCode, validResp := layoutAnswer(t, s3a, put, layoutMessageRequest(http.MethodPut, "ns/t/data/part-00000.parquet", ""))
	assert.Equal(t, validCode, code)
	assert.Equal(t, validResp.Message, resp.Message)
}

// A form without a signature gets the same answer whatever the bucket holds.
func TestPostPolicyUnsignedFormLearnsNothing(t *testing.T) {
	const versionKey = "allowed/a.versions/v_null"
	post := func(s *S3ApiServer) http.HandlerFunc { return s.PostPolicyBucketHandler }
	unsigned := func(key string) *http.Request {
		body := "--b\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\n" + key + "\r\n" +
			"--b\r\nContent-Disposition: form-data; name=\"file\"; filename=\"x\"\r\n\r\nx\r\n--b--\r\n"
		req := httptest.NewRequest(http.MethodPost, "/"+postAuthzBucket, strings.NewReader(body))
		req.Header.Set("Content-Type", "multipart/form-data; boundary=b")
		return mux.SetURLVars(req, map[string]string{"bucket": postAuthzBucket})
	}
	for name, tc := range map[string]struct {
		key   string
		store func(*ambiguousPutFiler)
	}{
		"table bucket": {"allowed/x", func(filer *ambiguousPutFiler) {
			filer.entries["/buckets/"+postAuthzBucket].Extended[s3tables.ExtendedKeyTableBucket] = []byte("{}")
		}},
		"delete marker": {versionKey, func(filer *ambiguousPutFiler) {
			filer.entries["/buckets/"+postAuthzBucket+"/"+versionKey] = &filer_pb.Entry{
				Name:       "v_null",
				Attributes: &filer_pb.FuseAttributes{},
				Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null"), s3_constants.ExtDeleteMarkerKey: []byte("true")},
			}
		}},
	} {
		t.Run(name, func(t *testing.T) {
			plain, _ := newPostAclWriterServer(t)
			wantCode, want := layoutAnswer(t, plain, post, unsigned(tc.key))

			s3a, filer := newPostAclWriterServer(t)
			tc.store(filer)
			code, resp := layoutAnswer(t, s3a, post, unsigned(tc.key))
			assert.Equal(t, wantCode, code)
			assert.Equal(t, want.Code, resp.Code)

			code, resp = layoutAnswer(t, s3a, post, newSignedPostRequestFor(t, tc.key, postAclAccessKey, postAclSecretKey, nil))
			assert.Equal(t, http.StatusForbidden, code, "a writer is refused as before")
			assert.Equal(t, "AccessDenied", resp.Code)
		})
	}
}

// A malformed copy gets the same answer whatever kind of bucket its source names.
func TestMalformedCopyDoesNotTellTheSourceBucketType(t *testing.T) {
	for name, handler := range map[string]func(*S3ApiServer) http.HandlerFunc{
		"CopyObject":     func(s *S3ApiServer) http.HandlerFunc { return s.CopyObjectHandler },
		"UploadPartCopy": func(s *S3ApiServer) http.HandlerFunc { return s.CopyObjectPartHandler },
	} {
		t.Run(name, func(t *testing.T) {
			s3a := newLayoutMessageServer(t, "")
			s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: "dst"})
			s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: "plain"})
			copyFrom := func(source string) (int, s3err.RESTErrorResponse) {
				req := httptest.NewRequest(http.MethodPut, "/dst/k", nil)
				req.Header.Set("X-Amz-Copy-Source", source)
				return layoutAnswer(t, s3a, handler, mux.SetURLVars(req, map[string]string{"bucket": "dst", "object": "k"}))
			}
			wantCode, want := copyFrom("/plain/")
			code, resp := copyFrom("/" + layoutMessageBucket + "/")
			assert.Equal(t, wantCode, code)
			assert.Equal(t, want.Code, resp.Code)

			code, resp = copyFrom("/" + layoutMessageBucket + "/notes.txt")
			assert.Equal(t, http.StatusForbidden, code, "a reader of the source is refused as before")
			assert.Equal(t, "AccessDenied", resp.Code)
		})
	}
}
