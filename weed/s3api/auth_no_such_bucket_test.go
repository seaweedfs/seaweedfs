package s3api

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A denied request on a bucket that does not exist answers 404 NoSuchBucket, as
// AWS S3 does, when the caller authenticated as an identity; a malformed name
// answers 400 InvalidBucketName (auth_invalid_bucket_name_test.go). Everything
// else, including every anonymous request, is unchanged.

const (
	rdAccessKey = "RDTENANTKEY000000001"
	rdSecretKey = "rd-tenant-secret-for-tests-only"
	rdOwnBucket = "own-bucket"     // the tenant may read this one
	rdForeign   = "foreign-bucket" // exists, someone else's
	rdMissing   = "missing-bucket" // does not exist
)

// refineFixture is an IAM with one tenant identity allowed to read rdOwnBucket only, an anonymous identity
// with no rights, and a bucketMissing that knows rdOwnBucket and rdForeign exist and counts its calls.
type refineFixture struct {
	iam     *IdentityAccessManagement
	mu      sync.Mutex
	lookups []string
}

func newRefineFixture(t *testing.T) *refineFixture {
	t.Helper()
	iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
	require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
		Identities: []*iam_pb.Identity{
			{Name: "admin", Actions: []string{"Admin"},
				Credentials: []*iam_pb.Credential{{AccessKey: "RDADMINKEY0000000001", SecretKey: "rd-admin-secret"}}},
			{Name: "tenant", Actions: []string{"Read:" + rdOwnBucket, "List:" + rdOwnBucket},
				Credentials: []*iam_pb.Credential{{AccessKey: rdAccessKey, SecretKey: rdSecretKey}}},
			{Name: "cert-tenant", Actions: []string{"Read:" + rdOwnBucket},
				Certificates: []*iam_pb.CertificateMatch{{SubjectCn: "rd-cert-tenant"}}},
			{Name: s3_constants.AccountAnonymousId}, // a configured anonymous identity with no actions
		},
	}))
	f := &refineFixture{iam: iam}
	iam.bucketMissing = func(bucket string) bool {
		f.mu.Lock()
		f.lookups = append(f.lookups, bucket)
		f.mu.Unlock()
		return bucket != rdOwnBucket && bucket != rdForeign
	}
	return f
}

// serve runs the request through iam.Auth (the wrapper every S3 object and bucket route uses) and returns the
// status and the S3 error code; ran says whether the handler was reached.
func (f *refineFixture) serve(t *testing.T, r *http.Request, action Action) (status int, ran bool) {
	t.Helper()
	rec := httptest.NewRecorder()
	f.iam.Auth(func(w http.ResponseWriter, r *http.Request) { ran = true; w.WriteHeader(http.StatusOK) }, action).ServeHTTP(rec, r)
	return rec.Code, ran
}

func rdRequest(t *testing.T, method, bucket, object string, sign bool) *http.Request {
	t.Helper()
	urlStr := fmt.Sprintf("http://127.0.0.1:8333/%s", bucket)
	if object != "" {
		urlStr += "/" + object
	}
	req := mustNewRequest(method, urlStr, 0, nil, t)
	if sign {
		require.NoError(t, signRequestV4(req, rdAccessKey, rdSecretKey))
	}
	vars := map[string]string{"bucket": bucket}
	if object != "" {
		vars["object"] = object
	}
	return mux.SetURLVars(req, vars)
}

func TestRefineDenialThroughAuth(t *testing.T) {
	f := newRefineFixture(t)
	require.True(t, f.iam.isEnabled())

	// positive control: the tenant's own bucket is allowed, unchanged, and costs no lookup
	code, ran := f.serve(t, rdRequest(t, http.MethodGet, rdOwnBucket, "ns/t/data/a.parquet", true), s3_constants.ACTION_READ)
	assert.True(t, ran)
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, f.lookups, "an allowed request never looks a bucket up")

	// same shape, two answers: someone else's existing bucket stays 403, a missing one becomes 404
	code, ran = f.serve(t, rdRequest(t, http.MethodGet, rdForeign, "ns/t/data/a.parquet", true), s3_constants.ACTION_READ)
	assert.False(t, ran)
	assert.Equal(t, http.StatusForbidden, code, "an existing bucket of another tenant stays AccessDenied")
	code, _ = f.serve(t, rdRequest(t, http.MethodGet, rdMissing, "ns/t/data/a.parquet", true), s3_constants.ACTION_READ)
	assert.Equal(t, http.StatusNotFound, code, "a missing bucket answers NoSuchBucket to a signed caller")
	code, _ = f.serve(t, rdRequest(t, http.MethodPut, rdMissing, "x.parquet", true), s3_constants.ACTION_WRITE)
	assert.Equal(t, http.StatusNotFound, code, "PutObject into a missing bucket answers NoSuchBucket")
	assert.Equal(t, []string{rdForeign, rdMissing, rdMissing}, f.lookups)

	// a signed PUT whose body is streamed unsigned (what botocore sends for a plain put_object) is a signed caller too
	f.lookups = nil
	r := rdRequest(t, http.MethodPut, rdMissing, "x.parquet", false)
	r.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
	require.NoError(t, signRequestV4(r, rdAccessKey, rdSecretKey))
	require.Equal(t, "STREAMING-UNSIGNED-PAYLOAD-TRAILER", r.Header.Get("x-amz-content-sha256"), "the signer kept the streaming header")
	require.Equal(t, authTypeStreamingUnsigned, getRequestAuthType(r))
	code, _ = f.serve(t, r, s3_constants.ACTION_WRITE)
	assert.Equal(t, http.StatusNotFound, code, "a signed streaming-unsigned PUT into a missing bucket answers NoSuchBucket")
	r = rdRequest(t, http.MethodPut, rdForeign, "x.parquet", false)
	r.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
	require.NoError(t, signRequestV4(r, rdAccessKey, rdSecretKey))
	code, _ = f.serve(t, r, s3_constants.ACTION_WRITE)
	assert.Equal(t, http.StatusForbidden, code, "the same shape on an existing foreign bucket stays AccessDenied")
	assert.Equal(t, []string{rdMissing, rdForeign}, f.lookups)

	// a refused CreateBucket (bucket-level PUT) keeps 403, as AWS answers it, and looks nothing up
	f.lookups = nil
	code, _ = f.serve(t, rdRequest(t, http.MethodPut, rdMissing, "", true), s3_constants.ACTION_ADMIN)
	assert.Equal(t, http.StatusForbidden, code)
	assert.Empty(t, f.lookups)

	// a malformed name answers 400 to a signed caller, without a lookup
	code, _ = f.serve(t, rdRequest(t, http.MethodGet, "Bad_Bucket", "k", true), s3_constants.ACTION_READ)
	assert.Equal(t, http.StatusBadRequest, code)
	assert.Empty(t, f.lookups)
}

func TestRefineDenialAnonymousLearnsNothing(t *testing.T) {
	f := newRefineFixture(t)
	// plain anonymous GET: 403 for a missing and an existing bucket alike, and no lookup
	missing, _ := f.serve(t, rdRequest(t, http.MethodGet, rdMissing, "k.parquet", false), s3_constants.ACTION_READ)
	foreign, _ := f.serve(t, rdRequest(t, http.MethodGet, rdForeign, "k.parquet", false), s3_constants.ACTION_READ)
	assert.Equal(t, http.StatusForbidden, missing)
	assert.Equal(t, missing, foreign)
	// an anonymous streaming-unsigned PUT (what botocore sends for a plain PUT) resolves to the anonymous identity
	// under another auth type: still 403 for both
	for _, b := range []string{rdMissing, rdForeign} {
		r := rdRequest(t, http.MethodPut, b, "k.parquet", false)
		r.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
		code, ran := f.serve(t, r, s3_constants.ACTION_WRITE)
		assert.False(t, ran)
		assert.Equal(t, http.StatusForbidden, code, b)
	}
	assert.Empty(t, f.lookups, "anonymous traffic never drives a bucket lookup")
}

// An unsigned DeleteObjects gets the same answer for an existing and a missing
// bucket, unless it may write to the bucket or delete one of its keys.
func TestAnonymousDeleteObjectsLearnsNothing(t *testing.T) {
	const publicTmp = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::warehouse/tmp/*"}]}`
	prefixes := []string{"Write:warehouse/tmp/*", "Write:missing/tmp/*"}
	for _, c := range []struct {
		name              string
		actions, keys     []string
		policy            string
		loadErr           s3err.ErrorCode
		existing, missing int
	}{
		{name: "no grant, no key", existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "no grant", actions: []string{"Read:downloads"}, keys: []string{"keep"}, existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "no grant, keys that name no object", keys: []string{"", "/", "../x"}, existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "another bucket", actions: []string{"Write:uploads"}, keys: []string{"keep"}, existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "prefix, key outside", actions: prefixes, keys: []string{"keep"}, existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "prefix, a key inside", actions: prefixes, keys: []string{"keep", "tmp/a"}, existing: http.StatusOK, missing: http.StatusNotFound},
		{name: "policy, key outside", keys: []string{"keep"}, policy: publicTmp, existing: http.StatusForbidden, missing: http.StatusForbidden},
		{name: "policy, a key inside", keys: []string{"keep", "tmp/a"}, policy: publicTmp, existing: http.StatusOK, missing: http.StatusForbidden},
		{name: "bucket, no key", actions: []string{"Write:warehouse"}, existing: http.StatusOK, missing: http.StatusForbidden},
		{name: "policy not loaded", keys: []string{"keep"}, policy: publicTmp, loadErr: s3err.ErrServiceUnavailable, existing: http.StatusServiceUnavailable, missing: http.StatusServiceUnavailable},
	} {
		t.Run(c.name, func(t *testing.T) {
			env := newDeleteChecksumTestEnv(t, false)
			env.seed("keep")
			env.seed("tmp/a")
			iam := &IdentityAccessManagement{hashes: make(map[string]*sync.Pool), hashCounters: make(map[string]*int32)}
			require.NoError(t, iam.loadS3ApiConfiguration(&iam_pb.S3ApiConfiguration{
				Identities: []*iam_pb.Identity{{Name: s3_constants.AccountAnonymousId, Actions: c.actions}},
			}))
			if c.policy != "" {
				iam.policyEngine = NewBucketPolicyEngine()
				require.NoError(t, iam.policyEngine.engine.SetBucketPolicy("warehouse", c.policy))
				iam.primeBucketForIAM = func(string) s3err.ErrorCode { return c.loadErr }
				env.s3a.policyEngine = iam.policyEngine
			}
			env.s3a.iam = iam

			for bucket, want := range map[string]int{"warehouse": c.existing, "missing": c.missing} {
				req := newDeleteChecksumRequest(t, "http://127.0.0.1:9000/"+bucket+"?delete", deleteObjectsBody(c.keys...))
				rec := httptest.NewRecorder()
				iam.Auth(env.s3a.DeleteMultipleObjectsHandler, s3_constants.ACTION_WRITE)(rec, mux.SetURLVars(req, map[string]string{"bucket": bucket}))
				assert.Equal(t, want, rec.Code, "%s: %s", bucket, rec.Body.String())
			}
			assert.True(t, env.exists("keep"))
			assert.Equal(t, !slices.Contains(c.keys, "tmp/a"), env.exists("tmp/a"), "only a key the caller may delete goes")
		})
	}
}

// A client certificate identity gets the same answers as a signed caller,
// whether or not the body is streamed unsigned.
func TestRefineDenialClientCertificate(t *testing.T) {
	f := newRefineFixture(t)
	for _, streaming := range []bool{false, true} {
		for b, want := range map[string]int{rdMissing: http.StatusNotFound, rdForeign: http.StatusForbidden} {
			r := rdRequest(t, http.MethodPut, b, "k.parquet", false)
			cert := clientCertificate("rd-cert-tenant", "")
			r.TLS = &tls.ConnectionState{PeerCertificates: []*x509.Certificate{cert}, VerifiedChains: [][]*x509.Certificate{{cert}}}
			if streaming {
				r.Header.Set("x-amz-content-sha256", "STREAMING-UNSIGNED-PAYLOAD-TRAILER")
			}
			identity, errCode := f.iam.AuthenticateRequest(r)
			require.Equal(t, s3err.ErrNone, errCode)
			require.Equal(t, "cert-tenant", identity.Name)
			code, ran := f.serve(t, r, s3_constants.ACTION_WRITE)
			assert.False(t, ran)
			assert.Equal(t, want, code, "streaming=%v bucket=%s", streaming, b)
		}
	}
}

// The unit rules, including the cases no wrapper test reaches.
func TestRefineDenialRules(t *testing.T) {
	f := newRefineFixture(t)
	tenant := &Identity{Name: "tenant"}
	req := func(bucket string) *http.Request {
		return mux.SetURLVars(httptest.NewRequest(http.MethodGet, "/", nil), map[string]string{"bucket": bucket})
	}
	anonymous := &Identity{Name: s3_constants.AccountAnonymousId, Account: &AccountAnonymous}
	cases := []struct {
		name     string
		bucket   string
		identity *Identity
		in, want s3err.ErrorCode
	}{
		{"space in the name", "bucket name", tenant, s3err.ErrAccessDenied, s3err.ErrInvalidBucketName},
		{"non-ASCII letter", "bücket", tenant, s3err.ErrAccessDenied, s3err.ErrInvalidBucketName},
		{"superscript digit", "b²cket", tenant, s3err.ErrAccessDenied, s3err.ErrInvalidBucketName},
		{"too short", "ab", tenant, s3err.ErrAccessDenied, s3err.ErrInvalidBucketName},
		{"missing", rdMissing, tenant, s3err.ErrAccessDenied, s3err.ErrNoSuchBucket},
		{"existing", rdForeign, tenant, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"anonymous identity, missing", rdMissing, anonymous, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"unnamed identity, missing", rdMissing, &Identity{}, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		// authentication failures and allowed requests are never refined, whatever the name
		{"authN failed (no identity), malformed name", "Bad_Bucket", nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"authN failed (no identity), missing", rdMissing, nil, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
		{"allowed", rdMissing, tenant, s3err.ErrNone, s3err.ErrNone},
		{"bad signature", rdMissing, nil, s3err.ErrSignatureDoesNotMatch, s3err.ErrSignatureDoesNotMatch},
		{"unknown key", "bad name", nil, s3err.ErrInvalidAccessKeyID, s3err.ErrInvalidAccessKeyID},
		{"no bucket in the request", "", tenant, s3err.ErrAccessDenied, s3err.ErrAccessDenied},
	}
	for _, c := range cases {
		assert.Equal(t, c.want, f.iam.refineDenialForBucketName(req(c.bucket), c.identity, c.in), c.name)
	}
	// a lookup that failed is "unknown", never "missing": the denial stays 403
	f.iam.bucketMissing = func(string) bool { return false }
	assert.Equal(t, s3err.ErrAccessDenied, f.iam.refineDenialForBucketName(req(rdMissing), tenant, s3err.ErrAccessDenied))
	// no lookup wired: every denial stays 403
	f.iam.bucketMissing = nil
	assert.Equal(t, s3err.ErrAccessDenied, f.iam.refineDenialForBucketName(req(rdMissing), tenant, s3err.ErrAccessDenied))
}

// A browser POST upload verifies its signature in the handler; a verified form
// denied on a missing bucket answers NoSuchBucket, a bad signature stays 403.
func TestPostPolicyDeniedNoSuchBucket(t *testing.T) {
	s3a := newPostAuthzServer(t)
	s3a.iam.bucketMissing = func(bucket string) bool { return bucket == "gone-bucket" }
	s3a.bucketRegistry.setMetadataCache(&BucketMetaData{Name: "other-bucket"})
	serve := func(r *http.Request) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		s3a.iam.AuthPostPolicy(s3a.PostPolicyBucketHandler, s3_constants.ACTION_WRITE).ServeHTTP(rec, r)
		return rec
	}
	rec := serve(signedPostForm(t, "gone-bucket", "k", postAuthzSecretKey))
	assert.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "NoSuchBucket")

	rec = serve(signedPostForm(t, "gone-bucket", "k", "not-the-secret"))
	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "SignatureDoesNotMatch")

	rec = serve(signedPostForm(t, "other-bucket", "k", postAuthzSecretKey))
	assert.Equal(t, http.StatusForbidden, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Body.String(), "AccessDenied")
}
