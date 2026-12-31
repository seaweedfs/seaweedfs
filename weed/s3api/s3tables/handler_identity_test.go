package s3tables

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/assert"
)

// testIdentity/testIdentityAccount mirror the production identity shape used via reflection.
// Keep these field names in sync with getAccountID to avoid silent breaks.
type testIdentityAccount struct {
	Id string
}

type testIdentity struct {
	Name    string
	Account *testIdentityAccount
	Actions []string
	Claims  map[string]interface{}

	PrincipalArn string
}

func TestGetAccountIDPrefersClaimsOverAccountID(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: s3_constants.AccountAdminId},
		Claims: map[string]interface{}{
			"preferred_username": "alice",
			"sub":                "alice-sub",
		},
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	got := h.getAccountID(req)
	assert.Equal(t, "alice-sub", got, "expected sub claim to be used before preferred_username")
	assert.NotEqual(t, DefaultAccountID, got, "claims should override default handler account")
}

func TestGetAccountIDUsesSubWhenPreferredUsernameMissing(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: s3_constants.AccountAdminId},
		Claims: map[string]interface{}{
			"sub": "user-123",
		},
	}

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	got := h.getAccountID(req)
	assert.Equal(t, "user-123", got, "expected sub claim to be used when preferred_username missing")
	assert.NotEqual(t, DefaultAccountID, got, "claims should override default handler account")
}

func TestGetAccountIDFallsBackToHandlerDefaultAccount(t *testing.T) {
	h := NewS3TablesHandler()
	req := httptest.NewRequest(http.MethodGet, "/", nil)

	assert.Equal(t, DefaultAccountID, h.getAccountID(req), "expected handler default account to be returned when no identity is set")
}

func TestGetAccountIDIgnoresEmptyClaimValues(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: s3_constants.AccountAdminId},
		Claims: map[string]interface{}{
			"preferred_username": " ",
			"sub":                "user-123",
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	assert.Equal(t, "user-123", h.getAccountID(req), "expected whitespace preferred_username to be ignored")
}

func TestGetAccountIDFallsBackToIdentityName(t *testing.T) {
	h := NewS3TablesHandler()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityNameInContext(req.Context(), "arn:aws:sts::123456789012:assumed-role/S3UserRole/alice-session"))

	assert.Equal(t, "alice-session", h.getAccountID(req), "expected ARN session suffix to be extracted")
}

func TestGetAccountIDFallsBackToARNColonSegment(t *testing.T) {
	h := NewS3TablesHandler()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityNameInContext(req.Context(), "arn:aws:iam::123456789012:root"))

	assert.Equal(t, "root", h.getAccountID(req), "expected ARN colon segment to be returned as principal")
}

func TestGetAccountIDFallsBackToAmzAccountIdHeader(t *testing.T) {
	h := NewS3TablesHandler()
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set(s3_constants.AmzAccountId, "header-account")

	assert.Equal(t, "header-account", h.getAccountID(req), "expected header value to be used when no identity is present")
}

func TestGetAccountIDFallsBackToAccountID(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: "my-account-id"},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	assert.Equal(t, "my-account-id", h.getAccountID(req), "expected Account.Id to be returned when claims are missing")
}

func TestGetAccountIDNonAdminDoesNotInheritAdminAccount(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: s3_constants.AccountAdminId},
		Actions: []string{"Read", "List"},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))
	req = req.WithContext(s3_constants.SetIdentityNameInContext(req.Context(), "readonly"))

	assert.Equal(t, "readonly", h.getAccountID(req), "a non-admin identity must not inherit the shared admin account")
}

func TestGetAccountIDAdminActionKeepsAdminAccount(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: s3_constants.AccountAdminId},
		Actions: []string{s3_constants.ACTION_ADMIN},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))
	req = req.WithContext(s3_constants.SetIdentityNameInContext(req.Context(), "root"))

	assert.Equal(t, s3_constants.AccountAdminId, h.getAccountID(req), "an admin identity keeps the admin account as principal")
}

func TestDefaultAllowForOnlyAppliesWithoutResolvedIdentity(t *testing.T) {
	h := NewS3TablesHandler()
	h.SetDefaultAllow(true)

	noIdentity := httptest.NewRequest(http.MethodGet, "/", nil)
	assert.True(t, h.defaultAllowFor(noIdentity), "zero-config requests with no identity keep the open default")

	anon := httptest.NewRequest(http.MethodGet, "/", nil)
	anon = anon.WithContext(s3_constants.SetIdentityInContext(anon.Context(),
		&testIdentity{Name: s3_constants.AccountAnonymousId, Actions: []string{"Read:pub", "List:pub"}}))
	assert.False(t, h.defaultAllowFor(anon), "a resolved anonymous identity is scoped by its grant, not the open default")

	authed := httptest.NewRequest(http.MethodGet, "/", nil)
	authed = authed.WithContext(s3_constants.SetIdentityInContext(authed.Context(),
		&testIdentity{Name: "readonly", Account: &testIdentityAccount{Id: s3_constants.AccountAdminId}, Actions: []string{"Read"}}))
	assert.False(t, h.defaultAllowFor(authed), "an authenticated identity must not benefit from the open default")

	h.SetDefaultAllow(false)
	assert.False(t, h.defaultAllowFor(noIdentity), "default-allow disabled is never open")
}

func TestGetAccountIDNormalizesAccountIDARN(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Account: &testIdentityAccount{Id: "arn:aws:iam::123456789012:user/bob"},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	assert.Equal(t, "bob", h.getAccountID(req), "expected ARN account ID to be normalized to the suffix")
}

func TestGetAccountIDPrefersIssuerScopedUserID(t *testing.T) {
	h := NewS3TablesHandler()
	id := &testIdentity{
		Claims: map[string]interface{}{
			"aws:userid":         "issuerA-hash",
			"sub":                "alice-sub",
			"preferred_username": "alice",
		},
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req = req.WithContext(s3_constants.SetIdentityInContext(req.Context(), id))

	assert.Equal(t, "issuerA-hash", h.getAccountID(req), "aws:userid should win over a bare sub")
}

// A bucket policy naming the caller by ARN lets the request through.
func TestBucketPolicyNamingTheUserArnGrants(t *testing.T) {
	const arn = "arn:aws:iam::000000000000:user/bob"
	fs, m := startPolicyDenyManager(t)
	bucket := fs.Get(TablesPath, policyDenyBucket).Extended
	fs.Put(TablesPath, policyDenyBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucket[ExtendedKeyMetadata],
		ExtendedKeyPolicy:      []byte(`{"Statement":[{"Effect":"Allow","Principal":{"AWS":"` + arn + `"},"Action":"s3tables:*","Resource":"*"}]}`),
	})

	req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"tableBucketARN":"`+policyDenyBucketARN(t)+`"}`))
	req.Header.Set("X-Amz-Target", "S3Tables.ListNamespaces")
	ctx := s3_constants.SetIdentityNameInContext(req.Context(), "bob")
	ctx = s3_constants.SetIdentityInContext(ctx, &testIdentity{Name: "bob", PrincipalArn: arn})
	w := httptest.NewRecorder()
	m.handler.HandleRequest(w, req.WithContext(ctx), NewManagerClient(fs.Client))

	assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
}

// A bucket policy naming a role lets the sessions of the role through.
func TestBucketPolicyNamingTheRoleOfASessionGrants(t *testing.T) {
	const role = "arn:aws:iam::000000000000:role/app"
	fs, m := startPolicyDenyManager(t)
	bucket := fs.Get(TablesPath, policyDenyBucket).Extended
	fs.Put(TablesPath, policyDenyBucket, map[string][]byte{
		ExtendedKeyTableBucket: []byte("{}"),
		ExtendedKeyMetadata:    bucket[ExtendedKeyMetadata],
		ExtendedKeyPolicy:      []byte(`{"Statement":[{"Effect":"Allow","Principal":{"AWS":"` + role + `"},"Action":"s3tables:*","Resource":"*"}]}`),
	})
	for _, tc := range []struct {
		owners interface{}
		want   int
	}{
		{[]string{"arn:aws:iam:::role/app", role}, http.StatusOK},
		{[]string{"arn:aws:iam::000000000000:user/app"}, http.StatusNotFound}, // does not tell that the bucket is there
		{nil, http.StatusNotFound},
	} {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"tableBucketARN":"`+policyDenyBucketARN(t)+`"}`))
		req.Header.Set("X-Amz-Target", "S3Tables.ListNamespaces")
		ctx := s3_constants.SetIdentityNameInContext(req.Context(), "session-id")
		ctx = s3_constants.SetIdentityInContext(ctx, &testIdentity{Name: "session-id", PrincipalArn: "arn:aws:sts::000000000000:assumed-role/app/session",
			Claims: map[string]interface{}{s3_constants.SessionOwnersClaim: tc.owners}})
		w := httptest.NewRecorder()
		m.handler.HandleRequest(w, req.WithContext(ctx), NewManagerClient(fs.Client))
		assert.Equal(t, tc.want, w.Code, "%v: %s", tc.owners, w.Body.String())
	}
}
