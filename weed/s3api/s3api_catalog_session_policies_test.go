package s3api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

// namespaceLists are the requests that list the namespaces of the test bucket.
type namespaceLists struct {
	s3a      *S3ApiServer
	manager  *integration.IAMManager
	handlers map[string]http.Handler
}

var namespaceListPaths = map[string]string{
	"s3tables": "/namespaces/" + rowsTestBucketPath,
	"iceberg":  "/v1/" + rowsTestBucket + "/namespaces",
	"lance":    "/v1/namespace/" + rowsTestBucket + "/list",
}

func newNamespaceLists(t *testing.T) *namespaceLists {
	t.Helper()
	s3a, router, _ := newRowsTestServerOnFiler(t)
	manager := newTestSTSIntegrationManager(t)
	s3a.iam.SetIAMIntegration(NewS3IAMIntegration(manager, ""))
	icebergRouter, lanceRouter := mux.NewRouter().SkipClean(true), mux.NewRouter().SkipClean(true)
	icebergServer := iceberg.NewServer(s3a, s3a)
	icebergServer.SetCredentialValidator(s3a)
	icebergServer.RegisterRoutes(icebergRouter)
	lanceServer := lance.NewServer(s3a, s3a)
	lanceServer.SetCredentialValidator(s3a)
	lanceServer.RegisterRoutes(lanceRouter)
	return &namespaceLists{s3a, manager, map[string]http.Handler{"s3tables": router, "iceberg": icebergRouter, "lance": lanceRouter}}
}

// session returns a web identity session of the owner of the test bucket.
func (l *namespaceLists) session(t *testing.T, role *integration.RoleDefinition, sessionPolicy string) *credentials.Credentials {
	t.Helper()
	require.NoError(t, l.manager.CreateRole(context.Background(), "", "engineer", role))
	issued, _, err := NewSTSHandlers(l.manager.GetSTSService(), l.s3a.iam).prepareSTSCredentials(context.Background(),
		"arn:aws:iam::"+defaultAccountID+":role/engineer", "", "job", nil, sessionPolicy, func(claims *sts.STSSessionClaims) {
			claims.WithParentUser("owner").WithPolicies(nil)
		})
	require.NoError(t, err)
	return credentials.NewStaticCredentials(issued.AccessKeyId, issued.SecretAccessKey, issued.SessionToken)
}

func (l *namespaceLists) serve(t *testing.T, api string, creds *credentials.Credentials, inQuery bool) (int, string) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://localhost:8333"+namespaceListPaths[api], nil)
	var err error
	if inQuery {
		r.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
		_, err = v4.NewSigner(creds).Presign(r, nil, "s3tables", rowsTestRegion, time.Hour, time.Now())
		r.RequestURI = r.URL.RequestURI()
	} else {
		_, err = v4.NewSigner(creds).Sign(r, nil, "s3tables", rowsTestRegion, time.Now())
	}
	require.NoError(t, err)
	return l.answer(api, r)
}

func (l *namespaceLists) answer(api string, r *http.Request) (int, string) {
	rr := httptest.NewRecorder()
	l.handlers[api].ServeHTTP(rr, r)
	return rr.Code, rr.Body.String()
}

// The catalogs decide a request of a session by the policies of its role and its session
// policy, as the S3 Tables API does.
func TestCatalogsApplySessionPolicies(t *testing.T) {
	const denyList = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3tables:ListNamespaces","Resource":"*"}]}`
	allow := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"` + action + `","Resource":"*"}]}`
	}
	for name, tt := range map[string]struct {
		role          *integration.RoleDefinition
		sessionPolicy string
		listed        bool
	}{
		"no limits":                       {&integration.RoleDefinition{}, "", true},
		"attached policy of the role":     {&integration.RoleDefinition{AttachedPolicies: []string{"deny-list"}}, "", false},
		"inline policy of the role":       {&integration.RoleDefinition{InlinePolicies: map[string]*policy.PolicyDocument{"deny": denyListDocument()}}, "", false},
		"session policy with the action":  {&integration.RoleDefinition{}, allow("s3tables:*"), true},
		"session policy without s3tables": {&integration.RoleDefinition{}, allow("s3:*"), false},
	} {
		t.Run(name, func(t *testing.T) {
			lists := newNamespaceLists(t)
			require.NoError(t, lists.s3a.iam.PutPolicy("deny-list", denyList))
			session := lists.session(t, tt.role, tt.sessionPolicy)
			for api := range namespaceListPaths {
				for _, inQuery := range []bool{false, true} {
					code, body := lists.serve(t, api, session, inQuery)
					if tt.listed {
						require.Equal(t, http.StatusOK, code, "%s in query %t: %s", api, inQuery, body)
					} else {
						require.Equal(t, http.StatusNotFound, code, "%s in query %t: %s", api, inQuery, body)
					}
				}
			}
		})
	}
}

func denyListDocument() *policy.PolicyDocument {
	return &policy.PolicyDocument{Version: "2012-10-17", Statement: []policy.Statement{
		{Effect: "Deny", Action: []string{"s3tables:ListNamespaces"}, Resource: []string{"*"}},
	}}
}

// A condition on the signature is decided by the one that the caller sent to the catalog.
func TestCatalogsKnowTheSignature(t *testing.T) {
	deny := func(condition string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3tables:ListNamespaces","Resource":"*","Condition":` + condition + `}]}`
	}
	for name, tt := range map[string]struct {
		condition       string
		header, inQuery int
	}{
		"version":      {`{"StringNotEquals":{"s3:signatureversion":"AWS4-HMAC-SHA256"}}`, http.StatusOK, http.StatusOK},
		"in the query": {`{"StringEquals":{"s3:authType":"REST-QUERY-STRING"}}`, http.StatusOK, http.StatusNotFound},
		"age":          {`{"NumericGreaterThanEquals":{"s3:signatureAge":"0"}}`, http.StatusOK, http.StatusNotFound},
		"content hash": {`{"StringEquals":{"s3:x-amz-content-sha256":"UNSIGNED-PAYLOAD"}}`, http.StatusOK, http.StatusNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			lists := newNamespaceLists(t)
			require.NoError(t, lists.s3a.iam.PutPolicy("deny-list", deny(tt.condition)))
			session := lists.session(t, &integration.RoleDefinition{AttachedPolicies: []string{"deny-list"}}, "")
			for api := range namespaceListPaths {
				code, body := lists.serve(t, api, session, false)
				require.Equal(t, tt.header, code, "%s in header: %s", api, body)
				code, body = lists.serve(t, api, session, true)
				require.Equal(t, tt.inQuery, code, "%s in query: %s", api, body)
			}
		})
	}
}

// A session token next to a credential that stands for itself does not count.
func TestCatalogsLeaveOutUnusedSessionToken(t *testing.T) {
	lists := newNamespaceLists(t)
	addRowsIdentity(lists.s3a, "owner")
	for api := range namespaceListPaths {
		code, body := lists.serve(t, api, credentials.NewStaticCredentials("owner", "owner-secret", "not-a-session"), false)
		require.Equal(t, http.StatusOK, code, "%s: %s", api, body)
	}

	r := httptest.NewRequest(http.MethodGet, "http://localhost:8333"+namespaceListPaths["lance"], nil)
	r.Header.Set("x-api-key", "owner:owner-secret")
	r.Header.Set("X-Amz-Security-Token", "not-a-session")
	code, body := lists.answer("lance", r)
	require.Equal(t, http.StatusOK, code, body)

	form := "grant_type=client_credentials&client_id=owner&client_secret=owner-secret"
	r = httptest.NewRequest(http.MethodPost, "http://localhost:8181/v1/oauth/tokens", strings.NewReader(form))
	r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	code, body = lists.answer("iceberg", r)
	require.Equal(t, http.StatusOK, code, body)
	var token struct {
		AccessToken string `json:"access_token"`
	}
	require.NoError(t, json.Unmarshal([]byte(body), &token))
	r = httptest.NewRequest(http.MethodGet, "http://localhost:8181"+namespaceListPaths["iceberg"], nil)
	r.Header.Set("Authorization", "Bearer "+token.AccessToken)
	r.Header.Set("X-Amz-Security-Token", "not-a-session")
	code, body = lists.answer("iceberg", r)
	require.Equal(t, http.StatusOK, code, body)

	lists.s3a.iam.m.Lock()
	lists.s3a.iam.isAuthEnabled = false
	lists.s3a.iam.m.Unlock()
	for api := range namespaceListPaths {
		code, body := lists.serve(t, api, credentials.NewStaticCredentials("anyone", "any-secret", "not-a-session"), false)
		require.Equal(t, http.StatusOK, code, "%s without authentication: %s", api, body)
	}
}

// The signature fields of a request that a token or a key authenticates do not count,
// nobody has checked them.
func TestCatalogsLeaveOutUncheckedSignature(t *testing.T) {
	lists := newNamespaceLists(t)
	addRowsIdentity(lists.s3a, "owner")
	require.NoError(t, lists.s3a.iam.PutPolicy("deny-signed", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3tables:ListNamespaces","Resource":"*",
		"Condition":{"StringLike":{"s3:signatureversion":"AWS*"}}}]}`))
	lists.s3a.iam.nameToIdentity["owner"].PolicyNames = []string{"deny-signed"}
	for api := range namespaceListPaths {
		code, body := lists.serve(t, api, credentials.NewStaticCredentials("owner", "owner-secret", ""), false)
		require.Equal(t, http.StatusNotFound, code, "%s signed: %s", api, body)
	}

	form := "grant_type=client_credentials&client_id=owner&client_secret=owner-secret"
	bearer := map[string]string{}
	for api, path := range map[string]string{"iceberg": "/v1/oauth/tokens", "lance": "/oauth/token"} {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8181"+path, strings.NewReader(form))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		code, body := lists.answer(api, r)
		require.Equal(t, http.StatusOK, code, body)
		var token struct {
			AccessToken string `json:"access_token"`
		}
		require.NoError(t, json.Unmarshal([]byte(body), &token))
		bearer[api] = "Bearer " + token.AccessToken
	}

	for _, query := range []string{"X-Amz-Credential=unused&X-Amz-Date=" + time.Now().UTC().Format("20060102T150405Z"), "AWSAccessKeyId=unused"} {
		for name, tt := range map[string]struct{ api, header, value string }{
			"iceberg token": {"iceberg", "Authorization", bearer["iceberg"]},
			"lance token":   {"lance", "Authorization", bearer["lance"]},
			"lance key":     {"lance", "x-api-key", "owner:owner-secret"},
		} {
			r := httptest.NewRequest(http.MethodGet, "http://localhost:8333"+namespaceListPaths[tt.api]+"?"+query, nil)
			r.Header.Set(tt.header, tt.value)
			code, body := lists.answer(tt.api, r)
			require.Equal(t, http.StatusOK, code, "%s with %s: %s", name, query, body)
		}
	}
}

// The credentials that a catalog hands out with a table write only if the session may commit.
func TestCatalogCredentialsGoByTheSession(t *testing.T) {
	for actions, readOnly := range map[string]bool{`"s3tables:*"`: false, `"s3tables:GetTable"`: true} {
		t.Run(actions, func(t *testing.T) {
			lists := newNamespaceLists(t)
			vendor := &recordingIcebergVendor{}
			server := iceberg.NewServer(lists.s3a, lists.s3a)
			server.SetS3Endpoint("http://localhost:8333")
			server.SetCredentialVendor(vendor)
			router := mux.NewRouter().SkipClean(true)
			server.RegisterRoutes(router)
			session := lists.session(t, &integration.RoleDefinition{}, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":`+actions+`,"Resource":"*"}]}`)

			r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", nil)
			r.Header.Set(s3_constants.IcebergAccessDelegation, "vended-credentials")
			_, err := v4.NewSigner(session).Sign(r, nil, "s3tables", rowsTestRegion, time.Now())
			require.NoError(t, err)
			rr := httptest.NewRecorder()
			router.ServeHTTP(rr, r)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
			require.Equal(t, []bool{readOnly}, vendor.readOnly)
		})
	}
}
