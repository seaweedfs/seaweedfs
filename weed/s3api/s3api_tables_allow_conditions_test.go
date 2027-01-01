package s3api

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/stretchr/testify/require"
)

func tablesRequest(operation, body string) func(t *testing.T, creds *credentials.Credentials) *http.Request {
	return func(t *testing.T, creds *credentials.Credentials) *http.Request {
		return signedTablesRequest(t, creds, http.MethodPost, "/", body, "X-Amz-Target", "S3Tables."+operation)
	}
}

func signedTablesRequest(t *testing.T, creds *credentials.Credentials, method, target, body string, header ...string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
	for i := 0; i < len(header); i += 2 {
		r.Header.Set(header[i], header[i+1])
	}
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
	sum := sha256.Sum256([]byte(body))
	r.Header.Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
	_, err := v4.NewSigner(creds).Sign(r, strings.NewReader(body), "s3tables", rowsTestRegion, time.Now())
	require.NoError(t, err)
	return r
}

func restRequest(method, target, body string) func(t *testing.T, creds *credentials.Credentials) *http.Request {
	return func(t *testing.T, creds *credentials.Credentials) *http.Request {
		return signedTablesRequest(t, creds, method, target, body)
	}
}

// An Allow of a caller's IAM policies is decided on what the request has for its
// conditions, by every operation.
func TestTablesAllowIsDecidedOnTheRequest(t *testing.T) {
	const bucket = `"tableBucketARN":"arn:aws:s3tables:us-east-1:000000000000:bucket/` + rowsTestBucket + `"`
	rows := "/tables/rows?tableArn=" + rowsTestTableARN
	channel := "/tables/channel?tableArn=" + rowsTestTableARN
	requests := map[string]struct {
		api              string
		request          func(t *testing.T, creds *credentials.Credentials) *http.Request
		allowed, refused int
		// session is set where the policies of a role grant to a web identity session.
		session bool
	}{
		"CreateTableBucket":                      {"s3tables", restRequest(http.MethodPut, "/buckets", `{"name":"another-bucket"}`), http.StatusOK, http.StatusForbidden, true},
		"PutRows":                                {"s3tables", restRequest(http.MethodPost, rows, `{"id":1}`), http.StatusBadRequest, http.StatusForbidden, true},
		"PutRows, no table":                      {"s3tables", restRequest(http.MethodPost, rows+"-none", `{"id":1}`), http.StatusNotFound, http.StatusForbidden, true},
		"GetChannel":                             {"s3tables", restRequest(http.MethodGet, channel, ""), http.StatusNotFound, http.StatusForbidden, true},
		"GetChannel, no table":                   {"s3tables", restRequest(http.MethodGet, channel+"-none", ""), http.StatusNotFound, http.StatusForbidden, true},
		"ListNamespaces":                         {"s3tables", tablesRequest("ListNamespaces", `{`+bucket+`}`), http.StatusOK, http.StatusNotFound, false},
		"ListTables":                             {"s3tables", tablesRequest("ListTables", `{`+bucket+`,"namespace":["ns"]}`), http.StatusOK, http.StatusForbidden, false},
		"CreateTable, no namespace":              {"s3tables", tablesRequest("CreateTable", `{`+bucket+`,"namespace":["none"],"name":"t","format":"ICEBERG"}`), http.StatusNotFound, http.StatusForbidden, false},
		"PutTableBucketPolicy":                   {"s3tables", tablesRequest("PutTableBucketPolicy", `{`+bucket+`,"resourcePolicy":"{\"Version\":\"2012-10-17\",\"Statement\":[]}"}`), http.StatusOK, http.StatusForbidden, false},
		"GetTableBucketMaintenanceConfiguration": {"s3tables", tablesRequest("GetTableBucketMaintenanceConfiguration", `{`+bucket+`}`), http.StatusOK, http.StatusForbidden, false},
		"Iceberg namespaces":                     {"iceberg", restRequest(http.MethodGet, "/v1/"+rowsTestBucket+"/namespaces", ""), http.StatusOK, http.StatusNotFound, false},
		"Lance namespaces":                       {"lance", restRequest(http.MethodGet, "/v1/namespace/"+rowsTestBucket+"/list", ""), http.StatusOK, http.StatusNotFound, false},
	}
	for name, tt := range map[string]struct {
		condition string
		proxied   bool
		allowed   bool
	}{
		"no condition":              {`{}`, false, true},
		"address excluded":          {`{"NotIpAddress":{"aws:SourceIp":"192.0.2.0/24"}}`, false, false},
		"other address excluded":    {`{"NotIpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, false, true},
		"address":                   {`{"IpAddress":{"aws:SourceIp":"192.0.2.0/24"}}`, false, true},
		"other address":             {`{"IpAddress":{"aws:SourceIp":"203.0.113.0/24"}}`, false, false},
		"forwarded address":         {`{"IpAddress":{"aws:SourceIp":"198.51.100.0/24"}}`, false, false},
		"address behind the proxy":  {`{"IpAddress":{"aws:SourceIp":"198.51.100.0/24"}}`, true, true},
		"excluded behind the proxy": {`{"NotIpAddress":{"aws:SourceIp":"198.51.100.0/24"}}`, true, false},
		"after":                     {`{"DateGreaterThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}`, false, true},
		"before":                    {`{"DateLessThan":{"aws:CurrentTime":"2020-01-01T00:00:00Z"}}`, false, false},
		"no TLS":                    {`{"Bool":{"aws:SecureTransport":"false"}}`, false, true},
		"TLS":                       {`{"Bool":{"aws:SecureTransport":"true"}}`, false, false},
		"client":                    {`{"StringEquals":{"aws:UserAgent":"test-client"}}`, false, true},
		"other clients":             {`{"StringNotEquals":{"aws:UserAgent":"test-client"}}`, false, false},
		"bucket":                    {`{"StringLike":{"s3tables:tableBucketName":"?*"}}`, false, true},
		"other buckets":             {`{"StringNotLike":{"s3tables:tableBucketName":"?*"}}`, false, false},
	} {
		allow := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3tables:*","Resource":"*","Condition":` + tt.condition + `}]}`
		for operation, req := range requests {
			for _, caller := range []string{"user", "session"} {
				if caller == "session" && !req.session {
					continue
				}
				t.Run(name+"/"+operation+"/"+caller, func(t *testing.T) {
					s3a, _, _ := newRowsTestServerOnFiler(t)
					router := withRowsIAMPolicies(t, s3a, map[string]string{"allow": allow}, &iam_pb.Identity{Name: "caller", PolicyNames: []string{"allow"},
						Credentials: []*iam_pb.Credential{{AccessKey: "caller", SecretKey: "caller-secret"}}})
					integrated := s3a.iam.iamIntegration.(*S3IAMIntegration)
					proxies := policy_engine.NewTrustedProxies([]string{"10.0.0.1"})
					s3a.iam.SetTrustedProxies(proxies)
					integrated.SetTrustedProxies(proxies)

					creds := credentials.NewStaticCredentials("caller", "caller-secret", "")
					if caller == "session" {
						manager := integrated.iamManager
						require.NoError(t, manager.CreateRole(context.Background(), "", "engineer", &integration.RoleDefinition{AttachedPolicies: []string{"allow"}}))
						issued, _, err := NewSTSHandlers(manager.GetSTSService(), s3a.iam).prepareSTSCredentials(context.Background(),
							"arn:aws:iam::"+defaultAccountID+":role/engineer", "", "job", nil, "", func(claims *sts.STSSessionClaims) { claims.WithPolicies(nil) })
						require.NoError(t, err)
						creds = credentials.NewStaticCredentials(issued.AccessKeyId, issued.SecretAccessKey, issued.SessionToken)
					}

					handler := http.Handler(router)
					switch catalog := mux.NewRouter().SkipClean(true); req.api {
					case "iceberg":
						iceberg.NewServer(s3a, s3a).RegisterRoutes(catalog)
						handler = catalog
					case "lance":
						lance.NewServer(s3a, s3a).RegisterRoutes(catalog)
						handler = catalog
					}
					r := req.request(t, creds)
					r.Header.Set("User-Agent", "test-client")
					r.Header.Set("X-Forwarded-For", "198.51.100.7")
					if tt.proxied {
						r.RemoteAddr = "10.0.0.1:1234"
					}
					rr := httptest.NewRecorder()
					handler.ServeHTTP(rr, r)
					want := req.refused
					if tt.allowed {
						want = req.allowed
					}
					require.Equal(t, want, rr.Code, rr.Body.String())
				})
			}
		}
	}
}
