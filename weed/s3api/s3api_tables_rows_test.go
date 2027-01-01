package s3api

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
	"github.com/seaweedfs/seaweedfs/weed/iam/sts"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const (
	rowsTestBucket = "rows-bucket"
	rowsTestRegion = "us-east-1"
)

var (
	rowsTestTableARN   = "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket + "/table/ns/events"
	rowsTestMissingARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket + "/table/ns/missing"
	rowsTestPutActions = []Action{
		s3_constants.S3TABLES_ACTION_GET_TABLE_DATA,
		s3_constants.S3TABLES_ACTION_PUT_TABLE_DATA,
		s3_constants.S3TABLES_ACTION_GET_TABLE_METADATA_LOCATION,
		s3_constants.S3TABLES_ACTION_UPDATE_TABLE_METADATA_LOCATION,
	}
)

// newRowsTestServer serves the production router over an in-memory filer that
// holds the table rows-bucket/ns/events, owned by another account.
func newRowsTestServer(t *testing.T) (*S3ApiServer, *mux.Router) {
	t.Helper()
	s3a, router, _ := newRowsTestServerOnFiler(t)
	return s3a, router
}

func newRowsTestServerOnFiler(t *testing.T) (*S3ApiServer, *mux.Router, *s3tablestest.MemFiler) {
	t.Helper()
	fs := s3tablestest.Start(t)
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	client := s3tables.NewManagerClient(fs.Client)
	ctx := context.Background()
	var bucket s3tables.CreateTableBucketResponse
	if err := manager.Execute(ctx, client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: rowsTestBucket}, &bucket, "owner"); err != nil {
		t.Fatalf("create table bucket: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}}, nil, "owner"); err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	if err := manager.Execute(ctx, client, "CreateTable", &s3tables.CreateTableRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}, Name: "events", Format: s3tables.FormatIceberg}, nil, "owner"); err != nil {
		t.Fatalf("create table: %v", err)
	}

	s3a := setupRoutingTestServer(t)
	dialOption := grpc.WithTransportCredentials(insecure.NewCredentials())
	_, port, _ := strings.Cut(fs.Address, ":")
	address := pb.ServerAddress("127.0.0.1:1." + port)
	pb.InvalidateGrpcConnection(address.ToGrpcAddress())
	s3a.option.Filers = []pb.ServerAddress{address}
	s3a.option.GrpcDialOption = dialOption
	s3a.option.BucketsPath = "/buckets"
	s3a.filerClient = wdclient.NewFilerClient(s3a.option.Filers, dialOption, "")
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)

	router := mux.NewRouter().SkipClean(true)
	s3a.registerRouter(router)
	return s3a, router, fs
}

// addRowsIdentity adds a static identity whose access key is its name.
func addRowsIdentity(s3a *S3ApiServer, name string, actions ...Action) {
	ident := &Identity{
		Name:        name,
		Actions:     actions,
		IsStatic:    true,
		Credentials: []*Credential{{AccessKey: name, SecretKey: name + "-secret"}},
	}
	s3a.iam.m.Lock()
	defer s3a.iam.m.Unlock()
	s3a.iam.identities = append(s3a.iam.identities, ident)
	s3a.iam.accessKeyIdent[name] = ident
	s3a.iam.nameToIdentity[name] = ident
}

func rowsQuery(tableARN string, extra ...string) string {
	q := "tableArn=" + url.QueryEscape(tableARN)
	for _, e := range extra {
		q += "&" + e
	}
	return q
}

// newSignedPutRows builds a put the way botocore sends it and signs it for
// s3tables as identity.
func newSignedPutRows(t *testing.T, identity, query string, body []byte) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(body))
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
	r.Header.Set(s3_constants.AmzSdkChecksumAlgorithm, "CRC32")
	r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmCRC32, body))
	signRowsRequest(t, r, identity, bytes.NewReader(body))
	return r
}

func newSignedGetChannel(t *testing.T, identity, query string) *http.Request {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/tables/channel?"+query, nil)
	signRowsRequest(t, r, identity, nil)
	return r
}

func signRowsRequest(t *testing.T, r *http.Request, identity string, body io.ReadSeeker) {
	t.Helper()
	signer := v4.NewSigner(credentials.NewStaticCredentials(identity, identity+"-secret", ""))
	if _, err := signer.Sign(r, body, "s3tables", rowsTestRegion, time.Now()); err != nil {
		t.Fatalf("sign: %v", err)
	}
}

type rowsResponse struct {
	status      int
	contentType string
	errType     string
	message     string
	body        []byte
}

func serveRows(router http.Handler, r *http.Request) rowsResponse {
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, r)
	resp := rowsResponse{status: rr.Code, contentType: rr.Header().Get("Content-Type"), body: rr.Body.Bytes()}
	var envelope s3tables.S3TablesError
	if json.Unmarshal(resp.body, &envelope) == nil {
		resp.errType, resp.message = envelope.Type, envelope.Message
	}
	return resp
}

func requireRowsResponse(t *testing.T, got rowsResponse, status int, errType, messagePart string) {
	t.Helper()
	if got.status != status || got.errType != errType || !strings.Contains(got.message, messagePart) {
		t.Fatalf("got %d %s %q (body %s), want %d %s containing %q", got.status, got.errType, got.message, got.body, status, errType, messagePart)
	}
	if got.contentType != "application/x-amz-json-1.1" {
		t.Fatalf("Content-Type = %q, want the S3 Tables JSON envelope", got.contentType)
	}
}

// Both routes take only requests signed for s3tables. The same paths signed
// for s3 are a bucket named "tables" with keys "rows" and "channel".
func TestRowsRouting(t *testing.T) {
	routers := []struct {
		name       string
		domainName string
		host       string
	}{
		{"no domain", "", "localhost:8333"},
		{"path-style domain", "s3.example.com,example.com", "s3.example.com"},
	}
	ops := []struct {
		method, path, template string
	}{
		{http.MethodPost, "/tables/rows", "/tables/rows"},
		{http.MethodGet, "/tables/channel", "/tables/channel"},
	}
	for _, rt := range routers {
		router, filer := newS3TablesServeTestServer(t, rt.domainName)
		for _, op := range ops {
			target := op.path + "?" + rowsQuery(rowsTestTableARN)
			t.Run(rt.name+" "+op.method+" s3tables", func(t *testing.T) {
				req := newRoutingTestRequest(t, op.method, rt.host, target, "", "s3tables")
				var match mux.RouteMatch
				if !router.Match(req, &match) {
					t.Fatalf("no route: %v", match.MatchErr)
				}
				if tmpl, _ := match.Route.GetPathTemplate(); tmpl != op.template {
					t.Fatalf("matched %q, want %q", tmpl, op.template)
				}
			})
			for _, service := range []string{"s3", ""} {
				t.Run(rt.name+" "+op.method+" signed for "+service, func(t *testing.T) {
					req := newRoutingTestRequest(t, op.method, rt.host, target, "", service)
					var match mux.RouteMatch
					if router.Match(req, &match) {
						if tmpl, _ := match.Route.GetPathTemplate(); tmpl == op.template {
							t.Fatalf("a request signed for %q matched the S3 Tables route %q", service, tmpl)
						}
					}
				})
			}
		}

		// An ordinary GetObject of tables/channel reaches the object routes
		// and the filer, not the S3 Tables handler.
		t.Run(rt.name+" GetObject tables/channel", func(t *testing.T) {
			filer.reset()
			req := newRoutingTestRequest(t, http.MethodGet, rt.host, "/tables/channel", "", "s3")
			var match mux.RouteMatch
			if !router.Match(req, &match) || !isBucketOrObjectRoute(&match) {
				t.Fatalf("GET /tables/channel signed for s3 did not reach the object routes: %v", match.Vars)
			}
			if match.Vars["bucket"] != "tables" || match.Vars["object"] != "channel" {
				t.Fatalf("vars = %v, want bucket tables and object channel", match.Vars)
			}
		})
	}
}

func TestRowsPermissions(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	body := []byte("{\"id\":1}\n")
	query := rowsQuery(rowsTestTableARN)

	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	addRowsIdentity(s3a, "nothing")
	addRowsIdentity(s3a, "service-admin", s3_constants.S3TABLES_ACTION_ALL)
	addRowsIdentity(s3a, "get-table-only", s3_constants.S3TABLES_ACTION_GET_TABLE)

	t.Run("all four grants", func(t *testing.T) {
		requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
			http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row ingestion is not enabled for this table")
		requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", query)),
			http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	})

	for i, missing := range rowsTestPutActions {
		name := "without-" + strings.TrimPrefix(string(missing), "s3tables:")
		var actions []Action
		for j, action := range rowsTestPutActions {
			if j != i {
				actions = append(actions, action)
			}
		}
		addRowsIdentity(s3a, name, append(actions, s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
		t.Run(name, func(t *testing.T) {
			requireRowsResponse(t, serveRows(router, newSignedPutRows(t, name, query, body)),
				http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
			requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, name, query)),
				http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
		})
	}

	t.Run("GetChannel needs its own grant", func(t *testing.T) {
		addRowsIdentity(s3a, "put-only", rowsTestPutActions...)
		requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "put-only", query)),
			http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
		requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "get-table-only", query)),
			http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	})

	t.Run("service wildcard", func(t *testing.T) {
		requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "service-admin", query, body)),
			http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	})

	// A caller without the grants gets the same refusal whether or not the
	// table exists; one with them learns the table is missing.
	t.Run("missing table", func(t *testing.T) {
		missingQuery := rowsQuery(rowsTestMissingARN)
		for _, caller := range []string{"nothing", "get-table-only"} {
			existing := serveRows(router, newSignedPutRows(t, caller, query, body))
			absent := serveRows(router, newSignedPutRows(t, caller, missingQuery, body))
			requireRowsResponse(t, absent, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized")
			if existing.status != absent.status || existing.errType != absent.errType || existing.message != absent.message {
				t.Fatalf("%s: existing table answered %d %s %q, missing %d %s %q", caller,
					existing.status, existing.errType, existing.message, absent.status, absent.errType, absent.message)
			}
			existingChannel := serveRows(router, newSignedGetChannel(t, caller, query))
			absentChannel := serveRows(router, newSignedGetChannel(t, caller, missingQuery))
			if existingChannel.status != absentChannel.status || existingChannel.message != absentChannel.message {
				t.Fatalf("%s: GetChannel answered %d %q on the table, %d %q on a missing one", caller,
					existingChannel.status, existingChannel.message, absentChannel.status, absentChannel.message)
			}
		}
		requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", missingQuery, body)),
			http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
		requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", missingQuery)),
			http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
	})

	t.Run("bad signature", func(t *testing.T) {
		r := newSignedPutRows(t, "full", query, body)
		r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), "Signature=", "Signature=00", 1))
		requireRowsResponse(t, serveRows(router, r), http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "")
	})
}

var rowsTestBucketPath = url.PathEscape("arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket)

// putRowsTablePolicy stores policy on rows-bucket/ns/events through the REST
// route, as the admin routing-test identity.
func putRowsTablePolicy(t *testing.T, router http.Handler, policy string) {
	putRowsPolicy(t, router, "/tables/"+rowsTestBucketPath+"/ns/events/policy", policy)
}

func putRowsPolicy(t *testing.T, router http.Handler, path, policy string) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"resourcePolicy": policy})
	r := httptest.NewRequest(http.MethodPut, "http://localhost:8333"+path, bytes.NewReader(body))
	r.Header.Set("Content-Type", "application/x-amz-json-1.1")
	signRoutingTestRequest(t, r, string(body), "s3tables")
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, r)
	if rr.Code != http.StatusOK {
		t.Fatalf("PUT %s: %d %s", path, rr.Code, rr.Body.String())
	}
}

// A caller whose table policy grants one of the put's actions fails on another
// action for the table than for a missing table; the refusal must not say which.
func TestRowsRefusalHidesWhichActionFailed(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "policy-reader", s3_constants.S3TABLES_ACTION_GET_TABLE)
	putRowsTablePolicy(t, router, `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"policy-reader",`+
		`"Action":["s3tables:GetTableData","s3tables:GetTableMetadataLocation"],"Resource":"*"}]}`)
	body := []byte("{\"id\":1}\n")

	existing := serveRows(router, newSignedPutRows(t, "policy-reader", rowsQuery(rowsTestTableARN), body))
	absent := serveRows(router, newSignedPutRows(t, "policy-reader", rowsQuery(rowsTestMissingARN), body))
	requireRowsResponse(t, existing, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	if existing.status != absent.status || !bytes.Equal(existing.body, absent.body) {
		t.Fatalf("existing table answered %d %s, missing table %d %s", existing.status, existing.body, absent.status, absent.body)
	}

	existing = serveRows(router, newSignedGetChannel(t, "policy-reader", rowsQuery(rowsTestTableARN)))
	absent = serveRows(router, newSignedGetChannel(t, "policy-reader", rowsQuery(rowsTestMissingARN)))
	requireRowsResponse(t, existing, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	if !bytes.Equal(existing.body, absent.body) {
		t.Fatalf("GetChannel: existing table answered %s, missing table %s", existing.body, absent.body)
	}
}

// withRowsIAMPolicies routes policy-attached identities through an IAM
// manager holding policies, and returns the router rebuilt to use it.
func withRowsIAMPolicies(t *testing.T, s3a *S3ApiServer, policies map[string]string, identities ...*iam_pb.Identity) *mux.Router {
	t.Helper()
	mgr := integration.NewIAMManager()
	require.NoError(t, mgr.Initialize(&integration.IAMConfig{
		STS: &sts.STSConfig{
			TokenDuration:    sts.FlexibleDuration{Duration: time.Hour},
			MaxSessionLength: sts.FlexibleDuration{Duration: 12 * time.Hour},
			Issuer:           "test",
			SigningKey:       []byte("test-signing-key-32-characters!!"),
			AccountId:        "111122223333",
		},
		Policy: &policy.PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "memory"},
		Roles:  &integration.RoleStoreConfig{StoreType: "memory"},
	}, func() string { return "localhost:8888" }))
	s3a.iam.SetIAMIntegration(NewS3IAMIntegration(mgr, ""))
	for name, doc := range policies {
		require.NoError(t, s3a.iam.PutPolicy(name, doc))
	}
	for _, ident := range identities {
		require.NoError(t, s3a.iam.UpsertIdentity(ident))
	}
	router := mux.NewRouter().SkipClean(true)
	s3a.registerRouter(router)
	return router
}

// An identity whose grants come only from attached IAM policies is authorized
// by them, and a table or bucket policy Deny still refuses it.
func TestRowsAttachedPolicies(t *testing.T) {
	s3a, _ := newRowsTestServer(t)
	allow := func(actions ...string) string {
		doc, _ := json.Marshal(map[string]interface{}{"Version": "2012-10-17", "Statement": []map[string]interface{}{{
			"Effect": "Allow", "Action": actions, "Resource": "arn:aws:s3tables:*:*:bucket/" + rowsTestBucket + "/table/ns/*"}}})
		return string(doc)
	}
	putActions := make([]string, 0, len(s3tables.PutRowsActions))
	for _, action := range s3tables.PutRowsActions {
		putActions = append(putActions, "s3tables:"+action)
	}
	attached := func(name string, policies ...string) *iam_pb.Identity {
		return &iam_pb.Identity{Name: name, PolicyNames: policies,
			Credentials: []*iam_pb.Credential{{AccessKey: name, SecretKey: name + "-secret"}}}
	}
	router := withRowsIAMPolicies(t, s3a, map[string]string{
		"RowsWriter":  allow(append(putActions, "s3tables:GetChannel")...),
		"RowsPartial": allow(putActions[:3]...),
	}, attached("attached", "RowsWriter"), attached("attached-partial", "RowsPartial"))
	body := []byte("{\"id\":1}\n")
	existing, missing := rowsQuery(rowsTestTableARN), rowsQuery(rowsTestMissingARN)

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "attached", existing, body)),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "attached", missing, body)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "table not found")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "attached", existing)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "attached-partial", existing, body)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "attached-partial", missing, body)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "attached-partial", existing)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")

	putRowsTablePolicy(t, router, `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",`+
		`"Action":"s3tables:PutTableData","Resource":"*"}]}`)
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "attached", existing, body)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "attached", existing)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	putRowsPolicy(t, router, "/buckets/"+rowsTestBucketPath+"/policy", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*",`+
		`"Action":"s3tables:GetChannel","Resource":"arn:aws:s3tables:*:*:bucket/`+rowsTestBucket+`/table/*"}]}`)
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "attached", existing)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "attached", missing)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")
}

// Attached policies are judged with the table's tags: a Deny or an Allow
// conditioned on aws:ResourceTag follows the tags the table carries.
func TestRowsAttachedPoliciesSeeTableTags(t *testing.T) {
	s3a, _ := newRowsTestServer(t)
	resource := "arn:aws:s3tables:*:*:bucket/" + rowsTestBucket + "/table/ns/*"
	prod := map[string]interface{}{"StringEquals": map[string]string{"aws:ResourceTag/env": "prod"}}
	actions := []string{"s3tables:GetTableData", "s3tables:PutTableData", "s3tables:GetTableMetadataLocation", "s3tables:UpdateTableMetadataLocation"}
	doc, _ := json.Marshal(map[string]interface{}{"Version": "2012-10-17", "Statement": []map[string]interface{}{
		{"Effect": "Allow", "Action": actions, "Resource": resource},
		{"Effect": "Deny", "Action": "s3tables:PutTableData", "Resource": resource, "Condition": prod},
		{"Effect": "Allow", "Action": "s3tables:GetChannel", "Resource": resource, "Condition": prod},
	}})
	router := withRowsIAMPolicies(t, s3a, map[string]string{"RowsByTag": string(doc)},
		&iam_pb.Identity{Name: "tagged", PolicyNames: []string{"RowsByTag"},
			Credentials: []*iam_pb.Credential{{AccessKey: "tagged", SecretKey: "tagged-secret"}}})
	body := []byte("{\"id\":1}\n")
	query := rowsQuery(rowsTestTableARN)

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "tagged", query, body)),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "tagged", query)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform GetChannel on this table")

	tags, _ := json.Marshal(s3tables.TagResourceRequest{Tags: map[string]string{"env": "prod"}})
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tag/"+url.PathEscape(rowsTestTableARN), bytes.NewReader(tags))
	r.Header.Set("Content-Type", "application/x-amz-json-1.1")
	signRoutingTestRequest(t, r, string(tags), "s3tables")
	rr := httptest.NewRecorder()
	router.ServeHTTP(rr, r)
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "tagged", query, body)),
		http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "not authorized to perform PutRows on this table")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "tagged", query)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
}

func TestRowsTarget(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	body := []byte("{\"id\":1}\n")
	bucketARN := "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket

	cases := []struct {
		name, query, want string
	}{
		{"missing tableArn", "channelId=default", "tableArn is required"},
		{"empty tableArn", "tableArn=", "tableArn is required"},
		{"bucket ARN", rowsQuery(bucketARN), "not a table ARN"},
		{"not an ARN", "tableArn=events", "not a table ARN"},
		{"repeated tableArn", rowsQuery(rowsTestTableARN) + "&" + rowsQuery(rowsTestTableARN), "once"},
		{"another channel", rowsQuery(rowsTestTableARN, "channelId=other"), `channelId must be "default"`},
		{"empty channel", rowsQuery(rowsTestTableARN, "channelId="), `channelId must be "default"`},
		{"repeated channel", rowsQuery(rowsTestTableARN, "channelId=default", "channelId=default"), `channelId must be "default"`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", tc.query, body)),
				http.StatusBadRequest, s3tables.ErrCodeBadRequestException, tc.want)
			requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", tc.query)),
				http.StatusBadRequest, s3tables.ErrCodeBadRequestException, tc.want)
		})
	}

	t.Run("default channel", func(t *testing.T) {
		q := rowsQuery(rowsTestTableARN, "channelId=default")
		requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", q, body)),
			http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
		requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", q)),
			http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
	})
}

// Header and body checks run on an authorized table before the not-enabled
// answer, so a later phase only replaces what comes after them.
func TestRowsPutValidatesBeforeNotEnabled(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	query := rowsQuery(rowsTestTableARN)
	body := []byte("{\"id\":1}\n")

	t.Run("missing payload format", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(body))
		r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmCRC32, body))
		signRowsRequest(t, r, "full", bytes.NewReader(body))
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "x-amz-payload-format is required")
	})

	t.Run("missing checksum", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(body))
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatAvro)
		signRowsRequest(t, r, "full", bytes.NewReader(body))
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "payload checksum is required")
	})

	t.Run("checksum mismatch", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(body))
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
		r.Header.Set(s3_constants.AmzChecksumSHA256, rowsChecksum(ChecksumAlgorithmSHA256, []byte("other")))
		signRowsRequest(t, r, "full", bytes.NewReader(body))
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "checksum does not match")
	})

	t.Run("gzip", func(t *testing.T) {
		compressed := gzipBytes(t, body)
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(compressed))
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
		r.Header.Set("Content-Encoding", "gzip")
		r.Header.Set(s3_constants.AmzChecksumCRC32C, rowsChecksum(ChecksumAlgorithmCRC32C, compressed))
		signRowsRequest(t, r, "full", bytes.NewReader(compressed))
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	})

	t.Run("unsupported encoding", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(body))
		r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
		r.Header.Set("Content-Encoding", "br")
		r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmCRC32, body))
		signRowsRequest(t, r, "full", bytes.NewReader(body))
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "identity or gzip")
	})

	// Authentication hashes a body sent without x-amz-content-sha256, as
	// botocore sends it, up to the route's 50 MiB rather than the 10 MiB
	// default for control-plane requests.
	t.Run("a 20 MiB body", func(t *testing.T) {
		large := bytes.Repeat([]byte("{\"id\":1}\n"), (20<<20)/9)
		requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, large)),
			http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	})

	t.Run("declared size over the limit", func(t *testing.T) {
		r := newSignedPutRows(t, "full", query, body)
		r.ContentLength = maxRowsPayloadBytes + 1
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})

	t.Run("undeclared size over the limit", func(t *testing.T) {
		over := bytes.Repeat([]byte("a"), maxRowsPayloadBytes+1)
		r := newSignedPutRows(t, "full", query, over)
		r.ContentLength = -1
		requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "exceeds 50 MiB")
	})
}

// newSignedChunkedPutRows signs a put whose body is aws-chunked with signed
// chunks, chaining each chunk signature from the request signature.
// newSignedChunkedPutRows signs chunks as a STREAMING-AWS4-HMAC-SHA256-PAYLOAD
// body, or with trailer as the -TRAILER form carrying a signed CRC64NVME
// trailer. rewrite, if given, alters the wire body after signing.
func newSignedChunkedPutRows(t *testing.T, identity, query string, chunks [][]byte, trailer bool, rewrite func(string) string) *http.Request {
	t.Helper()
	var decoded int
	for _, c := range chunks {
		decoded += len(c)
	}
	payload := bytes.Join(chunks, nil)
	checksum := rowsChecksum(ChecksumAlgorithmCRC64NVMe, payload)
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, nil)
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatJSON)
	r.Header.Set("Content-Encoding", "aws-chunked")
	r.Header.Set("X-Amz-Decoded-Content-Length", strconv.Itoa(decoded))
	if trailer {
		r.Header.Set("X-Amz-Content-Sha256", streamingContentSHA256Trailer)
		r.Header.Set("X-Amz-Trailer", "x-amz-checksum-crc64nvme")
	} else {
		r.Header.Set("X-Amz-Content-Sha256", streamingContentSHA256)
		r.Header.Set(s3_constants.AmzChecksumCRC64NVME, checksum)
	}
	now := time.Now().UTC()
	signer := v4.NewSigner(credentials.NewStaticCredentials(identity, identity+"-secret", ""))
	if _, err := signer.Sign(r, nil, "s3tables", rowsTestRegion, now); err != nil {
		t.Fatal(err)
	}
	auth := r.Header.Get("Authorization")
	seed := auth[strings.Index(auth, "Signature=")+len("Signature="):]
	amzDate := now.Format(iso8601Format)
	scope := getScope(now, rowsTestRegion, "s3tables")
	key := getSigningKey(identity+"-secret", now.Format(yyyymmdd), rowsTestRegion, "s3tables")
	var wire strings.Builder
	previous := seed
	for _, chunk := range append(chunks, nil) {
		sig := getSignature(key, "AWS4-HMAC-SHA256-PAYLOAD\n"+amzDate+"\n"+scope+"\n"+previous+"\n"+emptySHA256+"\n"+getSHA256Hash(chunk))
		previous = sig
		fmt.Fprintf(&wire, "%x;chunk-signature=%s\r\n", len(chunk), sig)
		if len(chunk) > 0 {
			fmt.Fprintf(&wire, "%s\r\n", chunk)
		}
	}
	if trailer {
		line := "x-amz-checksum-crc64nvme:" + checksum
		sig := getSignature(key, "AWS4-HMAC-SHA256-TRAILER\n"+amzDate+"\n"+scope+"\n"+previous+"\n"+getSHA256Hash([]byte(line+"\n")))
		fmt.Fprintf(&wire, "%s\r\nx-amz-trailer-signature:%s\r\n", line, sig)
	}
	wire.WriteString("\r\n")
	body := wire.String()
	if rewrite != nil {
		body = rewrite(body)
	}
	r.Body = io.NopCloser(strings.NewReader(body))
	r.ContentLength = int64(len(body))
	return r
}

var rowsChunkSignature = regexp.MustCompile(`;chunk-signature=[0-9a-f]+`)

func TestRowsSignedAwsChunked(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	query := rowsQuery(rowsTestTableARN)
	chunks := [][]byte{[]byte("{\"id\":1}\n"), []byte("{\"id\":2}\n")}
	stripSignatures := func(body string) string { return rowsChunkSignature.ReplaceAllString(body, "") }

	for _, trailer := range []bool{false, true} {
		requireRowsResponse(t, serveRows(router, newSignedChunkedPutRows(t, "full", query, chunks, trailer, nil)),
			http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
		requireRowsResponse(t, serveRows(router, newSignedChunkedPutRows(t, "full", query, chunks, trailer, func(body string) string {
			return strings.Replace(body, `{"id":1}`, `{"id":9}`, 1)
		})), http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "chunk signature does not match")
		requireRowsResponse(t, serveRows(router, newSignedChunkedPutRows(t, "full", query, chunks, trailer, stripSignatures)),
			http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "chunk signature does not match")
	}
	requireRowsResponse(t, serveRows(router, newSignedChunkedPutRows(t, "full", query, chunks, true, func(body string) string {
		return regexp.MustCompile(`x-amz-trailer-signature:[0-9a-f]+`).ReplaceAllString(body, "x-amz-trailer-signature:"+strings.Repeat("0", 64))
	})), http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "chunk signature does not match")
}

// The request botocore 1.44.21 sends for put_rows against an endpoint
// override, re-signed for the test identity. The CRC32 is the one it computed.
func TestRowsBotocoreRequest(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	body := []byte("{\"id\":1}\n")
	r := httptest.NewRequest(http.MethodPost,
		"http://127.0.0.1:8333/tables/rows?tableArn=arn%3Aaws%3As3tables%3Aus-east-1%3A000000000000%3Abucket%2Frows-bucket%2Ftable%2Fns%2Fevents",
		bytes.NewReader(body))
	r.Header.Set("Accept-Encoding", "identity")
	r.Header.Set("x-amz-payload-format", "JSON")
	r.Header.Set("x-amz-checksum-crc32", "2Z1tVA==")
	r.Header.Set("x-amz-sdk-checksum-algorithm", "CRC32")
	if got := rowsChecksum(ChecksumAlgorithmCRC32, body); got != "2Z1tVA==" {
		t.Fatalf("CRC32 of the fixture body is %s", got)
	}
	signRowsRequest(t, r, "full", bytes.NewReader(body))
	if r.Header.Get("X-Amz-Content-Sha256") != "" {
		t.Fatal("botocore sends no x-amz-content-sha256 for s3tables")
	}
	requireRowsResponse(t, serveRows(router, r), http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row ingestion is not enabled for this table")
}

// The table bucket resolved from tableArn is charged to the circuit breaker,
// whose limits apply only while it is enabled globally.
func TestRowsCircuitBreaker(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	body := []byte("{\"id\":1}\n")
	query := rowsQuery(rowsTestTableARN)

	load := func(globalEnabled bool) {
		cb := &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64)}
		cfg := &s3_pb.S3CircuitBreakerConfig{Buckets: map[string]*s3_pb.S3CircuitBreakerOptions{
			rowsTestBucket: {Enabled: true, Actions: map[string]int64{
				s3_constants.Concat(s3_constants.ACTION_WRITE, s3_constants.LimitTypeCount): 0,
			}},
		}}
		if globalEnabled {
			cfg.Global = &s3_pb.S3CircuitBreakerOptions{Enabled: true, Actions: map[string]int64{
				s3_constants.Concat(s3_constants.ACTION_READ, s3_constants.LimitTypeCount): 100,
			}}
		}
		if err := cb.loadCircuitBreakerConfig(cfg); err != nil {
			t.Fatal(err)
		}
		s3a.cb = cb
	}

	load(false)
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")

	load(true)
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
		http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException, "")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", query)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
}

// A put waits for an upload slot, and is refused in the S3 Tables envelope
// when none comes free.
func TestRowsUploadLimit(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	body := []byte("{\"id\":1}\n")
	query := rowsQuery(rowsTestTableARN)

	s3a.option.ConcurrentFileUploadLimit = 1
	s3a.option.InflightUploadDataTimeout = 50 * time.Millisecond
	s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
	s3a.cb = &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64), s3a: s3a}

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	if n, size := s3a.inFlightUploads.Load(), s3a.inFlightDataSize.Load(); n != 0 || size != 0 {
		t.Fatalf("put left %d uploads, %d bytes in flight", n, size)
	}

	s3a.inFlightUploads.Store(1)
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
		http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException, "")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", query)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")
}

// A put gets its upload slot once its signature is checked, which takes the
// whole body of one that does not declare its hash.
func TestRowsUploadSlotIsNotHeldForABodyOnItsWay(t *testing.T) {
	s3a, router := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	body := []byte("{\"id\":1}\n")
	query := rowsQuery(rowsTestTableARN)
	s3a.option.ConcurrentFileUploadLimit = 1
	s3a.option.InflightUploadDataTimeout = 50 * time.Millisecond
	s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
	s3a.cb = &CircuitBreaker{counters: make(map[string]*int64), limitations: make(map[string]int64), s3a: s3a}

	slow := newSignedPutRows(t, "full", query, body)
	sent, sender := io.Pipe()
	slow.Body = sent
	answered := make(chan rowsResponse, 1)
	go func() { answered <- serveRows(router, slow) }()
	_, _ = sender.Write(body[:1]) // returns once the server reads the body

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, body)),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	_, _ = sender.Write(body[1:])
	sender.Close()
	requireRowsResponse(t, <-answered, http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
}

type deadlineRecorder struct {
	*httptest.ResponseRecorder
	deadline time.Time
}

func (d *deadlineRecorder) SetReadDeadline(deadline time.Time) error {
	d.deadline = deadline
	return nil
}

// The body of a put that declares its hash is read by the handler, after the
// signature is checked.
func TestRowsBodyKeepsItsDeadlineInTheHandler(t *testing.T) {
	s3a, _ := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	body := []byte("{\"id\":1}\n")
	r := newSignedPutRows(t, "full", rowsQuery(rowsTestTableARN), body)
	sum := sha256.Sum256(body)
	r.Header.Set("X-Amz-Content-Sha256", hex.EncodeToString(sum[:]))
	signRowsRequest(t, r, "full", bytes.NewReader(body))
	w := &deadlineRecorder{ResponseRecorder: httptest.NewRecorder()}
	handled := false
	s3a.rowsRoute("PutRows", s3_constants.ACTION_WRITE, maxRowsPayloadBytes, func(http.ResponseWriter, *http.Request, rowsTarget) {
		handled = true
		if w.deadline.IsZero() {
			t.Error("the handler reads the body without a deadline")
		}
	})(w, r)
	if !handled {
		t.Fatalf("the put was refused: %d %s", w.Code, w.Body)
	}
	if !w.deadline.IsZero() {
		t.Error("the deadline is left on the connection")
	}
	if err := rowsBodyError(fmt.Errorf("read: %w", os.ErrDeadlineExceeded)); err.status != http.StatusRequestTimeout {
		t.Errorf("a body that is late answers %d", err.status)
	}
}

func TestBodyIsNotReadForAnUnknownAccessKey(t *testing.T) {
	_, router := newRowsTestServer(t)
	body := []byte("{\"id\":1}\n")
	r := newSignedPutRows(t, "nobody", rowsQuery(rowsTestTableARN), body)
	unread := bytes.NewReader(body)
	r.Body = io.NopCloser(unread)
	requireRowsResponse(t, serveRows(router, r), http.StatusForbidden, s3tables.ErrCodeAccessDeniedException, "")
	if unread.Len() != len(body) {
		t.Fatalf("read %d bytes of the body", len(body)-unread.Len())
	}
}

func TestClientAddress(t *testing.T) {
	s3a := &S3ApiServer{iam: &IdentityAccessManagement{}}
	s3a.iam.SetTrustedProxies(policy_engine.NewTrustedProxies([]string{"10.0.0.1"}))
	for _, tc := range []struct{ peer, forwarded, want string }{
		{"192.0.2.7:1000", "", "192.0.2.7"},
		{"192.0.2.7:1000", "198.51.100.1", "192.0.2.7"},
		{"10.0.0.1:1000", "198.51.100.1", "198.51.100.1"},
		{"[2001:db8:1:2:3::4]:1000", "", "2001:db8:1:2::"},
	} {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.RemoteAddr = tc.peer
		r.Header.Set("X-Forwarded-For", tc.forwarded)
		if got := s3a.ClientAddress(r); got != tc.want {
			t.Errorf("%s for %q: %s, want %s", tc.peer, tc.forwarded, got, tc.want)
		}
	}
}

type fakeRowIngester struct {
	format  string
	channel string
	payload []byte
}

func (f *fakeRowIngester) PutRows(_ *http.Request, _ *s3tables.IngestTable, channelID, format string, payload []byte) (int64, error) {
	f.channel, f.format, f.payload = channelID, format, payload
	return int64(bytes.Count(payload, []byte("\n"))), nil
}

func (f *fakeRowIngester) GetChannel(_ *http.Request, _ *s3tables.IngestTable, channelID string) (*s3tables.GetChannelResponse, error) {
	f.channel = channelID
	return &s3tables.GetChannelResponse{State: "ACTIVE", ApproximateNumberOfBufferedRows: 7}, nil
}

// An enabled ingester gets the verified, expanded payload and its answers go
// out in the modeled response shapes.
func TestRowsIngesterResponses(t *testing.T) {
	s3a, _ := newRowsTestServer(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	st := NewS3TablesApiServer(s3a)
	fake := &fakeRowIngester{}
	st.rows = fake
	putRows := s3a.rowsRoute("PutRows", s3_constants.ACTION_WRITE, maxRowsPayloadBytes, st.handlePutRows)
	getChannel := s3a.rowsRoute("GetChannel", s3_constants.ACTION_READ, 0, st.handleGetChannel)
	query := rowsQuery(rowsTestTableARN)

	body := []byte("{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n")
	compressed := gzipBytes(t, body)
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(compressed))
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatAvro)
	r.Header.Set("Content-Encoding", "gzip")
	r.Header.Set(s3_constants.AmzChecksumSHA1, rowsChecksum(ChecksumAlgorithmSHA1, compressed))
	signRowsRequest(t, r, "full", bytes.NewReader(compressed))
	got := serveRows(putRows, r)
	if got.status != http.StatusOK {
		t.Fatalf("PutRows: %d %s", got.status, got.body)
	}
	var put map[string]interface{}
	if err := json.Unmarshal(got.body, &put); err != nil {
		t.Fatal(err)
	}
	if len(put) != 1 || put["acceptedRows"] != float64(3) {
		t.Fatalf("PutRows response %s, want {\"acceptedRows\":3}", got.body)
	}
	if !bytes.Equal(fake.payload, body) || fake.format != rowsPayloadFormatAvro || fake.channel != rowsDefaultChannelID {
		t.Fatalf("ingester got format %q channel %q payload %q", fake.format, fake.channel, fake.payload)
	}

	got = serveRows(getChannel, newSignedGetChannel(t, "full", query))
	if got.status != http.StatusOK {
		t.Fatalf("GetChannel: %d %s", got.status, got.body)
	}
	var channel map[string]interface{}
	if err := json.Unmarshal(got.body, &channel); err != nil {
		t.Fatal(err)
	}
	if channel["state"] != "ACTIVE" || channel["approximateNumberOfBufferedRows"] != float64(7) {
		t.Fatalf("GetChannel response %s", got.body)
	}
}

func TestRowsErrorFromS3(t *testing.T) {
	cases := []struct {
		code   s3err.ErrorCode
		status int
		name   string
	}{
		{s3err.ErrTooManyRequest, http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException},
		{s3err.ErrRequestBytesExceed, http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException},
		{s3err.ErrEntityTooLarge, http.StatusBadRequest, s3tables.ErrCodeBadRequestException},
		{s3err.ErrAccessDenied, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException},
		{s3err.ErrSignatureDoesNotMatch, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException},
		{s3err.ErrInvalidAccessKeyID, http.StatusForbidden, s3tables.ErrCodeAccessDeniedException},
		{s3err.ErrServiceUnavailable, http.StatusServiceUnavailable, s3tables.ErrCodeServiceUnavailableException},
		{s3err.ErrInternalError, http.StatusInternalServerError, s3tables.ErrCodeInternalServerErrorException},
		{s3err.ErrInvalidRequest, http.StatusBadRequest, s3tables.ErrCodeBadRequestException},
	}
	for _, tc := range cases {
		got := rowsErrorFromS3(tc.code)
		if got.status != tc.status || got.code != tc.name {
			t.Errorf("%v: %d %s, want %d %s", tc.code, got.status, got.code, tc.status, tc.name)
		}
	}

	rr := httptest.NewRecorder()
	writeRowsError(rr, "PutRows", fmt.Errorf("filer unavailable at 10.0.0.1"))
	resp := rowsResponse{status: rr.Code, contentType: rr.Header().Get("Content-Type"), body: rr.Body.Bytes()}
	var envelope map[string]string
	if err := json.Unmarshal(resp.body, &envelope); err != nil {
		t.Fatal(err)
	}
	if resp.status != http.StatusInternalServerError || envelope["__type"] != s3tables.ErrCodeInternalServerErrorException ||
		envelope["message"] != "internal error" || len(envelope) != 2 {
		t.Fatalf("an unexpected error answered %d %v", resp.status, envelope)
	}
}
