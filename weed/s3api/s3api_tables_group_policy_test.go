package s3api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

// Policies attached to a caller's IAM groups grant and deny S3 Tables
// operations on the S3 Tables API and the Iceberg catalog alike, and stop
// applying once the caller leaves the group.
func TestS3TablesGroupPolicies(t *testing.T) {
	s3a, router, _ := newRowsTestServerOnFiler(t)
	require.NoError(t, s3a.iam.PutPolicy("ListNamespaces", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",`+
		`"Action":["s3tables:ListNamespaces","s3tables:GetNamespace"],"Resource":"arn:aws:s3tables:*:*:bucket/`+rowsTestBucket+`"}]}`))
	require.NoError(t, s3a.iam.PutPolicy("DenyGetNamespace", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny",`+
		`"Action":"s3tables:GetNamespace","Resource":"*"}]}`))
	for _, name := range []string{"member", "outsider"} {
		require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: name,
			Credentials: []*iam_pb.Credential{{AccessKey: name, SecretKey: name + "-secret"}}}))
	}
	require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "admin", Members: []string{"member"}, PolicyNames: []string{"ListNamespaces"}}))

	catalog := mux.NewRouter().SkipClean(true)
	iceberg.NewServer(s3a, s3a).RegisterRoutes(catalog)
	serve := func(handler http.Handler, identity, target string) (int, string) {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:8333"+target, nil)
		signRowsRequest(t, r, identity, nil)
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, r)
		return rr.Code, rr.Body.String()
	}
	listNamespaces := func(identity string) (tablesAPI, icebergCatalog int) {
		tablesAPI, body := serve(router, identity, "/namespaces/"+rowsTestBucketPath)
		if tablesAPI == http.StatusOK {
			var resp struct {
				Namespaces []struct{ Namespace []string }
			}
			require.NoError(t, json.Unmarshal([]byte(body), &resp), body)
			require.Len(t, resp.Namespaces, 1, body)
			require.Equal(t, []string{"ns"}, resp.Namespaces[0].Namespace)
		}
		icebergCatalog, body = serve(catalog, identity, "/v1/"+rowsTestBucket+"/namespaces")
		if icebergCatalog == http.StatusOK {
			require.JSONEq(t, `{"namespaces":[["ns"]]}`, body)
		}
		return tablesAPI, icebergCatalog
	}
	getNamespace := func(identity string) int {
		code, _ := serve(router, identity, "/namespaces/"+rowsTestBucketPath+"/ns")
		return code
	}

	tablesAPI, icebergCatalog := listNamespaces("member")
	require.Equal(t, http.StatusOK, tablesAPI)
	require.Equal(t, http.StatusOK, icebergCatalog)
	require.Equal(t, http.StatusOK, getNamespace("member"))
	tablesAPI, icebergCatalog = listNamespaces("outsider")
	require.NotEqual(t, http.StatusOK, tablesAPI)
	require.NotEqual(t, http.StatusOK, icebergCatalog)

	require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "admin", Members: []string{"member"}, PolicyNames: []string{"ListNamespaces", "DenyGetNamespace"}}))
	require.NotEqual(t, http.StatusOK, getNamespace("member"), "a group Deny vetoes the group's own Allow")
	tablesAPI, _ = listNamespaces("member")
	require.Equal(t, http.StatusOK, tablesAPI)

	require.NoError(t, storeAndPutGroup(s3a.iam, &iam_pb.Group{Name: "admin", PolicyNames: []string{"ListNamespaces"}}))
	tablesAPI, icebergCatalog = listNamespaces("member")
	require.NotEqual(t, http.StatusOK, tablesAPI)
	require.NotEqual(t, http.StatusOK, icebergCatalog)
}

// A Deny conditioned on a table bucket tag applies to a bucket that has no
// bucket policy, even for the bucket's owner.
func TestS3TablesIdentityPolicyBucketTagDeny(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	require.NoError(t, manager.Execute(context.Background(), s3tables.NewManagerClient(fs.Client), "TagResource",
		&s3tables.TagResourceRequest{ResourceARN: "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket,
			Tags: map[string]string{"team": "restricted"}}, nil, "owner"))
	require.NoError(t, s3a.iam.PutPolicy("DenyRestricted", `{"Version":"2012-10-17","Statement":[{"Effect":"Deny",`+
		`"Action":"s3tables:GetTableBucket","Resource":"*","Condition":{"StringEquals":{"s3tables:TableBucketTag/team":"restricted"}}}]}`))
	getTableBucket := func() int {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/buckets/"+rowsTestBucketPath, nil)
		signRowsRequest(t, r, "owner", nil)
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, r)
		return rr.Code
	}
	require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: "owner",
		Credentials: []*iam_pb.Credential{{AccessKey: "owner", SecretKey: "owner-secret"}}}))
	require.Equal(t, http.StatusOK, getTableBucket())
	require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: "owner", PolicyNames: []string{"DenyRestricted"},
		Credentials: []*iam_pb.Credential{{AccessKey: "owner", SecretKey: "owner-secret"}}}))
	require.NotEqual(t, http.StatusOK, getTableBucket())
}

// The Iceberg catalog judges a policy's aws:SourceIp condition by the
// catalog caller's address, as the S3 Tables API does.
func TestS3TablesIdentityPolicySourceIp(t *testing.T) {
	s3a, router, _ := newRowsTestServerOnFiler(t)
	require.NoError(t, s3a.iam.PutPolicy("FromOffice", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow",`+
		`"Action":"s3tables:ListNamespaces","Resource":"*","Condition":{"IpAddress":{"aws:SourceIp":"192.0.2.0/24"}}}]}`))
	require.NoError(t, storeAndUpsertIdentity(s3a.iam, &iam_pb.Identity{Name: "member", PolicyNames: []string{"FromOffice"},
		Credentials: []*iam_pb.Credential{{AccessKey: "member", SecretKey: "member-secret"}}}))
	catalog := mux.NewRouter().SkipClean(true)
	iceberg.NewServer(s3a, s3a).RegisterRoutes(catalog)
	s3a.iam.SetTrustedProxies(policy_engine.NewTrustedProxies([]string{"10.0.0.1"}))
	serve := func(handler http.Handler, target, remoteAddr, realIP string) int {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:8333"+target, nil)
		r.RemoteAddr = remoteAddr
		signRowsRequest(t, r, "member", nil)
		if realIP != "" {
			r.Header.Set("X-Real-Ip", realIP)
		}
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, r)
		return rr.Code
	}
	for _, c := range []struct {
		remoteAddr, realIP string
		code               int
	}{
		{"192.0.2.7:4321", "", http.StatusOK},
		{"198.51.100.7:4321", "", http.StatusNotFound},
		{"10.0.0.1:4321", "192.0.2.7", http.StatusOK},
		{"198.51.100.7:4321", "192.0.2.7", http.StatusNotFound},
	} {
		name := c.remoteAddr + " " + c.realIP
		require.Equal(t, c.code, serve(router, "/namespaces/"+rowsTestBucketPath, c.remoteAddr, c.realIP), name)
		require.Equal(t, c.code, serve(catalog, "/v1/"+rowsTestBucket+"/namespaces", c.remoteAddr, c.realIP), name)
	}
}
