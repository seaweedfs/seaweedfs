package s3api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
	"github.com/stretchr/testify/require"
)

type recordingIcebergVendor struct{ readOnly []bool }

func (v *recordingIcebergVendor) VendTableCredentials(_ context.Context, _, _, _ string, readOnly bool, _ int64) (*iceberg.VendedCredentials, error) {
	v.readOnly = append(v.readOnly, readOnly)
	return &iceberg.VendedCredentials{AccessKeyID: "vended", SecretAccessKey: "vended", SessionToken: "vended"}, nil
}

func TestServiceAccountBoundaryOnCatalogs(t *testing.T) {
	s3a, router, _ := newRowsTestServerOnFiler(t)
	require.NoError(t, s3a.iam.PutPolicy("AllTables", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3tables:*","s3vectors:*"],"Resource":"*"}]}`))

	config := &iam_pb.S3ApiConfiguration{
		Policies: []*iam_pb.Policy{{Name: "AllTables", Content: `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3tables:*","s3vectors:*"],"Resource":"*"}]}`}},
		Identities: []*iam_pb.Identity{
			{Name: "root", Actions: []string{"Admin"}},
			{Name: "owner", Actions: []string{"Read"}},
			{Name: "granted", PolicyNames: []string{"AllTables"}},
		},
	}
	boundaries := map[string][]string{
		"full":    nil,
		"read":    {"Read:public-bucket"},
		"list":    {"s3tables:ListNamespaces"},
		"load":    {"s3tables:GetTable"},
		"vectors": {"s3vectors:GetVectorBucket"},
	}
	for _, parent := range config.Identities {
		parent.Credentials = []*iam_pb.Credential{{AccessKey: parent.Name, SecretKey: parent.Name + "-secret"}}
		for name, actions := range boundaries {
			key := parent.Name + "-" + name
			config.ServiceAccounts = append(config.ServiceAccounts, &iam_pb.ServiceAccount{Id: "sa:" + parent.Name + ":" + name, ParentUser: parent.Name, Actions: actions,
				Credential: &iam_pb.Credential{AccessKey: key, SecretKey: key + "-secret", Status: "Active"}})
		}
	}
	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(config))

	vendor := &recordingIcebergVendor{}
	icebergServer := iceberg.NewServer(s3a, s3a)
	icebergServer.SetS3Endpoint("http://localhost:8333")
	icebergServer.SetCredentialVendor(vendor)
	icebergRouter := mux.NewRouter().SkipClean(true)
	icebergServer.RegisterRoutes(icebergRouter)
	lanceRouter := mux.NewRouter().SkipClean(true)
	lance.NewServer(s3a, s3a).RegisterRoutes(lanceRouter)
	vectorRouter := mux.NewRouter().SkipClean(true)
	s3vectors.NewServer(s3a, s3a, nil).RegisterRoutes(vectorRouter)

	serve := func(handler http.Handler, key, method, target, body string) int {
		r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
		r.Header.Set("X-Iceberg-Access-Delegation", "vended-credentials")
		signRowsRequest(t, r, key, strings.NewReader(body))
		rr := httptest.NewRecorder()
		handler.ServeHTTP(rr, r)
		t.Logf("%s %s %s: %d %s", key, method, target, rr.Code, rr.Body.String())
		return rr.Code
	}
	createBucket := func(key string) int {
		return serve(router, key, http.MethodPut, "/buckets", `{"name":"by-`+key+`"}`)
	}
	tablesNamespaces := func(key string) int {
		return serve(router, key, http.MethodGet, "/namespaces/"+rowsTestBucketPath, "")
	}
	icebergNamespaces := func(key string) int {
		return serve(icebergRouter, key, http.MethodGet, "/v1/"+rowsTestBucket+"/namespaces", "")
	}
	lanceNamespaces := func(key string) int {
		return serve(lanceRouter, key, http.MethodGet, "/v1/namespace/"+rowsTestBucket+"/list", "")
	}
	loadTable := func(key string) int {
		return serve(icebergRouter, key, http.MethodGet, "/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", "")
	}

	require.Equal(t, http.StatusOK, serve(vectorRouter, "root", http.MethodPost, "/CreateVectorBucket", `{"vectorBucketName":"embeddings"}`))
	getVectorBucket := func(key string) int {
		return serve(vectorRouter, key, http.MethodPost, "/GetVectorBucket", `{"vectorBucketName":"embeddings"}`)
	}

	for _, parent := range []string{"root", "owner", "granted"} {
		for _, listing := range []func(string) int{tablesNamespaces, icebergNamespaces, lanceNamespaces} {
			require.Equal(t, http.StatusOK, listing(parent+"-full"))
			require.Equal(t, http.StatusOK, listing(parent+"-list"))
			require.NotEqual(t, http.StatusOK, listing(parent+"-read"))
			require.NotEqual(t, http.StatusOK, listing(parent+"-load"))
		}

		vendor.readOnly = nil
		require.NotEqual(t, http.StatusOK, loadTable(parent+"-read"))
		require.NotEqual(t, http.StatusOK, loadTable(parent+"-list"))
		require.Empty(t, vendor.readOnly, "no credentials for a key that may not load the table")
		require.Equal(t, http.StatusOK, loadTable(parent+"-load"))
		require.Equal(t, []bool{true}, vendor.readOnly)
		require.Equal(t, http.StatusOK, loadTable(parent+"-full"))
		require.Equal(t, []bool{true, false}, vendor.readOnly)

		require.Equal(t, http.StatusForbidden, createBucket(parent+"-read"))
	}
	require.Equal(t, http.StatusOK, createBucket("root-full"))

	for _, parent := range []string{"root", "granted"} {
		require.Equal(t, http.StatusOK, getVectorBucket(parent+"-full"))
		require.Equal(t, http.StatusOK, getVectorBucket(parent+"-vectors"))
		require.NotEqual(t, http.StatusOK, getVectorBucket(parent+"-read"))
		require.NotEqual(t, http.StatusOK, getVectorBucket(parent+"-list"))
	}
}
