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
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3vectors"
	"github.com/stretchr/testify/require"
)

func TestSharesCatalogPrincipal(t *testing.T) {
	iam := &IdentityAccessManagement{identities: []*Identity{
		{Name: "alice", Account: &Account{Id: "data"}},
		{Name: "bob", Account: &Account{Id: " data "}},
		{Name: "carol", Account: &Account{Id: "solo"}},
		{Name: "dave", Account: &AccountAdmin},
		{Name: "erin", Account: &AccountAdmin, Actions: []Action{s3_constants.ACTION_ADMIN}},
		{Name: "frank"},
	}}
	require.True(t, iam.sharesCatalogPrincipal("data", "alice"))
	require.True(t, iam.sharesCatalogPrincipal("data", "bob"))
	require.False(t, iam.sharesCatalogPrincipal("solo", "carol"))
	require.False(t, iam.sharesCatalogPrincipal(s3_constants.AccountAdminId, "erin"), "dave is known by name")
	require.False(t, iam.sharesCatalogPrincipal("dave", "dave"))
	require.False(t, iam.sharesCatalogPrincipal("frank", "frank"))
}

// A bucket without a recorded creator belongs to the only identity of its
// account. Once the account has more, each needs a grant, on every catalog.
func TestTableBucketWithoutCreator(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	trusted := s3tables.NewManager()
	trusted.SetTrusted(true)
	client := s3tables.NewManagerClient(fs.Client)
	require.NoError(t, trusted.Execute(context.Background(), client, "CreateTableBucket",
		&s3tables.CreateTableBucketRequest{Name: "embeddings", Format: s3tables.FormatLance}, nil, "owner"))

	identity := func(name string) *iam_pb.Identity {
		return &iam_pb.Identity{Name: name, Account: &iam_pb.Account{Id: "owner"}, Actions: []string{"Read:public"},
			Credentials: []*iam_pb.Credential{{AccessKey: name, SecretKey: name + "-secret"}}}
	}
	icebergRouter := mux.NewRouter().SkipClean(true)
	iceberg.NewServer(s3a, s3a).RegisterRoutes(icebergRouter)
	lanceRouter := mux.NewRouter().SkipClean(true)
	lance.NewServer(s3a, s3a).RegisterRoutes(lanceRouter)
	vectorRouter := mux.NewRouter().SkipClean(true)
	s3vectors.NewServer(s3a, s3a, nil).RegisterRoutes(vectorRouter)
	check := func(key string, allowed bool) {
		t.Helper()
		for _, req := range []struct {
			handler              http.Handler
			method, target, body string
		}{
			{router, http.MethodGet, "/namespaces/" + rowsTestBucketPath, ""},
			{icebergRouter, http.MethodGet, "/v1/" + rowsTestBucket + "/namespaces", ""},
			{lanceRouter, http.MethodGet, "/v1/namespace/" + rowsTestBucket + "/list", ""},
			{vectorRouter, http.MethodPost, "/GetVectorBucket", `{"vectorBucketName":"embeddings"}`},
		} {
			r := httptest.NewRequest(req.method, "http://localhost:8333"+req.target, strings.NewReader(req.body))
			signRowsRequest(t, r, key, strings.NewReader(req.body))
			rr := httptest.NewRecorder()
			req.handler.ServeHTTP(rr, r)
			require.Equal(t, allowed, rr.Code == http.StatusOK, "%s %s: %d %s", key, req.target, rr.Code, rr.Body.String())
		}
	}

	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{identity("alice")}}))
	check("alice", true)
	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{identity("alice"), identity("bob")}}))
	check("alice", false)
	check("bob", false)
	granted := identity("bob")
	granted.Actions = []string{"s3tables:*:" + rowsTestBucket, "s3vectors:*:embeddings"}
	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{identity("alice"), granted}}))
	check("alice", false)
	check("bob", true)
}
