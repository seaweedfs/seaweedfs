package s3api

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go/aws/credentials"
	v4 "github.com/aws/aws-sdk-go/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

type recordingLanceVendor struct{ vended int }

func (v *recordingLanceVendor) VendTableCredentials(context.Context, string, string, string, bool) (*lance.VendedCredentials, error) {
	v.vended++
	return &lance.VendedCredentials{AccessKeyID: "vended", SecretAccessKey: "vended"}, nil
}

// A catalog answers with credentials when the signed part of the request asks for them.
func TestCatalogCredentialsGoByTheSignedRequest(t *testing.T) {
	s3a, _, fs := newRowsTestServerOnFiler(t)
	require.NoError(t, s3a.iam.ReplaceS3ApiConfiguration(&iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "root", Actions: []string{"Admin"}, Credentials: []*iam_pb.Credential{{AccessKey: "root", SecretKey: "root-secret"}}},
	}}))

	icebergVendor, lanceVendor := &recordingIcebergVendor{}, &recordingLanceVendor{}
	icebergServer := iceberg.NewServer(s3a, s3a)
	icebergServer.SetS3Endpoint("http://localhost:8333")
	icebergServer.SetCredentialVendor(icebergVendor)
	icebergRouter := mux.NewRouter().SkipClean(true)
	icebergServer.RegisterRoutes(icebergRouter)
	lanceServer := lance.NewServer(s3a, s3a)
	lanceServer.SetCredentialVendor(lanceVendor)
	lanceRouter := mux.NewRouter().SkipClean(true)
	lanceServer.RegisterRoutes(lanceRouter)

	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	client := s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	require.NoError(t, manager.Execute(context.Background(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "lnc", Format: s3tables.FormatLance}, &bucket, "root"))
	require.NoError(t, manager.Execute(context.Background(), client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}}, nil, "root"))
	require.NoError(t, manager.Execute(context.Background(), client, "CreateTable", &s3tables.CreateTableRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}, Name: "t", Format: s3tables.FormatLance}, nil, "root"))

	signer := v4.NewSigner(credentials.NewStaticCredentials("root", "root-secret", ""))
	signers := map[string]func(t *testing.T, r *http.Request, body string){
		"v4": func(t *testing.T, r *http.Request, body string) {
			signRowsRequest(t, r, "root", strings.NewReader(body))
		},
		"v4 unsigned payload": func(t *testing.T, r *http.Request, body string) {
			r.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
			signRowsRequest(t, r, "root", strings.NewReader(body))
		},
		"v4 streaming payload": func(t *testing.T, r *http.Request, body string) {
			r.Header.Set("X-Amz-Content-Sha256", streamingUnsignedPayload)
			signRowsRequest(t, r, "root", strings.NewReader(body))
		},
		"v4 presigned": func(t *testing.T, r *http.Request, body string) {
			r.Header.Set("X-Amz-Content-Sha256", unsignedPayload)
			_, err := signer.Presign(r, strings.NewReader(body), "s3tables", rowsTestRegion, time.Hour, time.Now())
			require.NoError(t, err)
		},
	}
	serve := func(router http.Handler, r *http.Request) int {
		icebergVendor.readOnly, lanceVendor.vended = nil, 0
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, r)
		t.Logf("%d %s", rr.Code, rr.Body.String())
		return rr.Code
	}

	const ask = "vended-credentials"
	for name, sign := range signers {
		loadTable := func(t *testing.T, signed string) *http.Request {
			r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", nil)
			if signed != "" {
				r.Header.Set(s3_constants.IcebergAccessDelegation, signed)
			}
			sign(t, r, "")
			return r
		}
		t.Run("iceberg "+name+" signed", func(t *testing.T) {
			require.Equal(t, http.StatusOK, serve(icebergRouter, loadTable(t, ask)))
			require.Len(t, icebergVendor.readOnly, 1)
		})
		t.Run("iceberg "+name+" added", func(t *testing.T) {
			r := loadTable(t, "")
			r.Header.Set(s3_constants.IcebergAccessDelegation, ask)
			require.Equal(t, http.StatusOK, serve(icebergRouter, r))
			require.Empty(t, icebergVendor.readOnly)
		})
		t.Run("iceberg "+name+" changed", func(t *testing.T) {
			r := loadTable(t, "remote-signing")
			r.Header.Add(s3_constants.IcebergAccessDelegation, ask)
			serve(icebergRouter, r)
			require.Empty(t, icebergVendor.readOnly)
		})

		describe := func(t *testing.T, query, signedBody, sentBody string) *http.Request {
			r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/v1/table/lnc$ns$t/describe"+query, nil)
			sign(t, r, signedBody)
			r.Body, r.ContentLength = io.NopCloser(strings.NewReader(sentBody)), int64(len(sentBody))
			return r
		}
		const askBody = `{"vend_credentials":true}`
		t.Run("lance "+name+" query signed", func(t *testing.T) {
			require.Equal(t, http.StatusOK, serve(lanceRouter, describe(t, "?vend_credentials=true", "{}", "{}")))
			require.Equal(t, 1, lanceVendor.vended)
		})
		t.Run("lance "+name+" query added", func(t *testing.T) {
			r := describe(t, "", "{}", "{}")
			r.URL.RawQuery = strings.TrimPrefix(r.URL.RawQuery+"&vend_credentials=true", "&")
			require.Equal(t, http.StatusForbidden, serve(lanceRouter, r))
			require.Zero(t, lanceVendor.vended)
		})
		t.Run("lance "+name+" body", func(t *testing.T) {
			require.Equal(t, http.StatusOK, serve(lanceRouter, describe(t, "", askBody, askBody)))
			require.Equal(t, name == "v4", lanceVendor.vended == 1)
		})
		t.Run("lance "+name+" body changed", func(t *testing.T) {
			serve(lanceRouter, describe(t, "", "{}", askBody))
			require.Zero(t, lanceVendor.vended)
		})
	}

	t.Run("a name that only folds to the header does not sign it", func(t *testing.T) {
		r := httptest.NewRequest(http.MethodGet, "http://localhost:8333/v1/"+rowsTestBucket+"/namespaces/ns/tables/events", nil)
		signRowsRequest(t, r, "root", strings.NewReader(""))
		r.Header.Set(s3_constants.IcebergAccessDelegation, ask)
		r.Header.Set("Authorization", strings.Replace(r.Header.Get("Authorization"), "SignedHeaders=", "SignedHeaders=x-\u0130ceberg-access-delegation;", 1))
		require.Equal(t, http.StatusOK, serve(icebergRouter, r))
		require.Empty(t, icebergVendor.readOnly)
	})
}
