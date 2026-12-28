package iceberg

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type unavailableFiler struct {
	*memFiler
}

func (f *unavailableFiler) WithFilerClient(_ bool, fn func(client filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *unavailableFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest, ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, status.Error(codes.Unavailable, "filer is down")
}

// Clients read a 404 from an exists check as "does not exist".
func TestExistsChecksDoNotReportAFilerFailureAsMissing(t *testing.T) {
	healthy := newMemFiler()
	seedNamespace(healthy, "bkt", "ns", s3_constants.AccountAdminId)

	for _, filer := range []struct {
		name   string
		client FilerClient
		want   int
	}{
		{"missing", healthy, http.StatusNotFound},
		{"filer down", &unavailableFiler{newMemFiler()}, http.StatusInternalServerError},
	} {
		s := NewServer(filer.client, nil)
		for _, check := range []struct {
			name    string
			handler http.HandlerFunc
		}{
			{"table", s.handleTableExists},
			{"view", s.handleViewExists},
		} {
			t.Run(check.name+" "+filer.name, func(t *testing.T) {
				r := httptest.NewRequest(http.MethodHead, "/", nil)
				r = mux.SetURLVars(r, map[string]string{"prefix": "bkt", "namespace": "ns", "table": "x", "view": "x"})
				r = r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), s3_constants.AccountAdminId))
				w := httptest.NewRecorder()
				check.handler(w, r)
				if w.Code != filer.want {
					t.Fatalf("status = %d, want %d", w.Code, filer.want)
				}
			})
		}
	}
}

// A listing under a namespace that does not exist is a 404, not an empty list.
func TestListingUnderAMissingNamespaceIs404(t *testing.T) {
	filer := s3tablestest.Start(t)
	client := s3tables.NewManagerClient(filer.Client)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	for _, create := range []struct {
		operation string
		request   interface{}
	}{
		{"CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}},
		{"CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: buildTableBucketARN("warehouse"), Namespace: []string{"finance"}}},
		{"CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: buildTableBucketARN("warehouse"), Namespace: []string{"sales", "emea"}}},
	} {
		if err := admin.Execute(t.Context(), client, create.operation, create.request, nil, ""); err != nil {
			t.Fatalf("%s: %v", create.operation, err)
		}
	}
	router := mux.NewRouter().SkipClean(true)
	NewServer(client, openAuthenticator{}).RegisterRoutes(router)

	for _, tc := range []struct {
		path string
		want int
	}{
		{"/v1/warehouse/namespaces/nope/tables", http.StatusNotFound},
		{"/v1/warehouse/namespaces/nope/views", http.StatusNotFound},
		{"/v1/warehouse/namespaces?parent=nope", http.StatusNotFound},
		{"/v1/warehouse/namespaces?parent=finance%1Fnope", http.StatusNotFound},
		{"/v1/warehouse/namespaces/finance/tables", http.StatusOK},
		{"/v1/warehouse/namespaces/finance/views", http.StatusOK},
		{"/v1/warehouse/namespaces?parent=finance", http.StatusOK},
		// "sales" was never created, but it has a child to list
		{"/v1/warehouse/namespaces?parent=sales", http.StatusOK},
		{"/v1/warehouse/namespaces?parent=sales%1Femea", http.StatusOK},
		// a page after the last child is empty
		{"/v1/warehouse/namespaces?parent=nope&pageToken=nope.zzz", http.StatusNotFound},
		{"/v1/warehouse/namespaces?parent=finance&pageToken=finance.zzz", http.StatusOK},
		{"/v1/warehouse/namespaces?parent=sales&pageToken=sales.zzz", http.StatusOK},
	} {
		t.Run(tc.path, func(t *testing.T) {
			w := httptest.NewRecorder()
			router.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if w.Code != tc.want {
				t.Fatalf("status = %d, want %d: %s", w.Code, tc.want, w.Body)
			}
			if tc.want == http.StatusNotFound && !strings.Contains(w.Body.String(), "NoSuchNamespaceException") {
				t.Fatalf("body = %s, want NoSuchNamespaceException", w.Body)
			}
		})
	}
}
