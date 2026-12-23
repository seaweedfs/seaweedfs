package iceberg

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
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
