package s3api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

func listStatus(t *testing.T, s3a *S3ApiServer, handler func(http.ResponseWriter, *http.Request), rawQuery string) (int, string) {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/test?"+rawQuery, nil)
	r = mux.SetURLVars(r, map[string]string{"bucket": "test"})
	w := httptest.NewRecorder()
	handler(w, r)
	return w.Code, w.Body.String()
}

func TestListObjectsRefusesInvalidUTF8Parameters(t *testing.T) {
	s3a := newListTokenTestServer(t, []string{"a", "\u00e9"})
	s3a.iam = &IdentityAccessManagement{}
	for _, tc := range []struct {
		name    string
		handler func(http.ResponseWriter, *http.Request)
		query   string
		want    s3err.ErrorCode
	}{
		{"v2 prefix", s3a.ListObjectsV2Handler, "list-type=2&prefix=%C3", s3err.ErrInvalidArgument},
		{"v2 start-after", s3a.ListObjectsV2Handler, "list-type=2&start-after=%C3", s3err.ErrInvalidArgument},
		{"v2 continuation-token", s3a.ListObjectsV2Handler, "list-type=2&continuation-token=%C3", s3err.ErrInvalidContinuationToken},
		{"v2 encoded continuation-token", s3a.ListObjectsV2Handler, "list-type=2&continuation-token=base64:_w", s3err.ErrInvalidContinuationToken},
		{"v1 prefix", s3a.ListObjectsV1Handler, "prefix=%C3", s3err.ErrInvalidArgument},
		{"v1 marker", s3a.ListObjectsV1Handler, "marker=%C3", s3err.ErrInvalidArgument},
		{"v1 encoded marker", s3a.ListObjectsV1Handler, "marker=base64:_w", s3err.ErrInvalidArgument},
		{"versions prefix", s3a.ListObjectVersionsHandler, "versions&prefix=%C3", s3err.ErrInvalidArgument},
		{"versions key-marker", s3a.ListObjectVersionsHandler, "versions&key-marker=%C3", s3err.ErrInvalidArgument},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := s3err.GetAPIError(tc.want)
			code, body := listStatus(t, s3a, tc.handler, tc.query)
			if code != want.HTTPStatusCode || !strings.Contains(body, "<Code>"+want.Code+"</Code>") ||
				!strings.Contains(body, want.Description) {
				t.Fatalf("got %d, want %d %s: %s", code, want.HTTPStatusCode, want.Description, body)
			}
		})
	}

	for _, query := range []string{"list-type=2&prefix=%C3%A9", "list-type=2&start-after=a", "list-type=2&delimiter=%C3"} {
		if code, body := listStatus(t, s3a, s3a.ListObjectsV2Handler, query); code != http.StatusOK {
			t.Fatalf("%s: got %d, want 200: %s", query, code, body)
		}
	}
}
