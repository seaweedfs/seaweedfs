package command

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
)

// A raw ';' pair must not select a Queries() route that the handler, reading
// the escaped query, does not see.
func TestS3HandlerEscapesSemicolonsBeforeRouting(t *testing.T) {
	router := mux.NewRouter().SkipClean(true)
	var served string
	var hasUploads bool
	router.Methods(http.MethodGet).Path("/{bucket}").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served, hasUploads = "uploads", r.URL.Query().Has("uploads")
	}).Queries("uploads", "")
	router.Methods(http.MethodGet).Path("/{bucket}").HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served, hasUploads = "list", r.URL.Query().Has("uploads")
	})

	for query, want := range map[string]string{"uploads": "uploads", "uploads;x=1": "list", "x=1;uploads": "list"} {
		s3Handler(router, nil).ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/bkt?"+query, nil))
		assert.Equal(t, want, served, query)
		assert.Equal(t, want == "uploads", hasUploads, query)
	}
}

func TestS3HandlerRoutesVectorsByVerifiedCredential(t *testing.T) {
	const s3Cred, vectorsCred = "AK/20260101/us-east-1/s3/aws4_request", "AK/20260101/us-east-1/s3vectors/aws4_request"
	var served string
	serve := func(name string) *mux.Router {
		router := mux.NewRouter()
		router.PathPrefix("/").HandlerFunc(func(http.ResponseWriter, *http.Request) { served = name })
		return router
	}
	handler := s3Handler(serve("s3"), serve("vectors"))

	for _, tc := range []struct{ query, auth, want string }{
		{"", "AWS4-HMAC-SHA256 Credential=" + vectorsCred + ", SignedHeaders=host, Signature=0", "vectors"},
		{"X-Amz-Credential=" + vectorsCred, "", "vectors"},
		{"X-Amz-Credential=" + vectorsCred, "x", "vectors"},
		{"", "", "s3"},
		{"", "AWS4-HMAC-SHA256 Credential=" + s3Cred + ", SignedHeaders=host, Signature=0", "s3"},
		{"X-Amz-Credential=" + s3Cred, "/s3vectors/", "s3"},
		{"AWSAccessKeyId=AK&X-Amz-Credential=" + vectorsCred, "", "s3"},
		{"AWSAccessKeyId=AK", "/s3vectors/", "s3"},
		{"X-Amz-Credential=" + vectorsCred, "AWS AK:0", "s3"},
		{"", "AWS4-HMAC-SHA256 Credential=" + s3Cred + ", SignedHeaders=host;/s3vectors/, Signature=0", "s3"},
		{"", "AWS4-HMAC-SHA256 Credential=AK/20260101/s3vectors/s3/aws4_request, SignedHeaders=host, Signature=0", "s3"},
	} {
		r := httptest.NewRequest(http.MethodPost, "/CreateIndex?"+tc.query, nil)
		if tc.auth != "" {
			r.Header.Set("Authorization", tc.auth)
		}
		served = ""
		handler.ServeHTTP(httptest.NewRecorder(), r)
		assert.Equal(t, tc.want, served, "%q %q", tc.query, tc.auth)
	}
}
