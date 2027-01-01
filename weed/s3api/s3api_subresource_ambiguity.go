package s3api

import (
	"net/http"
	"net/url"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// rejectAmbiguousSubresource applies the same one-operation-per-request rule
// validateRequestPath enforces inside bucket routes to the routes outside them,
// so the check runs once for every request the router serves. It also refuses a
// query that does not parse: mux reads the raw one, URL.Query() drops the error.
func rejectAmbiguousSubresource(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil {
			s3err.WriteErrorResponseWithMessage(w, r, s3err.ErrInvalidRequest, "The query string of the request cannot be parsed.")
			return
		}
		if hasAmbiguousSubresource(query) {
			s3err.WriteErrorResponse(w, r, s3err.ErrInvalidRequest)
			return
		}
		next.ServeHTTP(w, r)
	})
}
