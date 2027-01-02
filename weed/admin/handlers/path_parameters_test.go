package handlers

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gorilla/mux"
)

// The name in a path reaches its handler as it was before the page encoded it.
func TestPathParametersAreDecodedOnce(t *testing.T) {
	router := mux.NewRouter()
	newRouteTestAdminHandlers().SetupRoutes(router, false, "", "", "", "", true)

	for _, name := range []string{"plain", "a%2F..%2F..%2Fb", "a?b#c", `a\..\b`, "a+b c", "100%"} {
		for _, tc := range []struct{ method, before, after, parameter string }{
			{http.MethodGet, "/api/s3/buckets/", "/lifecycle", "bucket"},
			{http.MethodDelete, "/api/s3/buckets/", "", "bucket"},
			{http.MethodGet, "/object-store/buckets/", "/inspect", "bucket"},
			{http.MethodGet, "/storage/collections/", "", "name"},
			{http.MethodGet, "/storage/volumes/7/", "", "server"},
			{http.MethodDelete, "/api/users/", "", "username"},
		} {
			var match mux.RouteMatch
			request := httptest.NewRequest(tc.method, tc.before+url.PathEscape(name)+tc.after, nil)
			if !router.Match(request, &match) || match.MatchErr != nil {
				t.Errorf("no route for %s %s", tc.method, request.URL.EscapedPath())
				continue
			}
			if got := match.Vars[tc.parameter]; got != name {
				t.Errorf("%s %s: %s = %q, want %q", tc.method, request.URL.EscapedPath(), tc.parameter, got, name)
			}
		}
	}
}
