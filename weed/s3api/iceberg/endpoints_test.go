package iceberg

import (
	"encoding/json"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/gorilla/mux"
)

// A route served but not advertised is never called, and one advertised but not
// served fails at the call.
func TestAdvertisedEndpointsMatchRoutes(t *testing.T) {
	router := mux.NewRouter()
	(&Server{}).RegisterRoutes(router)
	var served []string
	err := router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		tmpl, err := route.GetPathTemplate()
		if err != nil || !strings.HasPrefix(tmpl, "/v1/{prefix}/") {
			return nil
		}
		methods, err := route.GetMethods()
		if err != nil {
			return nil
		}
		for _, m := range methods {
			served = append(served, m+" "+tmpl)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk: %v", err)
	}
	if len(served) == 0 {
		t.Fatal("no /v1/{prefix} route found: the walk read nothing")
	}

	r := httptest.NewRequest("GET", "/v1/config?warehouse=s3://some-bucket/", nil)
	rec := httptest.NewRecorder()
	(&Server{}).handleConfig(rec, r)
	var config CatalogConfig
	if err := json.Unmarshal(rec.Body.Bytes(), &config); err != nil {
		t.Fatalf("decode /v1/config: %v", err)
	}

	sort.Strings(served)
	got := append([]string(nil), config.Endpoints...)
	sort.Strings(got)
	if strings.Join(got, "\n") != strings.Join(served, "\n") {
		t.Fatalf("/v1/config endpoints differ from the served routes\nadvertised:\n  %s\nserved:\n  %s",
			strings.Join(got, "\n  "), strings.Join(served, "\n  "))
	}
}
