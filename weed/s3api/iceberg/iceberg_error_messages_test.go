package iceberg

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// Errors name namespaces, tables and views in full, as the reference catalog
// does.
func TestErrorMessagesNameWhatTheyRefuse(t *testing.T) {
	t.Setenv("ICEBERG_ENABLE_STAGE_CREATE", "true")
	t.Setenv("ICEBERG_WAREHOUSE", "")
	filer := s3tablestest.Start(t)
	client := s3tables.NewManagerClient(filer.Client)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	if err := admin.Execute(t.Context(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "warehouse"}, nil, ""); err != nil {
		t.Fatal(err)
	}
	router := mux.NewRouter().SkipClean(true)
	NewServer(client, openAuthenticator{}).RegisterRoutes(router)
	send := func(method, path, body string) (int, string) {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(method, "/v1/warehouse"+path, strings.NewReader(body)))
		var response ErrorResponse
		if w.Code >= http.StatusBadRequest {
			if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
				t.Fatalf("%s %s: %v: %s", method, path, err, w.Body)
			}
		}
		return w.Code, response.Error.Message
	}

	const table = `{"name":"tbl","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","type":"long","required":false}]}}`
	view := func(name string) string {
		return `{"name":"` + name + `","schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"x","type":"long","required":false}]},` +
			`"view-version":{"version-id":1,"timestamp-ms":1,"schema-id":0,"summary":{},"default-namespace":["ns"],` +
			`"representations":[{"type":"sql","sql":"select 1 as x","dialect":"spark"}]}}`
	}
	for _, create := range [][2]string{{"/namespaces", `{"namespace":["ns"]}`}, {"/namespaces/ns/tables", table}, {"/namespaces/ns/views", view("v")}} {
		if code, message := send(http.MethodPost, create[0], create[1]); code != http.StatusOK {
			t.Fatalf("POST %s: %d %s", create[0], code, message)
		}
	}

	rename := func(from, to string) string {
		return `{"source":{"namespace":["ns"],"name":"` + from + `"},"destination":{"namespace":["ns"],"name":"` + to + `"}}`
	}
	for _, tc := range []struct {
		method, path, body string
		status             int
		message            string
	}{
		{http.MethodGet, "/namespaces/nope", "", 404, "Namespace does not exist: nope"},
		{http.MethodPost, "/namespaces/nope/tables", table, 404, "Namespace does not exist: nope"},
		{http.MethodPost, "/namespaces", `{"namespace":["ns"]}`, 409, "Namespace already exists: ns"},
		{http.MethodGet, "/namespaces/ns/tables/absent", "", 404, "Table does not exist: ns.absent"},
		{http.MethodPost, "/namespaces/ns/tables/absent", `{"requirements":[],"updates":[]}`, 404, "Table does not exist: ns.absent"},
		{http.MethodGet, "/namespaces/ns/views/absent", "", 404, "View does not exist: ns.absent"},
		{http.MethodPost, "/namespaces/ns/tables", strings.Replace(table, `"tbl"`, `"v"`, 1), 409, "View with same name already exists: ns.v"},
		{http.MethodPost, "/namespaces/ns/tables/v", `{"requirements":[{"type":"assert-create"}],"updates":[]}`, 409, "View with same name already exists: ns.v"},
		{http.MethodPost, "/namespaces/ns/views", view("tbl"), 409, "Table with same name already exists: ns.tbl"},
		{http.MethodPost, "/namespaces/ns/views", view("v"), 409, "View already exists: ns.v"},
		{http.MethodPost, "/tables/rename", rename("tbl", "v"), 409, "Cannot rename ns.tbl to ns.v. View already exists"},
		{http.MethodPost, "/views/rename", rename("v", "tbl"), 409, "Cannot rename ns.v to ns.tbl. Table already exists"},
		{http.MethodPost, "/namespaces/ns/tables/tbl", `{"requirements":[{"type":"assert-create"}],"updates":[]}`, 409, "Requirement failed: table already exists"},
	} {
		t.Run(tc.method+" "+tc.path+" "+tc.message, func(t *testing.T) {
			code, message := send(tc.method, tc.path, tc.body)
			if code != tc.status || message != tc.message {
				t.Fatalf("got %d %q, want %d %q", code, message, tc.status, tc.message)
			}
		})
	}
}
