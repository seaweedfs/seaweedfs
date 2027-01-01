package iceberg

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// schemaUnder is a schema of columns inside a struct called parent.
func schemaUnder(parent string, columns int) string {
	var b strings.Builder
	fmt.Fprintf(&b, `{"type":"struct","schema-id":0,"fields":[{"id":1,"name":%q,"required":false,"type":{"type":"struct","fields":[`, parent)
	for i := range columns {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"id":%d,"name":"c%d","required":false,"type":"int"}`, i+2, i)
	}
	b.WriteString(`]}}]}`)
	return b.String()
}

// Every operation that takes a schema answers the same way: the caller's rights
// come before the schema, and a schema may not take far more memory than the
// request.
func TestOperationsThatTakeASchema(t *testing.T) {
	const bucket = "warehouse"
	viewVersion := `{"version-id":1,"schema-id":0,"timestamp-ms":1,"summary":{},"default-namespace":["finance"],"representations":[{"type":"sql","sql":"SELECT 1","dialect":"default"}]}`
	addSchema := `{"action":"add-schema","schema":%s}`
	operations := map[string]struct {
		path, body, load string
	}{
		"create table": {"/namespaces/finance/tables", `{"name":"new_table","schema":%s}`, ""},
		"stage table":  {"/namespaces/finance/tables", `{"name":"new_table","stage-create":true,"schema":%s}`, ""},
		"create view":  {"/namespaces/finance/views", `{"name":"new_view","schema":%s,"view-version":` + viewVersion + `}`, ""},
		"commit table": {"/namespaces/finance/tables/quarterly_reports", `{"requirements":[],"updates":[` + addSchema + `]}`, "s3tables:GetTable"},
		"commit view":  {"/namespaces/finance/views/quarterly_view", `{"requirements":[],"updates":[` + addSchema + `]}`, "s3tables:GetView"},
		"create on commit": {"/namespaces/finance/tables/new_table",
			`{"requirements":[{"type":"assert-create"}],"updates":[` + addSchema + `,{"action":"set-current-schema","schema-id":-1}]}`, ""},
		"transaction": {"/transactions/commit",
			`{"table-changes":[{"identifier":{"namespace":["finance"],"name":"quarterly_reports"},"requirements":[],"updates":[` + addSchema + `]}]}`, "s3tables:GetTable"},
	}
	for name, op := range operations {
		for answer, tc := range map[string]struct {
			caller *callerAuthenticator
			schema string
			status int
			text   string
		}{
			"wide":              {actionsOf("alice"), schemaUnder("address", 2000), http.StatusOK, ""},
			"below a long name": {actionsOf("alice"), schemaUnder(strings.Repeat("n", 100<<10), 500), http.StatusBadRequest, s3tables.ErrMetadataNesting.Error()},
			"without rights":    {actionsOf("reader", op.load), `{"type":"unknown"}`, http.StatusForbidden, ""},
		} {
			t.Run(name+"/"+answer, func(t *testing.T) {
				fc := newMemFiler()
				seedNamespace(fc, bucket, "finance", "alice")
				seedOwnedTable(fc, bucket, "finance", "quarterly_reports", "alice")
				seedOwnedView(fc, bucket, "finance", "quarterly_view", "alice", viewMetadataJSON(t, "s3://"+bucket+"/finance/quarterly_view"))

				w := postAs(NewServer(fc, tc.caller), "/v1/"+bucket+op.path, fmt.Sprintf(op.body, tc.schema))

				status := w.Code
				if status == http.StatusNoContent {
					status = http.StatusOK
				}
				if status != tc.status || !strings.Contains(w.Body.String(), tc.text) {
					t.Errorf("status = %d, want %d and %q (body: %.300s)", w.Code, tc.status, tc.text, w.Body.String())
				}
			})
		}
	}
}

// callerAuthenticator lets every request in as one identity.
type callerAuthenticator struct {
	Name    string
	Actions []string
}

func actionsOf(name string, actions ...string) *callerAuthenticator {
	return &callerAuthenticator{name, actions}
}

func (a *callerAuthenticator) AuthenticateRequest(*http.Request) (string, interface{}, s3err.ErrorCode) {
	return a.Name, a, s3err.ErrNone
}
func (a *callerAuthenticator) DefaultAllow() bool { return false }
func (a *callerAuthenticator) AuthEnabled() bool  { return true }

func postAs(s *Server, target, body string) *httptest.ResponseRecorder {
	router := mux.NewRouter().SkipClean(true)
	s.RegisterRoutes(router)
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(http.MethodPost, target, strings.NewReader(body)))
	return w
}

func TestRequestBodyLimit(t *testing.T) {
	s := NewServer(newMemFiler(), actionsOf("alice"))
	body := `{"namespace":["finance"]` + strings.Repeat(" ", s3tables.MaxRequestBodySize) + `}`
	for _, target := range []string{
		"/namespaces", "/namespaces/finance/properties", "/namespaces/finance/tables", "/namespaces/finance/register",
		"/namespaces/finance/tables/t", "/tables/rename", "/namespaces/finance/views", "/namespaces/finance/views/v",
		"/views/rename", "/transactions/commit",
	} {
		w := postAs(s, "/v1/warehouse"+target, body)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "Invalid request body") {
			t.Errorf("%s: status = %d, want %d (body: %s)", target, w.Code, http.StatusBadRequest, w.Body.String())
		}
	}
}

func TestCommitUpdateLimit(t *testing.T) {
	const bucket = "warehouse"
	repeat := func(n int, item string) string {
		return "[" + strings.TrimSuffix(strings.Repeat(item+",", n), ",") + "]"
	}
	property := `{"action":"set-properties","updates":{"k":"v"}}`
	commit := func(requirements, updates string) string {
		return `{"identifier":{"namespace":["finance"],"name":"quarterly_reports"},"requirements":` + requirements + `,"updates":` + updates + `}`
	}
	table, view, transaction := "/namespaces/finance/tables/quarterly_reports", "/namespaces/finance/views/quarterly_view", "/transactions/commit"
	updates := commit("[]", repeat(maxCommitUpdates+1, property))
	requirements := commit(repeat(maxCommitUpdates+1, `{"type":"assert-current-schema-id","current-schema-id":0}`), "[]")
	viewRequirements := commit(repeat(maxCommitUpdates+1, `{"type":"assert-view-uuid","uuid":"00000000-0000-0000-0000-000000000001"}`), "["+property+"]")
	numbered := func(n int, item string) string {
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf(item, i)
		}
		return commit("[]", "["+strings.Join(items, ",")+"]")
	}
	schema := `{"action":"add-schema","schema":{"type":"struct","fields":[{"id":1,"name":"c%d","required":false,"type":"int"}]}}`
	remove := `{"action":"remove-snapshots","snapshot-ids":[%d]}`
	version := `{"action":"add-view-version","view-version":{"version-id":1,"schema-id":0,"timestamp-ms":1,"summary":{},"representations":[{"type":"sql","sql":"select %d","dialect":"spark"}],"default-namespace":["finance"]}}`
	onlyRequirements := strings.Replace(viewRequirements, `,"updates":[`+property+`]`, "", 1)
	for name, tc := range map[string]struct {
		path, body string
		refused    bool
	}{
		"table at the limit":       {table, commit("[]", repeat(maxCommitUpdates, property)), false},
		"table removals":           {table, commit("[]", repeat(maxCommitUpdates+1, `{"action":"remove-snapshots","snapshot-ids":[1]}`)), false},
		"table updates":            {table, updates, true},
		"table requirements":       {table, requirements, true},
		"transaction updates":      {transaction, `{"table-changes":[` + updates + `]}`, true},
		"transaction requirements": {transaction, `{"table-changes":[` + requirements + `]}`, true},
		"view updates":             {view, updates, true},
		"view requirements":        {view, viewRequirements, true},
		"view without updates":     {view, onlyRequirements, true},
		"schemas at the limit":     {table, numbered(maxComparedUpdates, schema), false},
		"schemas":                  {table, numbered(maxComparedUpdates+1, schema), true},
		"specs":                    {table, numbered(maxComparedUpdates+1, `{"action":"add-spec","spec":{"spec-id":%d,"fields":[]}}`), true},
		"sort orders":              {table, numbered(maxComparedUpdates+1, `{"action":"add-sort-order","sort-order":{"order-id":%d,"fields":[]}}`), true},
		"schema removals":          {table, numbered(maxComparedUpdates+1, `{"action":"remove-schemas","schema-ids":[%d]}`), true},
		"spec removals":            {table, numbered(maxComparedUpdates+1, `{"action":"remove-partition-specs","spec-ids":[%d]}`), true},
		"removals and statistics":  {table, numbered(maxComparedUpdates+1, remove+`,{"action":"remove-partition-statistics","snapshot-id":1}`), false},
		"removals apart":           {table, numbered(maxComparedUpdates+1, remove+`,`+property), true},
		"transaction schemas":      {transaction, `{"table-changes":[` + numbered(maxComparedUpdates+1, schema) + `]}`, true},
		"view schemas at limit":    {view, numbered(maxComparedUpdates, schema), false},
		"view schemas":             {view, numbered(maxComparedUpdates+1, schema), true},
		"view versions at limit":   {view, numbered(maxComparedUpdates, version), false},
		"view versions":            {view, numbered(maxComparedUpdates+1, version), true},
	} {
		t.Run(name, func(t *testing.T) {
			fc := newMemFiler()
			seedNamespace(fc, bucket, "finance", "alice")
			seedOwnedTable(fc, bucket, "finance", "quarterly_reports", "alice")
			seedOwnedView(fc, bucket, "finance", "quarterly_view", "alice", viewMetadataJSON(t, "s3://"+bucket+"/finance/quarterly_view"))

			w := postAs(NewServer(fc, actionsOf("alice")), "/v1/"+bucket+tc.path, tc.body)

			if refused := strings.Contains(w.Body.String(), "for one table or view"); refused != tc.refused || refused == (w.Code == http.StatusOK) {
				t.Errorf("status = %d, want refused = %v (body: %.300s)", w.Code, tc.refused, w.Body.String())
			}
		})
	}
}

func TestSnapshotRemovalsAreMerged(t *testing.T) {
	remove := func(ids string) string { return `{"action":"remove-snapshots","snapshot-ids":[` + ids + `]}` }
	const statistics, ref = `{"action":"remove-partition-statistics","snapshot-id":1}`, `{"action":"remove-snapshot-ref","ref-name":"r"}`
	var raw []json.RawMessage
	for _, update := range []string{remove(""), ref, remove("1"), statistics, `{"action":"remove-statistics","snapshot-id":1}`, remove("2,9007199254740993"), ref, remove("4")} {
		raw = append(raw, json.RawMessage(update))
	}
	updates, removedStatistics, err := parseCommitUpdates(raw)
	if err != nil {
		t.Fatal(err)
	}
	got, _ := json.Marshal(updates)
	if want := "[" + strings.Join([]string{remove(""), ref, remove("1,2,9007199254740993"), statistics, ref, remove("4")}, ",") + "]"; string(got) != want || len(removedStatistics) != 1 {
		t.Errorf("updates = %s and %d of statistics, want %s and 1", got, len(removedStatistics), want)
	}
	if _, _, err := parseCommitUpdates([]json.RawMessage{json.RawMessage(`{"action":"remove-snapshots"}`)}); err == nil {
		t.Error("a removal that names no list of snapshots is accepted")
	}
}

// A view that was stored before the bound answers with an error, and can be
// dropped.
func TestStoredViewOverTheNestingBound(t *testing.T) {
	const bucket = "warehouse"
	fc := newMemFiler()
	seedNamespace(fc, bucket, "finance", "alice")
	seedOwnedView(fc, bucket, "finance", "quarterly_view", "alice", []byte(`{"doc":`+strings.Repeat("[", 9000)+strings.Repeat("]", 9000)+`}`))
	s := NewServer(fc, actionsOf("alice"))
	router := mux.NewRouter().SkipClean(true)
	s.RegisterRoutes(router)
	for _, tc := range []struct {
		method string
		status int
		text   string
	}{
		{http.MethodGet, http.StatusInternalServerError, s3tables.ErrMetadataNesting.Error()},
		{http.MethodDelete, http.StatusNoContent, ""},
	} {
		w := httptest.NewRecorder()
		router.ServeHTTP(w, httptest.NewRequest(tc.method, "/v1/"+bucket+"/namespaces/finance/views/quarterly_view", nil))
		if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.text) {
			t.Errorf("%s: status = %d, want %d (body: %.300s)", tc.method, w.Code, tc.status, w.Body.String())
		}
	}
}
