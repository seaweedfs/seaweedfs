package iceberg

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func commitTables(s *Server, bucket string, identifiers ...string) *httptest.ResponseRecorder {
	changes := make([]string, len(identifiers))
	for i, identifier := range identifiers {
		changes[i] = `{"identifier":` + identifier + `,"updates":[{"action":"set-properties","updates":{"k":"v"}}]}`
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/"+bucket+"/transactions/commit", strings.NewReader(`{"table-changes":[`+strings.Join(changes, ",")+`]}`))
	r = mux.SetURLVars(r, map[string]string{"prefix": bucket})
	w := httptest.NewRecorder()
	s.handleCommitTransaction(w, r.WithContext(s3_constants.SetIdentityNameInContext(r.Context(), "alice")))
	return w
}

func TestCommitTransactionLimits(t *testing.T) {
	const bucket = "warehouse"
	events, orders := `{"namespace":["sales","daily"],"name":"events"}`, `{"namespace":["sales","daily"],"name":"orders"}`
	eventsDotted := `{"namespace":["sales.daily"],"name":"events"}`
	tooMany := make([]string, maxTransactionTables+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf(`{"namespace":["sales","daily"],"name":"t%d"}`, i)
	}
	tableBytes := len(ownedTableMetadata(bucket, "sales.daily", "events"))

	for name, tc := range map[string]struct {
		identifiers []string
		maxPrepared int
		status      int
		text        string
	}{
		"two tables":                    {[]string{events, orders}, maxPreparedBytes, http.StatusNoContent, ""},
		"a table twice":                 {[]string{events, orders, events}, maxPreparedBytes, http.StatusBadRequest, "changes table sales.daily.events more than once"},
		"a table twice, spelled freely": {[]string{events, eventsDotted}, maxPreparedBytes, http.StatusBadRequest, "changes table sales.daily.events more than once"},
		"too many tables":               {tooMany, maxPreparedBytes, http.StatusBadRequest, "at most 1000 tables"},
		// a table is held twice, as it was and as it will be
		"metadata of one table":  {[]string{events}, 3 * tableBytes, http.StatusNoContent, ""},
		"metadata of two tables": {[]string{events, orders}, 3 * tableBytes, http.StatusBadRequest, "commit fewer tables"},
	} {
		t.Run(name, func(t *testing.T) {
			defer func(limit int) { maxPreparedBytes = limit }(maxPreparedBytes)
			maxPreparedBytes = tc.maxPrepared
			fc := &writeLogFiler{memFiler: newMemFiler()}
			seedNamespace(fc.memFiler, bucket, "sales.daily", "alice")
			seedOwnedTable(fc.memFiler, bucket, "sales.daily", "events", "alice")
			seedOwnedTable(fc.memFiler, bucket, "sales.daily", "orders", "alice")

			w := commitTables(NewServer(fc, nil), bucket, tc.identifiers...)

			if w.Code != tc.status || !strings.Contains(w.Body.String(), tc.text) {
				t.Errorf("status = %d, want %d and %q (body: %s)", w.Code, tc.status, tc.text, w.Body.String())
			}
			if tc.status != http.StatusNoContent && len(fc.created) != 0 {
				t.Errorf("a refused transaction wrote %v", fc.created)
			}
		})
	}
}

// What a prepared commit keeps of the record is counted, or left out.
func TestPreparedTableCommitHeldBytes(t *testing.T) {
	pc := &preparedTableCommit{
		metadataBytes:   []byte("new"),
		newMetadataLoc:  "new-loc",
		prevMetadataLoc: "prev-loc",
		prevMetadata: cloneTableMetadata(&s3tables.TableMetadata{
			Iceberg:      &s3tables.IcebergMetadata{TableUUID: "uuid", Schema: s3tables.IcebergSchema{Fields: make([]s3tables.IcebergSchemaField, 8)}},
			FullMetadata: json.RawMessage(`{"v":1}`),
		}),
	}
	if got, want := pc.heldBytes(), len("new"+"new-loc"+"prev-loc"+"uuid"+`{"v":1}`); got != want {
		t.Errorf("heldBytes() = %d, want %d", got, want)
	}
	if fields := pc.prevMetadata.Iceberg.Schema.Fields; len(fields) != 0 {
		t.Errorf("prior metadata keeps %d schema fields", len(fields))
	}
}
