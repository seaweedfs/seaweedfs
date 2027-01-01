package iceberg

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A transaction whose caller is gone before the second table still undoes the first.
func TestTransactionRollsBackAfterItsCallerIsGone(t *testing.T) {
	fc := &failingFlipFiler{memFiler: newMemFiler(), failPath: s3tables.GetTablePath("warehouse", "finance", "b")}
	seedNamespace(fc.memFiler, "warehouse", "finance", "alice")
	seedRegisteredFile(fc.memFiler, []byte(registeredMetadata), false)
	seedOwnedTable(fc.memFiler, "warehouse", "finance", "b", "alice")
	registerLocationOnly(t, fc.memFiler, NewServer(fc, nil))
	caller := actionsOf("bob", "s3tables:*")
	fc.onFail = func() { caller = actionsOf("bob") }

	change := func(table string) string {
		return `{"identifier":{"namespace":["finance"],"name":"` + table + `"},"requirements":[],"updates":[{"action":"set-properties","updates":{"k":"v"}}]}`
	}
	r := httptest.NewRequest(http.MethodPost, "/v1/warehouse/transactions/commit", strings.NewReader(`{"table-changes":[`+change("orders")+`,`+change("b")+`]}`))
	r = mux.SetURLVars(r, map[string]string{"prefix": "warehouse"})
	ctx := s3_constants.SetIdentityNameInContext(r.Context(), "bob")
	r = r.WithContext(s3_constants.SetIdentityInContext(ctx, s3_constants.CurrentIdentity(func() interface{} { return caller })))
	w := httptest.NewRecorder()
	NewServer(fc, caller).handleCommitTransaction(w, r)

	if len(caller.Actions) != 0 {
		t.Fatalf("the second table was not reached: %d (%s)", w.Code, w.Body.String())
	}
	if w.Code < 400 {
		t.Errorf("status %d, want a failure", w.Code)
	}
	if location, _ := storedTableEntry(t, fc.memFiler, "orders"); location != registeredLocation {
		t.Errorf("orders points at %s, want %s", location, registeredLocation)
	}
}
