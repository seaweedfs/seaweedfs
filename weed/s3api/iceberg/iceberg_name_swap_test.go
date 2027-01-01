package iceberg

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A request reads or creates a record and then asks, by name, whether the
// caller may update it. When the name passes to another record in between, the
// answer for that one does not count for the first one's files: credentials are
// read-only and a commit stages nothing.
func TestUpdateCheckIsForTheRecordThatWasRead(t *testing.T) {
	const bucket = "warehouse"
	const commit = `"requirements":[],"updates":[{"action":"set-properties","updates":{"k":"v"}}]`
	schema := `{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}`
	cases := map[string]struct {
		name, body string
		handler    func(*Server, http.ResponseWriter, *http.Request)
		status     int
		vended     string
	}{
		"load table": {"reports", "", (*Server).handleLoadTable, http.StatusOK, "finance/reports"},
		"load view":  {"summary", "", (*Server).handleLoadView, http.StatusOK, "finance/summary"},
		"create table": {"fresh", `{"name":"fresh","schema":` + schema + `}`,
			(*Server).handleCreateTable, http.StatusOK, "finance/fresh-"},
		"create view": {"fresh", `{"name":"fresh","schema":` + schema + `,"view-version":{"version-id":1,"schema-id":0,"timestamp-ms":1,"summary":{},"default-namespace":["finance"],"representations":[{"type":"sql","sql":"SELECT 1","dialect":"spark"}]},"properties":{}}`,
			(*Server).handleCreateView, http.StatusOK, "finance/fresh-"},
		"register table": {"fresh", `{"name":"fresh","metadata-location":"s3://warehouse/finance/imported/metadata/v1.metadata.json"}`,
			(*Server).handleRegisterTable, http.StatusOK, "finance/imported"},
		"commit table": {"reports", `{` + commit + `}`, (*Server).handleUpdateTable, http.StatusConflict, ""},
		"commit view":  {"summary", `{` + commit + `}`, (*Server).handleUpdateView, http.StatusConflict, ""},
		"commit transaction": {"reports", `{"table-changes":[{"identifier":{"namespace":["finance"],"name":"reports"},` + commit + `}]}`,
			(*Server).handleCommitTransaction, http.StatusConflict, ""},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			recordPath := s3tables.GetTablePath(bucket, "finance", tc.name)
			// run sends the request and hands the name to another record at the
			// swapAt'th lookup of it; it returns how many lookups there were.
			run := func(swapAt int) (int, *writeLogFiler, *stubVendor, *httptest.ResponseRecorder) {
				fc := &writeLogFiler{memFiler: newMemFiler()}
				seedNamespace(fc.memFiler, bucket, "finance", "alice")
				seedOwnedTable(fc.memFiler, bucket, "finance", "reports", "alice")
				seedOwnedView(fc.memFiler, bucket, "finance", "summary", "alice", viewMetadataJSON(t, "s3://"+bucket+"/finance/summary"))
				other := newMemFiler()
				if strings.HasSuffix(name, "view") {
					seedOwnedView(other, bucket, "finance", "other", "mallory", viewMetadataJSON(t, "s3://"+bucket+"/finance/other"))
				} else {
					seedOwnedTable(other, bucket, "finance", "other", "mallory")
				}
				imported := ownedTableMetadata(bucket, "finance", "imported")
				fc.seed("/buckets/warehouse/finance/imported/metadata/v1.metadata.json",
					&filer_pb.Entry{Name: "v1.metadata.json", Content: imported, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(imported))}})

				lookups := 0
				fc.onLookup = func(p string) {
					if p != recordPath {
						return
					}
					if lookups++; lookups == swapAt {
						fc.entries[p] = other.entries[s3tables.GetTablePath(bucket, "finance", "other")]
					}
				}
				vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE"}}
				s := NewServer(fc, nil)
				s.SetCredentialVendor(vendor)
				s.s3Endpoint = "http://127.0.0.1:8333"

				r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(tc.body))
				r.Header.Set(accessDelegationHeader, "vended-credentials")
				r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": "finance", "table": tc.name, "view": tc.name})
				w := httptest.NewRecorder()
				tc.handler(s, w, withActions(r, "mallory", "s3tables:GetTable", "s3tables:GetView", "s3tables:CreateTable", "s3tables:CreateView", "s3tables:RegisterTable"))
				return lookups, fc, vendor, w
			}

			// Left alone, the name's last lookup is the one of the update check.
			last, _, vendor, w := run(0)
			if want := tc.vended != ""; want && (w.Code != http.StatusOK || !vendor.gotReadOnly) {
				t.Fatalf("without a swap: status %d, read-only %v (%s)", w.Code, vendor.gotReadOnly, w.Body.String())
			} else if !want && w.Code != http.StatusForbidden {
				t.Fatalf("without a swap: status %d (%s)", w.Code, w.Body.String())
			}

			_, fc, vendor, w := run(last)
			if w.Code != tc.status {
				t.Errorf("status = %d, want %d (%s)", w.Code, tc.status, w.Body.String())
			}
			if tc.vended != "" {
				if !strings.HasPrefix(vendor.gotPrefix, tc.vended) || !vendor.gotReadOnly {
					t.Errorf("vended %q read-only %v, want %s read-only", vendor.gotPrefix, vendor.gotReadOnly, tc.vended)
				}
			} else if len(fc.created) != 0 {
				t.Errorf("a refused commit wrote %v", fc.created)
			}
		})
	}
}

// A view whose record names no metadata file is committed below its own path,
// where the update check looked, whatever location the commit asks for.
func TestCommitOfAViewWithoutALocation(t *testing.T) {
	const bucket = "warehouse"
	fc := &writeLogFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, bucket, "finance", "alice")
	seedOwnedView(fc.memFiler, bucket, "finance", "summary", "alice", viewMetadataJSON(t, "s3://"+bucket+"/finance/summary"))
	entry := fc.entries[s3tables.GetTablePath(bucket, "finance", "summary")]
	var record map[string]any
	if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	delete(record, "metadataLocation")
	entry.Extended[s3tables.ExtendedKeyMetadata], _ = json.Marshal(record)

	r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(
		`{"requirements":[],"updates":[{"action":"set-location","location":"s3://warehouse/finance/reports"}]}`))
	r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": "finance", "view": "summary"})
	w := httptest.NewRecorder()
	NewServer(fc, nil).handleUpdateView(w, withActions(r, "alice"))

	if w.Code != http.StatusOK {
		t.Errorf("status = %d (%s)", w.Code, w.Body.String())
	}
	if len(fc.created) != 1 || !strings.HasPrefix(fc.created[0], "/buckets/warehouse/finance/summary/metadata/") {
		t.Errorf("wrote %v, want one metadata file of the view", fc.created)
	}
}
