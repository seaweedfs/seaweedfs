package iceberg

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// Credentials for the files of a table or view follow a Deny on GetTableData and
// PutTableData in the policy of the table or its bucket, wherever they are handed
// out. Nobody has to be allowed these two.
func TestVendedCredentialsFollowADenyOnTheData(t *testing.T) {
	t.Setenv("ICEBERG_ENABLE_STAGE_CREATE", "true")
	const bucket = "warehouse"
	const none, readOnly, readWrite = "none", "read-only", "read-write"
	schema := `{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}`
	version := `"view-version":{"version-id":1,"schema-id":0,"timestamp-ms":1,"summary":{},"default-namespace":["finance"],"representations":[{"type":"sql","sql":"SELECT 1","dialect":"spark"}]},"properties":{}`
	requests := map[string]struct {
		name, body string
		handler    func(*Server, http.ResponseWriter, *http.Request)
		exists     bool
	}{
		"load table":     {"reports", "", (*Server).handleLoadTable, true},
		"create table":   {"fresh", `{"name":"fresh","schema":` + schema + `}`, (*Server).handleCreateTable, false},
		"stage table":    {"fresh", `{"name":"fresh","stage-create":true,"schema":` + schema + `}`, (*Server).handleCreateTable, false},
		"register table": {"fresh", `{"name":"fresh","metadata-location":"s3://warehouse/finance/imported/metadata/v1.metadata.json"}`, (*Server).handleRegisterTable, false},
		"load view":      {"summary", "", (*Server).handleLoadView, true},
		"create view":    {"fresh", `{"name":"fresh","schema":` + schema + `,` + version + `}`, (*Server).handleCreateView, false},
		"update view":    {"summary", `{"requirements":[],"updates":[{"action":"set-properties","updates":{"k":"v"}}]}`, (*Server).handleUpdateView, true},
	}
	deny := func(principal, action, resource string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"` + principal + `","Action":"s3tables:` + action + `","Resource":"` + resource + `"}]}`
	}
	for name, req := range requests {
		kind := "table"
		if strings.HasSuffix(name, "view") {
			kind = "view"
		}
		own := "arn:aws:s3tables:*:*:bucket/" + bucket + "/" + kind + "/finance/" + req.name
		for policy, tc := range map[string]struct {
			bucket, table, want string
		}{
			"no policy":                    {"", "", readWrite},
			"reads denied":                 {deny("mallory", "GetTableData", "*"), "", none},
			"writes denied":                {deny("mallory", "PutTableData", "*"), "", readOnly},
			"reads denied by name":         {deny("mallory", "GetTableData", own), "", none},
			"writes denied by name":        {deny("mallory", "PutTableData", own), "", readOnly},
			"denied for another table":     {deny("mallory", "*TableData", own+"2"), "", readWrite},
			"denied for somebody else":     {deny("bob", "*TableData", "*"), "", readWrite},
			"reads denied by the table":    {"", deny("mallory", "GetTableData", "*"), none},
			"writes denied by the table":   {"", deny("mallory", "PutTableData", own), readOnly},
			"another action of the bucket": {deny("mallory", "DeleteTable", "*"), "", readWrite},
		} {
			if tc.table != "" && !req.exists {
				continue
			}
			t.Run(name+" "+policy, func(t *testing.T) {
				fc := &writeLogFiler{memFiler: newMemFiler()}
				seedNamespace(fc.memFiler, bucket, "finance", "alice")
				seedOwnedTable(fc.memFiler, bucket, "finance", "reports", "alice")
				seedOwnedView(fc.memFiler, bucket, "finance", "summary", "alice", viewMetadataJSON(t, "s3://"+bucket+"/finance/summary"))
				imported := ownedTableMetadata(bucket, "finance", "imported")
				fc.seed("/buckets/warehouse/finance/imported/metadata/v1.metadata.json",
					&filer_pb.Entry{Name: "v1.metadata.json", Content: imported, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(imported))}})
				if tc.bucket != "" {
					fc.entries[s3tables.GetTableBucketPath(bucket)].Extended = map[string][]byte{s3tables.ExtendedKeyPolicy: []byte(tc.bucket)}
				}
				if tc.table != "" {
					fc.entries[s3tables.GetTablePath(bucket, "finance", req.name)].Extended[s3tables.ExtendedKeyPolicy] = []byte(tc.table)
				}
				vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE"}}
				s := NewServer(fc, nil)
				s.SetCredentialVendor(vendor)
				s.s3Endpoint = "http://127.0.0.1:8333"

				r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(req.body))
				r.Header.Set(accessDelegationHeader, "vended-credentials")
				r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": "finance", "table": req.name, "view": req.name})
				w := httptest.NewRecorder()
				req.handler(s, w, withActions(r, "mallory", "s3tables:GetTable", "s3tables:GetView", "s3tables:CreateTable", "s3tables:CreateView",
					"s3tables:RegisterTable", "s3tables:UpdateTable", "s3tables:UpdateView"))
				if w.Code != http.StatusOK {
					t.Fatalf("status = %d (%s)", w.Code, w.Body.String())
				}
				got := none
				if strings.Contains(w.Body.String(), "ASIAEXAMPLE") {
					if got = readWrite; vendor.gotReadOnly {
						got = readOnly
					}
				}
				if got != tc.want {
					t.Errorf("credentials: %s, want %s", got, tc.want)
				}
				// An endpoint alone would leave the client sending unsigned requests.
				if got == none && strings.Contains(w.Body.String(), "s3.endpoint") {
					t.Errorf("the answer has an endpoint without credentials: %s", w.Body.String())
				}
			})
		}
	}
}
