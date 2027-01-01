package iceberg

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func TestVendingStaysInTheBucketOfTheRequest(t *testing.T) {
	vendor := &stubVendor{credentials: &VendedCredentials{AccessKeyID: "ASIAEXAMPLE"}}
	r := httptest.NewRequest(http.MethodGet, "/v1/"+ownerTestBucket+"/namespaces/ns/tables/t", nil)
	r = mux.SetURLVars(r, map[string]string{"prefix": ownerTestBucket})
	r.Header.Set(accessDelegationHeader, "vended-credentials")
	config, storageCredentials := vendingServer(vendor).buildFileIOConfig(r, "s3://elsewhere/ns/t", nil)
	if vendor.gotBucket != "" || len(config) != 0 || storageCredentials != nil {
		t.Errorf("vended for %q: %v, %v", vendor.gotBucket, config, storageCredentials)
	}
}

// A record of a location in another bucket is dropped, and what is there stays.
func TestDropKeepsLocationInAnotherBucket(t *testing.T) {
	for _, kind := range []string{"table", "view"} {
		for _, location := range []string{"s3://elsewhere/data", "s3://./elsewhere/data"} {
			t.Run(kind+"/"+location, func(t *testing.T) {
				fc := newMemFiler()
				seedNamespace(fc, ownerTestBucket, "finance", "alice")
				fc.seed("/buckets/elsewhere", &filer_pb.Entry{Name: "elsewhere", IsDirectory: true})
				fc.seed("/buckets/elsewhere/data", &filer_pb.Entry{Name: "data", IsDirectory: true})
				meta, err := json.Marshal(map[string]any{
					"name":             "alias",
					"namespace":        "finance",
					"format":           "ICEBERG",
					"ownerAccountId":   "mallory",
					"versionToken":     "v1",
					"metadataVersion":  1,
					"metadataLocation": location + "/metadata/v1.metadata.json",
				})
				if err != nil {
					t.Fatal(err)
				}
				entry := &filer_pb.Entry{Name: "alias", IsDirectory: true, Extended: map[string][]byte{s3tables.ExtendedKeyMetadata: meta}}
				if kind == "view" {
					entry.Extended[s3tables.ExtendedKeyEntryType] = []byte(s3tables.EntryTypeView)
				}
				recordPath := s3tables.GetTablePath(ownerTestBucket, "finance", "alias")
				fc.seed(recordPath, entry)
				s := NewServer(fc, nil)

				r := httptest.NewRequest(http.MethodDelete, "/v1/"+ownerTestBucket+"/namespaces/finance/"+kind+"s/alias", nil)
				r = withActions(mux.SetURLVars(r, map[string]string{"prefix": ownerTestBucket, "namespace": "finance", kind: "alias"}), "mallory", creatorActions...)
				w := httptest.NewRecorder()
				if kind == "view" {
					s.handleDropView(w, r)
				} else {
					s.handleDropTable(w, r)
				}
				if w.Code != http.StatusNoContent {
					t.Fatalf("status = %d (body: %s)", w.Code, w.Body.String())
				}
				if _, found := fc.entries[recordPath]; found {
					t.Error("the record is still there")
				}
				if _, found := fc.entries["/buckets/elsewhere/data"]; !found {
					t.Error("the drop deleted a directory of another bucket")
				}
			})
		}
	}
}
