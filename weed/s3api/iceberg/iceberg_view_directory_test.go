package iceberg

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// A view created through the S3 Tables API is committed in the directory the
// catalog assigned to it, and credentials are vended for that directory,
// whatever location its metadata or a commit names.
func TestCommitOfAViewOfTheTablesAPI(t *testing.T) {
	const bucket = "warehouse"
	fc := &writeLogFiler{memFiler: newMemFiler()}
	seedNamespace(fc.memFiler, bucket, "finance", "alice")
	vendor := &stubVendor{}
	s := NewServer(fc, nil)
	s.s3Endpoint = "http://s3.example:8333"
	s.SetCredentialVendor(vendor)
	if err := s.tablesManager.Execute(context.Background(), s3tables.NewManagerClient(fc), "CreateView", &s3tables.CreateViewRequest{
		TableBucketARN: buildTableBucketARN(bucket), Namespace: []string{"finance"}, Name: "summary",
		Metadata: &s3tables.TableMetadata{FullMetadata: viewMetadataJSON(t, "s3://"+bucket+"/finance/summary")},
	}, nil, "alice"); err != nil {
		t.Fatal(err)
	}

	directory := ""
	for _, updates := range []string{"", `{"action":"set-location","location":"s3://warehouse/finance/reports"}`} {
		fc.created, vendor.gotPrefix = nil, ""
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"requirements":[],"updates":[`+updates+`]}`))
		r.Header.Set(accessDelegationHeader, "vended-credentials")
		r = mux.SetURLVars(r, map[string]string{"prefix": bucket, "namespace": "finance", "view": "summary"})
		w := httptest.NewRecorder()
		s.handleUpdateView(w, withActions(r, "alice"))
		if w.Code != http.StatusOK {
			t.Fatalf("status = %d (%s)", w.Code, w.Body.String())
		}
		var resp struct {
			MetadataLocation string `json:"metadata-location"`
			Metadata         struct {
				Location string `json:"location"`
			} `json:"metadata"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatal(err)
		}
		location := tableLocationFromMetadataLocation(resp.MetadataLocation)
		if directory == "" {
			directory = location
		}
		if !strings.HasPrefix(location, "s3://warehouse/finance/summary-") || location != directory || resp.Metadata.Location != location {
			t.Errorf("committed to %s with the location %s, want the view's directory %s", resp.MetadataLocation, resp.Metadata.Location, directory)
		}
		prefix := strings.TrimPrefix(location, "s3://warehouse/")
		if vendor.gotPrefix != prefix {
			t.Errorf("credentials for %q, want %q", vendor.gotPrefix, prefix)
		}
		if len(fc.created) != 1 || !strings.HasPrefix(fc.created[0], "/buckets/warehouse/"+prefix+"/metadata/") {
			t.Errorf("wrote %v, want one metadata file of the view", fc.created)
		}
	}
}
