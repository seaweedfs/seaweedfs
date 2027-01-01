package lance

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// writerAuthenticator signs in an identity that may create, read and update tables.
type writerAuthenticator struct{ createOnlyAuthenticator }

func (writerAuthenticator) AuthenticateRequest(*http.Request) (string, interface{}, s3err.ErrorCode) {
	return "writer", &struct {
		Name    string
		Actions []string
	}{Name: "writer", Actions: []string{"s3tables:CreateTable", "s3tables:GetTable", "s3tables:UpdateTable"}}, s3err.ErrNone
}

// Credentials for the files of a table follow a Deny on GetTableData and
// PutTableData, for a describe and for a declare that finds or makes the table.
func TestVendedCredentialsFollowADenyOnTheData(t *testing.T) {
	deny := func(action string) string {
		return `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"writer","Action":"s3tables:` + action + `","Resource":"*"}]}`
	}
	for name, tc := range map[string]struct{ bucket, table, want string }{
		"no policy":                  {"", "", "read-write"},
		"reads denied":               {deny("GetTableData"), "", ""},
		"writes denied":              {deny("PutTableData"), "", "read-only"},
		"reads denied by the table":  {"", deny("GetTableData"), ""},
		"writes denied by the table": {"", deny("PutTableData"), "read-only"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newTestHarness(t)
			h.createBucket(t, "lnc", s3tables.FormatLance)
			h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
			h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/declare", `{}`, http.StatusOK)
			setPolicy := func(dir, entry, policy string) {
				if policy == "" {
					return
				}
				extended := h.filer.Get(dir, entry).Extended
				extended[s3tables.ExtendedKeyPolicy] = []byte(policy)
				h.filer.Put(dir, entry, extended)
			}
			setPolicy("/buckets", "lnc", tc.bucket)
			setPolicy("/buckets/lnc/ns", "theirs", tc.table)

			server := NewServer(s3tables.NewManagerClient(h.filer.Client), writerAuthenticator{})
			server.SetCredentialVendor(recordingVendor{})
			router := mux.NewRouter().SkipClean(true)
			server.RegisterRoutes(router)
			writer := &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}

			targets := []string{"/v1/table/lnc$ns$theirs/describe", "/v1/table/lnc$ns$theirs/declare"}
			if tc.table == "" {
				targets = append(targets, "/v1/table/lnc$ns$fresh/declare")
			}
			for _, target := range targets {
				if got := writer.vendedKey(t, target, ""); got != tc.want {
					t.Errorf("%s: vended %q, want %q", target, got, tc.want)
				}
			}

			_, identity, _ := writerAuthenticator{}.AuthenticateRequest(nil)
			r := httptest.NewRequest(http.MethodPost, "/", nil)
			r = r.WithContext(s3_constants.SetIdentityInContext(s3_constants.SetIdentityNameInContext(r.Context(), "writer"), identity))
			_, options, err := server.DescribeTable(r, []string{"lnc", "ns", "theirs"})
			if err != nil || options["aws_access_key_id"] != tc.want {
				t.Errorf("DescribeTable: %v %v, want %q", options, err, tc.want)
			}
		})
	}
}

// The data check is for the table that was read, like the update check: a name that
// passes to another table gets no credentials from that one's policies.
func TestDataCheckIsForTheTableThatWasRead(t *testing.T) {
	h, creator, own := newSwapHarness(t)
	entry := h.filer.Get("/buckets/lnc/ns", "theirs")
	entry.Extended[s3tables.ExtendedKeyPolicy] = []byte(`{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"creator","Action":"s3tables:GetTableData","Resource":"*"}]}`)
	for at := 2; ; at++ {
		h.filer.Put("/buckets/lnc/ns", "theirs", entry.Extended)
		lookups := h.swapAt("theirs", at, own)
		w := creator.do(t, http.MethodPost, "/v1/table/lnc$ns$theirs/describe", `{"vend_credentials":true}`)
		h.filer.OnLookup = nil
		var got DescribeTableResponse
		if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != http.StatusOK {
			t.Fatalf("lookup %d: %d %v (%s)", at, w.Code, err, w.Body.String())
		}
		if got.Location != "s3://lnc/ns/theirs" || got.StorageOptions["aws_access_key_id"] != "" {
			t.Errorf("name taken at lookup %d: vended %v for %s", at, got.StorageOptions, got.Location)
		}
		if *lookups < at {
			if at == 2 {
				t.Error("the data check never looked the table up")
			}
			return
		}
	}
}
