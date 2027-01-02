package lance

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// newSwapHarness holds the table ns/theirs, and returns a caller
// who may create and read tables, and the record of a table that caller owns.
func newSwapHarness(t *testing.T) (h, creator *testHarness, own map[string][]byte) {
	t.Helper()
	h = newTestHarness(t)
	h.createBucket(t, "lnc", s3tables.FormatLance)
	h.mustDo(t, http.MethodPost, "/v1/namespace/lnc$ns/create", `{}`, http.StatusOK)
	h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/declare", `{}`, http.StatusOK)

	server := NewServer(s3tables.NewManagerClient(h.filer.Client), createOnlyAuthenticator{})
	server.SetCredentialVendor(recordingVendor{})
	router := mux.NewRouter().SkipClean(true)
	server.RegisterRoutes(router)
	creator = &testHarness{router: router, filer: h.filer, admin: h.admin, server: server}

	var record map[string]any
	if err := json.Unmarshal(h.filer.Get("/buckets/lnc/ns", "theirs").Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	record["ownerAccountId"], record["metadataLocation"] = "creator", "s3://lnc/ns/own"
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	return h, creator, map[string][]byte{s3tables.ExtendedKeyMetadata: data}
}

// swapAt puts extended at ns/name when the name is looked up for the n'th time,
// and returns the count of its lookups.
func (h *testHarness) swapAt(name string, n int, extended map[string][]byte) *int {
	lookups := new(int)
	h.filer.OnLookup = func(dir, entry string) {
		if dir != "/buckets/lnc/ns" || entry != name {
			return
		}
		if *lookups++; *lookups == n {
			h.filer.Put(dir, entry, extended)
		}
	}
	return lookups
}

// When the name passes to another table between the read of a table and the
// update check, the answer for that one does not count for the first one's files.
func TestUpdateCheckIsForTheTableThatWasRead(t *testing.T) {
	for name, tc := range map[string]struct {
		path, body   string
		deregistered bool
		status       int
	}{
		"describe":   {path: "describe", body: `{"vend_credentials":true}`, status: http.StatusOK},
		"declare":    {path: "declare", body: `{"vend_credentials":true}`, status: http.StatusOK},
		"deregister": {path: "deregister", body: `{}`, status: http.StatusConflict},
		"register":   {path: "register", body: `{"location":"s3://lnc/ns/theirs"}`, deregistered: true, status: http.StatusConflict},
	} {
		t.Run(name, func(t *testing.T) {
			run := func(swapAt int) (int, *testHarness, *httptest.ResponseRecorder) {
				h, creator, own := newSwapHarness(t)
				if tc.deregistered {
					h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/deregister", `{}`, http.StatusOK)
				}
				lookups := h.swapAt("theirs", swapAt, own)
				w := creator.do(t, http.MethodPost, "/v1/table/lnc$ns$theirs/"+tc.path, tc.body)
				h.filer.OnLookup = nil
				return *lookups, h, w
			}
			// Left alone, the name's last lookup is the one of the update check.
			last, _, w := run(0)
			if tc.status == http.StatusConflict && w.Code != http.StatusForbidden {
				t.Fatalf("without a swap: %d (%s)", w.Code, w.Body.String())
			}
			_, h, w := run(last)
			if w.Code != tc.status {
				t.Fatalf("status = %d, want %d (%s)", w.Code, tc.status, w.Body.String())
			}
			if tc.status == http.StatusOK {
				got := decode[DescribeTableResponse](t, w)
				if got.Location != "s3://lnc/ns/theirs" || got.StorageOptions["aws_access_key_id"] != "read-only" {
					t.Errorf("vended %v for %s, want read-only for s3://lnc/ns/theirs", got.StorageOptions, got.Location)
				}
			}
			if marked := h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) != nil; marked != tc.deregistered {
				t.Errorf("deregistered = %v, want %v", marked, tc.deregistered)
			}
		})
	}

	t.Run("in-process describe", func(t *testing.T) {
		h, creator, own := newSwapHarness(t)
		h.swapAt("theirs", 3, own)
		_, identity, _ := createOnlyAuthenticator{}.AuthenticateRequest(nil)
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r = r.WithContext(s3_constants.SetIdentityInContext(s3_constants.SetIdentityNameInContext(r.Context(), "creator"), identity))
		location, options, err := creator.server.DescribeTable(r, []string{"lnc", "ns", "theirs"})
		if err != nil || location != "s3://lnc/ns/theirs" || options["aws_access_key_id"] != "read-only" {
			t.Errorf("DescribeTable = %s %v %v, want read-only for s3://lnc/ns/theirs", location, options, err)
		}
	})
}

// A declare may write the table it creates. One that finds a table, no matter
// at which of its steps that table got the name, answers like a describe.
func TestDeclareOfANameTakenMeanwhile(t *testing.T) {
	for at := 1; ; at++ {
		h, creator, _ := newSwapHarness(t)
		h.mustDo(t, http.MethodPost, "/v1/table/lnc$ns$theirs/deregister", `{}`, http.StatusOK)
		lookups := h.swapAt("wanted", at, h.filer.Get("/buckets/lnc/ns", "theirs").Extended)
		w := creator.do(t, http.MethodPost, "/v1/table/lnc$ns$wanted/declare", `{"vend_credentials":true}`)
		if *lookups < at {
			if at == 1 {
				t.Fatal("the declare never looked the name up")
			}
			return
		}
		if w.Code == http.StatusOK {
			got := decode[DeclareTableResponse](t, w)
			if got.Location == "s3://lnc/ns/theirs" && got.StorageOptions["aws_access_key_id"] != "read-only" {
				t.Errorf("name taken at lookup %d: vended %v for %s, want read-only", at, got.StorageOptions, got.Location)
			}
		}
		if h.filer.Get("/buckets/lnc/ns/theirs", deregisteredMarker) == nil {
			t.Errorf("name taken at lookup %d: the declare brought the table back", at)
		}
	}
}

// A record without a format, as older releases could leave, is an existing
// table for a declare, too.
func TestDeclareOfARecordWithoutAFormat(t *testing.T) {
	h, creator, _ := newSwapHarness(t)
	entry := h.filer.Get("/buckets/lnc/ns", "theirs")
	var record map[string]any
	if err := json.Unmarshal(entry.Extended[s3tables.ExtendedKeyMetadata], &record); err != nil {
		t.Fatal(err)
	}
	delete(record, "format")
	record["metadataLocation"] = "s3://lnc/ns/group/metadata/dataset"
	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	h.filer.Put("/buckets/lnc/ns", "theirs", map[string][]byte{s3tables.ExtendedKeyMetadata: data})
	if got := creator.vendedKey(t, "/v1/table/lnc$ns$theirs/declare", ""); got != "read-only" {
		t.Errorf("vended %q, want read-only", got)
	}
	h.server.SetCredentialVendor(recordingVendor{})
	if got := h.vendedKey(t, "/v1/table/lnc$ns$theirs/declare", ""); got != "read-write" {
		t.Errorf("vended %q to a caller who may update the table, want read-write", got)
	}
}
